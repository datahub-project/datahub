"""The repository against real PostgreSQL + pg_partman, with the migrations that SqlSetup ships."""

import logging
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from pathlib import Path
from typing import Any, Iterator, List, Tuple

import psycopg2
import pytest
from psycopg2.extensions import (
    TRANSACTION_STATUS_IDLE,
    connection as PGConnection,
)

from datahub.pgqueue.repository import PgQueueRepository
from tests.test_helpers.docker_helpers import wait_for_port

pytestmark = pytest.mark.integration

MIGRATIONS = (
    Path(__file__).parents[4]
    / "metadata-io/src/main/resources/sqlsetup/pgqueue/migrations"
)
TOKENS = {
    "__PGQUEUE_PREFIX__": "metadata_queue",
    "__PGQUEUE_SCHEMA__": "queue",
    "__BATCH_DELETE_LIMIT__": "100",
    "__PARTMAN_PARENT_QUALIFIED__": "queue.metadata_queue_message",
    "__PARTMAN_INTERVAL__": "1 day",
    "__PARTMAN_PREMAKE__": "4",
    "__PGQUEUE_APPLY_RETENTION_PARTMAN_TAIL__": (
        "PERFORM public.run_maintenance('queue.metadata_queue_message');"
    ),
}
TOPIC = "TestTopic_v1"


def _is_up() -> bool:
    # The image starts PostgreSQL once to initialize it, and then again
    logs = subprocess.run(
        ["docker", "logs", "testpgqueue"], capture_output=True, text=True
    )
    return (logs.stdout + logs.stderr).count("ready to accept connections") >= 2


@pytest.fixture(scope="module")
def dsn(docker_compose_runner: Any) -> Iterator[str]:
    with docker_compose_runner(
        Path(__file__).parent / "docker-compose.yml", "pgqueue"
    ) as docker_services:
        wait_for_port(docker_services, "testpgqueue", 5432, timeout=120, checker=_is_up)
        port = docker_services.port_for("testpgqueue", 5432)
        yield f"host=localhost port={port} user=datahub password=datahub dbname=datahub"


@pytest.fixture
def conn(dsn: str) -> Iterator[PGConnection]:
    connection = psycopg2.connect(dsn)
    with connection.cursor() as cur:
        cur.execute("DROP SCHEMA IF EXISTS queue CASCADE")
        cur.execute("DROP EXTENSION IF EXISTS pg_partman CASCADE")
        cur.execute("CREATE EXTENSION pg_partman")
        cur.execute("CREATE SCHEMA queue")
        cur.execute("SET search_path TO queue, public")
        for script in [*sorted(MIGRATIONS.glob("V*")), *sorted(MIGRATIONS.glob("R*"))]:
            sql = script.read_text()
            for token, value in TOKENS.items():
                sql = sql.replace(token, value)
            cur.execute(sql)
    connection.commit()
    yield connection
    connection.close()


def _execute(conn: PGConnection, sql: str) -> List[Tuple[Any, ...]]:
    with conn.cursor() as cur:
        cur.execute(sql)
        rows = cur.fetchall() if cur.description else []
    conn.commit()
    return rows


def _enqueue(conn: PGConnection, repo: PgQueueRepository, count: int) -> List[int]:
    return [
        repo.enqueue(
            conn,
            topic_name=TOPIC,
            routing_key="key",
            partition_count=1,
            retention_max_age_seconds=86400,
            max_rows_per_topic=0,
            max_total_payload_bytes=0,
            priority=5,
            payload=b"x",
            content_type=None,
            headers=(),
        ).enqueue_seq
        for _ in range(count)
    ]


def _consume(
    conn: PGConnection, repo: PgQueueRepository, group: str, limit: int
) -> List[int]:
    topic = repo.fetch_topic_row(conn, TOPIC)
    assert topic is not None
    handles = [
        message.handle
        for message in repo.receive_batch_for_group(
            conn,
            consumer_group=group,
            topic_id=topic[0],
            partition_ids=[0],
            lock_owner=group,
            visibility_timeout=timedelta(minutes=5),
            max_messages=limit,
        )
    ]
    repo.commit_for_group(conn, group, handles)
    return [handle.enqueue_seq for handle in handles]


def _move_messages_to_expired_partition(conn: PGConnection) -> None:
    _execute(
        conn,
        "SELECT create_partition_time('queue.metadata_queue_message',"
        " ARRAY[(current_date - 10)::timestamptz])",
    )
    _execute(
        conn,
        "WITH moved AS (UPDATE queue.metadata_queue_message"
        " SET enqueued_at = enqueued_at - interval '10 days' RETURNING id, enqueued_at)"
        " UPDATE queue.metadata_queue_message_group_lease l"
        " SET message_enqueued_at = moved.enqueued_at FROM moved WHERE moved.id = l.message_id",
    )


def test_retention_releases_its_locks(conn: PGConnection, dsn: str) -> None:
    repo = PgQueueRepository("queue", "metadata_queue")
    _enqueue(conn, repo, 1)
    assert not conn.autocommit

    repo.apply_topic_retention(conn)

    assert conn.get_transaction_status() == TRANSACTION_STATUS_IDLE
    assert not conn.autocommit
    other = psycopg2.connect(dsn, options="-c lock_timeout=2s")
    try:
        assert _enqueue(other, repo, 1) == [2]
        assert _consume(other, repo, "group", 10) == [1, 2]
    finally:
        other.close()


def test_sequence_and_offsets_continue_after_partition_drop(
    conn: PGConnection,
) -> None:
    repo = PgQueueRepository("queue", "metadata_queue")
    _enqueue(conn, repo, 10)
    assert _consume(conn, repo, "slow", 4) == [1, 2, 3, 4]
    _move_messages_to_expired_partition(conn)

    repo.apply_topic_retention(conn)

    assert _execute(conn, "SELECT count(*) FROM queue.metadata_queue_message") == [(0,)]
    assert _enqueue(conn, repo, 2) == [11, 12]
    assert _consume(conn, repo, "slow", 10) == [11, 12]
    assert _consume(conn, repo, "new", 10) == [11, 12]


def test_commit_moves_past_deleted_messages_but_not_past_unacked_ones(
    conn: PGConnection,
) -> None:
    repo = PgQueueRepository("queue", "metadata_queue")
    _enqueue(conn, repo, 13)
    topic = repo.fetch_topic_row(conn, TOPIC)
    assert topic is not None
    _consume(conn, repo, "slow", 4)
    _execute(
        conn,
        "DELETE FROM queue.metadata_queue_message WHERE enqueue_seq BETWEEN 3 AND 10",
    )
    left = [
        message.handle
        for message in repo.receive_batch_for_group(
            conn,
            consumer_group="slow",
            topic_id=topic[0],
            partition_ids=[0],
            lock_owner="slow",
            visibility_timeout=timedelta(minutes=5),
            max_messages=10,
        )
    ]

    repo.commit_for_group(conn, "slow", left[2:])
    assert repo.get_committed_offset(conn, "slow", topic[0], 0) == 10

    repo.commit_for_group(conn, "slow", left[:2])
    assert repo.get_committed_offset(conn, "slow", topic[0], 0) == 13


def test_failing_partition_maintenance_is_logged(
    conn: PGConnection, caplog: pytest.LogCaptureFixture
) -> None:
    repo = PgQueueRepository("queue", "metadata_queue")
    _enqueue(conn, repo, 1)
    repo.apply_topic_retention(conn)
    assert not caplog.records
    _execute(conn, "ALTER FUNCTION run_maintenance RENAME TO run_maintenance_missing")

    repo.apply_topic_retention(conn)

    assert [record.levelno for record in caplog.records] == [logging.ERROR]
    assert "42883" in caplog.records[0].getMessage()


def test_group_that_was_stuck_ahead_is_reported_until_reset(
    conn: PGConnection, caplog: pytest.LogCaptureFixture
) -> None:
    repo = PgQueueRepository("queue", "metadata_queue")
    _enqueue(conn, repo, 10)
    topic = repo.fetch_topic_row(conn, TOPIC)
    assert topic is not None
    offsets = "queue.metadata_queue_consumer_offset"
    _execute(
        conn,
        f"INSERT INTO {offsets} (consumer_group, topic_id, partition_id, offset_value)"
        f" VALUES ('was-stuck', {topic[0]}, 0, 12)",
    )
    repo.apply_topic_retention(conn)
    _enqueue(conn, repo, 3)

    assert _consume(conn, repo, "was-stuck", 10) == [13]
    assert "STUCK_AHEAD" in caplog.text
    skews = repo.detect_offset_ahead_of_log(conn, "was-stuck", topic[0], 1)
    assert [(s.ahead_by, s.resume_after) for s in skews] == [(0, 10)]

    _execute(conn, f"UPDATE {offsets} SET offset_value = 10")
    assert repo.detect_offset_ahead_of_log(conn, "was-stuck", topic[0], 1) == []
    assert _consume(conn, repo, "was-stuck", 10) == [11, 12]


def test_commit_does_not_undo_a_concurrent_reset(conn: PGConnection, dsn: str) -> None:
    repo = PgQueueRepository("queue", "metadata_queue")
    _enqueue(conn, repo, 10)
    _consume(conn, repo, "group", 9)
    topic = repo.fetch_topic_row(conn, TOPIC)
    assert topic is not None
    other = psycopg2.connect(dsn)
    try:
        with other.cursor() as cur:
            cur.execute(
                "UPDATE queue.metadata_queue_consumer_offset SET offset_value = 4"
            )
            with ThreadPoolExecutor(1) as executor:
                commit = executor.submit(_consume, conn, repo, "group", 1)
                for _ in range(100):
                    # Otherwise pg_stat_activity stays as it was first read in this transaction
                    cur.execute("SELECT pg_stat_clear_snapshot()")
                    cur.execute(
                        "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock'"
                    )
                    if cur.fetchall() != [(0,)]:
                        break
                    time.sleep(0.1)
                other.commit()
                assert commit.result(timeout=30) == [10]
    finally:
        other.close()

    assert repo.get_committed_offset(conn, "group", topic[0], 0) == 4
