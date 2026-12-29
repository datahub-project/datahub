import datetime
from hashlib import sha256
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Dict, Iterable, List, Optional
from unittest.mock import MagicMock, patch

import pytest
import time_machine
from sqlalchemy import create_engine as real_create_engine
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.pool import NullPool

from datahub.configuration.time_window_config import BucketDuration, get_time_bucket
from datahub.ingestion.api.committable import CommitPolicy
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.sql.mysql import (
    MySQLConfig,
    MySQLSource,
    _parse_general_log_user,
)
from datahub.ingestion.source.sql.mysql_digest_usage import (
    DigestRow,
    _apportion,
    _spread_over_buckets,
    _UsageWindow,
    attribute_digest_executions,
)
from datahub.metadata.schema_classes import (
    DatasetUsageStatisticsClass,
    QueryPropertiesClass,
    UpstreamLineageClass,
)
from datahub.metadata.urns import CorpUserUrn
from datahub.sql_parsing.sql_parsing_aggregator import ObservedQuery
from datahub.utilities.time import datetime_to_ts_millis

UTC = datetime.timezone.utc
DAY_1 = datetime.datetime(2023, 6, 1, tzinfo=UTC)
DAY_2 = datetime.datetime(2023, 6, 2, tzinfo=UTC)
DAY_3 = datetime.datetime(2023, 6, 3, tzinfo=UTC)


def _row(
    schema_name: Optional[str],
    digest_text: Optional[str],
    count_star: int,
    last_seen: Optional[datetime.datetime],
    first_seen: Optional[datetime.datetime] = None,
    digest: Optional[str] = "",
) -> SimpleNamespace:
    """An events_statements_summary_by_digest row; timestamps naive UTC, as read."""

    def _naive(value: Optional[datetime.datetime]) -> Optional[datetime.datetime]:
        if value is None or value.tzinfo is None:
            return value
        return value.astimezone(UTC).replace(tzinfo=None)

    if first_seen is None and last_seen is not None:
        first_seen = last_seen - datetime.timedelta(hours=1)
    return SimpleNamespace(
        SCHEMA_NAME=schema_name,
        DIGEST=f"{schema_name}:{digest_text}" if digest == "" else digest,
        DIGEST_TEXT=digest_text,
        COUNT_STAR=count_star,
        FIRST_SEEN=_naive(first_seen),
        LAST_SEEN=_naive(last_seen),
    )


def _glog_row(
    user_host: Optional[str],
    thread_id: int,
    command_type: str,
    argument: str,
    event_time: Optional[datetime.datetime] = None,
) -> MagicMock:
    row = MagicMock()
    row.user_host = user_host
    row.thread_id = thread_id
    row.command_type = command_type
    row.argument = argument
    row.event_time = event_time or datetime.datetime(2023, 6, 1, 10, 30, 0)
    return row


def _source(**config_overrides: object) -> MySQLSource:
    config = MySQLConfig(include_usage_statistics=True, **config_overrides)
    return MySQLSource(config, PipelineContext(run_id="mysql-usage-test"))


def _day_window(start: datetime.datetime, end: datetime.datetime) -> Dict[str, Any]:
    return {"bucket_duration": "DAY", "start_time": start, "end_time": end}


def _patch_rows(rows: list) -> MagicMock:
    conn = MagicMock()
    conn.execute.return_value = rows
    engine = MagicMock()
    engine.connect.return_value.__enter__.return_value = conn
    return engine


@patch("datahub.ingestion.source.sql.mysql.create_engine")
def test_fetch_performance_schema_maps_digest_rows(mock_create_engine):
    naive_last_seen = datetime.datetime(2023, 6, 1, 10, 30, 0)
    mock_create_engine.return_value = _patch_rows(
        [_row("appdb", "SELECT * FROM `orders` WHERE id = ?", 7, naive_last_seen)]
    )

    source = _source(usage=_day_window(DAY_1, DAY_2))
    observed = list(source._fetch_performance_schema_queries())

    assert len(observed) == 1
    query = observed[0]
    assert query.query == "SELECT * FROM `orders` WHERE id = ?"
    # Two-tier mapping: schema becomes default_schema so URNs render as schema.table.
    assert query.default_schema == "appdb"
    assert query.default_db is None
    assert query.usage_multiplier == 7
    # Digests are aggregated across users, so no actor can be attributed.
    assert query.user is None
    assert query.timestamp == naive_last_seen.replace(tzinfo=datetime.timezone.utc)


@patch("datahub.ingestion.source.sql.mysql.create_engine")
def test_usage_connection_pins_utc_and_disposes_engine(mock_create_engine):
    engine = _patch_rows(
        [_row("appdb", "SELECT 1", 1, datetime.datetime(2023, 6, 1, 10, 30, 0))]
    )
    mock_create_engine.return_value = engine

    list(_source(usage=_day_window(DAY_1, DAY_2))._fetch_performance_schema_queries())

    conn = engine.connect.return_value.__enter__.return_value
    executed = [str(call.args[0]) for call in conn.execute.call_args_list]
    assert any("SET time_zone = '+00:00'" in sql for sql in executed), (
        f"session tz must be pinned to UTC; executed {executed}"
    )
    # Single-use engine must be disposed so the usage fetch leaks no connections.
    engine.dispose.assert_called_once()


@patch("datahub.ingestion.source.sql.mysql.create_engine")
def test_usage_connection_builds_valid_nullpool_engine(mock_create_engine):
    url = "mysql+pymysql://u:p@h/db"
    # create_engine validates pool kwargs eagerly (no connection), so this is the
    # failure this PR fixes: NullPool rejects QueuePool sizing options.
    with pytest.raises(TypeError):
        real_create_engine(url, poolclass=NullPool, max_overflow=10)

    # Delegate to the real create_engine so its validation runs on what the
    # source builds, then return a mock so no DB is contacted.
    def _validate_then_mock(engine_url: str, **kwargs: Any) -> MagicMock:
        real_create_engine(engine_url, **kwargs).dispose()
        return _patch_rows([])

    mock_create_engine.side_effect = _validate_then_mock

    # Set options directly instead of enabling profiling (which needs the full
    # get_workunits path) to mimic _add_default_options' injection.
    source = _source(
        options={
            "max_overflow": 10,
            "pool_size": 5,
            "pool_timeout": 30,
            "pool_use_lifo": True,
        }
    )
    # Must not raise: the usage engine strips every QueuePool-only option.
    list(source._fetch_performance_schema_queries())


@patch("datahub.ingestion.source.sql.mysql.create_engine")
def test_fetch_performance_schema_filters_system_and_empty_rows(mock_create_engine):
    last_seen = datetime.datetime(2023, 6, 1, 10, 30, 0)
    mock_create_engine.return_value = _patch_rows(
        [
            _row("appdb", "SELECT 1", 4, last_seen),
            _row("performance_schema", "SELECT 1", 9, last_seen),
            _row("mysql", "SELECT 1", 9, last_seen),
            _row("appdb", "SELECT 1", 0, last_seen),
        ]
    )

    source = _source(usage=_day_window(DAY_1, DAY_2))
    observed = list(source._fetch_performance_schema_queries())

    # Only the single non-system row with a positive execution count survives.
    assert [q.usage_multiplier for q in observed] == [4]


@patch("datahub.ingestion.source.sql.mysql.create_engine")
def test_fetch_performance_schema_respects_database_pattern(mock_create_engine):
    last_seen = datetime.datetime(2023, 6, 1, 10, 30, 0)
    mock_create_engine.return_value = _patch_rows(
        [
            _row("keep_db", "SELECT 1", 2, last_seen),
            _row("drop_db", "SELECT 1", 2, last_seen),
        ]
    )

    source = _source(
        database_pattern={"allow": ["keep_db"]}, usage=_day_window(DAY_1, DAY_2)
    )
    observed = list(source._fetch_performance_schema_queries())

    assert [q.default_schema for q in observed] == ["keep_db"]


def test_usage_workunits_generated_for_two_tier_table():
    source = _source()
    # Usage/lineage is only attributed to tables we ingested (is_temp_table).
    source.discovered_datasets.add("appdb.orders")
    now = datetime.datetime.now(tz=datetime.timezone.utc)

    with patch.object(
        source,
        "_fetch_performance_schema_queries",
        return_value=[
            ObservedQuery(
                query="SELECT id FROM orders",
                timestamp=now,
                default_schema="appdb",
                usage_multiplier=12,
            )
        ],
    ):
        workunits = list(source._generate_aggregator_workunits())

    # The digest resolves to the two-tier URN mysql.appdb.orders and produces a
    # usage-statistics aspect carrying the aggregated execution count.
    usage_stats = [
        (wu.get_urn(), aspect)
        for wu in workunits
        if (aspect := wu.get_aspect_of_type(DatasetUsageStatisticsClass)) is not None
    ]
    assert usage_stats, "expected a datasetUsageStatistics aspect to be emitted"
    assert all("appdb.orders" in urn for urn, _ in usage_stats)
    assert any(aspect.totalSqlQueries == 12 for _, aspect in usage_stats)


@patch("datahub.ingestion.source.sql.mysql.create_engine")
def test_general_log_maps_literal_queries_with_user(mock_create_engine):
    event_time = datetime.datetime(2023, 6, 1, 10, 30, 0)
    mock_create_engine.return_value = _patch_rows(
        [
            _glog_row("root[root] @ localhost []", 5, "Init DB", "appdb"),
            _glog_row(
                "analyst[analyst] @ 10.0.0.1 [10.0.0.1]",
                5,
                "Query",
                "SELECT id FROM orders WHERE id = 42",
                event_time,
            ),
        ]
    )

    observed = list(_source(usage_source="general_log")._fetch_general_log_queries())

    assert len(observed) == 1
    query = observed[0]
    # Literal text is preserved (not normalized to `?`).
    assert query.query == "SELECT id FROM orders WHERE id = 42"
    # Login user is parsed from user_host and attributed.
    assert str(query.user) == str(CorpUserUrn("analyst"))
    # Init DB row set the session's current database for two-tier resolution.
    assert query.default_schema == "appdb"
    assert query.usage_multiplier == 1
    assert query.timestamp == event_time.replace(tzinfo=datetime.timezone.utc)


@patch("datahub.ingestion.source.sql.mysql.create_engine")
def test_general_log_maps_username_to_email_with_domain(mock_create_engine):
    mock_create_engine.return_value = _patch_rows(
        [
            _glog_row("svc[svc] @ host []", 1, "Init DB", "appdb"),
            _glog_row("svc[svc] @ host []", 1, "Query", "SELECT id FROM orders"),
            # Already an email-like login: left untouched.
            _glog_row(
                "jane@corp.com[jane@corp.com] @ host []",
                2,
                "Init DB",
                "appdb",
            ),
            _glog_row(
                "jane@corp.com[jane@corp.com] @ host []",
                2,
                "Query",
                "SELECT id FROM orders",
            ),
        ]
    )

    observed = list(
        _source(
            usage_source="general_log", email_domain="corp.com"
        )._fetch_general_log_queries()
    )

    users = [str(q.user) for q in observed]
    assert str(CorpUserUrn("svc@corp.com")) in users
    assert str(CorpUserUrn("jane@corp.com")) in users


@patch("datahub.ingestion.source.sql.mysql.create_engine")
def test_general_log_keeps_raw_username_without_email_domain(mock_create_engine):
    mock_create_engine.return_value = _patch_rows(
        [
            _glog_row("jdoe[jdoe] @ host []", 1, "Init DB", "appdb"),
            _glog_row("jdoe[jdoe] @ host []", 1, "Query", "SELECT id FROM orders"),
        ]
    )

    observed = list(_source(usage_source="general_log")._fetch_general_log_queries())

    # No email_domain configured: the raw login is kept as-is.
    assert str(observed[0].user) == str(CorpUserUrn("jdoe"))


@patch("datahub.ingestion.source.sql.mysql.create_engine")
def test_general_log_tracks_use_and_skips_non_dml(mock_create_engine):
    mock_create_engine.return_value = _patch_rows(
        [
            _glog_row("root[root] @ localhost []", 7, "Query", "SET autocommit=1"),
            _glog_row("root[root] @ localhost []", 7, "Query", "USE sales"),
            _glog_row("root[root] @ localhost []", 7, "Query", "SHOW TABLES"),
            _glog_row(
                "root[root] @ localhost []",
                7,
                "Query",
                "INSERT INTO summary SELECT * FROM orders",
            ),
        ]
    )

    observed = list(_source(usage_source="general_log")._fetch_general_log_queries())

    # SET and SHOW are dropped; only the INSERT...SELECT survives, scoped to the
    # database set by the preceding USE statement.
    assert [q.query for q in observed] == ["INSERT INTO summary SELECT * FROM orders"]
    assert observed[0].default_schema == "sales"


def test_parse_general_log_user_handles_user_at_server_login():
    # A login whose account name embeds `@` (e.g. `user@server`) appears inside
    # the brackets and must be captured verbatim.
    assert (
        _parse_general_log_user("analyst@prod[analyst@prod] @ localhost []")
        == "analyst@prod"
    )


def test_general_log_user_urn_preserves_at_and_skips_email_domain():
    # When the captured login already contains `@`, the configured email_domain
    # must not be appended (it already looks like an address / has a server part).
    source = _source(usage_source="general_log", email_domain="corp.com")
    urn = source._general_log_user_urn("svc@host[svc@host] @ localhost []")
    assert str(urn) == str(CorpUserUrn("svc@host"))


@patch("datahub.ingestion.source.sql.mysql.create_engine")
def test_general_log_learns_db_from_connect_event(mock_create_engine):
    # Clients that connect with a default database emit a `Connect` event
    # ("<user>@<host> on <db> using <proto>") rather than an explicit `Init DB`.
    mock_create_engine.return_value = _patch_rows(
        [
            _glog_row(
                "root[root] @ localhost []",
                4,
                "Connect",
                "root@localhost on appdb using Socket",
            ),
            _glog_row("root[root] @ localhost []", 4, "Query", "SELECT id FROM orders"),
        ]
    )

    observed = list(_source(usage_source="general_log")._fetch_general_log_queries())

    assert len(observed) == 1
    assert observed[0].default_schema == "appdb"


@patch("datahub.ingestion.source.sql.mysql.create_engine")
def test_general_log_connect_without_db_leaves_session_unknown(mock_create_engine):
    # A Connect that selects no default database ("... on  using ...") sets no
    # schema, so a later query on that session has nothing to filter on and is
    # dropped.
    mock_create_engine.return_value = _patch_rows(
        [
            _glog_row(
                "root[root] @ localhost []",
                6,
                "Connect",
                "root@localhost on  using Socket",
            ),
            _glog_row("root[root] @ localhost []", 6, "Query", "SELECT id FROM orders"),
        ]
    )

    observed = list(_source(usage_source="general_log")._fetch_general_log_queries())

    assert observed == []


@patch("datahub.ingestion.source.sql.mysql.create_engine")
def test_general_log_drops_query_from_unknown_session(mock_create_engine):
    # A Query on a thread with no preceding Init DB/USE has no known schema, so
    # the system-schema / database_pattern filters can't apply. It must be
    # dropped rather than emitted unfiltered.
    mock_create_engine.return_value = _patch_rows(
        [
            _glog_row(
                "root[root] @ localhost []", 9, "Query", "SELECT * FROM mysql.user"
            ),
            _glog_row("root[root] @ localhost []", 9, "Query", "SELECT id FROM orders"),
        ]
    )

    observed = list(_source(usage_source="general_log")._fetch_general_log_queries())

    assert observed == []


def test_is_allowed_table_respects_pattern_and_system_schemas():
    source = _source(database_pattern={"allow": ["keep_db"]})
    assert source._is_allowed_table("keep_db.orders")
    assert not source._is_allowed_table("drop_db.orders")
    # System schemas are never allowed, regardless of the pattern.
    assert not source._is_allowed_table("mysql.user")


def test_is_temp_table_flags_undiscovered_tables():
    source = _source()
    source.discovered_datasets.add("appdb.orders")
    assert not source._is_temp_table("appdb.orders")
    assert source._is_temp_table("appdb.tmp_scratch")
    assert source._is_temp_table("appdb.appdb.orders")
    # Each suppression is counted so a missing table is observable, not silent.
    assert source.report.num_usage_references_suppressed_as_temp == 2


def test_is_temp_table_matches_case_insensitively():
    # A catalog holding mixed-case identifiers (e.g. lower_case_table_names=2)
    # must still match a reference the parser lowercased, or real lineage would
    # silently vanish.
    source = _source()
    source.discovered_datasets.add("AppDB.Orders")
    assert not source._is_temp_table("appdb.orders")


def test_save_schema_to_resolver_tracks_usage_flag():
    assert _source(include_view_lineage=False)._save_schema_to_resolver()
    off = MySQLConfig(include_usage_statistics=False, include_view_lineage=False)
    assert not MySQLSource(
        off, PipelineContext(run_id="mysql-usage-test")
    )._save_schema_to_resolver()


def test_usage_emits_lineage_between_discovered_tables():
    # Positive counterpart to the phantom tests: when both tables are ingested,
    # the query lineage edge must survive.
    source = _source()
    source.discovered_datasets.update({"appdb.orders", "appdb.summary"})
    now = datetime.datetime.now(tz=datetime.timezone.utc)

    with patch.object(
        source,
        "_fetch_performance_schema_queries",
        return_value=[
            ObservedQuery(
                query="INSERT INTO summary SELECT id FROM orders",
                timestamp=now,
                default_schema="appdb",
                usage_multiplier=1,
            )
        ],
    ):
        workunits = list(source._generate_aggregator_workunits())

    upstreams = [
        upstream.dataset
        for wu in workunits
        if (aspect := wu.get_aspect_of_type(UpstreamLineageClass)) is not None
        for upstream in aspect.upstreams
    ]
    assert any("appdb.orders" in urn for urn in upstreams), (
        f"expected lineage from appdb.orders; got {upstreams}"
    )


def test_process_view_without_columns_still_marks_discovered():
    # A view with unreflectable columns is still emitted, so it must land in
    # discovered_datasets; otherwise usage treats it as temp and drops lineage.
    source = _source()
    inspector = MagicMock()
    inspector.get_columns.side_effect = KeyError("no columns")

    with (
        patch.object(source, "get_table_properties", return_value=("", {}, None)),
        patch.object(source, "_get_view_definition", return_value=""),
        patch.object(source, "get_db_name", return_value="appdb"),
        patch.object(source, "add_table_to_schema_container", return_value=[]),
    ):
        list(
            source._process_view(
                dataset_name="appdb.myview",
                inspector=inspector,
                schema="appdb",
                view="myview",
                sql_config=source.config,
            )
        )

    assert "appdb.myview" in source.discovered_datasets


def test_usage_lineage_flows_through_table_pattern_excluded_table():
    # A real table excluded by table_pattern is absent from discovered_datasets,
    # so it is treated as temp: lineage is stitched THROUGH it (orders -> final)
    # rather than cut off, and the excluded table is not emitted.
    source = _source()
    source.discovered_datasets.update({"appdb.orders", "appdb.final"})
    now = datetime.datetime.now(tz=datetime.timezone.utc)

    with patch.object(
        source,
        "_fetch_performance_schema_queries",
        return_value=[
            ObservedQuery(
                query="INSERT INTO staging SELECT id FROM orders",
                timestamp=now,
                default_schema="appdb",
                usage_multiplier=1,
            ),
            ObservedQuery(
                query="INSERT INTO final SELECT id FROM staging",
                timestamp=now,
                default_schema="appdb",
                usage_multiplier=1,
            ),
        ],
    ):
        workunits = list(source._generate_aggregator_workunits())

    upstreams_by_downstream = {
        wu.get_urn(): [u.dataset for u in aspect.upstreams]
        for wu in workunits
        if (aspect := wu.get_aspect_of_type(UpstreamLineageClass)) is not None
    }
    final_upstreams = [
        up
        for urn, ups in upstreams_by_downstream.items()
        if urn.endswith("appdb.final,PROD)")
        for up in ups
    ]
    assert any("appdb.orders" in urn for urn in final_upstreams), (
        f"lineage should flow orders -> final through staging; got {final_upstreams}"
    )
    assert not any("staging" in urn for urn in final_upstreams), (
        "the table_pattern-excluded staging table must not be a lineage node"
    )


def test_usage_skips_phantom_entity_from_mis_quoted_identifier():
    # `appdb.tmp_upsert` as one backticked identifier parses as a single table
    # name, so default_schema is prepended into appdb.appdb.tmp_upsert. That
    # undiscovered phantom must not be emitted.
    source = _source()
    source.discovered_datasets.add("appdb.orders")
    now = datetime.datetime.now(tz=datetime.timezone.utc)

    with patch.object(
        source,
        "_fetch_performance_schema_queries",
        return_value=[
            ObservedQuery(
                query="INSERT INTO `appdb.tmp_upsert` SELECT id FROM orders",
                timestamp=now,
                default_schema="appdb",
                usage_multiplier=3,
            )
        ],
    ):
        urns = {wu.get_urn() for wu in source._generate_aggregator_workunits()}

    assert not any("appdb.appdb" in urn for urn in urns), (
        f"phantom doubled-database URN must not be emitted; got {urns}"
    )
    # Co-assert the real upstream is emitted, guarding against a vacuous pass.
    assert any(urn.endswith("appdb.orders,PROD)") for urn in urns), (
        f"expected the discovered table appdb.orders to be emitted; got {urns}"
    )
    assert source.report.num_usage_references_suppressed_as_temp >= 1
    assert "appdb.appdb.tmp_upsert" in list(
        source.report.usage_references_suppressed_as_temp_sample
    )


def test_usage_does_not_attribute_to_filtered_out_database():
    # A query running in an allowed database that references a table in a
    # filtered-out database must not resurrect that table as an entity.
    source = _source(database_pattern={"allow": ["keep_db"]})
    source.discovered_datasets.add("keep_db.orders")
    now = datetime.datetime.now(tz=datetime.timezone.utc)

    with patch.object(
        source,
        "_fetch_performance_schema_queries",
        return_value=[
            ObservedQuery(
                query="INSERT INTO orders SELECT id FROM drop_db.secrets",
                timestamp=now,
                default_schema="keep_db",
                usage_multiplier=5,
            )
        ],
    ):
        urns = {wu.get_urn() for wu in source._generate_aggregator_workunits()}

    assert not any("drop_db" in urn for urn in urns), (
        f"filtered-out database must not appear in emitted URNs; got {urns}"
    )
    # Co-assert the allowed table is emitted, guarding against a vacuous pass.
    assert any(urn.endswith("keep_db.orders,PROD)") for urn in urns), (
        f"expected the allowed table keep_db.orders to be emitted; got {urns}"
    )
    assert source.report.num_usage_references_suppressed_as_temp >= 1
    assert "drop_db.secrets" in list(
        source.report.usage_references_suppressed_as_temp_sample
    )


@patch("datahub.ingestion.source.sql.mysql.create_engine")
def test_general_log_filters_system_schema_and_database_pattern(mock_create_engine):
    rows = [
        _glog_row("root[root] @ localhost []", 1, "Init DB", "mysql"),
        _glog_row("root[root] @ localhost []", 1, "Query", "SELECT * FROM user"),
        _glog_row("root[root] @ localhost []", 2, "Init DB", "drop_db"),
        _glog_row("root[root] @ localhost []", 2, "Query", "SELECT * FROM t"),
        _glog_row("root[root] @ localhost []", 3, "Init DB", "keep_db"),
        _glog_row("root[root] @ localhost []", 3, "Query", "SELECT * FROM t"),
    ]
    mock_create_engine.return_value = _patch_rows(rows)

    source = _source(
        usage_source="general_log", database_pattern={"allow": ["keep_db"]}
    )
    observed = list(source._fetch_general_log_queries())

    assert [q.default_schema for q in observed] == ["keep_db"]


class _DigestTable:
    """Fake server for events_statements_summary_by_digest.

    Applies whatever predicates the source's digest query contains, the way MySQL
    would, so a query that filters rows server-side is exercised faithfully.
    """

    def __init__(self, rows: List[SimpleNamespace]) -> None:
        self.rows = rows

    def execute(self, statement: Any, params: Optional[dict] = None) -> Any:
        sql = " ".join(str(statement).split())
        if "events_statements_summary_by_digest" not in sql:
            return []
        params = params or {}
        # Bound parameters reach MySQL as UTC wall-clock literals.
        start = (
            params["start_time"].replace(tzinfo=None) if ":start_time" in sql else None
        )
        end = params["end_time"].replace(tzinfo=None) if ":end_time" in sql else None
        matched = [
            row
            for row in self.rows
            if not ("DIGEST_TEXT IS NOT NULL" in sql and row.DIGEST_TEXT is None)
            and not ("SCHEMA_NAME IS NOT NULL" in sql and row.SCHEMA_NAME is None)
            and not (start is not None and start > row.LAST_SEEN)
            and not (end is not None and end < row.LAST_SEEN)
        ]
        return sorted(matched, key=lambda row: row.LAST_SEEN)


def _digest_engine(rows: List[SimpleNamespace]) -> MagicMock:
    engine = MagicMock()
    engine.connect.return_value.__enter__.return_value = _DigestTable(rows)
    return engine


def _usage_by_bucket(
    workunits: Iterable[MetadataWorkUnit], dataset: str
) -> Dict[datetime.datetime, int]:
    counts: Dict[datetime.datetime, int] = {}
    for wu in workunits:
        aspect = wu.get_aspect_of_type(DatasetUsageStatisticsClass)
        if aspect is None or f",{dataset}," not in wu.get_urn():
            continue
        bucket = datetime.datetime.fromtimestamp(aspect.timestampMillis / 1000, tz=UTC)
        counts[bucket] = aspect.totalSqlQueries or 0
    return counts


def _run_usage(
    source: MySQLSource, rows: List[SimpleNamespace], datasets: Iterable[str]
) -> List[MetadataWorkUnit]:
    source.discovered_datasets.update(datasets)
    with patch(
        "datahub.ingestion.source.sql.mysql.create_engine",
        return_value=_digest_engine(rows),
    ):
        return list(source._generate_aggregator_workunits())


def _stateful_source(
    state_file: Path,
    start: datetime.datetime,
    end: Optional[datetime.datetime] = None,
    **stateful_overrides: object,
) -> MySQLSource:
    config = MySQLConfig(
        include_usage_statistics=True,
        usage=_day_window(start, end)
        if end is not None
        else {"bucket_duration": "DAY", "start_time": start},
        stateful_ingestion={
            "enabled": True,
            "state_provider": {"type": "file", "config": {"filename": str(state_file)}},
            **stateful_overrides,
        },
    )
    ctx = PipelineContext(
        run_id=f"mysql-usage-{config.usage.end_time.isoformat()}",
        pipeline_name="mysql-usage-test",
    )
    return MySQLSource(config, ctx)


def _commit_state(source: MySQLSource) -> None:
    source.state_provider.prepare_for_commit()
    provider = source.state_provider.ingestion_checkpointing_state_provider
    assert provider is not None
    provider.commit()


EVENTS_DIGEST = "SELECT `col_a` , `col_b` FROM `events` WHERE `col_a` = ?"
EVENTS_FIRST_SEEN = DAY_1 - datetime.timedelta(days=30)


def test_performance_schema_usage_counts_only_executions_since_previous_run(
    tmp_path: Path,
) -> None:
    state_file = tmp_path / "state.json"

    # Run 1: the digest has run 1000 times since it was first seen a month ago.
    # Without an earlier snapshot the share inside day 1 is unknown, so no count
    # is reported rather than the lifetime total.
    run_1 = _stateful_source(state_file, DAY_1, DAY_2)
    rows_1 = [
        _row(
            "my_db",
            EVENTS_DIGEST,
            1000,
            last_seen=DAY_1 + datetime.timedelta(hours=23),
            first_seen=EVENTS_FIRST_SEEN,
        )
    ]
    assert (
        _usage_by_bucket(_run_usage(run_1, rows_1, ["my_db.events"]), "my_db.events")
        == {}
    )
    assert run_1.report.num_performance_schema_digests_without_baseline == 1
    _commit_state(run_1)

    # Run 2: one more execution on day 2.
    run_2 = _stateful_source(state_file, DAY_2, DAY_3)
    rows_2 = [
        _row(
            "my_db",
            EVENTS_DIGEST,
            1001,
            last_seen=DAY_2 + datetime.timedelta(hours=9),
            first_seen=EVENTS_FIRST_SEEN,
        )
    ]
    usage_2 = _usage_by_bucket(
        _run_usage(run_2, rows_2, ["my_db.events"]), "my_db.events"
    )
    assert usage_2 == {DAY_2: 1}
    _commit_state(run_2)

    # Run 3, later the same day: two more executions. Usage aspects for a bucket
    # replace each other downstream, so the bucket must carry the day's total.
    run_3 = _stateful_source(state_file, DAY_2, DAY_3)
    rows_3 = [
        _row(
            "my_db",
            EVENTS_DIGEST,
            1003,
            last_seen=DAY_2 + datetime.timedelta(hours=15),
            first_seen=EVENTS_FIRST_SEEN,
        )
    ]
    usage_3 = _usage_by_bucket(
        _run_usage(run_3, rows_3, ["my_db.events"]), "my_db.events"
    )
    assert usage_3 == {DAY_2: 3}


def test_performance_schema_usage_restarts_count_after_digest_table_reset(
    tmp_path: Path,
) -> None:
    state_file = tmp_path / "state.json"
    run_1 = _stateful_source(state_file, DAY_1, DAY_2)
    _run_usage(
        run_1,
        [
            _row(
                "my_db",
                EVENTS_DIGEST,
                1000,
                last_seen=DAY_1 + datetime.timedelta(hours=23),
                first_seen=EVENTS_FIRST_SEEN,
            )
        ],
        ["my_db.events"],
    )
    _commit_state(run_1)

    # The table was truncated on day 2: the row is recreated with a new
    # FIRST_SEEN and a counter that starts from zero.
    run_2 = _stateful_source(state_file, DAY_2, DAY_3)
    rows_2 = [
        _row(
            "my_db",
            EVENTS_DIGEST,
            6,
            last_seen=DAY_2 + datetime.timedelta(hours=9),
            first_seen=DAY_2 + datetime.timedelta(hours=8),
        )
    ]
    usage_2 = _usage_by_bucket(
        _run_usage(run_2, rows_2, ["my_db.events"]), "my_db.events"
    )
    assert usage_2 == {DAY_2: 6}


def test_performance_schema_preserves_baseline_for_idle_digest(tmp_path: Path) -> None:
    state_file = tmp_path / "state.json"
    dataset = "my_db.events"
    last_seen = DAY_1 + datetime.timedelta(hours=12)
    old_row = _row("my_db", EVENTS_DIGEST, 100, last_seen, first_seen=EVENTS_FIRST_SEEN)
    initial = _stateful_source(state_file, DAY_1, DAY_2)
    _run_usage(initial, [old_row], [dataset])
    _commit_state(initial)

    idle = _stateful_source(state_file, DAY_2, DAY_3)
    assert not _usage_by_bucket(_run_usage(idle, [old_row], [dataset]), dataset)
    _commit_state(idle)

    later = _stateful_source(state_file, DAY_3, DAY_3 + datetime.timedelta(days=1))
    resumed_row = _row(
        "my_db",
        EVENTS_DIGEST,
        107,
        DAY_3 + datetime.timedelta(hours=12),
        first_seen=EVENTS_FIRST_SEEN,
    )
    assert _usage_by_bucket(_run_usage(later, [resumed_row], [dataset]), dataset) == {
        DAY_3: 7
    }


def test_performance_schema_usage_keeps_bucket_counts_across_digest_table_reset(
    tmp_path: Path,
) -> None:
    state_file = tmp_path / "state.json"
    run_1 = _stateful_source(state_file, DAY_2, DAY_3)
    usage_1 = _usage_by_bucket(
        _run_usage(
            run_1,
            [
                _row(
                    "my_db",
                    EVENTS_DIGEST,
                    50,
                    last_seen=DAY_2 + datetime.timedelta(hours=9),
                    first_seen=DAY_2 + datetime.timedelta(hours=8),
                )
            ],
            ["my_db.events"],
        ),
        "my_db.events",
    )
    assert usage_1 == {DAY_2: 50}
    _commit_state(run_1)

    # Truncated later that day, then 5 more executions. The re-emitted bucket
    # replaces the earlier one downstream, so it must still include the 50.
    run_2 = _stateful_source(state_file, DAY_2, DAY_3)
    rows_2 = [
        _row(
            "my_db",
            EVENTS_DIGEST,
            5,
            last_seen=DAY_2 + datetime.timedelta(hours=15),
            first_seen=DAY_2 + datetime.timedelta(hours=14),
        )
    ]
    usage_2 = _usage_by_bucket(
        _run_usage(run_2, rows_2, ["my_db.events"]), "my_db.events"
    )
    assert usage_2 == {DAY_2: 55}
    _commit_state(run_2)

    # Truncated again and not executed since: the row is gone, the day's
    # total still stands.
    run_3 = _stateful_source(state_file, DAY_2, DAY_3)
    usage_3 = _usage_by_bucket(_run_usage(run_3, [], ["my_db.events"]), "my_db.events")
    assert usage_3 == {DAY_2: 55}


def test_performance_schema_usage_spreads_growth_since_previous_run(
    tmp_path: Path,
) -> None:
    state_file = tmp_path / "state.json"
    run_1 = _stateful_source(state_file, DAY_1, DAY_2)
    _run_usage(
        run_1,
        [
            _row(
                "my_db",
                EVENTS_DIGEST,
                1000,
                last_seen=DAY_1 + datetime.timedelta(hours=12),
                first_seen=EVENTS_FIRST_SEEN,
            )
        ],
        ["my_db.events"],
    )
    _commit_state(run_1)

    # No run on day 2. The 48 executions since the snapshot happened at some
    # point over the following 48 hours; the share before the window (the
    # rest of day 1) is included in the first in-window bucket.
    run_2 = _stateful_source(state_file, DAY_2, DAY_3 + datetime.timedelta(days=1))
    rows_2 = [
        _row(
            "my_db",
            EVENTS_DIGEST,
            1048,
            last_seen=DAY_3 + datetime.timedelta(hours=12),
            first_seen=EVENTS_FIRST_SEEN,
        )
    ]
    usage_2 = _usage_by_bucket(
        _run_usage(run_2, rows_2, ["my_db.events"]), "my_db.events"
    )
    assert usage_2 == {DAY_2: 36, DAY_3: 12}


def test_performance_schema_usage_carries_single_execution_before_window(
    tmp_path: Path,
) -> None:
    state_file = tmp_path / "state.json"
    run_1 = _stateful_source(state_file, DAY_1, DAY_2)
    _run_usage(
        run_1,
        [
            _row(
                "my_db",
                EVENTS_DIGEST,
                1000,
                last_seen=DAY_1 + datetime.timedelta(hours=12),
                first_seen=EVENTS_FIRST_SEEN,
            )
        ],
        ["my_db.events"],
    )
    _commit_state(run_1)

    # First seen after the snapshot but run only once, before this window.
    # Emitting that day's bucket would overwrite its real usage downstream.
    run_2 = _stateful_source(state_file, DAY_3, DAY_3 + datetime.timedelta(days=1))
    single_run = DAY_2 + datetime.timedelta(hours=6)
    rows_2 = [_row("my_db", HOT_DIGEST, 1, last_seen=single_run, first_seen=single_run)]
    usage_2 = _usage_by_bucket(
        _run_usage(run_2, rows_2, ["my_db.my_table"]), "my_db.my_table"
    )
    assert usage_2 == {DAY_3: 1}


def test_weekly_performance_schema_usage_preserves_growth_with_one_day_window(
    tmp_path: Path,
) -> None:
    state_file = tmp_path / "state.json"
    initial = _stateful_source(state_file, DAY_1, DAY_2)
    last_seen = DAY_1 + datetime.timedelta(hours=12)
    _run_usage(
        initial,
        [_row("my_db", EVENTS_DIGEST, 100, last_seen, first_seen=EVENTS_FIRST_SEEN)],
        ["my_db.events"],
    )
    _commit_state(initial)

    with time_machine.travel(DAY_2 + datetime.timedelta(weeks=1), tick=False):
        weekly = _stateful_source(state_file, DAY_1 + datetime.timedelta(weeks=1))
        workunits = _run_usage(
            weekly,
            [
                _row(
                    "my_db",
                    EVENTS_DIGEST,
                    800,
                    last_seen + datetime.timedelta(weeks=1),
                    first_seen=EVENTS_FIRST_SEEN,
                )
            ],
            ["my_db.events"],
        )
    assert _usage_by_bucket(workunits, "my_db.events") == {
        DAY_1 + datetime.timedelta(weeks=1): 700
    }
    provider = weekly.state_provider.ingestion_checkpointing_state_provider
    assert provider is not None and provider.commit_policy == CommitPolicy.ON_NO_ERRORS


def test_unreadable_performance_schema_snapshot_does_not_stop_usage(
    tmp_path: Path,
) -> None:
    state_file = tmp_path / "state.json"
    state_file.write_text("not a checkpoint")
    source = _stateful_source(state_file, DAY_1, DAY_2)
    rows = [_row("my_db", EVENTS_DIGEST, 4, DAY_1 + datetime.timedelta(hours=1))]
    workunits = _run_usage(source, rows, ["my_db.events"])
    assert _usage_by_bucket(workunits, "my_db.events") == {DAY_1: 4}
    assert any(
        warning.title == "previous digest snapshot unreadable, counting from scratch"
        for warning in source.report.warnings
    )


@pytest.mark.parametrize(
    ("count", "weights", "expected"),
    [(3, [1, 1], [2, 1]), (4, [1, 2, 3], [1, 1, 2]), (0, [], [])],
)
def test_digest_apportion(
    count: int, weights: List[float], expected: List[int]
) -> None:
    assert _apportion(count, weights) == expected


def test_digest_spread_rounds_across_pre_window_and_cutoff() -> None:
    hour = datetime.timedelta(hours=1)
    cutoff = DAY_2 + hour * 1.5
    window = _UsageWindow(
        start_time=DAY_2,
        start_bucket=DAY_2,
        end_bucket=DAY_2 + hour,
        cutoff=cutoff,
        bucket_duration=BucketDuration.HOUR,
    )
    result = _spread_over_buckets(9, DAY_2 - hour / 2, DAY_2 + 2 * hour, window)
    assert result.bucket_counts == {
        datetime_to_ts_millis(DAY_2): 5,
        datetime_to_ts_millis(DAY_2 + hour): 2,
    }
    assert result.pre_window_count == 2
    assert result.after_window_count == 2
    assert sum(result.bucket_counts.values()) + result.after_window_count == 9

    at_cutoff = _spread_over_buckets(1, cutoff, cutoff, window)
    assert not at_cutoff.bucket_counts
    assert at_cutoff.pre_window_count == 0
    assert at_cutoff.after_window_count == 1


def test_digest_checkpoint_caps_and_hashes_ranked_snapshots() -> None:
    rows = [
        DigestRow(
            digest=str(i),
            digest_text=f"SELECT {i}",
            count_star=count,
            first_seen=first_seen,
            last_seen=DAY_1 + datetime.timedelta(hours=1),
        )
        for i, (count, first_seen) in enumerate(
            [(100, EVENTS_FIRST_SEEN), (1, DAY_1), (50, EVENTS_FIRST_SEEN)]
        )
    ]
    with patch(
        "datahub.ingestion.source.sql.mysql_digest_usage.MAX_CHECKPOINT_DIGESTS", 2
    ):
        attribution = attribute_digest_executions(
            rows, None, DAY_1, DAY_2, BucketDuration.DAY
        )
    assert attribution.dropped_checkpoint_digests == 1
    assert [snapshot.digest for snapshot in attribution.state.digests] == ["1", "0"]
    counted, baseline_only = attribution.state.digests
    assert counted.digest_text == rows[1].digest_text
    assert baseline_only.digest_text is None
    assert (
        baseline_only.digest_text_hash
        == sha256(rows[0].digest_text.encode()).hexdigest()
    )


def test_digest_attribution_rebaselines_after_failover_or_bucket_duration_change() -> (
    None
):
    first_seen = DAY_1 + datetime.timedelta(hours=1)
    row = DigestRow(
        digest="digest",
        digest_text=EVENTS_DIGEST,
        count_star=3,
        first_seen=first_seen,
        last_seen=first_seen,
    )
    initial = attribute_digest_executions(
        [row], None, DAY_1, DAY_2, BucketDuration.DAY, server_uuid="primary"
    )
    updated = row.model_copy(
        update={
            "count_star": 5,
            "last_seen": first_seen + datetime.timedelta(minutes=30),
        }
    )
    hourly = attribute_digest_executions(
        [updated],
        initial.state,
        DAY_1,
        DAY_2,
        BucketDuration.HOUR,
        server_uuid="primary",
    )
    assert hourly.bucket_duration_changed
    assert hourly.usages[0].bucket_counts == {first_seen: 2}
    failover = attribute_digest_executions(
        [updated],
        initial.state,
        first_seen + datetime.timedelta(minutes=1),
        DAY_2,
        BucketDuration.DAY,
        server_uuid="secondary",
    )
    assert failover.server_uuid_changed
    assert failover.state.server_uuid == "secondary"
    assert not failover.usages[0].has_baseline
    assert not failover.usages[0].bucket_counts


def test_digest_attribution_preserves_previous_state_on_backfill() -> None:
    row = DigestRow(
        digest="digest",
        digest_text=EVENTS_DIGEST,
        count_star=3,
        first_seen=DAY_1 + datetime.timedelta(hours=1),
        last_seen=DAY_1 + datetime.timedelta(hours=2),
    )
    initial = attribute_digest_executions([row], None, DAY_1, DAY_2, BucketDuration.DAY)
    cutoff = DAY_1 + datetime.timedelta(hours=1, minutes=30)
    backfill = attribute_digest_executions(
        [row], initial.state, DAY_1, cutoff, BucketDuration.DAY, cutoff=cutoff
    )
    assert backfill.state is initial.state
    assert backfill.usages[0].bucket_counts == {DAY_1: 3}


def test_performance_schema_usage_respects_explicit_past_end_time(
    tmp_path: Path,
) -> None:
    state_file = tmp_path / "state.json"
    jan_1 = datetime.datetime(2023, 1, 1, tzinfo=UTC)
    jan_2 = jan_1 + datetime.timedelta(days=1)
    jan_6 = jan_1 + datetime.timedelta(days=5)
    end = jan_2 + datetime.timedelta(hours=23, minutes=59, seconds=59)
    first_seen = jan_1 - datetime.timedelta(days=30)
    datasets = ["my_db.events", "my_db.my_table"]
    baseline = _stateful_source(state_file, jan_1, jan_2)
    _run_usage(
        baseline,
        [
            _row(
                "my_db",
                EVENTS_DIGEST,
                1000,
                jan_1 + datetime.timedelta(hours=12),
                first_seen=first_seen,
            )
        ],
        datasets,
    )
    _commit_state(baseline)

    last_seen = jan_6 + datetime.timedelta(hours=12)
    rows = [
        _row("my_db", EVENTS_DIGEST, 1500, last_seen, first_seen=first_seen),
        _row("my_db", HOT_DIGEST, 1, last_seen, first_seen=last_seen),
    ]
    historical = _stateful_source(state_file, jan_2, end)
    workunits = _run_usage(historical, rows, datasets)
    assert _usage_by_bucket(workunits, "my_db.events") == {jan_2: 150}
    assert _usage_by_bucket(workunits, "my_db.my_table") == {}
    _commit_state(historical)

    with time_machine.travel(jan_6 + datetime.timedelta(days=1), tick=False):
        later = _stateful_source(state_file, jan_6)
        assert later._digest_counts_state is not None
        snapshot = later._digest_counts_state.get_last_state()
        assert snapshot is not None
        assert snapshot.snapshot_millis == int(end.timestamp() * 1000)
        workunits = _run_usage(later, rows, datasets)
    assert _usage_by_bucket(workunits, "my_db.events") == {jan_6: 350}
    assert _usage_by_bucket(workunits, "my_db.my_table") == {jan_6: 1}


@pytest.mark.parametrize("read_fails", [False, True], ids=["empty", "failed"])
def test_performance_schema_preserves_snapshot_time_without_rows(
    tmp_path: Path, read_fails: bool
) -> None:
    state_file = tmp_path / "state.json"
    last_seen = DAY_1 + datetime.timedelta(hours=12)
    initial = _stateful_source(state_file, DAY_1, DAY_2)
    _run_usage(
        initial,
        [_row("my_db", EVENTS_DIGEST, 1000, last_seen, first_seen=EVENTS_FIRST_SEEN)],
        ["my_db.events"],
    )
    _commit_state(initial)

    source = _stateful_source(state_file, DAY_2, DAY_3)
    if read_fails:
        with patch(
            "datahub.ingestion.source.sql.mysql.create_engine",
            side_effect=SQLAlchemyError("could not read digest table"),
        ):
            list(source._generate_aggregator_workunits())
        assert any(
            warning.title == "Failed to read usage from performance_schema"
            for warning in source.report.warnings
        )
    else:
        _run_usage(source, [], ["my_db.events"])
    _commit_state(source)

    later = _stateful_source(state_file, DAY_3, DAY_3 + datetime.timedelta(days=1))
    assert later._digest_counts_state is not None
    snapshot = later._digest_counts_state.get_last_state()
    assert snapshot is not None
    assert snapshot.snapshot_millis == int(last_seen.timestamp() * 1000)
    assert bool(snapshot.digests) == read_fails


def test_performance_schema_usage_without_state_keeps_lineage_but_not_lifetime_counts() -> (
    None
):
    source = _source(usage=_day_window(DAY_1, DAY_2))
    rows = [
        # Long-lived digest: its count inside the window is unknown.
        _row(
            "my_db",
            "INSERT INTO `dst` SELECT `col_a` FROM `src`",
            5000,
            last_seen=DAY_1 + datetime.timedelta(hours=12),
            first_seen=EVENTS_FIRST_SEEN,
        ),
        # First seen inside the window: every execution happened in it.
        _row(
            "my_db",
            "SELECT `col_a` FROM `other`",
            7,
            last_seen=DAY_1 + datetime.timedelta(hours=12),
            first_seen=DAY_1 + datetime.timedelta(hours=2),
        ),
    ]
    workunits = _run_usage(source, rows, ["my_db.src", "my_db.dst", "my_db.other"])

    assert _usage_by_bucket(workunits, "my_db.src") == {}
    assert _usage_by_bucket(workunits, "my_db.other") == {DAY_1: 7}
    lineage = [
        aspect
        for wu in workunits
        if ",my_db.dst," in wu.get_urn()
        and (aspect := wu.get_aspect_of_type(UpstreamLineageClass)) is not None
    ]
    assert any(
        ",my_db.src," in upstream.dataset
        for aspect in lineage
        for upstream in aspect.upstreams
    )
    assert any(
        w.title == "performance_schema usage counts need stateful ingestion"
        for w in source.report.infos
    )
    # The lineage-only digest still carries its last execution time.
    assert not source.report.warnings
    query_times = [
        properties.lastModified.time
        for wu in workunits
        if (properties := wu.get_aspect_of_type(QueryPropertiesClass)) is not None
        and "INSERT INTO" in (properties.statement.value or "")
    ]
    assert query_times == [
        int((DAY_1 + datetime.timedelta(hours=12)).timestamp() * 1000)
    ]


HOT_DIGEST = "SELECT `col_a` FROM `my_table` WHERE `col_a` = ?"
COLD_DIGEST = "SELECT `col_b` FROM `my_other_table`"


def test_digest_still_executing_after_window_end_is_counted() -> None:
    # Default window: end_time is when the recipe was parsed, before the usage
    # read runs at the end of ingestion.
    config = MySQLConfig(include_usage_statistics=True)
    window_end = config.usage.end_time
    source = MySQLSource(config, PipelineContext(run_id="mysql-usage-test"))
    rows = [
        # Ran throughout the window and kept running during ingestion.
        _row(
            "my_db",
            HOT_DIGEST,
            500,
            last_seen=window_end + datetime.timedelta(seconds=60),
            first_seen=window_end - datetime.timedelta(hours=12),
        ),
        _row(
            "my_db",
            COLD_DIGEST,
            7,
            last_seen=window_end - datetime.timedelta(minutes=10),
            first_seen=window_end - datetime.timedelta(hours=12),
        ),
    ]

    workunits = _run_usage(source, rows, ["my_db.my_table", "my_db.my_other_table"])

    assert _usage_by_bucket(workunits, "my_db.my_other_table") == {
        get_time_bucket(
            window_end - datetime.timedelta(minutes=10), BucketDuration.DAY
        ): 7
    }
    # Executions after the window end are attributed to its last bucket.
    assert _usage_by_bucket(workunits, "my_db.my_table") == {
        get_time_bucket(window_end, BucketDuration.DAY): 500
    }


def test_digest_without_default_database_attributes_qualified_tables() -> None:
    source = _source(usage=_day_window(DAY_1, DAY_2))
    rows = [
        _row(
            None,
            "INSERT INTO `my_db` . `dst` SELECT `col_a` FROM `my_db` . `src`",
            3,
            last_seen=DAY_1 + datetime.timedelta(hours=12),
        )
    ]

    workunits = _run_usage(source, rows, ["my_db.src", "my_db.dst"])

    assert _usage_by_bucket(workunits, "my_db.src") == {DAY_1: 3}
    assert any(
        ",my_db.dst," in wu.get_urn()
        and wu.get_aspect_of_type(UpstreamLineageClass) is not None
        for wu in workunits
    )


def test_digest_table_overflow_and_truncation_are_reported() -> None:
    source = _source(usage=_day_window(DAY_1, DAY_2))
    in_window = DAY_1 + datetime.timedelta(hours=12)
    rows = [
        # performance_schema_digests_size reached: overflow row has no digest.
        _row(None, None, 42, last_seen=in_window, digest=None),
        _row("my_db", "SELECT `col_a` , `col_b` , `col_c` ...", 2, last_seen=in_window),
        _row(
            "my_db",
            "SELECT `col_a` FROM `src` WHERE `col_a` IN (...)",
            2,
            last_seen=in_window,
        ),
    ]

    _run_usage(source, rows, ["my_db.src"])

    titles = {w.title for w in source.report.warnings}
    assert "performance_schema digest table is full" in titles
    assert "Truncated performance_schema digests" not in titles
    assert any(
        info.title == "Truncated performance_schema digests"
        for info in source.report.infos
    )
    assert source.report.num_performance_schema_digests_truncated == 1


def test_performance_schema_skips_and_counts_invalid_rows() -> None:
    last_seen = DAY_1 + datetime.timedelta(hours=12)
    rows = [
        _row("appdb", None, 3, last_seen),
        _row("appdb", "SELECT 1", 3, last_seen),
        _row("appdb", "SELECT 2", 3, None),
        _row("appdb", "SELECT 3", 3, last_seen),
        _row("appdb", None, 0, None),
        _row("appdb", "SELECT 4", 2, last_seen),
    ]
    rows[1].FIRST_SEEN = None
    rows[3].LAST_SEEN = "0000-00-00 00:00:00"
    source = _source(usage=_day_window(DAY_1, DAY_2))
    with patch(
        "datahub.ingestion.source.sql.mysql.create_engine",
        return_value=_patch_rows(rows),
    ):
        observed = list(source._fetch_performance_schema_queries())
    assert [query.query for query in observed] == ["SELECT 4"]
    assert source.report.num_performance_schema_digests_skipped == 4
    assert [w.title for w in source.report.warnings] == [
        "Invalid performance_schema digest rows"
    ]


def test_performance_schema_omits_introspection_from_queries_and_checkpoint(
    tmp_path: Path,
) -> None:
    state_file = tmp_path / "state.json"
    source = _stateful_source(state_file, DAY_1, DAY_2)
    last_seen = DAY_1 + datetime.timedelta(hours=12)
    rows = [
        _row(None, "SELECT * FROM `INFORMATION_SCHEMA` . `TABLES`", 3, last_seen),
        _row(None, "SELECT * FROM performance_schema.threads", 3, last_seen),
        _row(
            "appdb",
            "SELECT * FROM performance_schema.events_statements_summary_by_digest",
            3,
            last_seen,
        ),
        _row("appdb", "SELECT @@GLOBAL . server_uuid", 3, last_seen),
        _row("appdb", "SHOW VARIABLES LIKE ?", 3, last_seen),
        _row(None, "SELECT * FROM appdb.orders", 2, last_seen),
    ]
    with patch(
        "datahub.ingestion.source.sql.mysql.create_engine",
        return_value=_digest_engine(rows),
    ):
        observed = list(source._fetch_performance_schema_queries())
    assert [query.query for query in observed] == ["SELECT * FROM appdb.orders"]
    assert source.report.num_performance_schema_digests_skipped == 0
    _commit_state(source)
    next_source = _stateful_source(state_file, DAY_2, DAY_3)
    assert next_source._digest_counts_state is not None
    state = next_source._digest_counts_state.get_last_state()
    assert state is not None
    assert [snapshot.digest for snapshot in state.digests] == [rows[-1].DIGEST]
    assert source.report.performance_schema_checkpoint_size_bytes == len(
        state.model_dump_json(exclude={"version", "serde"}).encode("utf-8")
    )


@pytest.mark.parametrize(
    ("stateful_overrides", "run_mode", "expect_reusable"),
    [
        ({}, None, True),
        ({"ignore_new_state": True}, None, False),
        ({"ignore_old_state": True}, None, False),
        ({"max_checkpoint_state_size": 1}, None, False),
        ({}, "dry_run_mode", False),
        ({}, "preview_mode", False),
    ],
)
def test_performance_schema_baseline_message_reflects_checkpoint_availability(
    tmp_path: Path,
    stateful_overrides: Dict[str, object],
    run_mode: Optional[str],
    expect_reusable: bool,
) -> None:
    source = _stateful_source(
        tmp_path / "state.json", DAY_1, DAY_2, **stateful_overrides
    )
    if run_mode is not None:
        setattr(source.ctx, run_mode, True)
    rows = [
        _row(
            "my_db",
            EVENTS_DIGEST,
            42,
            DAY_1 + datetime.timedelta(hours=12),
            first_seen=EVENTS_FIRST_SEEN,
        )
    ]
    _run_usage(source, rows, ["my_db.events"])
    titles = {entry.title for entry in source.report.infos}
    assert ("performance_schema usage baseline prepared" in titles) == expect_reusable
    assert (
        "No reusable performance_schema usage baseline prepared" in titles
    ) != expect_reusable
    assert not source.report.warnings
