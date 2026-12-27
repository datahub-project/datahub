from datetime import datetime
from typing import Any, List, Optional
from unittest.mock import MagicMock

import pytest
import redshift_connector

from datahub.ingestion.source.redshift.exception import report_redshift_failure
from datahub.ingestion.source.redshift.lineage import LineageCollectorType
from datahub.ingestion.source.redshift.query_retry import (
    OUT_OF_RESOURCES_TITLE,
    QUERY_RETRIES_SUSPENDED_TITLE,
    WLM_HINT,
    RedshiftQueryRetriesExhausted,
    RedshiftQueryRetry,
    is_retryable_redshift_error,
)
from datahub.ingestion.source.redshift.redshift_schema import (
    LineageRow,
    RedshiftDataDictionary,
)
from datahub.ingestion.source.redshift.report import RedshiftReport
from tests.unit.redshift.conftest import (
    make_lineage_extractor,
    make_source,
    make_usage_extractor,
)


def _server_error(sqlstate: str, message: str) -> redshift_connector.ProgrammingError:
    # The shape redshift_connector gives a server ErrorResponse.
    return redshift_connector.ProgrammingError(
        {"S": "ERROR", "C": sqlstate, "M": message}
    )


OUT_OF_MEMORY = _server_error(
    "XX000",
    "Insufficient memory to run query: consider increasing compute size "
    "or re-write the query (Out of Memory)",
)
PERMISSION_DENIED = _server_error("42501", "permission denied for relation stl_scan")
STATEMENT_TIMEOUT = _server_error(
    "57014", "canceling statement due to statement timeout"
)


@pytest.fixture
def sleeps() -> List[float]:
    return []


def _dictionary(
    sleeps: List[float],
    report: RedshiftReport,
    max_attempts: int = 3,
    initial_backoff_seconds: float = 30,
) -> RedshiftDataDictionary:
    return RedshiftDataDictionary(
        is_serverless=False,
        query_retry=RedshiftQueryRetry(
            max_attempts=max_attempts,
            initial_backoff_seconds=initial_backoff_seconds,
            on_retry=report.record_query_retry,
            on_exhausted=report.record_query_retries_exhausted,
            sleep=sleeps.append,
        ),
    )


def _connection(
    *execute_results: Optional[Exception],
    description: Any = None,
    rows: Any = (),
) -> MagicMock:
    """A connection whose cursor raises or succeeds on each `execute` in turn, as
    redshift_connector does: the driver reads the whole result inside `execute`, so
    a resource error never comes from a later fetch."""
    cursor = MagicMock()
    cursor.execute.side_effect = list(execute_results)
    cursor.description = description
    cursor.fetchmany.side_effect = [list(rows), []] if rows else [[]]
    cursor.fetchall.return_value = []
    conn = MagicMock()
    conn.cursor.return_value = cursor
    return conn


@pytest.mark.parametrize(
    "error, retryable",
    [
        pytest.param(OUT_OF_MEMORY, True, id="error-1020-out-of-memory"),
        pytest.param(_server_error("53200", "out of memory"), True, id="53200"),
        pytest.param(_server_error("53100", "disk full"), True, id="53100"),
        pytest.param(PERMISSION_DENIED, False, id="permission-denied"),
        pytest.param(_server_error("42601", "syntax error"), False, id="syntax"),
        pytest.param(
            _server_error("57014", "canceling statement due to statement timeout"),
            False,
            id="statement-timeout",
        ),
        pytest.param(
            _server_error("XX000", "Assert: something internal"),
            False,
            id="other-internal-error",
        ),
        pytest.param(
            _server_error("42501", "Insufficient memory to run query"),
            False,
            id="deny-list-wins",
        ),
        pytest.param(
            RuntimeError("Insufficient memory to run query"), False, id="non-driver"
        ),
        pytest.param(
            RedshiftQueryRetriesExhausted(3, OUT_OF_MEMORY),
            False,
            id="already-exhausted",
        ),
    ],
)
def test_is_retryable_redshift_error(error: Exception, retryable: bool) -> None:
    assert is_retryable_redshift_error(error) is retryable


def test_failed_execute_is_rerun_and_rows_come_through_once(
    sleeps: List[float],
) -> None:
    report = RedshiftReport()
    conn = _connection(
        OUT_OF_MEMORY,
        None,
        description=[("target_schema",), ("target_table",)],
        rows=[("public", "my_table")],
    )

    rows = list(_dictionary(sleeps, report).get_lineage_rows(conn, "select 1"))

    assert [r.target_table for r in rows] == ["my_table"]
    assert conn.cursor.return_value.execute.call_count == 2
    assert sleeps == [30]
    assert report.num_query_retries == 1
    assert report.query_retry_wait_seconds == 30
    assert report.num_query_retries_exhausted == 0


def test_query_reports_exhausted_retries(sleeps: List[float]) -> None:
    report = RedshiftReport()
    conn = _connection(OUT_OF_MEMORY, OUT_OF_MEMORY, OUT_OF_MEMORY)

    with pytest.raises(RedshiftQueryRetriesExhausted) as excinfo:
        _dictionary(sleeps, report).get_schemas(conn, "dev")

    # Callers that handle the driver's errors keep handling this one.
    assert isinstance(excinfo.value, redshift_connector.Error)
    assert excinfo.value.__cause__ is OUT_OF_MEMORY
    assert excinfo.value.last_error is OUT_OF_MEMORY
    # Names the statement, as the "Executing query [...]" log line does.
    assert excinfo.value.query_id is not None
    assert f"[{excinfo.value.query_id}]" in str(excinfo.value)
    assert sleeps == [30, 60]
    assert report.num_query_retries == 2
    assert report.num_query_retries_exhausted == 1


def test_backoff_is_capped_at_300_seconds(sleeps: List[float]) -> None:
    report = RedshiftReport()
    conn = _connection(*([OUT_OF_MEMORY] * 5))

    with pytest.raises(RedshiftQueryRetriesExhausted):
        _dictionary(
            sleeps, report, max_attempts=5, initial_backoff_seconds=100
        ).get_schemas(conn, "dev")

    assert sleeps == [100, 200, 300, 300]


def test_non_retryable_error_is_raised_unchanged(sleeps: List[float]) -> None:
    report = RedshiftReport()

    with pytest.raises(redshift_connector.ProgrammingError) as excinfo:
        _dictionary(sleeps, report).get_schemas(_connection(PERMISSION_DENIED), "dev")

    assert excinfo.value is PERMISSION_DENIED
    assert sleeps == []
    assert report.num_query_retries == 0


def test_single_attempt_disables_retries(sleeps: List[float]) -> None:
    report = RedshiftReport()

    with pytest.raises(redshift_connector.ProgrammingError) as excinfo:
        _dictionary(sleeps, report, max_attempts=1).get_schemas(
            _connection(OUT_OF_MEMORY), "dev"
        )

    assert excinfo.value is OUT_OF_MEMORY
    assert sleeps == []


def test_timeout_after_a_retry_is_raised_unchanged(sleeps: List[float]) -> None:
    report = RedshiftReport()
    conn = _connection(OUT_OF_MEMORY, STATEMENT_TIMEOUT)

    with pytest.raises(redshift_connector.ProgrammingError) as excinfo:
        _dictionary(sleeps, report).get_schemas(conn, "dev")

    assert excinfo.value is STATEMENT_TIMEOUT
    assert sleeps == [30]
    assert report.num_query_retries == 1
    assert report.num_query_retries_exhausted == 0


def test_source_retries_metadata_queries_and_reports_them() -> None:
    source = make_source(
        query_retry_max_attempts=3, query_retry_initial_backoff_seconds=0
    )
    conn = _connection(OUT_OF_MEMORY, OUT_OF_MEMORY, OUT_OF_MEMORY)

    with pytest.raises(RedshiftQueryRetriesExhausted):
        source.data_dictionary.get_schemas(conn, "dev")

    assert conn.cursor.return_value.execute.call_count == 3
    assert source.report.num_query_retries == 2
    assert source.report.num_query_retries_exhausted == 1


def test_retries_stop_for_the_run_once_enough_queries_used_every_attempt() -> None:
    source = make_source(
        query_retry_max_attempts=2,
        query_retry_initial_backoff_seconds=0,
        query_retry_max_exhausted_queries=2,
    )

    def suspended_warnings() -> int:
        return sum(
            w.title == QUERY_RETRIES_SUSPENDED_TITLE for w in source.report.warnings
        )

    for exhausted in (1, 2):
        conn = _connection(OUT_OF_MEMORY, OUT_OF_MEMORY)
        with pytest.raises(RedshiftQueryRetriesExhausted):
            source.data_dictionary.get_schemas(conn, "dev")
        assert conn.cursor.return_value.execute.call_count == 2
        assert source.report.num_query_retries_exhausted == exhausted
    assert suspended_warnings() == 1

    # From here each query runs once, and its own error comes through.
    for _ in range(2):
        conn = _connection(OUT_OF_MEMORY)
        with pytest.raises(redshift_connector.ProgrammingError) as excinfo:
            source.data_dictionary.get_schemas(conn, "dev")
        assert excinfo.value is OUT_OF_MEMORY
        assert conn.cursor.return_value.execute.call_count == 1
    assert source.report.num_query_retries == 2
    assert suspended_warnings() == 1


def test_lineage_collector_recovers_after_out_of_memory(sleeps: List[float]) -> None:
    extractor = make_lineage_extractor()
    extractor.data_dictionary = _dictionary(sleeps, extractor.report)
    processed: List[LineageRow] = []

    extractor._populate_lineage_agg(
        query="select 1",
        lineage_type=LineageCollectorType.QUERY_SCAN,
        processor=processed.append,
        connection=_connection(
            OUT_OF_MEMORY,
            None,
            description=[("target_schema",), ("target_table",)],
            rows=[("public", "my_table")],
        ),
    )

    assert [r.target_table for r in processed] == ["my_table"]
    assert sleeps == [30]
    assert not extractor.report.warnings


def test_lineage_collector_warns_with_wlm_hint_once_retries_run_out(
    sleeps: List[float],
) -> None:
    extractor = make_lineage_extractor()
    extractor.data_dictionary = _dictionary(
        sleeps, extractor.report, max_attempts=2, initial_backoff_seconds=5
    )

    extractor._populate_lineage_agg(
        query="select 1",
        lineage_type=LineageCollectorType.QUERY_SCAN,
        processor=MagicMock(),
        connection=_connection(OUT_OF_MEMORY, OUT_OF_MEMORY),
    )

    assert sleeps == [5]
    assert extractor.report.num_query_retries_exhausted == 1
    [warning] = extractor.report.warnings
    assert warning.title == OUT_OF_RESOURCES_TITLE
    # The hint follows the collector's own message rather than replacing it.
    assert warning.message == f"Failed to extract lineage {WLM_HINT}"


def test_unified_query_feed_is_retried(sleeps: List[float]) -> None:
    extractor = make_lineage_extractor(
        email_domain="example.com",
        include_usage_statistics=True,
        include_column_usage_stats=True,
    )
    extractor.data_dictionary = _dictionary(sleeps, extractor.report)
    extractor.aggregator.add_observed_query = MagicMock()  # type: ignore[method-assign]

    extractor._populate_unified_queries(
        _connection(
            OUT_OF_MEMORY,
            None,
            description=[
                ("query_text",),
                ("starttime",),
                ("username",),
                ("session_id",),
            ],
            rows=[("select * from public.events", datetime(2024, 1, 2), "bob", 7)],
        )
    )

    assert sleeps == [30]
    assert extractor.aggregator.add_observed_query.call_count == 1
    assert not extractor.report.failures


def test_unified_query_feed_fails_with_wlm_hint_once_retries_run_out(
    sleeps: List[float],
) -> None:
    extractor = make_lineage_extractor(
        email_domain="example.com",
        include_usage_statistics=True,
        include_column_usage_stats=True,
    )
    extractor.data_dictionary = _dictionary(
        sleeps, extractor.report, max_attempts=2, initial_backoff_seconds=5
    )

    extractor._populate_unified_queries(_connection(OUT_OF_MEMORY, OUT_OF_MEMORY))

    [failure] = extractor.report.failures
    assert failure.title == OUT_OF_RESOURCES_TITLE
    assert failure.message is not None
    assert "usage and SQL-parsed lineage will be missing" in failure.message
    assert failure.message.endswith(WLM_HINT)
    assert not extractor.report.warnings


def test_usage_history_query_is_retried(sleeps: List[float]) -> None:
    extractor = make_usage_extractor()
    extractor.data_dictionary = _dictionary(sleeps, extractor.report)

    events = list(
        extractor._gen_access_events_from_history_query(
            query="select 1",
            connection=_connection(OUT_OF_MEMORY, None, description=[]),
            all_tables={},
        )
    )

    assert events == []
    assert sleeps == [30]
    assert extractor.report.num_query_retries == 1


@pytest.mark.parametrize(
    "error",
    [
        pytest.param(OUT_OF_MEMORY, id="not-retried"),
        pytest.param(
            RedshiftQueryRetriesExhausted(3, OUT_OF_MEMORY), id="retries-exhausted"
        ),
    ],
)
def test_metadata_failure_names_the_cluster_resources(error: Exception) -> None:
    report = RedshiftReport()

    report_redshift_failure(report, error)  # type: ignore[arg-type]

    [failure] = report.failures
    assert failure.title == OUT_OF_RESOURCES_TITLE
    assert (
        failure.message == f"Failed to extract some metadata from Redshift. {WLM_HINT}"
    )
