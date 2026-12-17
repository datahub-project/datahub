from typing import List, Optional
from unittest.mock import MagicMock

import pytest
import redshift_connector

from datahub.ingestion.source.redshift import query_retry
from datahub.ingestion.source.redshift.lineage import LineageCollectorType
from datahub.ingestion.source.redshift.query_retry import (
    RedshiftQueryRetriesExhausted,
    RedshiftQueryRetry,
    is_retryable_redshift_error,
)
from datahub.ingestion.source.redshift.redshift_schema import (
    LineageRow,
    RedshiftDataDictionary,
)
from datahub.ingestion.source.redshift.report import RedshiftReport
from tests.unit.redshift.conftest import make_lineage_extractor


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

LINEAGE_COLUMNS = [("target_schema",), ("target_table",)]


@pytest.fixture
def sleeps(monkeypatch: pytest.MonkeyPatch) -> List[float]:
    recorded: List[float] = []
    monkeypatch.setattr(query_retry, "_sleep", recorded.append)
    return recorded


def _cursor(*pages: object) -> MagicMock:
    """A cursor serving each page from fetchmany(); a page that is an exception is
    raised instead, which simulates a query failing partway through its rows."""
    cursor = MagicMock()
    cursor.description = LINEAGE_COLUMNS
    cursor.fetchmany.side_effect = [*pages, []]
    return cursor


def _connection(*cursors: MagicMock) -> MagicMock:
    conn = MagicMock()
    conn.cursor.side_effect = list(cursors)
    return conn


def _failing_cursor(error: Exception) -> MagicMock:
    cursor = MagicMock()
    cursor.execute.side_effect = error
    return cursor


def _retry(
    report: Optional[RedshiftReport] = None, max_attempts: int = 3
) -> RedshiftQueryRetry:
    return RedshiftQueryRetry(
        max_attempts=max_attempts, initial_backoff_seconds=30, report=report
    )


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


def test_query_failing_partway_is_rerun_without_duplicate_rows(
    sleeps: List[float],
) -> None:
    report = RedshiftReport()
    conn = _connection(
        _cursor([("public", "first_attempt")], OUT_OF_MEMORY),
        _cursor([("public", "second_attempt")]),
    )

    rows = list(
        RedshiftDataDictionary.get_lineage_rows(conn, "select 1", retry=_retry(report))
    )

    assert [r.target_table for r in rows] == ["second_attempt"]
    assert sleeps == [30]
    assert report.num_query_retries == 1
    assert report.num_query_retries_exhausted == 0


def test_query_reports_exhausted_retries(sleeps: List[float]) -> None:
    report = RedshiftReport()
    conn = _connection(*(_failing_cursor(OUT_OF_MEMORY) for _ in range(3)))

    with pytest.raises(RedshiftQueryRetriesExhausted) as excinfo:
        RedshiftDataDictionary.get_schemas(conn, "dev", retry=_retry(report))

    # Callers that handle the driver's errors keep handling this one.
    assert isinstance(excinfo.value, redshift_connector.Error)
    assert excinfo.value.__cause__ is OUT_OF_MEMORY
    assert sleeps == [30, 60]
    assert report.num_query_retries == 2
    assert report.num_query_retries_exhausted == 1


def test_non_retryable_error_is_raised_unchanged(sleeps: List[float]) -> None:
    report = RedshiftReport()
    conn = _connection(_failing_cursor(PERMISSION_DENIED))

    with pytest.raises(redshift_connector.ProgrammingError) as excinfo:
        RedshiftDataDictionary.get_schemas(conn, "dev", retry=_retry(report))

    assert excinfo.value is PERMISSION_DENIED
    assert sleeps == []
    assert report.num_query_retries == 0


def test_single_attempt_disables_retries(sleeps: List[float]) -> None:
    conn = _connection(_failing_cursor(OUT_OF_MEMORY))

    with pytest.raises(redshift_connector.ProgrammingError) as excinfo:
        RedshiftDataDictionary.get_schemas(conn, "dev", retry=_retry(max_attempts=1))

    assert excinfo.value is OUT_OF_MEMORY
    assert sleeps == []


def test_lineage_collector_recovers_after_out_of_memory(sleeps: List[float]) -> None:
    extractor = make_lineage_extractor()
    processed: List[LineageRow] = []

    extractor._populate_lineage_agg(
        query="select 1",
        lineage_type=LineageCollectorType.QUERY_SCAN,
        processor=processed.append,
        connection=_connection(
            _failing_cursor(OUT_OF_MEMORY), _cursor([("public", "my_table")])
        ),
    )

    assert [r.target_table for r in processed] == ["my_table"]
    assert sleeps == [30]
    assert extractor.report.num_query_retries == 1
    assert not extractor.report.warnings


def test_lineage_collector_warns_once_retries_run_out(sleeps: List[float]) -> None:
    extractor = make_lineage_extractor(
        query_retry_max_attempts=2, query_retry_initial_backoff_seconds=5
    )

    extractor._populate_lineage_agg(
        query="select 1",
        lineage_type=LineageCollectorType.QUERY_SCAN,
        processor=MagicMock(),
        connection=_connection(*(_failing_cursor(OUT_OF_MEMORY) for _ in range(2))),
    )

    assert sleeps == [5]
    assert extractor.report.num_query_retries_exhausted == 1
    assert [w.title for w in extractor.report.warnings] == [
        "Failed to extract some lineage"
    ]


def test_unified_query_feed_is_retried(sleeps: List[float]) -> None:
    extractor = make_lineage_extractor(
        email_domain="example.com",
        include_usage_statistics=True,
        include_column_usage_stats=True,
    )
    cursor = MagicMock()
    cursor.description = [
        ("query_text",),
        ("starttime",),
        ("username",),
        ("session_id",),
    ]
    cursor.fetchmany.side_effect = [[], []]

    extractor._populate_unified_queries(
        _connection(_failing_cursor(OUT_OF_MEMORY), cursor)
    )

    assert sleeps == [30]
    assert extractor.report.num_query_retries == 1
    assert not extractor.report.failures
