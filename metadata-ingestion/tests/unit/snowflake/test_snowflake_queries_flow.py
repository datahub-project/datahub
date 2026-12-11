"""End-to-end flow of SnowflakeQueriesExtractor and SnowflakeQueriesSource.

The extractor's row parsing is covered in test_snowflake_queries.py; these tests
drive get_workunits_internal as a whole against a dispatching connection so the
user lookup, copy-history and query-log fetches, stored-procedure tracking,
audit-log caching and cleanup are exercised together.
"""

import json
import logging
import pathlib
import pickle
from datetime import datetime, timezone
from typing import Dict, Optional, Type
from unittest.mock import MagicMock, patch

import pytest

from datahub.configuration.common import ConfigurationError
from datahub.configuration.time_window_config import BaseTimeWindowConfig
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.source import SourceReport
from datahub.ingestion.source.snowflake.snowflake_config import (
    SnowflakeFilterConfig,
    SnowflakeIdentifierConfig,
)
from datahub.ingestion.source.snowflake.snowflake_queries import (
    SnowflakeQueriesExtractor,
    SnowflakeQueriesExtractorConfig,
    SnowflakeQueriesSource,
)
from datahub.ingestion.source.snowflake.snowflake_utils import (
    SnowflakeFilter,
    SnowflakeIdentifierBuilder,
)
from datahub.metadata.schema_classes import UpstreamLineageClass
from datahub.sql_parsing.sql_parsing_aggregator import (
    KnownLineageMapping,
    ObservedQuery,
)
from datahub.utilities.file_backed_collections import (
    ConnectionWrapper,
    DeserializationError,
    FileBackedList,
)
from tests.unit.snowflake.conftest import (
    QueryHandler,
    QueryResult,
    as_mock,
    aspects,
    fake_connection,
    log_keys,
)

START = datetime(2024, 1, 1, tzinfo=timezone.utc)
END = datetime(2024, 1, 2, tzinfo=timezone.utc)


def _audit_row(
    query_id: str, query_type: str, query_text: str, **overrides: object
) -> dict:
    row = {
        "QUERY_ID": query_id,
        "QUERY_TEXT": query_text,
        "QUERY_START_TIME": START,
        "QUERY_TYPE": query_type,
        "ROWS_INSERTED": 0,
        "ROWS_UPDATED": 0,
        "ROWS_DELETED": 0,
        "USER_NAME": "ANALYST",
        "ROLE_NAME": "ROLE",
        "SESSION_ID": "1",
        "WAREHOUSE_NAME": "WH",
        "DATABASE_NAME": "DB",
        "SCHEMA_NAME": "S",
        "DEFAULT_DB": "DB",
        "DEFAULT_SCHEMA": "S",
        "ROOT_QUERY_ID": None,
        "QUERY_COUNT": 1,
        "QUERY_SECONDARY_FINGERPRINT": None,
        "QUERY_DURATION": 10,
        "OBJECTS_MODIFIED": json.dumps([]),
        "DIRECT_OBJECTS_ACCESSED": json.dumps([]),
        "OBJECT_MODIFIED_BY_DDL": None,
    }
    row.update(overrides)
    return row


def _make_extractor(
    dispatch: QueryHandler,
    local_temp_path: Optional[pathlib.Path] = None,
    **config_overrides: object,
) -> SnowflakeQueriesExtractor:
    identifier_config = SnowflakeIdentifierConfig()
    report = SourceReport()
    config = SnowflakeQueriesExtractorConfig(
        window=BaseTimeWindowConfig(start_time=START, end_time=END),
        local_temp_path=local_temp_path,
        **config_overrides,  # type: ignore[arg-type]
    )
    return SnowflakeQueriesExtractor(
        connection=fake_connection(dispatch),
        config=config,
        structured_report=report,
        filters=SnowflakeFilter(
            filter_config=SnowflakeFilterConfig(), structured_reporter=report
        ),
        identifiers=SnowflakeIdentifierBuilder(
            identifier_config=identifier_config, structured_reporter=report
        ),
        discovered_tables=["db.s.target", "db.s.src"],
    )


def _dispatch_for(rows: Dict[str, QueryResult]) -> QueryHandler:
    """Answer a query from the first marker found in its upper-cased text."""

    def dispatch(sql: str) -> QueryResult:
        upper = sql.upper()
        for marker, result in rows.items():
            if marker in upper:
                return result
        raise AssertionError(f"Unexpected query: {sql[:80]}")

    return dispatch


def test_audit_log_feeds_users_copy_history_and_query_log_into_lineage(
    tmp_path: pathlib.Path,
) -> None:
    """The whole get_workunits_internal flow: user lookup, copy history, query
    log, stored-procedure tracking, and audit-log reuse across extractors."""
    insert = _audit_row(
        "q-insert",
        "INSERT",
        "insert into db.s.target select * from db.s.src",
        OBJECTS_MODIFIED=json.dumps(
            [{"objectName": "DB.S.TARGET", "objectDomain": "Table", "columns": []}]
        ),
        DIRECT_OBJECTS_ACCESSED=json.dumps(
            [{"objectName": "DB.S.SRC", "objectDomain": "Table", "columns": []}]
        ),
        ROOT_QUERY_ID="q-call",  # issued inside the stored procedure below
    )
    call = _audit_row("q-call", "CALL", "call db.s.my_proc()")
    rows: Dict[str, QueryResult] = {
        "SNOWFLAKE.ACCOUNT_USAGE.USERS": [
            {"NAME": "ANALYST", "EMAIL": "analyst@example.com"},
            {"NAME": "BROKEN"},  # missing EMAIL: reported, not fatal
        ],
        "COPY_HISTORY": [{"row": 1}, {"row": 2}],
        "QUERY_HISTORY": [call, insert],
    }
    extractor = _make_extractor(_dispatch_for(rows), local_temp_path=tmp_path)
    copy_mapping = KnownLineageMapping(
        upstream_urn="urn:li:dataset:(urn:li:dataPlatform:s3,bucket/path,PROD)",
        downstream_urn=extractor.identifiers.gen_dataset_urn("db.s.target"),
    )

    with patch(
        "datahub.ingestion.source.snowflake.snowflake_queries.SnowflakeLineageExtractor._process_external_lineage_result_row",
        side_effect=[copy_mapping, KeyError("bad row")],
    ):
        workunits = list(extractor.get_workunits_internal())

    assert extractor.report.num_users == 1
    assert {"Error parsing user row", "Error parsing copy history row"} <= log_keys(
        extractor.structured_reporter.warnings
    )
    stored_proc = extractor.report.stored_proc_lineage
    assert stored_proc is not None
    assert stored_proc.num_stored_proc_calls == 1
    assert stored_proc.num_related_queries == 1
    assert stored_proc.num_stored_proc_lineage_entries == 1
    assert extractor.report.audit_log_path == str(tmp_path / "audit_log.sqlite")
    target = extractor.identifiers.gen_dataset_urn("db.s.target")
    lineage = aspects(workunits, UpstreamLineageClass)
    assert {u.dataset for u in lineage[target].upstreams} >= {
        copy_mapping.upstream_urn,
        extractor.identifiers.gen_dataset_urn("db.s.src"),
    }
    urns = {wu.get_urn() for wu in workunits}
    extractor.close()
    # With an explicit local_temp_path the audit log is kept for reuse...
    assert (tmp_path / "audit_log.sqlite").exists()

    # ...and a second extractor over the same path replays it without refetching.
    cached = _make_extractor(
        _dispatch_for({"SNOWFLAKE.ACCOUNT_USAGE.USERS": []}),
        local_temp_path=tmp_path,
    )
    assert {wu.get_urn() for wu in cached.get_workunits_internal()} == urns
    cached.close()


def test_unparseable_rows_are_reported_without_row_data(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Bad source rows are reported by id and exception type only, and later rows still load."""
    bad_query = _audit_row(
        "q-bad",
        "SELECT",
        "select 'secret_literal' from db.s.src",
        USER_NAME="jane.doe@example.com",
        QUERY_START_TIME=None,
    )
    rows: Dict[str, QueryResult] = {
        "SNOWFLAKE.ACCOUNT_USAGE.USERS": [
            {"NAME": "jane_doe_login"},
            {"NAME": "good_user", "EMAIL": "good.user@example.com"},
        ],
        "COPY_HISTORY": [
            {
                "DOWNSTREAM_TABLE_NAME": "DB.S.TARGET",
                "UPSTREAM_LOCATIONS": "not-json s3://secret-bucket/key",
            },
            {"DOWNSTREAM_TABLE_NAME": "DB.S.OTHER", "UPSTREAM_LOCATIONS": "[]"},
        ],
        "QUERY_HISTORY": [bad_query, _audit_row("q-good", "SELECT", "select 1")],
    }
    extractor = _make_extractor(_dispatch_for(rows))
    # Like a location parser's error, the exception text quotes the row.
    copy_failure = ValueError("Unknown location: s3://secret-bucket/key")

    with (
        caplog.at_level(logging.DEBUG),
        patch(
            "datahub.ingestion.source.snowflake.snowflake_queries.SnowflakeLineageExtractor._process_external_lineage_result_row",
            side_effect=[copy_failure, None],
        ) as parse_copy_row,
    ):
        list(extractor.get_workunits_internal())

    report = extractor.structured_reporter
    # The rows after each bad row still load, and no failure is reported.
    assert extractor.report.num_users == 1
    assert parse_copy_row.call_count == 2
    assert extractor.report.num_query_type_counts == {"SELECT": 1}
    assert not report.failures
    contexts = {
        entry.message: " ".join(entry.context or []) for entry in report.warnings
    }
    # The report names the exception type only; its text goes to DEBUG.
    expected = {
        "Error parsing query log row": "query q-bad: AttributeError",
        "Error parsing copy history row": "downstream table DB.S.TARGET: ValueError",
        "Error parsing user row": "KeyError",
    }
    assert {message: contexts.get(message) for message in expected} == expected
    debug = {
        r.getMessage(): r.exc_info
        for r in caplog.records
        if r.levelno == logging.DEBUG and r.exc_info
    }
    assert set(expected) <= set(debug)
    above_debug = [r for r in caplog.records if r.levelno > logging.DEBUG]
    assert not any(r.exc_info for r in above_debug)
    for message in expected:
        exc_text = str(debug[message][1])
        assert not any(exc_text in r.getMessage() for r in above_debug)
    dumped = str(report.as_obj())
    for leaked in (
        "secret_literal",
        "jane.doe@example.com",
        "jane_doe_login",
        "secret-bucket",
    ):
        assert leaked not in dumped
    extractor.close()


def test_observed_query_carries_the_audit_row_query_id() -> None:
    row = _audit_row(
        "q-view",
        "CREATE_VIEW",
        "create temporary view db.s.v as select * from db.s.src",
    )
    extractor = _make_extractor(_dispatch_for({"QUERY_HISTORY": [row]}))

    observed = [
        entry
        for entry in extractor.fetch_query_log({})
        if isinstance(entry, ObservedQuery)
    ]

    assert [entry.source_query_id for entry in observed] == ["q-view"]
    extractor.close()


def test_query_log_fetch_is_skipped_when_no_query_feature_is_enabled() -> None:
    """With every query feature off, neither the query log nor copy history is
    fetched (checked on the issued SQL) and the default-location audit log is
    removed on close."""
    extractor = _make_extractor(
        _dispatch_for({"SNOWFLAKE.ACCOUNT_USAGE.USERS": []}),
        include_lineage=False,
        include_queries=False,
        include_usage_statistics=False,
        include_query_usage_statistics=False,
        include_operations=False,
    )

    assert list(extractor.get_workunits_internal()) == []
    issued = [
        c.args[0].upper() for c in as_mock(extractor.connection).query.call_args_list
    ]
    assert not any("QUERY_HISTORY" in q or "COPY_HISTORY" in q for q in issued)
    extractor.close()
    # The default temp dir audit log is removed on close.
    assert not pathlib.Path(extractor.report.audit_log_path or "").exists()


def test_temp_and_allowed_table_checks_use_patterns_and_discovered_tables() -> None:
    extractor = _make_extractor(
        _dispatch_for({}), temporary_tables_pattern=["^db\\.s\\.tmp_.*"]
    )

    assert extractor.is_temp_table("db.s.tmp_1")
    assert extractor.is_temp_table("db.s.undiscovered")  # allowed by pattern but unseen
    assert not extractor.is_temp_table("db.s.target")
    assert extractor.is_allowed_table("db.s.target")
    assert not extractor.is_allowed_table("db.s.undiscovered")


def test_queries_source_delegates_to_extractor_and_closes_connection() -> None:
    native = MagicMock()
    native.cursor.return_value.execute.return_value = []
    config = {
        "connection": {"account_id": "acct", "username": "u", "password": "p"},
        "window": {"start_time": START.isoformat(), "end_time": END.isoformat()},
    }

    with patch("snowflake.connector.connect", return_value=native):
        source = SnowflakeQueriesSource.create(config, PipelineContext(run_id="t"))

    assert source.get_report().queries_extractor is source.queries_extractor.report
    with patch.object(
        source.queries_extractor, "get_workunits_internal", return_value=iter([])
    ):
        assert list(source.get_workunits_internal()) == []
    assert source.report.window == source.config.window

    source.close()
    native.close.assert_called_once()


def _write_cached_audit_log(path: pathlib.Path, *rows: bytes) -> pathlib.Path:
    audit_log_file = path / "audit_log.sqlite"
    with (
        ConnectionWrapper(audit_log_file) as conn,
        FileBackedList[bytes](conn, serializer=lambda row: row) as cached,
    ):
        for row in rows:
            cached.append(row)
    return audit_log_file


# Hand-written protocol-0 pickles (GLOBAL / REDUCE opcodes) stand in for rows
# written by an older DataHub whose classes or enum members are gone.
@pytest.mark.parametrize(
    "stale_row, cause",
    [
        pytest.param(
            b"cdatahub_removed_module\nGoneClass\n.",
            ModuleNotFoundError,
            id="module-removed",
        ),
        pytest.param(
            b"cdatahub.sql_parsing.sql_parsing_aggregator\nGoneClass\n.",
            AttributeError,
            id="class-removed",
        ),
        pytest.param(
            b"cdatahub.sql_parsing.sql_parsing_common\nQueryType\n(VGONE\ntR.",
            ValueError,
            id="enum-member-removed",
        ),
        pytest.param(b"not a pickle", pickle.UnpicklingError, id="not-a-pickle"),
        pytest.param(b"", EOFError, id="empty-row"),
    ],
)
def test_stale_cached_audit_log_fails_with_actionable_error(
    tmp_path: pathlib.Path, stale_row: bytes, cause: Type[Exception]
) -> None:
    audit_log_file = _write_cached_audit_log(tmp_path, stale_row)
    extractor = _make_extractor(
        _dispatch_for({"SNOWFLAKE.ACCOUNT_USAGE.USERS": []}),
        local_temp_path=tmp_path,
    )
    try:
        with pytest.raises(ConfigurationError) as excinfo:
            list(extractor.get_workunits_internal())
    finally:
        extractor.close()

    message = str(excinfo.value)
    assert str(audit_log_file) in message
    assert "local_temp_path" in message
    assert isinstance(excinfo.value.__cause__, DeserializationError)
    assert isinstance(excinfo.value.__cause__.__cause__, cause)
    # The cache is the user's (explicit local_temp_path): reporting it must not delete it.
    assert audit_log_file.exists()


def test_errors_while_processing_cached_rows_are_not_reported_as_a_stale_cache(
    tmp_path: pathlib.Path,
) -> None:
    _write_cached_audit_log(
        tmp_path,
        pickle.dumps(
            KnownLineageMapping(
                upstream_urn="urn:li:dataset:(urn:li:dataPlatform:s3,bucket/path,PROD)",
                downstream_urn="urn:li:dataset:(urn:li:dataPlatform:snowflake,db.s.target,PROD)",
            )
        ),
    )
    extractor = _make_extractor(
        _dispatch_for({"SNOWFLAKE.ACCOUNT_USAGE.USERS": []}),
        local_temp_path=tmp_path,
    )
    try:
        with (
            patch.object(
                extractor.aggregator, "add", side_effect=AttributeError("bug")
            ),
            pytest.raises(AttributeError, match="bug"),
        ):
            list(extractor.get_workunits_internal())
    finally:
        extractor.close()
