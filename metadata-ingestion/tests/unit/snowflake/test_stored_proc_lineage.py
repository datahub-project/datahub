"""Lineage for statements run inside Snowflake stored procedures.

A procedure's statements are logged as their own query-log rows, with
ROOT_QUERY_ID pointing at the CALL. These tests drive the queries extractor end
to end over such rows and assert on the emitted lineage and Query entities.
"""

import json
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Optional, Sequence, Tuple

from datahub.configuration.time_window_config import BaseTimeWindowConfig
from datahub.ingestion.api.source import SourceReport
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.snowflake.snowflake_config import (
    SnowflakeFilterConfig,
    SnowflakeIdentifierConfig,
)
from datahub.ingestion.source.snowflake.snowflake_queries import (
    SnowflakeQueriesExtractor,
    SnowflakeQueriesExtractorConfig,
)
from datahub.ingestion.source.snowflake.snowflake_utils import (
    SnowflakeFilter,
    SnowflakeIdentifierBuilder,
)
from datahub.metadata.schema_classes import (
    QueryPropertiesClass,
    UpstreamLineageClass,
)
from datahub.metadata.urns import DatasetUrn
from tests.unit.snowflake.conftest import aspects, fake_connection

_START = datetime(2024, 1, 1, tzinfo=timezone.utc)
_END = datetime(2024, 1, 2, tzinfo=timezone.utc)
_CALL_TEXT = "call db.s.etl_proc()"


def _tables(*names: str) -> str:
    return json.dumps(
        [
            {
                "objectName": f"DB.S.{name.upper()}",
                "objectDomain": "Table",
                "columns": [],
            }
            for name in names
        ]
    )


class _QueryLog:
    """Builds query-log rows in start-time order, as Snowflake returns them."""

    def __init__(self) -> None:
        self.rows: List[dict] = []

    def _add(
        self,
        query_type: str,
        query_text: str,
        *,
        reads: Sequence[str] = (),
        writes: Sequence[str] = (),
        root_query_id: Optional[str] = None,
        session_id: str = "session_1",
    ) -> str:
        query_id = f"q{len(self.rows)}"
        self.rows.append(
            {
                "QUERY_ID": query_id,
                "QUERY_TEXT": query_text,
                "QUERY_START_TIME": _START + timedelta(seconds=len(self.rows)),
                "QUERY_TYPE": query_type,
                "ROWS_INSERTED": 0,
                "ROWS_UPDATED": 0,
                "ROWS_DELETED": 0,
                "USER_NAME": "ETL_USER",
                "ROLE_NAME": "ROLE",
                "SESSION_ID": session_id,
                "WAREHOUSE_NAME": "WH",
                "DATABASE_NAME": "DB",
                "SCHEMA_NAME": "S",
                "DEFAULT_DB": "DB",
                "DEFAULT_SCHEMA": "S",
                "ROOT_QUERY_ID": root_query_id,
                "QUERY_COUNT": 1,
                "QUERY_SECONDARY_FINGERPRINT": None,
                "QUERY_DURATION": 10,
                "OBJECTS_MODIFIED": _tables(*writes),
                "DIRECT_OBJECTS_ACCESSED": _tables(*reads),
                "OBJECT_MODIFIED_BY_DDL": None,
            }
        )
        return query_id

    def call(self, query_text: str = _CALL_TEXT) -> str:
        return self._add("CALL", query_text)

    def insert(
        self,
        call_id: Optional[str],
        source: str,
        target: str,
        query_type: str = "INSERT",
    ) -> None:
        verb = (
            f"create temporary table db.s.{target} as"
            if query_type == "CREATE_TABLE_AS_SELECT"
            else f"insert into db.s.{target}"
        )
        self._add(
            query_type,
            f"{verb} select * from db.s.{source}",
            reads=[source],
            writes=[target],
            root_query_id=call_id,
        )

    def select(self, call_id: Optional[str], source: str) -> None:
        self._add(
            "SELECT",
            f"select max(loaded_at) from db.s.{source}",
            reads=[source],
            root_query_id=call_id,
        )


def _run(
    query_log: _QueryLog, discovered_tables: Sequence[str]
) -> Tuple[SnowflakeQueriesExtractor, List[MetadataWorkUnit]]:
    report = SourceReport()
    rows: Dict[str, List[dict]] = {
        "SNOWFLAKE.ACCOUNT_USAGE.USERS": [],
        "COPY_HISTORY": [],
        "QUERY_HISTORY": query_log.rows,
    }

    def dispatch(sql: str) -> List[dict]:
        upper = sql.upper()
        return next(result for marker, result in rows.items() if marker in upper)

    extractor = SnowflakeQueriesExtractor(
        connection=fake_connection(dispatch),
        config=SnowflakeQueriesExtractorConfig(
            window=BaseTimeWindowConfig(start_time=_START, end_time=_END)
        ),
        structured_report=report,
        filters=SnowflakeFilter(
            filter_config=SnowflakeFilterConfig(), structured_reporter=report
        ),
        identifiers=SnowflakeIdentifierBuilder(
            identifier_config=SnowflakeIdentifierConfig(), structured_reporter=report
        ),
        discovered_tables=[f"db.s.{name}" for name in discovered_tables],
    )
    try:
        workunits = list(extractor.get_workunits_internal())
    finally:
        extractor.close()
    return extractor, workunits


def _table(urn: str) -> str:
    return DatasetUrn.from_string(urn).name.removeprefix("db.s.")


def _upstreams(
    workunits: List[MetadataWorkUnit],
) -> Dict[str, Dict[str, Optional[str]]]:
    """Emitted lineage as {downstream table: {upstream table: attributed query urn}}."""
    return {
        _table(urn): {_table(u.dataset): u.query for u in aspect.upstreams}
        for urn, aspect in aspects(workunits, UpstreamLineageClass).items()
    }


def _query_texts(workunits: List[MetadataWorkUnit]) -> Dict[str, str]:
    return {
        urn: aspect.statement.value
        for urn, aspect in aspects(workunits, QueryPropertiesClass).items()
    }


_TABLES = ["raw_a", "stage_a", "final_b", "control_tbl", "audit_log"]


def test_procedure_outputs_get_only_upstreams_of_the_statements_that_wrote_them() -> (
    None
):
    log = _QueryLog()
    call_id = log.call()
    log.insert(call_id, "raw_a", "stage_a")
    log.insert(call_id, "stage_a", "final_b")
    log.insert(call_id, "control_tbl", "audit_log")

    _, workunits = _run(log, _TABLES)

    lineage = _upstreams(workunits)
    # No table is its own upstream, and audit_log gets nothing it did not read.
    assert {table: set(ups) for table, ups in lineage.items()} == {
        "stage_a": {"raw_a"},
        "final_b": {"stage_a"},
        "audit_log": {"control_tbl"},
    }


def test_procedure_call_is_counted_but_not_emitted_as_a_query() -> None:
    log = _QueryLog()
    call_id = log.call()
    log.insert(call_id, "raw_a", "stage_a")

    extractor, workunits = _run(log, _TABLES)

    assert set(_query_texts(workunits).values()) == {
        "insert into db.s.stage_a select * from db.s.raw_a"
    }
    assert extractor.report.num_stored_proc_calls == 1


def test_statement_repeated_within_one_execution_is_one_query_with_one_upstream() -> (
    None
):
    log = _QueryLog()
    call_id = log.call()
    for _ in range(50):
        log.insert(call_id, "raw_a", "final_b")

    _, workunits = _run(log, _TABLES)

    queries = list(_query_texts(workunits))
    assert len(queries) == 1
    assert _upstreams(workunits) == {"final_b": {"raw_a": queries[0]}}


def test_repeated_executions_of_a_procedure_keep_each_executions_upstreams() -> None:
    log = _QueryLog()
    for day in ("day_1", "day_2"):
        call_id = log.call()
        log.insert(call_id, day, "final_b")

    _, workunits = _run(log, [*_TABLES, "day_1", "day_2"])

    texts = _query_texts(workunits)
    lineage = _upstreams(workunits)["final_b"]
    # Each upstream is attributed to the statement that read it.
    assert {table: texts[query or ""] for table, query in lineage.items()} == {
        "day_1": "insert into db.s.final_b select * from db.s.day_1",
        "day_2": "insert into db.s.final_b select * from db.s.day_2",
    }


def test_temp_staging_table_inside_a_procedure_collapses_into_its_sources() -> None:
    log = _QueryLog()
    call_id = log.call()
    log.insert(call_id, "raw_a", "stage_a", query_type="CREATE_TABLE_AS_SELECT")
    log.insert(call_id, "stage_a", "final_b")

    # stage_a is temporary, so schema extraction never discovers it.
    _, workunits = _run(log, ["raw_a", "final_b"])

    assert {t: set(u) for t, u in _upstreams(workunits).items()} == {
        "final_b": {"raw_a"}
    }
    assert not any("stage_a" in wu.get_urn() for wu in workunits)


def test_table_only_read_by_a_procedure_is_not_an_upstream_of_its_outputs() -> None:
    log = _QueryLog()
    call_id = log.call()
    log.select(call_id, "control_tbl")
    log.insert(call_id, "raw_a", "final_b")

    _, workunits = _run(log, _TABLES)

    assert {t: set(u) for t, u in _upstreams(workunits).items()} == {
        "final_b": {"raw_a"}
    }
