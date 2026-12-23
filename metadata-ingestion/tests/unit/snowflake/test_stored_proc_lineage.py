"""Lineage for statements run inside Snowflake stored procedures.

A procedure's statements are logged as their own query-log rows, with
ROOT_QUERY_ID pointing at the outermost CALL. These tests drive the queries
extractor end to end over such rows and assert on the emitted lineage and Query
entities. The golden-file tests at the end pin everything the extractor emits
for a few procedure shapes, usage and operations included.
"""

import json
import pathlib
from datetime import timedelta
from typing import Callable, Dict, List, Optional, Sequence, Set, Tuple

import pytest

from datahub.emitter.mce_builder import make_schema_field_urn
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.snowflake.snowflake_queries import (
    SnowflakeQueriesExtractor,
)
from datahub.metadata.schema_classes import (
    QueryPropertiesClass,
    UpstreamLineageClass,
)
from datahub.metadata.urns import DatasetUrn
from datahub.testing import mce_helpers
from tests.unit.snowflake.conftest import (
    START,
    aspects,
    audit_row,
    dispatch_for,
    make_queries_extractor,
)

_CALL_TEXT = "call db.s.etl_proc()"
_WRITE_PANDAS_COMMENT = "/* Python:snowflake.connector.pandas_tools.write_pandas() */"
_TABLES = ["raw_a", "stage_a", "final_b", "control_tbl", "audit_log"]
GOLDEN_DIR = pathlib.Path(__file__).parent / "stored_procedure_goldens"


def _objects(name: str, columns: Optional[List[dict]] = None) -> str:
    return _tables_json([name], columns)


def _tables_json(names: Sequence[str], columns: Optional[List[dict]] = None) -> str:
    return json.dumps(
        [
            {
                "objectName": f"DB.S.{name.upper()}",
                "objectDomain": "Table",
                "columns": columns or [],
            }
            for name in names
        ]
    )


def _quoted_identifier(name: str) -> str:
    return f"""identifier('"DB"."S"."{name.upper()}"')"""


class _QueryLog:
    """Builds query-log rows in start-time order, as Snowflake returns them."""

    def __init__(self) -> None:
        self.rows: List[dict] = []

    def _add(self, query_type: str, query_text: str, **overrides: object) -> str:
        query_id = f"q{len(self.rows)}"
        self.rows.append(
            audit_row(
                query_id,
                query_type,
                query_text,
                QUERY_START_TIME=START + timedelta(seconds=len(self.rows)),
                **overrides,
            )
        )
        return query_id

    def call(
        self,
        query_text: str = _CALL_TEXT,
        root_query_id: Optional[str] = None,
        reads: Sequence[str] = (),
        writes: Sequence[str] = (),
    ) -> str:
        """A CALL row; `reads`/`writes` are tables the row itself lists."""
        return self._add(
            "CALL",
            query_text,
            ROOT_QUERY_ID=root_query_id,
            DIRECT_OBJECTS_ACCESSED=_tables_json(reads),
            OBJECTS_MODIFIED=_tables_json(writes),
        )

    def insert(
        self,
        call_id: Optional[str],
        source: str,
        target: str,
        column: Optional[str] = None,
    ) -> str:
        """An INSERT ... SELECT, with native column lineage for `column` if given."""
        query_text = f"insert into db.s.{target} select * from db.s.{source}"
        read_columns: List[dict] = []
        written_columns: List[dict] = []
        if column is not None:
            read_columns = [{"columnName": column.upper()}]
            written_columns = [
                {
                    "columnName": column.upper(),
                    "directSources": [
                        {
                            "objectName": f"DB.S.{source.upper()}",
                            "objectDomain": "Table",
                            "columnName": column.upper(),
                        }
                    ],
                }
            ]
        self._add(
            "INSERT",
            query_text,
            DIRECT_OBJECTS_ACCESSED=_objects(source, read_columns),
            OBJECTS_MODIFIED=_objects(target, written_columns),
            ROOT_QUERY_ID=call_id,
        )
        return query_text

    def insert_values(self, call_id: Optional[str], target: str) -> None:
        self._add(
            "INSERT",
            f"insert into db.s.{target} values (current_timestamp())",
            OBJECTS_MODIFIED=_objects(target),
            ROOT_QUERY_ID=call_id,
        )

    def create_temp_table(
        self, call_id: Optional[str], source: str, target: str
    ) -> None:
        self._add(
            "CREATE_TABLE_AS_SELECT",
            f"create temporary table db.s.{target} as select * from db.s.{source}",
            DIRECT_OBJECTS_ACCESSED=_objects(source),
            OBJECTS_MODIFIED=_objects(target),
            ROOT_QUERY_ID=call_id,
        )

    def select(self, call_id: Optional[str], source: str) -> None:
        self._add(
            "SELECT",
            f"select max(loaded_at) from db.s.{source}",
            DIRECT_OBJECTS_ACCESSED=_objects(source),
            ROOT_QUERY_ID=call_id,
        )

    def insert_through_identifier(
        self, call_id: Optional[str], source: str, target: str
    ) -> None:
        """An INSERT ... SELECT that names its tables only in string literals."""
        self._add(
            "INSERT",
            f"insert into identifier('db.s.{target}') "
            f"select * from identifier('db.s.{source}')",
            DIRECT_OBJECTS_ACCESSED=_objects(source),
            OBJECTS_MODIFIED=_objects(target),
            ROOT_QUERY_ID=call_id,
        )

    def copy(
        self, call_id: Optional[str], target: str, write_pandas: bool = True
    ) -> None:
        """A COPY from a stage, as write_pandas() or as a plain file load.

        The write_pandas() text follows what Snowflake logs: the target appears only
        inside a string literal, so it does not depend on the table written.
        """
        if write_pandas:
            query_text = (
                f"COPY INTO {_quoted_identifier(target)} {_WRITE_PANDAS_COMMENT} "
                f"""("COL_A") FROM (SELECT $1:"COL_A" FROM '@"DB"."S"."TMP_{target}"') """
                "FILE_FORMAT=(TYPE=PARQUET) PURGE=TRUE ON_ERROR='abort_statement'"
            )
        else:
            query_text = f"copy into db.s.{target} from @db.s.some_stage"
        self._add(
            "COPY",
            query_text,
            OBJECTS_MODIFIED=_objects(target),
            ROOT_QUERY_ID=call_id,
        )

    def pandas_truncate(self, call_id: Optional[str], target: str) -> None:
        """What write_pandas(overwrite=True) runs before its COPY."""
        self._add(
            "TRUNCATE_TABLE",
            f"TRUNCATE TABLE {_quoted_identifier(target)} {_WRITE_PANDAS_COMMENT}",
            OBJECTS_MODIFIED=_objects(target),
            ROOT_QUERY_ID=call_id,
        )

    def pandas_rename(self, call_id: Optional[str], source: str, target: str) -> None:
        """What write_pandas(overwrite=True, auto_create_table=True) ends with."""
        self._add(
            "RENAME_TABLE",
            f"ALTER TABLE {_quoted_identifier(source)} "
            f"RENAME TO {_quoted_identifier(target)} {_WRITE_PANDAS_COMMENT}",
            OBJECT_MODIFIED_BY_DDL=json.dumps(
                {
                    "objectName": f"DB.S.{source.upper()}",
                    "objectDomain": "Table",
                    "operationType": "ALTER",
                    "properties": {"objectName": {"value": f"DB.S.{target.upper()}"}},
                }
            ),
            ROOT_QUERY_ID=call_id,
        )


def _run(
    query_log: _QueryLog,
    discovered_tables: Sequence[str] = _TABLES,
    **config_overrides: object,
) -> Tuple[SnowflakeQueriesExtractor, List[MetadataWorkUnit]]:
    extractor = make_queries_extractor(
        dispatch_for(
            {
                "SNOWFLAKE.ACCOUNT_USAGE.USERS": [],
                "COPY_HISTORY": [],
                "QUERY_HISTORY": query_log.rows,
            }
        ),
        discovered_tables=[f"db.s.{name}" for name in discovered_tables],
        **config_overrides,  # type: ignore[arg-type]
    )
    try:
        workunits = list(extractor.get_workunits_internal())
    finally:
        extractor.close()
    return extractor, workunits


def _table(urn: str) -> str:
    return DatasetUrn.from_string(urn).name.removeprefix("db.s.")


def _lineage(workunits: List[MetadataWorkUnit]) -> Dict[str, UpstreamLineageClass]:
    return {
        _table(urn): aspect
        for urn, aspect in aspects(workunits, UpstreamLineageClass).items()
    }


def _upstream_tables(workunits: List[MetadataWorkUnit]) -> Dict[str, Set[str]]:
    return {
        table: {_table(u.dataset) for u in aspect.upstreams}
        for table, aspect in _lineage(workunits).items()
    }


def _query_texts(workunits: List[MetadataWorkUnit]) -> Dict[str, str]:
    return {
        urn: aspect.statement.value
        for urn, aspect in aspects(workunits, QueryPropertiesClass).items()
    }


def test_procedure_outputs_get_only_upstreams_of_the_statements_that_wrote_them() -> (
    None
):
    log = _QueryLog()
    call_id = log.call()
    log.insert(call_id, "raw_a", "stage_a")
    log.insert(call_id, "stage_a", "final_b")
    log.insert(call_id, "control_tbl", "audit_log")

    _, workunits = _run(log)

    # No table is its own upstream, and audit_log gets nothing it did not read.
    assert _upstream_tables(workunits) == {
        "stage_a": {"raw_a"},
        "final_b": {"stage_a"},
        "audit_log": {"control_tbl"},
    }


def test_procedure_calls_including_nested_ones_are_counted_but_not_emitted() -> None:
    log = _QueryLog()
    outer_call = log.call()
    log.call("call db.s.inner_proc()", root_query_id=outer_call)
    insert_text = log.insert(outer_call, "raw_a", "stage_a")

    extractor, workunits = _run(log)

    assert set(_query_texts(workunits).values()) == {insert_text}
    assert extractor.report.num_stored_proc_calls == 2


def test_repeated_executions_of_a_procedure_keep_each_executions_upstreams() -> None:
    log = _QueryLog()
    insert_texts = []
    for day in ("day_1", "day_2"):
        call_id = log.call()
        # A statement repeated within one execution is still one query.
        for _ in range(3):
            text = log.insert(call_id, day, "final_b")
        insert_texts.append(text)

    _, workunits = _run(log, [*_TABLES, "day_1", "day_2"])

    texts = _query_texts(workunits)
    assert set(texts.values()) == set(insert_texts)
    # Each upstream is attributed to the statement that read it.
    attributed = {}
    for upstream in _lineage(workunits)["final_b"].upstreams:
        assert upstream.query is not None
        attributed[_table(upstream.dataset)] = texts[upstream.query]
    assert attributed == dict(zip(("day_1", "day_2"), insert_texts, strict=True))


def test_column_lineage_of_a_statement_inside_a_procedure_is_kept() -> None:
    log = _QueryLog()
    call_id = log.call()
    log.insert(call_id, "raw_a", "final_b", column="col_a")

    extractor, workunits = _run(log)

    fine_grained = _lineage(workunits)["final_b"].fineGrainedLineages or []
    assert len(fine_grained) == 1
    urn = extractor.identifiers.gen_dataset_urn
    # The audit log reports COL_A; its casing in URNs follows the identifier config.
    col_a = extractor.identifiers.snowflake_column_identifier("COL_A")
    assert fine_grained[0].upstreams == [
        make_schema_field_urn(urn("db.s.raw_a"), col_a)
    ]
    assert fine_grained[0].downstreams == [
        make_schema_field_urn(urn("db.s.final_b"), col_a)
    ]


def test_temp_staging_table_inside_a_procedure_collapses_into_its_sources() -> None:
    log = _QueryLog()
    call_id = log.call()
    log.create_temp_table(call_id, "raw_a", "stage_a")
    log.insert(call_id, "stage_a", "final_b")

    # stage_a is temporary, so schema extraction never discovers it.
    _, workunits = _run(log, ["raw_a", "final_b"])

    assert _upstream_tables(workunits) == {"final_b": {"raw_a"}}
    assert not any("stage_a" in wu.get_urn() for wu in workunits)


def test_table_only_read_by_a_procedure_is_not_an_upstream_of_its_outputs() -> None:
    log = _QueryLog()
    call_id = log.call()
    log.select(call_id, "control_tbl")
    log.insert(call_id, "raw_a", "final_b")

    _, workunits = _run(log)

    assert _upstream_tables(workunits) == {"final_b": {"raw_a"}}


def test_pandas_write_gets_the_tables_its_execution_read_before_it() -> None:
    log = _QueryLog()
    other_call = log.call()
    log.select(other_call, "day_1")
    call_id = log.call()
    log.select(call_id, "raw_a")
    log.copy(call_id, "final_b")
    log.select(call_id, "control_tbl")

    extractor, workunits = _run(log, [*_TABLES, "day_1"])

    # Not day_1 (another execution) nor control_tbl (read after the write).
    assert _upstream_tables(workunits) == {"final_b": {"raw_a"}}
    assert extractor.report.num_stored_proc_pandas_writes_linked == 1


def _pandas_copy(log: _QueryLog, call_id: str, target: str) -> None:
    log.copy(call_id, target)


def _pandas_overwrite(log: _QueryLog, call_id: str, target: str) -> None:
    log.pandas_truncate(call_id, target)
    log.copy(call_id, target)


def _pandas_replace(log: _QueryLog, call_id: str, target: str) -> None:
    log.copy(call_id, f"snowpark_temp_table_{target}")
    log.pandas_rename(call_id, f"snowpark_temp_table_{target}", target)


@pytest.mark.parametrize("write", [_pandas_copy, _pandas_overwrite, _pandas_replace])
def test_pandas_writes_of_different_executions_do_not_share_upstreams(
    write: Callable[[_QueryLog, str, str], None],
) -> None:
    log = _QueryLog()
    for source, target in (("raw_a", "stage_a"), ("control_tbl", "final_b")):
        call_id = log.call()
        log.select(call_id, source)
        write(log, call_id, target)
    # Same columns again, outside any procedure: nothing to attribute.
    log.copy(None, "audit_log")

    extractor, workunits = _run(log)

    assert _upstream_tables(workunits) == {
        "stage_a": {"raw_a"},
        "final_b": {"control_tbl"},
    }
    # Only the COPY counts, not the TRUNCATE that carries the same comment.
    assert extractor.report.num_stored_proc_pandas_writes_linked == 2


@pytest.mark.parametrize("in_procedure", [True, False])
def test_tables_named_only_in_identifier_literals_keep_their_own_upstreams(
    in_procedure: bool,
) -> None:
    log = _QueryLog()
    call_id = log.call() if in_procedure else None
    log.insert_through_identifier(call_id, "raw_a", "stage_a")
    log.insert_through_identifier(call_id, "control_tbl", "final_b")
    # A second source for the same target must not replace the first.
    log.insert_through_identifier(call_id, "raw_a", "final_b")

    _, workunits = _run(log)

    assert _upstream_tables(workunits) == {
        "stage_a": {"raw_a"},
        "final_b": {"control_tbl", "raw_a"},
    }


def test_file_load_inside_a_procedure_does_not_get_the_tables_it_read() -> None:
    log = _QueryLog()
    call_id = log.call()
    log.select(call_id, "control_tbl")
    log.copy(call_id, "final_b", write_pandas=False)

    _, workunits = _run(log)

    assert _upstream_tables(workunits) == {}


def test_pandas_write_outside_a_procedure_gets_no_upstreams() -> None:
    log = _QueryLog()
    log.select(None, "raw_a")
    log.copy(None, "final_b")

    _, workunits = _run(log)

    assert _upstream_tables(workunits) == {}


# --- Golden files ---------------------------------------------------------------
# Each scenario builds only the rows it needs and has its own golden file, so a
# new case is a new entry plus its golden, without touching the others.


def _temp_table_and_control_table() -> _QueryLog:
    log = _QueryLog()
    call_id = log.call()
    # tmp_stage is temporary, so it is not among the discovered tables.
    log.create_temp_table(call_id, "raw_a", "tmp_stage")
    log.select(call_id, "control_tbl")
    log.insert(call_id, "tmp_stage", "final_b")
    log.insert_values(call_id, "audit_log")
    return log


def _nested_call() -> _QueryLog:
    log = _QueryLog()
    outer_call = log.call()
    log.call(
        "call db.s.inner_proc()",
        root_query_id=outer_call,
        reads=["raw_a"],
        writes=["stage_a"],
    )
    log.insert(outer_call, "raw_a", "stage_a")
    log.insert(outer_call, "stage_a", "final_b")
    return log


def _repeated_executions() -> _QueryLog:
    log = _QueryLog()
    for _ in range(2):
        call_id = log.call()
        log.insert(call_id, "raw_a", "stage_a")
        log.insert(call_id, "stage_a", "final_b")
    return log


def _pandas_round_trip() -> _QueryLog:
    """Snowpark to_pandas(), then create_dataframe(pandas_df).write.save_as_table()."""
    log = _QueryLog()
    call_id = log.call()
    log.select(call_id, "raw_a")
    log.copy(call_id, "snowpark_temp_table_abc")
    log.insert(call_id, "snowpark_temp_table_abc", "final_b")
    return log


_SCENARIOS: Dict[str, Callable[[], _QueryLog]] = {
    "pandas_round_trip": _pandas_round_trip,
    "temp_table_and_control_table": _temp_table_and_control_table,
    "nested_call": _nested_call,
    "repeated_executions": _repeated_executions,
}


@pytest.mark.parametrize("scenario", list(_SCENARIOS))
def test_stored_procedure_golden(scenario: str) -> None:
    _, workunits = _run(
        _SCENARIOS[scenario](),
        include_usage_statistics=True,
        include_query_usage_statistics=True,
        include_operations=True,
    )
    mce_helpers.check_goldens_stream(
        outputs=[wu.metadata for wu in workunits],
        golden_path=GOLDEN_DIR / f"{scenario}.json",
    )
