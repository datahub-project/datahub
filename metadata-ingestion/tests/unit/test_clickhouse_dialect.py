"""ClickHouse reflection helpers (the dialect monkey-patches) and the lineage
paths that run outside the query log: materialized-view TO targets and the
system.tables lineage map."""

from types import SimpleNamespace
from typing import Dict, Iterable, List, Optional, Tuple
from unittest.mock import MagicMock, create_autospec, patch

import pytest
from clickhouse_sqlalchemy import types as ch_types
from clickhouse_sqlalchemy.drivers.base import ClickHouseDialect
from sqlalchemy.sql import sqltypes

from datahub.emitter.mce_builder import make_dataset_urn
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.source.sql import clickhouse
from datahub.ingestion.source.sql.clickhouse import ClickHouseConfig, ClickHouseSource
from datahub.ingestion.source.sql.sql_common import get_column_type
from datahub.ingestion.source.sql.sql_report import SQLSourceReport
from datahub.metadata.schema_classes import (
    DatasetLineageTypeClass,
    TimeTypeClass,
    UpstreamLineageClass,
)
from datahub.sql_parsing.sql_parsing_aggregator import SqlParsingAggregator
from tests.unit.conftest import as_mock
from tests.unit.sql_test_helpers import FakeConnection


def _tables_conn(
    rows: Iterable[Tuple[str, str, Optional[str], Optional[str]]],
) -> FakeConnection:
    """A connection whose system.tables lists ``(database, name, comment, properties)``;
    names starting with ``v_`` are views."""
    return FakeConnection(
        {
            "system.tables": [
                SimpleNamespace(
                    database=db,
                    table_name=name,
                    comment=comment,
                    properties=props,
                    relkind="v" if name.startswith("v_") else "r",
                    relname=name,
                )
                for db, name, comment, props in rows
            ]
        }
    )


@pytest.fixture
def dialect() -> ClickHouseDialect:
    return ClickHouseDialect()


def test_table_comment_carries_stringified_engine_properties(
    dialect: ClickHouseDialect,
) -> None:
    conn = _tables_conn(
        [
            ("db", "t1", "a comment", '{"engine": "MergeTree", "total_rows": 42}'),
            ("db", "t2", None, None),
        ]
    )
    assert dialect.get_table_comment(conn, "t1", schema="db") == {
        "text": "a comment",
        "properties": {"engine": "MergeTree", "total_rows": "42"},
    }
    assert dialect.get_table_comment(conn, "t2", schema="db") == {
        "text": None,
        "properties": {},
    }
    assert dialect.get_table_comment(conn, "missing", schema="db") == {"text": None}


def test_table_and_view_names_are_split_by_engine_and_scoped_to_schema(
    dialect: ClickHouseDialect,
) -> None:
    conn = _tables_conn(
        [
            ("db", "t", None, None),
            ("db", "v_1", None, None),
            ("other", "t2", None, None),
        ]
    )
    assert dialect.get_table_names(conn, schema="db") == ["t"]
    assert dialect.get_view_names(conn, schema="db") == ["v_1"]


@pytest.mark.parametrize(
    "spec, nullable, inner_type",
    [
        ("Nullable(Int32)", True, ch_types.Int32),
        ("LowCardinality(String)", False, ch_types.String),
        ("LowCardinality(Nullable(String))", True, ch_types.String),
    ],
)
def test_column_info_unwraps_nullable_and_low_cardinality(
    dialect: ClickHouseDialect, spec: str, nullable: bool, inner_type: type
) -> None:
    info = dialect._get_column_info("c", spec, "doc")
    assert info["nullable"] is nullable
    assert isinstance(info["type"], inner_type)
    assert info["full_type"] == spec
    assert info["comment"] == "doc"


@pytest.mark.parametrize(
    "spec",
    [
        "DateTime",
        "DateTime('UTC')",
        "DateTime64(3)",
        "DateTime64(3, 'UTC')",
        "Nullable(DateTime64(6, 'Europe/Berlin'))",
        "LowCardinality(Nullable(DateTime('UTC')))",
    ],
)
def test_datetime_columns_map_to_time_type(
    dialect: ClickHouseDialect, spec: str
) -> None:
    """A timezone argument must not cost the column its type: DateTime64(p, 'tz')
    used to fail in the type constructor and fall back to NullType."""
    info = dialect._get_column_info("c", spec, None)
    field_type = get_column_type(SQLSourceReport(), "db.t", info["type"])
    assert isinstance(field_type.type, TimeTypeClass)
    assert info["full_type"] == spec


def test_unparseable_column_type_degrades_to_null_type(
    dialect: ClickHouseDialect,
) -> None:
    """A type the driver cannot parse must not drop the column: it is kept
    with NullType and its native spelling preserved in ``full_type``."""
    with patch.object(
        ClickHouseDialect, "_get_column_type", side_effect=TypeError("nested")
    ):
        info = dialect._get_column_info("c", "Map(String, Array(Tuple(a Int8)))", None)
    assert isinstance(info["type"], sqltypes.NullType)
    assert info["full_type"] == "Map(String, Array(Tuple(a Int8)))"


def test_columns_for_a_schema_come_from_one_batched_system_columns_read(
    dialect: ClickHouseDialect,
) -> None:
    def col(db: str, table: str, name: str, type_: str) -> SimpleNamespace:
        return SimpleNamespace(
            database=db, table_name=table, name=name, type=type_, comment=""
        )

    conn = FakeConnection(
        {
            "system.columns": [
                col("db", "t", "id", "UInt64"),
                col("db", "t", "name", "Nullable(String)"),
                col("db", "other", "x", "UInt8"),
            ]
        }
    )
    columns = dialect.get_columns(conn, "t", schema="db")
    assert [(c["name"], c["nullable"]) for c in columns] == [
        ("id", False),
        ("name", True),
    ]


def test_view_definition_is_empty_when_the_relation_is_not_a_view(
    dialect: ClickHouseDialect,
) -> None:
    present = FakeConnection({"system.tables": [("CREATE VIEW db.v AS SELECT 1",)]})
    absent = FakeConnection({"system.tables": []})
    assert (
        dialect.get_view_definition(present, "v", schema="db")
        == "CREATE VIEW db.v AS SELECT 1"
    )
    assert dialect.get_view_definition(absent, "t", schema="db") == ""


# --- materialized views -----------------------------------------------------


def _source(**config_kwargs: object) -> ClickHouseSource:
    config = ClickHouseConfig.model_validate(
        {"host_port": "localhost:8123", "include_table_lineage": False, **config_kwargs}
    )
    return ClickHouseSource(config, PipelineContext(run_id="test"))


def _source_with_mock_aggregator() -> ClickHouseSource:
    source = _source()
    source.aggregator = create_autospec(SqlParsingAggregator, instance=True)
    return source


def _urn(name: str) -> str:
    return make_dataset_urn("clickhouse", name, "PROD")


def test_materialized_view_with_to_clause_registers_source_lineage_for_both_targets() -> (
    None
):
    """A ``CREATE MATERIALIZED VIEW ... TO target`` writes into ``target``, so
    the SELECT's lineage must be registered for the target table as well as for
    the view itself, or the table that actually holds the rows has no upstream."""
    source = _source_with_mock_aggregator()
    definition = "CREATE MATERIALIZED VIEW db.mv TO db.target AS SELECT id FROM db.src"
    source._add_view_to_aggregator(_urn("db.mv"), definition, "db", None)

    registered = [
        call.kwargs["view_urn"]
        for call in as_mock(source.aggregator).add_view_definition.call_args_list
    ]
    assert registered == [_urn("db.mv"), _urn("db.target")]


def test_unqualified_to_target_resolves_against_the_default_database() -> None:
    source = _source()
    assert source._extract_to_table_urn(
        _urn("db.mv"), "create materialized view mv to target as select 1", "db"
    ) == _urn("db.target")
    assert (
        source._extract_to_table_urn(_urn("db.v"), "CREATE VIEW v AS SELECT 1", "db")
        is None
    )


def test_to_target_parse_error_keeps_the_view() -> None:
    source = _source_with_mock_aggregator()
    with patch.object(clickhouse, "parse_statement", side_effect=ValueError("boom")):
        source._add_view_to_aggregator(
            _urn("db.mv"),
            "CREATE MATERIALIZED VIEW db.mv TO db.t AS SELECT 1",
            "db",
            None,
        )

    assert source.report.num_mv_to_target_parse_errors == 1
    registered = as_mock(source.aggregator).add_view_definition.call_args_list
    assert [c.kwargs["view_urn"] for c in registered] == [_urn("db.mv")]


@pytest.mark.parametrize(
    "target, expected",
    [
        ("db.`target`", "db.target"),
        ("`db`.`target`", "db.target"),
        ('"db"."target"', "db.target"),
        ("db.`target-as-of (1)`", "db.target-as-of (1)"),
        ("other.target", "other.target"),
        ("`other`.`target`", "other.target"),
    ],
)
def test_to_target_is_unquoted_and_keeps_its_database(
    target: str, expected: str
) -> None:
    source = _source()
    definition = f"CREATE MATERIALIZED VIEW db.mv TO {target} AS SELECT 1"
    assert source._extract_to_table_urn(_urn("db.mv"), definition, "db") == _urn(
        expected
    )


@pytest.mark.parametrize(
    "view_header",
    [
        "db.mv",
        "db.`events-as-of`",
        "`engine`.`as`",
        "db.populate",
        "db.mv REFRESH EVERY 1 HOUR APPEND",
    ],
)
def test_to_target_follows_the_view_header(view_header: str) -> None:
    definition = (
        f"CREATE MATERIALIZED VIEW {view_header} TO db.target (`d` Date) AS SELECT 1"
    )
    assert _source()._extract_to_table_urn(_urn("db.mv"), definition, "db") == _urn(
        "db.target"
    )


@pytest.mark.parametrize(
    "definition",
    [
        "CREATE MATERIALIZED VIEW db.mv ENGINE = MergeTree ORDER BY d "
        "TTL d + INTERVAL 1 DAY TO VOLUME 'cold' AS SELECT d FROM db.src",
        "CREATE MATERIALIZED VIEW db.mv (`d` Date) ENGINE = MergeTree ORDER BY d "
        "AS SELECT d FROM db.src WHERE note = 'moved to archive'",
    ],
)
def test_to_outside_the_view_header_is_not_a_target(definition: str) -> None:
    assert _source()._extract_to_table_urn(_urn("db.mv"), definition, "db") is None


def test_unparseable_materialized_view_has_no_to_target() -> None:
    definition = "CREATE MATERIALIZED VIEW db.mv TO db.target AS SELECT FROM WHERE ((("
    assert _source()._extract_to_table_urn(_urn("db.mv"), definition, "db") is None


def test_plain_views_register_once() -> None:
    source = _source_with_mock_aggregator()
    source._add_view_to_aggregator(
        _urn("db.v"), "CREATE VIEW db.v AS SELECT 1", "db", None
    )
    assert as_mock(source.aggregator).add_view_definition.call_count == 1


# --- view lineage from system.tables ---------------------------------------


def _lineage_row(target: str, source: str) -> Dict[str, str]:
    target_schema, target_table = target.split(".")
    source_schema, source_table = source.split(".")
    return {
        "target_schema": target_schema,
        "target_table": target_table,
        "source_schema": source_schema,
        "source_table": source_table,
    }


def _lineage_connection(
    all_tables: List[str], rows: List[Dict[str, str]]
) -> FakeConnection:
    """Answers the all-tables listing (``... AS table_name``) and, for anything
    else, the view-lineage query."""
    return FakeConnection(
        {
            "AS table_name": [
                {"database": t.split(".")[0], "table_name": t.split(".")[1]}
                for t in all_tables
            ],
            "": rows,
        }
    )


def _view_lineage_source(
    monkeypatch: pytest.MonkeyPatch,
    all_tables: List[str],
    rows: List[Dict[str, str]],
    **config_kwargs: object,
) -> ClickHouseSource:
    engine = MagicMock()
    engine.connect.return_value = _lineage_connection(all_tables, rows)
    monkeypatch.setattr(clickhouse, "create_engine", lambda *a, **k: engine)
    return _source(
        include_table_lineage=True,
        include_tables=False,
        include_materialized_views=False,
        **config_kwargs,
    )


def test_view_lineage_map_merges_upstreams_and_drops_vanished_sources(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Upstreams that are no longer in the all-tables listing (dropped between
    the two catalog reads) must not become dangling lineage edges."""
    source = _view_lineage_source(
        monkeypatch,
        all_tables=["db.src", "db.src2", "db.v"],
        rows=[
            _lineage_row("db.v", "db.src"),
            _lineage_row("db.v", "db.src2"),
            _lineage_row("db.v", "db.dropped_meanwhile"),
        ],
    )
    mcp = source.get_lineage_mcp(_urn("db.v"))
    assert mcp is not None
    assert isinstance(mcp.aspect, UpstreamLineageClass)
    upstreams = mcp.aspect.upstreams
    assert {u.dataset for u in upstreams} == {_urn("db.src"), _urn("db.src2")}
    assert {u.type for u in upstreams} == {DatasetLineageTypeClass.VIEW}
    assert source.get_lineage_mcp(_urn("db.src")) is None


def test_view_lineage_respects_table_pattern(monkeypatch: pytest.MonkeyPatch) -> None:
    source = _view_lineage_source(
        monkeypatch,
        all_tables=["db.src", "db.v", "db.denied_v"],
        rows=[_lineage_row("db.v", "db.src"), _lineage_row("db.denied_v", "db.src")],
        table_pattern={"deny": ["^db\\.denied_.*"]},
    )
    assert source.get_lineage_mcp(_urn("db.v")) is not None
    assert source.get_lineage_mcp(_urn("db.denied_v")) is None


def test_lineage_query_failure_leaves_lineage_empty_instead_of_failing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    engine = MagicMock()
    engine.connect.side_effect = [
        _lineage_connection(["db.v"], []),  # the all-tables read succeeds
        RuntimeError("query_log too large"),  # the lineage read does not
    ]
    monkeypatch.setattr(clickhouse, "create_engine", lambda *a, **k: engine)
    source = _source(
        include_table_lineage=True,
        include_tables=False,
        include_materialized_views=False,
    )
    assert source.get_lineage_mcp(_urn("db.v")) is None
