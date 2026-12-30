"""The aggregator treats all queries without a session ID as one session, whose temp
tables accumulate in a shared resolver. Repeated queries should reuse cached lineage,
but never lineage from before a table they read changed."""

from typing import Dict, Iterator, List, Optional, Tuple
from unittest.mock import MagicMock, patch

import pytest
from sqlglot.dialects.postgres import Postgres

from datahub.metadata.schema_classes import (
    NumberTypeClass,
    OtherSchemaClass,
    SchemaFieldClass,
    SchemaFieldDataTypeClass,
    SchemaMetadataClass,
    StatusClass,
    StringTypeClass,
)
from datahub.sql_parsing import sqlglot_lineage as sqlglot_lineage_module
from datahub.sql_parsing._models import _TableName
from datahub.sql_parsing.schema_resolver import (
    SchemaInfo,
    SchemaResolver,
    _SchemaResolverWithExtras,
)
from datahub.sql_parsing.sql_parsing_aggregator import (
    ObservedQuery,
    SqlParsingAggregator,
)
from datahub.sql_parsing.sqlglot_lineage import SqlParsingResult
from datahub.sql_parsing.sqlglot_utils import DialectOrStr

SELECT_STAR = "insert into my_db.my_schema.target select * from my_db.my_schema.src"
CREATE_TEMP = "create temporary table src as select {} from upstream"


def _urn(table: str) -> str:
    return f"urn:li:dataset:(urn:li:dataPlatform:redshift,my_db.my_schema.{table},PROD)"


@pytest.fixture
def lineage_calls() -> Iterator[MagicMock]:
    """Counts the uncached parse + lineage runs."""
    sqlglot_lineage_module._sqlglot_lineage_cached.cache_clear()
    with patch.object(
        sqlglot_lineage_module,
        "_sqlglot_lineage_inner",
        wraps=sqlglot_lineage_module._sqlglot_lineage_inner,
    ) as inner:
        yield inner


@pytest.fixture
def aggregator() -> Iterator[SqlParsingAggregator]:
    with SqlParsingAggregator(
        platform="redshift",
        generate_lineage=True,
        generate_usage_statistics=False,
        generate_operations=False,
    ) as aggregator:
        yield aggregator


def _observe(
    aggregator: SqlParsingAggregator,
    query: str,
    session_id: Optional[str] = None,
    default_schema: str = "my_schema",
) -> None:
    aggregator.add_observed_query(
        ObservedQuery(
            query=query,
            session_id=session_id,
            default_db="my_db",
            default_schema=default_schema,
        )
    )


def _schema_metadata(table: str, columns: List[str]) -> SchemaMetadataClass:
    return SchemaMetadataClass(
        schemaName=table,
        platform="urn:li:dataPlatform:redshift",
        version=0,
        hash="",
        platformSchema=OtherSchemaClass(rawSchema=""),
        fields=[
            SchemaFieldClass(
                fieldPath=column,
                nativeDataType="int",
                type=SchemaFieldDataTypeClass(type=NumberTypeClass()),
            )
            for column in columns
        ],
    )


def _register(aggregator: SqlParsingAggregator, table: str, columns: List[str]) -> None:
    aggregator.register_schema(_urn(table), _schema_metadata(table, columns))


def _column_lineage(
    aggregator: SqlParsingAggregator, downstream: str
) -> Dict[str, List[str]]:
    """{downstream column: upstream columns} of the last query that wrote `downstream`."""
    query_ids = aggregator._lineage_map[_urn(downstream)]
    query = aggregator._query_map[list(query_ids)[-1]]
    return {
        info.downstream.column: [upstream.column for upstream in info.upstreams]
        for info in query.column_lineage
    }


def test_repeated_query_without_session_is_parsed_once(
    aggregator: SqlParsingAggregator, lineage_calls: MagicMock
) -> None:
    _register(aggregator, "src", ["a", "b"])

    _observe(aggregator, SELECT_STAR)
    _observe(aggregator, SELECT_STAR)

    assert lineage_calls.call_count == 1
    assert _column_lineage(aggregator, "target") == {"a": ["a"], "b": ["b"]}


def test_recreating_same_temp_table_keeps_cache(
    aggregator: SqlParsingAggregator, lineage_calls: MagicMock
) -> None:
    for _ in range(2):
        _observe(aggregator, CREATE_TEMP.format("a, b"))
        _observe(aggregator, SELECT_STAR)
    # The first CREATE was parsed before its own temp table existed, so only its
    # repeat is parsed again.
    assert lineage_calls.call_count == 3

    _observe(aggregator, CREATE_TEMP.format("a, b"))
    _observe(aggregator, SELECT_STAR)
    assert lineage_calls.call_count == 3


@pytest.mark.parametrize("columns", [["c"], ["b", "a"]], ids=["columns", "order"])
def test_changed_temp_table_is_not_served_from_cache(
    aggregator: SqlParsingAggregator, lineage_calls: MagicMock, columns: List[str]
) -> None:
    _observe(aggregator, CREATE_TEMP.format("a, b"))
    _observe(aggregator, SELECT_STAR)
    assert list(_column_lineage(aggregator, "target")) == ["a", "b"]

    _observe(aggregator, CREATE_TEMP.format(", ".join(columns)))
    _observe(aggregator, SELECT_STAR)

    assert list(_column_lineage(aggregator, "target")) == columns


def test_schema_registered_between_queries_is_used(
    aggregator: SqlParsingAggregator, lineage_calls: MagicMock
) -> None:
    _register(aggregator, "src", ["a"])
    _observe(aggregator, SELECT_STAR)
    _register(aggregator, "src", ["a", "b"])
    _observe(aggregator, SELECT_STAR)

    assert _column_lineage(aggregator, "target") == {"a": ["a"], "b": ["b"]}


def test_soft_deleted_schema_fetched_by_urn_is_used_in_shadow_mode(
    lineage_calls: MagicMock,
) -> None:
    def dataset(name: str) -> str:
        return f"urn:li:dataset:(urn:li:dataPlatform:snowflake,{name},PROD)"

    fetched = _schema_metadata("src", ["a"])
    graph = MagicMock()
    graph.get_entities.return_value = {}
    base = SchemaResolver(platform="snowflake", graph=graph, lookup_version="shadow")
    base.add_raw_schema_info(dataset("db.sc.src"), {"a": "int"})
    resolver = _SchemaResolverWithExtras(
        base_resolver=base, extra_schemas={}, cache_lineage=True
    )
    query = "select a from DB.SC.SRC"
    before = sqlglot_lineage_module.sqlglot_lineage(query, resolver)
    assert before.in_tables == [dataset("db.sc.src")]

    exact_urn = dataset("DB.SC.SRC")
    graph.get_entities.return_value = {
        exact_urn: {
            "schemaMetadata": (fetched, None),
            "status": (StatusClass(removed=True), None),
        }
    }
    # The lookup above stored a miss for this spelling; drop it so it is fetched.
    base._schema_cache.pop(exact_urn, None)
    base.resolve_urn(exact_urn)

    after = sqlglot_lineage_module.sqlglot_lineage(query, resolver)
    assert after.in_tables == [exact_urn]


def test_sessions_do_not_share_temp_table_lineage(
    aggregator: SqlParsingAggregator, lineage_calls: MagicMock
) -> None:
    for session_id, column in ((None, "a"), ("s1", "b"), ("s2", "c")):
        _observe(aggregator, CREATE_TEMP.format(column), session_id=session_id)
        _observe(aggregator, SELECT_STAR, session_id=session_id)
        assert _column_lineage(aggregator, "target") == {column: [column]}


def test_default_schema_is_part_of_the_cache_key(
    aggregator: SqlParsingAggregator, lineage_calls: MagicMock
) -> None:
    query = "insert into my_db.my_schema.target select a from src"
    upstreams = []
    for default_schema in ("my_schema", "other_schema"):
        _observe(aggregator, query, default_schema=default_schema)
        query_id = list(aggregator._lineage_map[_urn("target")])[-1]
        upstreams.append(aggregator._query_map[query_id].upstreams)

    assert upstreams[0] == [_urn("src")]
    assert upstreams[1] == [_urn("src").replace("my_schema", "other_schema")]


def _shared_resolver(platform: str) -> _SchemaResolverWithExtras:
    return _SchemaResolverWithExtras(
        base_resolver=SchemaResolver(platform=platform),
        extra_schemas={},
        cache_lineage=True,
    )


def test_dialect_settings_are_part_of_the_cache_key(lineage_calls: MagicMock) -> None:
    resolver = _shared_resolver("postgres")

    def output_column(dialect: DialectOrStr) -> str:
        result = sqlglot_lineage_module.sqlglot_lineage(
            "select MyCol from MyTable", resolver, override_dialect=dialect
        )
        assert result.column_lineage
        return result.column_lineage[0].downstream.column

    assert output_column(Postgres(normalization_strategy="lowercase")) == "mycol"
    assert output_column(Postgres(normalization_strategy="uppercase")) == "MYCOL"
    # A configured instance also compares equal to the dialect's name.
    assert output_column("postgres") == "mycol"

    calls = lineage_calls.call_count
    assert output_column(Postgres(normalization_strategy="uppercase")) == "MYCOL"
    assert lineage_calls.call_count == calls


def test_modifying_a_result_does_not_change_the_cache(lineage_calls: MagicMock) -> None:
    resolver = _shared_resolver("redshift")
    query = (
        "create table my_db.my_schema.target as select s.a::int as a "
        "from my_db.my_schema.src s join my_db.my_schema.other o on s.id = o.id"
    )

    def parse() -> SqlParsingResult:
        return sqlglot_lineage_module.sqlglot_lineage(query, resolver)

    expected = sqlglot_lineage_module._sqlglot_lineage_nocache(query, resolver)
    lineage_calls.reset_mock()
    # The first result comes from the parse itself, the second from the cache.
    for _ in range(2):
        result = parse()
        assert result == expected
        assert result.column_lineage and result.joins
        column = result.column_lineage[0]
        assert column.downstream.column_type
        column.downstream.column_type.type = StringTypeClass()
        column.downstream.column = "changed"
        column.upstreams.clear()
        result.column_lineage.clear()
        result.joins[0].left_tables.clear()
        result.joins[0].right_tables.clear()
        result.joins[0].columns_involved.clear()
        result.joins.clear()
        result.in_tables.clear()
        result.out_tables.clear()
        result.query_type_props["kind"] = "changed"
        result.debug_info.confidence = -1

    assert parse() == expected
    assert lineage_calls.call_count == 1


def test_resolver_without_cache_version_is_not_cached(lineage_calls: MagicMock) -> None:
    class StructuralResolver:
        platform = "redshift"
        platform_instance = None

        def includes_temp_tables(self) -> bool:
            return True

        def resolve_table(self, table: _TableName) -> Tuple[str, Optional[SchemaInfo]]:
            return _urn(table.table), {"a": "int"}

    resolver = StructuralResolver()
    for _ in range(2):
        result = sqlglot_lineage_module.sqlglot_lineage(
            "select a from src",
            resolver,  # type: ignore[arg-type]
        )
        assert result.in_tables == [_urn("src")]
    assert lineage_calls.call_count == 2
