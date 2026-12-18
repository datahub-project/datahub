import logging
import threading
from typing import Callable, Dict, Iterator, List, Optional, Set, Tuple
from unittest.mock import MagicMock, patch

import pytest
from requests import HTTPError, Response

from datahub.configuration.common import GraphError
from datahub.ingestion.graph.client import DatahubClientConfig, DataHubGraph
from datahub.ingestion.graph.filters import RawSearchFilter
from datahub.ingestion.source.microstrategy.lineage import _EvictingSchemaResolver
from datahub.metadata.schema_classes import (
    DataHubUpgradeResultClass,
    DataHubUpgradeStateClass,
    NumberTypeClass,
    OtherSchemaClass,
    SchemaFieldClass,
    SchemaFieldDataTypeClass,
    SchemaMetadataClass,
)
from datahub.sql_parsing._models import _TableName
from datahub.sql_parsing.schema_resolver import (
    GraphQLSchemaMetadata,
    SchemaInfo,
    SchemaResolver,
    SchemaResolverReport,
    SchemaResolverVersion,
    _SchemaResolverWithExtras,
)
from datahub.sql_parsing.schema_resolver_provider import (
    SchemaResolverProvider,
    make_schema_resolver,
    provide_schema_resolver,
    schema_resolver_version,
)
from datahub.sql_parsing.sql_parsing_aggregator import SqlParsingAggregator
from datahub.sql_parsing.sqlglot_lineage import create_schema_resolver
from datahub.utilities.urn_aliases.resolver import register_run_graph
from datahub.utilities.urns.urn import lowercased_urn

_ENV_VAR = "DATAHUB_SCHEMA_RESOLVER_V2"


def _urn(name: str, platform: str = "snowflake") -> str:
    return f"urn:li:dataset:(urn:li:dataPlatform:{platform},{name},PROD)"


def _schema(column: str) -> GraphQLSchemaMetadata:
    return {"fields": [{"fieldPath": column, "nativeDataType": "INT"}]}


class _FakeGms:
    """Stored datasets, answering the casing search and the fetch by URN the way GMS
    does: the search skips soft-deleted datasets, the fetch by URN returns them."""

    def __init__(
        self,
        stored: Dict[str, Optional[str]],
        soft_deleted: Optional[Set[str]] = None,
    ) -> None:
        # {urn: column name, or None for a dataset without a schema}
        self.stored = stored
        self.soft_deleted = soft_deleted or set()
        self.searched_keys: List[str] = []
        self.fetched_urns: List[List[str]] = []
        self.search_error: Optional[BaseException] = None
        self.during_search: Callable[[str], object] = lambda key: None

    def graph(self) -> MagicMock:
        graph = MagicMock(spec=DataHubGraph)
        graph._bulk_fetch_dataset_schemas.side_effect = self.search
        graph.get_entities.side_effect = self.get_entities
        graph.get_aspect.side_effect = self.get_aspect
        return graph

    def search(
        self,
        *,
        extra_or_filters: RawSearchFilter,
    ) -> Iterator[Tuple[str, Optional[GraphQLSchemaMetadata]]]:
        conditions = [branch["and"][0] for branch in extra_or_filters]
        assert sorted(c["field"] for c in conditions) == ["lowercasedUrn", "urn"]
        values = conditions[0]["values"]
        assert isinstance(values, list)
        key = values[0]
        self.searched_keys.append(key)
        self.during_search(key)
        if self.search_error is not None:
            raise self.search_error
        matches = [
            (urn, _schema(column) if column else None)
            for urn, column in self.stored.items()
            if urn not in self.soft_deleted and lowercased_urn(urn) == key
        ]
        return iter(matches)

    def get_aspect(self, urn: str, aspect_type: type) -> Optional[SchemaMetadataClass]:
        self.fetched_urns.append([urn])
        column = self.stored.get(urn)
        return _schema_metadata(column) if column else None

    def get_entities(
        self, entity_name: str, urns: List[str], aspects: List[str], **kwargs: object
    ) -> Dict[str, Dict[str, Tuple[SchemaMetadataClass, None]]]:
        self.fetched_urns.append(list(urns))
        result = {}
        for urn in urns:
            column = self.stored.get(urn)
            if column:
                result[urn] = {"schemaMetadata": (_schema_metadata(column), None)}
        return result


def _schema_metadata(column: str) -> SchemaMetadataClass:
    return SchemaMetadataClass(
        schemaName="t",
        platform="urn:li:dataPlatform:snowflake",
        version=0,
        hash="",
        platformSchema=OtherSchemaClass(rawSchema=""),
        fields=[
            SchemaFieldClass(
                fieldPath=column,
                type=SchemaFieldDataTypeClass(type=NumberTypeClass()),
                nativeDataType="INT",
            )
        ],
    )


def _table(name: str) -> _TableName:
    database, db_schema, table = name.split(".")
    return _TableName(database=database, db_schema=db_schema, table=table)


def _v2_resolver(
    mode: str,
    gms: _FakeGms,
    platform: str = "snowflake",
    platform_instance: Optional[str] = None,
) -> SchemaResolver:
    """`lazy` searches GMS; `preloaded` is graph-less, with every stored dataset
    registered the way the provider's bulk load does."""
    if mode == "lazy":
        return SchemaResolver(
            platform=platform,
            platform_instance=platform_instance,
            graph=gms.graph(),
            version="v2",
        )
    resolver = SchemaResolver(
        platform=platform, platform_instance=platform_instance, version="v2"
    )
    for urn, column in gms.stored.items():
        if urn not in gms.soft_deleted:
            resolver.add_graphql_schema_metadata(
                urn, _schema(column) if column else None
            )
    return resolver


@pytest.fixture(autouse=True)
def _flag_unset(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(_ENV_VAR, raising=False)


# Section 7 examples: SQL says db.s.Orders on Snowflake.
# (stored, v1 urn name, v1 has schema, v2 urn name, v2 column, v2 rule)
_Section7Row = Tuple[Dict[str, Optional[str]], str, bool, str, Optional[str], str]
_SECTION_7_ROWS: List[_Section7Row] = [
    ({"ORDERS": "a"}, "db.s.orders", False, "db.s.ORDERS", "a", "only_casing"),
    ({"ORDERS": None}, "db.s.orders", False, "db.s.ORDERS", None, "only_casing"),
    (
        {"ORDERS": "a", "orders": None},
        "db.s.orders",
        False,
        "db.s.ORDERS",
        "a",
        "only_casing_with_schema",
    ),
    ({"orders": None}, "db.s.orders", False, "db.s.orders", None, "only_casing"),
    (
        {"Orders": None, "ORDERS": "a"},
        "db.s.orders",
        False,
        "db.s.ORDERS",
        "a",
        "only_casing_with_schema",
    ),
    (
        {"Orders": "a", "orders": "b"},
        "db.s.Orders",
        True,
        "db.s.Orders",
        "a",
        "exact_casing_with_schema",
    ),
    (
        {"ORDERS": "a", "orders": "b"},
        "db.s.orders",
        True,
        "db.s.orders",
        "b",
        "lowercase_casing",
    ),
    (
        {"ORDERS": "a", "OrDeRs": "b"},
        "db.s.orders",
        False,
        "db.s.orders",
        None,
        "no_casing_chosen",
    ),
    # Rule 4 keeps v1's schemaless lowercase casing over two casings with a schema.
    (
        {"ORDERS": "a", "OrDeRs": "b", "orders": None},
        "db.s.orders",
        False,
        "db.s.orders",
        None,
        "lowercase_casing",
    ),
]


def _gms_for(stored: Dict[str, Optional[str]]) -> _FakeGms:
    return _FakeGms({_urn(f"db.s.{table}"): column for table, column in stored.items()})


@pytest.mark.parametrize("mode", ["lazy", "preloaded"])
@pytest.mark.parametrize(
    "stored, v1_name, v1_has_schema, v2_name, v2_column, rule", _SECTION_7_ROWS
)
def test_section_7_v2_answers(
    mode: str,
    stored: Dict[str, Optional[str]],
    v1_name: str,
    v1_has_schema: bool,
    v2_name: str,
    v2_column: Optional[str],
    rule: str,
) -> None:
    v1 = SchemaResolver(platform="snowflake", graph=_gms_for(stored).graph())
    v1_urn, v1_schema = v1.resolve_table(_table("db.s.Orders"))
    assert v1.report.resolver_version == "v1"
    assert (v1_urn, v1_schema is not None) == (_urn(v1_name), v1_has_schema)

    resolver = _v2_resolver(mode, _gms_for(stored))
    urn, schema_info = resolver.resolve_table(_table("db.s.Orders"))
    assert urn == _urn(v2_name)
    assert schema_info == ({v2_column: "INT"} if v2_column else None)
    assert resolver.report.v2_rule_counts == {rule: 1}


@pytest.mark.parametrize("mode", ["lazy", "preloaded"])
def test_mixed_case_instance_resolves_to_the_registered_instance_casing(
    mode: str,
) -> None:
    gms = _FakeGms({_urn("Prod.db.s.t"): "a", _urn("Prod.DB.S.T"): "b"})
    v1 = SchemaResolver(
        platform="snowflake", platform_instance="Prod", graph=gms.graph()
    )
    v2 = _v2_resolver(mode, gms, platform_instance="Prod")

    v1_urn, _ = v1.resolve_table(_table("Db.S.t"))
    v2_urn, v2_schema = v2.resolve_table(_table("Db.S.t"))

    assert v1_urn == v2_urn == _urn("Prod.db.s.t")
    assert v2_schema == {"a": "INT"}
    assert v2.report.v2_rule_counts == {"lowercase_casing": 1}


@pytest.mark.parametrize("mode", ["lazy", "preloaded"])
def test_lowercase_casing_of_a_name_with_a_comma(mode: str) -> None:
    # A comma is stored as `%2C`; lowercasing the encoded name gives a key with `%2c`,
    # which is not the lowercase URN.
    gms = _FakeGms({_urn("prod.db.s.a%2Cb"): "a", _urn("PROD.db.s.A%2CB"): "b"})
    v1 = SchemaResolver(
        platform="snowflake", platform_instance="PROD", graph=gms.graph()
    )
    v2 = _v2_resolver(mode, gms, platform_instance="PROD")

    v1_urn, v1_schema = v1.resolve_table(_table("db.s.A,b"))
    v2_urn, v2_schema = v2.resolve_table(_table("db.s.A,b"))

    assert v1_urn == v2_urn == _urn("prod.db.s.a%2Cb")
    assert v1_schema == v2_schema == {"a": "INT"}
    assert v2.report.v2_rule_counts == {"lowercase_casing": 1}


@pytest.mark.parametrize("platform", ["snowflake", "bigquery"])
@pytest.mark.parametrize("mode", ["lazy", "preloaded"])
@pytest.mark.parametrize(
    "lowercased_instance_column, matches_v1",
    [
        # Both lowercase spellings have a schema; v1 takes the lowercased instance.
        ("a", False),
        # Only the recipe's instance spelling has a schema, as v1 also picks.
        (None, True),
    ],
)
def test_lowercase_casing_prefers_the_recipe_instance_spelling(
    platform: str,
    mode: str,
    lowercased_instance_column: Optional[str],
    matches_v1: bool,
) -> None:
    gms = _FakeGms(
        {
            _urn("prod.db.s.orders", platform): lowercased_instance_column,
            _urn("Prod.db.s.orders", platform): "b",
            _urn("Prod.db.s.ORDERS", platform): "c",
        }
    )
    v1 = SchemaResolver(platform=platform, platform_instance="Prod", graph=gms.graph())
    v2 = _v2_resolver(mode, gms, platform=platform, platform_instance="Prod")

    v1_answer = v1.resolve_table(_table("db.s.Orders"))
    v2_answer = v2.resolve_table(_table("db.s.Orders"))

    assert v2_answer == (_urn("Prod.db.s.orders", platform), {"b": "INT"})
    assert (v1_answer == v2_answer) == matches_v1
    assert v2.report.v2_rule_counts == {"lowercase_casing": 1}


@pytest.mark.parametrize("mode", ["lazy", "preloaded"])
def test_lowercase_casing_written_by_convert_urns_to_lowercase(mode: str) -> None:
    # `convert_urns_to_lowercase` lowercases the escaped name too: `%2c`, not `%2C`.
    gms = _FakeGms({_urn("db.s.a%2cb", "db2"): "a", _urn("db.s.A%2Cb", "db2"): None})
    resolver = _v2_resolver(mode, gms, platform="db2")

    urn, schema_info = resolver.resolve_table(_table("db.s.A,B"))

    assert urn == _urn("db.s.a%2cb", "db2")
    assert schema_info == {"a": "INT"}
    assert resolver.report.v2_rule_counts == {"lowercase_casing": 1}


@pytest.mark.parametrize("platform", ["bigquery", "db2"])
@pytest.mark.parametrize("mode", ["lazy", "preloaded"])
@pytest.mark.parametrize(
    "stored, expected_name, expected_column, rule",
    [
        # Another casing is another table: never picked.
        ({"ORDERS": "a"}, "p.d.Orders", None, "no_casing_chosen"),
        ({"orders": None}, "p.d.Orders", None, "no_casing_chosen"),
        ({"Orders": "a", "orders": "b"}, "p.d.Orders", "a", "exact_casing_with_schema"),
        ({"ORDERS": "a", "orders": "b"}, "p.d.orders", "b", "lowercase_casing"),
    ],
)
def test_case_sensitive_platforms_only_take_exact_or_lowercase(
    platform: str,
    mode: str,
    stored: Dict[str, Optional[str]],
    expected_name: str,
    expected_column: Optional[str],
    rule: str,
) -> None:
    gms = _FakeGms(
        {_urn(f"p.d.{table}", platform): column for table, column in stored.items()}
    )
    v1 = SchemaResolver(platform=platform, graph=gms.graph())
    v2 = _v2_resolver(mode, gms, platform=platform)

    v1_urn, v1_schema = v1.resolve_table(_table("p.d.Orders"))
    v2_urn, v2_schema = v2.resolve_table(_table("p.d.Orders"))

    assert v2_urn == v1_urn == _urn(expected_name, platform)
    assert (
        v2_schema
        == v1_schema
        == ({expected_column: "INT"} if expected_column else None)
    )
    assert v2.report.v2_rule_counts == {rule: 1}


def test_exact_registered_spelling_makes_no_gms_call() -> None:
    gms = _FakeGms({})
    resolver = _v2_resolver("lazy", gms)
    resolver.add_raw_schema_info(_urn("db.s.Orders"), {"a": "INT"})

    assert resolver.resolve_table(_table("db.s.Orders")) == (
        _urn("db.s.Orders"),
        {"a": "INT"},
    )
    assert gms.searched_keys == []
    assert gms.fetched_urns == []


def test_exact_spelling_without_a_schema_still_searches() -> None:
    # Rule 1 needs a schema; without one the search may find a casing that has it.
    gms = _gms_for({"ORDERS": "a"})
    resolver = _v2_resolver("lazy", gms)
    resolver.add_graphql_schema_metadata(_urn("db.s.Orders"), None)

    assert resolver.resolve_table(_table("db.s.Orders")) == (
        _urn("db.s.ORDERS"),
        {"a": "INT"},
    )
    assert gms.searched_keys == [_urn("db.s.orders")]
    assert resolver.report.v2_rule_counts == {"only_casing_with_schema": 1}


def test_one_search_per_key_whatever_the_sql_casing() -> None:
    gms = _gms_for({"ORDERS": "a"})
    resolver = _v2_resolver("lazy", gms)

    answers = {
        resolver.resolve_table(_table(name))[0]
        for name in ["db.s.Orders", "db.s.orders", "DB.S.ORDERS", "db.s.Orders"]
    }

    assert answers == {_urn("db.s.ORDERS")}
    assert gms.searched_keys == [_urn("db.s.orders")]
    assert gms.fetched_urns == []
    assert resolver.report.num_v2_searches == 1


def test_fetch_by_urn_does_not_add_a_casing() -> None:
    # The fetch by URN returns soft-deleted datasets; the search does not.
    gms = _FakeGms({_urn("db.s.ORDERS"): "a"}, soft_deleted={_urn("db.s.ORDERS")})
    resolver = _v2_resolver("lazy", gms)

    assert resolver.resolve_urn(_urn("db.s.ORDERS"))[1] == {"a": "INT"}
    urn, schema_info = resolver.resolve_table(_table("db.s.Orders"))

    assert (urn, schema_info) == (_urn("db.s.orders"), None)
    assert resolver.report.v2_rule_counts == {"no_casing_chosen": 1}


def test_v1_batch_fetch_in_shadow_does_not_add_a_casing() -> None:
    # v1's fetch by URN reaches the soft-deleted `orders`; v2 must still see ORDERS
    # alone. Shadow is only checked to answer what v1 answers, whatever that is.
    def gms() -> _FakeGms:
        stored = _gms_for({"ORDERS": "a", "orders": "b"})
        stored.soft_deleted = {_urn("db.s.orders")}
        return stored

    v1_answer = SchemaResolver(platform="snowflake", graph=gms().graph()).resolve_table(
        _table("db.s.Orders")
    )
    resolver = SchemaResolver(
        platform="snowflake", graph=gms().graph(), version="shadow"
    )

    assert resolver.resolve_table(_table("db.s.Orders")) == v1_answer
    assert resolver.report.v2_rule_counts == {"only_casing": 1}


def test_failed_search_is_counted_and_decided_on_registered_casings() -> None:
    gms = _FakeGms({_urn("db.s.orders"): "stored"})
    gms.search_error = ConnectionError("GMS down")
    resolver = _v2_resolver("lazy", gms)
    resolver.add_raw_schema_info(_urn("db.s.ORDERS"), {"registered": "INT"})

    first = resolver.resolve_table(_table("db.s.Orders"))
    second = resolver.resolve_table(_table("db.s.Orders"))

    assert first == second == (_urn("db.s.ORDERS"), {"registered": "INT"})
    assert gms.searched_keys == [_urn("db.s.orders")]
    assert resolver.report.num_v2_searches == 1
    assert resolver.report.num_v2_search_failures == 1


def test_errors_v1_does_not_catch_propagate_and_leave_the_key_unsearched() -> None:
    gms = _gms_for({"ORDERS": "a"})
    gms.search_error = RuntimeError("bug")
    resolver = _v2_resolver("lazy", gms)

    with pytest.raises(RuntimeError):
        resolver.resolve_table(_table("db.s.Orders"))
    gms.search_error = None

    assert resolver.resolve_table(_table("db.s.Orders"))[0] == _urn("db.s.ORDERS")
    assert len(gms.searched_keys) == 2


def test_registration_during_a_search_is_kept() -> None:
    gms = _gms_for({"ORDERS": "stored"})
    resolver = _v2_resolver("lazy", gms)
    # Registers while the search is in flight, as a worker thread would.

    def register(key: str) -> None:
        resolver.add_raw_schema_info(_urn("db.s.ORDERS"), {"registered": "INT"})
        resolver.add_raw_schema_info(_urn("db.s.OrDeRs"), {"other": "INT"})

    gms.during_search = register

    resolver.resolve_table(_table("db.s.Orders"))

    # Both registrations count as casings, so `Orders` is a tie; neither is
    # replaced by the search's schema, and the key is not searched again.
    assert resolver.resolve_table(_table("db.s.Orders")) == (_urn("db.s.orders"), None)
    assert resolver.resolve_urn(_urn("db.s.ORDERS"))[1] == {"registered": "INT"}
    assert gms.searched_keys == [_urn("db.s.orders")]


def test_registration_after_a_search_does_not_search_again() -> None:
    gms = _gms_for({"ORDERS": "a"})
    resolver = _v2_resolver("lazy", gms)
    resolver.resolve_table(_table("db.s.Orders"))

    resolver.add_raw_schema_info(_urn("db.s.OrDeRs"), {"b": "INT"})

    assert resolver.resolve_table(_table("db.s.OrDeRs")) == (
        _urn("db.s.OrDeRs"),
        {"b": "INT"},
    )
    assert resolver.resolve_table(_table("db.s.oRdErS"))[0] == _urn("db.s.orders")
    assert gms.searched_keys == [_urn("db.s.orders")]


def test_concurrent_searches_for_one_key_both_answer_correctly() -> None:
    gms = _gms_for({"ORDERS": "a"})
    resolver = _v2_resolver("lazy", gms)
    # Both threads are inside the search before either merges.
    barrier = threading.Barrier(2, timeout=10)
    gms.during_search = lambda key: barrier.wait()
    answers: List[Tuple[str, Optional[SchemaInfo]]] = []

    def resolve() -> None:
        answers.append(resolver.resolve_table(_table("db.s.Orders")))

    threads = [threading.Thread(target=resolve) for _ in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)

    # The barrier fails a thread that did not search, so both searches overlapped.
    assert answers == [(_urn("db.s.ORDERS"), {"a": "INT"})] * 2
    assert resolver._casings is not None
    assert resolver._casings[_urn("db.s.orders")]["urns"] == [_urn("db.s.ORDERS")]


def test_temp_tables_are_answered_before_any_search() -> None:
    gms = _FakeGms({})
    base = _v2_resolver("lazy", gms)
    resolver = _SchemaResolverWithExtras(
        base_resolver=base, extra_schemas={_urn("db.s.tmp"): {"a": "INT"}}
    )

    assert resolver.resolve_table(_table("db.s.tmp")) == (
        _urn("db.s.tmp"),
        {"a": "INT"},
    )
    assert gms.searched_keys == []


# --- shadow mode -----------------------------------------------------------


def _all_rows_gms() -> Tuple[_FakeGms, List[_TableName]]:
    stored: Dict[str, Optional[str]] = {}
    tables = []
    for i, (row, *_) in enumerate(_SECTION_7_ROWS):
        for table, column in row.items():
            stored[_urn(f"db.s{i}.{table}")] = column
        tables.append(_table(f"db.s{i}.Orders"))
    return _FakeGms(stored), tables


def test_search_schema_replaces_a_none_left_by_a_failed_fetch() -> None:
    gms = _gms_for({"orders": "a"})
    graph = gms.graph()
    # v1's batch fetch fails and caches None for each spelling it tried.
    graph.get_entities.side_effect = TimeoutError("timed out")
    resolver = SchemaResolver(platform="snowflake", graph=graph, version="shadow")

    resolver.resolve_table(_table("db.s.Orders"))

    # v2 answers with the search's schema; v1's cache keeps its None.
    assert resolver._resolve_table_v2(_table("db.s.Orders"))[:3] == (
        _urn("db.s.orders"),
        {"a": "INT"},
        "only_casing",
    )
    assert resolver.resolve_urn(_urn("db.s.orders"))[1] is None


def test_shadow_v2_error_keeps_v1_answer() -> None:
    v1_answer = SchemaResolver(
        platform="snowflake", graph=_gms_for({"orders": "a"}).graph()
    ).resolve_table(_table("db.s.Orders"))
    gms = _gms_for({"orders": "a"})
    gms.search_error = RuntimeError("bug")
    resolver = SchemaResolver(platform="snowflake", graph=gms.graph(), version="shadow")

    assert resolver.resolve_table(_table("db.s.Orders")) == v1_answer
    assert resolver.report.num_v2_errors == 1


def test_search_schema_replaces_a_none_left_by_a_failed_fetch_with_v2_on() -> None:
    gms = _gms_for({"orders": "a"})
    resolver = SchemaResolver(platform="snowflake", graph=gms.graph(), version="v2")
    # What a failed or empty fetch by URN leaves in the cache.
    resolver.add_schema_metadata_from_fetch(_urn("db.s.orders"), None)

    assert resolver.resolve_table(_table("db.s.Orders")) == (
        _urn("db.s.orders"),
        {"a": "INT"},
    )
    assert resolver.resolve_urn(_urn("db.s.orders"))[1] == {"a": "INT"}


def test_shadow_search_does_not_change_later_v1_answers() -> None:
    # v1 caches `orders` for the first query. The search also finds `ORDERS`; a
    # later `ORDERS` must still get v1's cached `orders`, with v1's GMS calls.
    tables = [_table("db.s.orders"), _table("db.s.ORDERS")]
    v1_gms = _gms_for({"ORDERS": "a", "orders": "b"})
    v1 = SchemaResolver(platform="snowflake", graph=v1_gms.graph())
    v1_answers = [v1.resolve_table(t) for t in tables]

    shadow_gms = _gms_for({"ORDERS": "a", "orders": "b"})
    shadow = SchemaResolver(
        platform="snowflake", graph=shadow_gms.graph(), version="shadow"
    )

    assert [shadow.resolve_table(t) for t in tables] == v1_answers
    assert shadow_gms.fetched_urns == v1_gms.fetched_urns
    assert shadow._resolve_table_v2(_table("db.s.ORDERS"))[:2] == (
        _urn("db.s.ORDERS"),
        {"a": "INT"},
    )


def test_shadow_returns_v1_answers_and_counts_gms_calls() -> None:
    v1_gms, tables = _all_rows_gms()
    v1 = SchemaResolver(platform="snowflake", graph=v1_gms.graph())
    v1_answers = [v1.resolve_table(t) for t in tables]

    shadow_gms, _ = _all_rows_gms()
    shadow = SchemaResolver(
        platform="snowflake", graph=shadow_gms.graph(), version="shadow"
    )
    shadow_answers = [shadow.resolve_table(t) for t in tables]

    assert shadow_answers == v1_answers
    assert shadow_gms.fetched_urns == v1_gms.fetched_urns
    # One search per key; v1's fetch by URN registers no casing to skip it.
    assert len(shadow_gms.searched_keys) == len(tables)
    report = shadow.report
    assert report.resolver_version == "shadow"
    assert report.num_v2_searches == len(tables)
    assert report.num_v2_search_failures == 0
    assert report.v2_rule_counts == {
        "exact_casing_with_schema": 1,
        "only_casing": 3,
        "only_casing_with_schema": 2,
        "lowercase_casing": 2,
        "no_casing_chosen": 1,
    }

    # A second pass is answered from cache: no new GMS call of either kind.
    calls = (len(shadow_gms.fetched_urns), len(shadow_gms.searched_keys))
    assert [shadow.resolve_table(t) for t in tables] == v1_answers
    assert (len(shadow_gms.fetched_urns), len(shadow_gms.searched_keys)) == calls


# SQL says db.s.Orders. (stored, soft-deleted, report field counted, or None)
@pytest.mark.parametrize(
    "stored, soft_deleted, counted",
    [
        ({"ORDERS": "a"}, set(), "v2_found_v1_missed"),
        ({"orders": "a"}, {"orders"}, "v1_found_v2_missed"),
        ({"orders": "a", "ORDERS": "b"}, {"orders"}, "v2_picked_other_dataset"),
        ({"orders": "a"}, set(), None),
        ({"orders": None}, set(), None),
        ({"ORDERS": "a", "OrDeRs": "b"}, set(), None),
    ],
)
def test_shadow_counts_how_v2_differs_from_v1_once_per_table(
    stored: Dict[str, Optional[str]], soft_deleted: Set[str], counted: Optional[str]
) -> None:
    gms = _FakeGms(
        {_urn(f"db.s.{table}"): column for table, column in stored.items()},
        soft_deleted={_urn(f"db.s.{table}") for table in soft_deleted},
    )
    resolver = SchemaResolver(platform="snowflake", graph=gms.graph(), version="shadow")

    for _ in range(2):
        resolver.resolve_table(_table("db.s.Orders"))

    report = resolver.report
    fields = ["v2_found_v1_missed", "v1_found_v2_missed", "v2_picked_other_dataset"]
    assert {f: getattr(report, f"num_{f}") for f in fields} == {
        f: int(f == counted) for f in fields
    }
    assert {f: len(getattr(report, f)) for f in fields} == {
        f: int(f == counted) for f in fields
    }


@pytest.mark.parametrize("version", ["v2", "shadow"])
def test_schemaless_casing_picked_over_one_with_a_schema_is_counted_once(
    version: SchemaResolverVersion,
) -> None:
    gms = _gms_for({"ORDERS": "a", "OrDeRs": "b", "orders": None})
    resolver = SchemaResolver(platform="snowflake", graph=gms.graph(), version=version)

    for _ in range(2):
        resolver.resolve_table(_table("db.s.Orders"))

    assert resolver.report.num_v2_picked_schemaless_over_schema == 1
    assert len(resolver.report.v2_picked_schemaless_over_schema) == 1


def test_schemaless_lowercase_casing_without_a_schema_elsewhere_is_not_counted() -> (
    None
):
    resolver = SchemaResolver(
        platform="snowflake",
        graph=_gms_for({"ORDERS": None, "orders": None}).graph(),
        version="v2",
    )

    resolver.resolve_table(_table("db.s.Orders"))

    assert resolver.report.num_v2_picked_schemaless_over_schema == 0


def test_shadow_does_not_count_a_table_whose_search_failed() -> None:
    # v1 finds `orders`; v2's search fails, so v2 misses only for lack of a search.
    gms = _gms_for({"orders": "a"})
    gms.search_error = TimeoutError("timed out")
    resolver = SchemaResolver(platform="snowflake", graph=gms.graph(), version="shadow")

    for _ in range(2):
        resolver.resolve_table(_table("db.s.Orders"))

    assert resolver.report.num_v2_search_failures == 1
    assert resolver.report.num_v1_found_v2_missed == 0


def test_shadow_counts_a_table_on_its_first_lookup_without_a_v2_error() -> None:
    gms = _gms_for({"ORDERS": "a"})
    gms.search_error = RuntimeError("bug")
    resolver = SchemaResolver(platform="snowflake", graph=gms.graph(), version="shadow")
    resolver.resolve_table(_table("db.s.Orders"))
    gms.search_error = None
    resolver.resolve_table(_table("db.s.Orders"))

    assert resolver.report.num_v2_errors == 1
    assert resolver.report.num_v2_found_v1_missed == 1


# --- marker ----------------------------------------------------------------


def _graph() -> DataHubGraph:
    with patch("datahub.emitter.rest_emitter.DataHubRestEmitter.test_connection"):
        return DataHubGraph(DatahubClientConfig(server="http://fake-domain.local"))


def _http_error(status: int) -> HTTPError:
    response = Response()
    response.status_code = status
    return HTTPError(f"{status} error", response=response)


@pytest.mark.parametrize("mode", ["true", "shadow"])
def test_unfinished_backfill_runs_v1_with_a_warning(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, mode: str
) -> None:
    monkeypatch.setenv(_ENV_VAR, mode)
    graph = _graph()
    with (
        patch.object(graph, "get_aspect", return_value=None),
        caplog.at_level(logging.WARNING),
    ):
        assert schema_resolver_version(graph) == "v1"
    assert "dataset-aliases-v1" in caplog.text


@pytest.mark.parametrize("mode", ["", "false", "off"])
def test_flag_off_never_reads_the_marker(
    monkeypatch: pytest.MonkeyPatch, mode: str
) -> None:
    monkeypatch.setenv(_ENV_VAR, mode)
    graph = _graph()
    with patch.object(graph, "get_aspect") as get_aspect:
        resolver = make_schema_resolver(platform="snowflake", graph=graph)
        assert schema_resolver_version(graph) == "v1"
    get_aspect.assert_not_called()
    assert resolver.report.resolver_version == "v1"


@pytest.mark.parametrize(
    "marker, expected",
    [
        (
            DataHubUpgradeResultClass(
                timestampMs=0, state=DataHubUpgradeStateClass.SUCCEEDED
            ),
            "v2",
        ),
        (
            DataHubUpgradeResultClass(
                timestampMs=0, state=DataHubUpgradeStateClass.IN_PROGRESS
            ),
            "v1",
        ),
        (None, "v1"),
    ],
    ids=["succeeded", "in_progress", "absent"],
)
@pytest.mark.parametrize("mode", ["true", "shadow"])
def test_readable_marker_states(
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
    marker: Optional[DataHubUpgradeResultClass],
    expected: str,
) -> None:
    monkeypatch.setenv(_ENV_VAR, mode)
    graph = _graph()
    # A pipeline's graph: the marker is read once for the run, whatever it says.
    register_run_graph(graph)
    with patch.object(graph, "get_aspect", return_value=marker) as get_aspect:
        resolver = make_schema_resolver(platform="snowflake", graph=graph)
        version = schema_resolver_version(graph)
    if expected == "v2" and mode == "shadow":
        expected = "shadow"
    assert version == resolver.report.resolver_version == expected
    assert get_aspect.call_count == 1
    assert get_aspect.call_args.args[0] == "urn:li:dataHubUpgrade:dataset-aliases-v1"


@pytest.mark.parametrize(
    "error",
    [_http_error(403), _http_error(500), ConnectionError("refused")],
    ids=["403", "500", "connection"],
)
def test_unreadable_marker_fails_rather_than_falling_back(
    monkeypatch: pytest.MonkeyPatch, error: Exception
) -> None:
    monkeypatch.setenv(_ENV_VAR, "true")
    graph = _graph()
    with patch.object(graph, "get_aspect", side_effect=error) as get_aspect:
        for _ in range(2):
            with pytest.raises(GraphError, match="DATAHUB_SCHEMA_RESOLVER_V2"):
                make_schema_resolver(platform="snowflake", graph=graph)
    # Every caller fails; none falls back to v1 on the cached answer of another.
    assert get_aspect.call_count == 2


@pytest.mark.parametrize(
    "error",
    [_http_error(500), ConnectionError("refused")],
    ids=["500", "connection"],
)
def test_unreadable_marker_in_shadow_runs_v1(
    monkeypatch: pytest.MonkeyPatch, error: Exception
) -> None:
    monkeypatch.setenv(_ENV_VAR, "shadow")
    graph = _graph()
    with patch.object(graph, "get_aspect", side_effect=error):
        resolver = make_schema_resolver(platform="snowflake", graph=graph)
        assert schema_resolver_version(graph) == "v1"
    assert resolver.report.resolver_version == "v1"


def test_no_graph_runs_v1(monkeypatch: pytest.MonkeyPatch) -> None:
    # Without a graph there is no marker to read and nothing to search.
    monkeypatch.setenv(_ENV_VAR, "true")
    resolver = make_schema_resolver(platform="snowflake", graph=None)
    assert resolver.report.resolver_version == "v1"


@pytest.mark.parametrize(
    "marker, expected",
    [
        (
            DataHubUpgradeResultClass(
                timestampMs=0, state=DataHubUpgradeStateClass.SUCCEEDED
            ),
            "v2",
        ),
        (None, "v1"),
    ],
    ids=["succeeded", "absent"],
)
def test_detached_resolver_follows_the_graph_without_calling_it(
    monkeypatch: pytest.MonkeyPatch,
    marker: Optional[DataHubUpgradeResultClass],
    expected: str,
) -> None:
    monkeypatch.setenv(_ENV_VAR, "true")
    graph = _graph()
    with patch.object(graph, "get_aspect", return_value=marker):
        resolver = make_schema_resolver(
            platform="snowflake", graph=graph, attach_graph=False
        )
    assert resolver.report.resolver_version == expected
    assert resolver.graph is None


def test_direct_construction_runs_v1(monkeypatch: pytest.MonkeyPatch) -> None:
    # Only the factory decides a version; a resolver built directly stays on v1.
    monkeypatch.setenv(_ENV_VAR, "true")
    graph = _graph()
    with patch.object(graph, "get_aspect") as get_aspect:
        resolver = SchemaResolver(platform="snowflake", graph=graph)
    get_aspect.assert_not_called()
    assert resolver.report.resolver_version == "v1"


def test_schema_unaware_resolver_follows_the_marker(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(_ENV_VAR, "true")
    graph = _graph()
    with patch.object(graph, "get_aspect", return_value=None):
        resolver = create_schema_resolver(
            platform="snowflake", env="PROD", graph=graph, schema_aware=False
        )
    assert resolver.graph is None
    assert resolver.report.resolver_version == "v1"


# --- MicroStrategy ---------------------------------------------------------


def test_microstrategy_retries_a_failed_key_search(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # A failed search is a failed lookup: evicted, then searched again.
    monkeypatch.setenv(_ENV_VAR, "true")
    gms = _gms_for({"ORDERS": "a"})
    gms.search_error = ConnectionError("GMS down")
    resolver = _EvictingSchemaResolver(
        platform="snowflake",
        platform_instance=None,
        env="PROD",
        graph=gms.graph(),
        report=SchemaResolverReport(),
        version="v2",
    )
    assert resolver.resolve_table(_table("db.s.Orders")) == (_urn("db.s.orders"), None)
    assert resolver.evict_failed_lookups() == [_urn("db.s.orders")]
    gms.search_error = None

    assert resolver.resolve_table(_table("db.s.Orders")) == (
        _urn("db.s.ORDERS"),
        {"a": "INT"},
    )
    assert gms.searched_keys == [_urn("db.s.orders")] * 2
    assert resolver.evict_failed_lookups() == []


def test_microstrategy_counts_a_table_once_its_retried_search_succeeds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(_ENV_VAR, "true")
    gms = _gms_for({"ORDERS": "a", "OrDeRs": "b", "orders": None})
    gms.search_error = ConnectionError("GMS down")
    resolver = _EvictingSchemaResolver(
        platform="snowflake",
        platform_instance=None,
        env="PROD",
        graph=gms.graph(),
        report=SchemaResolverReport(),
        version="v2",
    )
    resolver.resolve_table(_table("db.s.Orders"))
    resolver.evict_failed_lookups()
    gms.search_error = None

    resolver.resolve_table(_table("db.s.Orders"))

    assert resolver.report.num_v2_picked_schemaless_over_schema == 1


def test_microstrategy_shadow_search_failure_is_not_a_failed_lookup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(_ENV_VAR, "shadow")
    gms = _gms_for({"orders": "a"})
    gms.search_error = ConnectionError("GMS down")
    resolver = _EvictingSchemaResolver(
        platform="snowflake",
        platform_instance=None,
        env="PROD",
        graph=gms.graph(),
        report=SchemaResolverReport(),
        version="shadow",
    )
    assert resolver.resolve_table(_table("db.s.Orders")) == (
        _urn("db.s.orders"),
        {"a": "INT"},
    )
    assert resolver.report.num_v2_search_failures == 1
    assert resolver.evict_failed_lookups() == []


def test_microstrategy_does_not_retry_a_schemaless_search_result(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(_ENV_VAR, "true")
    gms = _gms_for({"ORDERS": None})
    resolver = _EvictingSchemaResolver(
        platform="snowflake",
        platform_instance=None,
        env="PROD",
        graph=gms.graph(),
        report=SchemaResolverReport(),
        version="v2",
    )
    assert resolver.resolve_table(_table("db.s.Orders")) == (_urn("db.s.ORDERS"), None)
    assert resolver.evict_failed_lookups() == []


# --- provider and aggregator -----------------------------------------------


@pytest.fixture
def _clear_provider_cache() -> Iterator[None]:
    provide_schema_resolver.cache_clear()
    yield
    provide_schema_resolver.cache_clear()


@pytest.mark.usefixtures("_clear_provider_cache")
@pytest.mark.parametrize("ready", [True, False])
def test_provider_loads_schemaless_datasets_only_for_v2(
    monkeypatch: pytest.MonkeyPatch, ready: bool
) -> None:
    monkeypatch.setenv(_ENV_VAR, "true")
    graph = _graph()
    rows = [(_urn("db.s.ORDERS"), None)]
    with (
        patch.object(
            graph,
            "get_aspect",
            return_value=DataHubUpgradeResultClass(
                timestampMs=0, state=DataHubUpgradeStateClass.SUCCEEDED
            )
            if ready
            else None,
        ),
        patch.object(
            graph, "_bulk_fetch_dataset_schemas", return_value=iter(rows)
        ) as every_dataset,
        patch.object(
            graph, "_bulk_fetch_schema_info_by_filter", return_value=iter([])
        ) as with_schema,
    ):
        resolver = SchemaResolverProvider(graph=graph).get(
            platform="snowflake", platform_instance=None, env="PROD"
        )

    assert every_dataset.called is ready
    assert with_schema.called is not ready
    assert resolver.graph is None
    if ready:
        assert resolver.resolve_table(_table("db.s.Orders")) == (
            _urn("db.s.ORDERS"),
            None,
        )
    else:
        assert resolver._casings is None


def test_aggregator_report_carries_the_resolver_report() -> None:
    aggregator = SqlParsingAggregator(
        platform="snowflake",
        generate_lineage=True,
        generate_queries=False,
        generate_usage_statistics=False,
        generate_operations=False,
    )
    assert aggregator.report.schema_resolver is aggregator._schema_resolver.report
    assert aggregator.report.as_obj()["schema_resolver"]["resolver_version"] == "v1"
    aggregator.close()


@pytest.mark.usefixtures("_clear_provider_cache")
def test_provider_fails_when_the_marker_is_unreadable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(_ENV_VAR, "true")
    graph = _graph()
    with (
        patch.object(graph, "get_aspect", side_effect=_http_error(500)),
        patch.object(graph, "_bulk_fetch_schema_info_by_filter") as bulk_fetch,
        pytest.raises(GraphError, match="DATAHUB_SCHEMA_RESOLVER_V2"),
    ):
        SchemaResolverProvider(graph=graph).get(
            platform="snowflake", platform_instance=None, env="PROD"
        )
    bulk_fetch.assert_not_called()


@pytest.mark.usefixtures("_clear_provider_cache")
def test_provider_in_shadow_loads_v1_when_the_marker_is_unreadable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(_ENV_VAR, "shadow")
    graph = _graph()
    with (
        patch.object(graph, "get_aspect", side_effect=_http_error(500)),
        patch.object(
            graph, "_bulk_fetch_schema_info_by_filter", return_value=iter([])
        ) as bulk_fetch,
    ):
        resolver = SchemaResolverProvider(graph=graph).get(
            platform="snowflake", platform_instance=None, env="PROD"
        )
    bulk_fetch.assert_called_once()
    assert resolver.report.resolver_version == "v1"
