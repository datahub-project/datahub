"""How resolvers are wired to the version decision: the provider's bulk preload
and the aggregator's report."""

from typing import Iterator
from unittest.mock import patch

import pytest

from datahub.ingestion.graph.client import DatahubClientConfig, DataHubGraph
from datahub.sql_parsing._models import _TableName
from datahub.sql_parsing.schema_resolver_provider import (
    SchemaResolverProvider,
    provide_schema_resolver,
)
from datahub.sql_parsing.sql_parsing_aggregator import SqlParsingAggregator
from datahub.utilities.server_config_util import RestServiceConfig

_ENV_VAR = "DATAHUB_SCHEMA_RESOLVER_LOOKUP_V2"


@pytest.fixture(autouse=True)
def _flag_unset(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(_ENV_VAR, raising=False)


def _urn(name: str) -> str:
    return f"urn:li:dataset:(urn:li:dataPlatform:snowflake,{name},PROD)"


def _table(name: str) -> _TableName:
    database, db_schema, table = name.split(".")
    return _TableName(database=database, db_schema=db_schema, table=table)


def _graph(version: str = "v1.8.0") -> DataHubGraph:
    with patch("datahub.emitter.rest_emitter.DataHubRestEmitter.test_connection"):
        graph = DataHubGraph(DatahubClientConfig(server="http://fake-domain.local"))
    graph._server_config = RestServiceConfig(
        raw_config={"versions": {"acryldata/datahub": {"version": version}}}
    )
    return graph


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
    graph = _graph("v1.8.0" if ready else "v1.7.0")
    customers_schema = {"fields": [{"fieldPath": "id", "nativeDataType": "INT"}]}
    customers = (_urn("db.s.customers"), customers_schema)
    rows = [(_urn("db.s.ORDERS"), None), customers]
    with patch.object(graph, "_bulk_fetch_dataset_schemas", return_value=iter(rows)):
        resolver = SchemaResolverProvider(graph=graph).get(
            platform="snowflake", platform_instance=None, env="PROD"
        )

    assert resolver.graph is None
    # v1 ignores the schemaless ORDERS, so it answers with the miss URN.
    expected = _urn("db.s.ORDERS") if ready else _urn("db.s.orders")
    assert resolver.resolve_table(_table("db.s.Orders")) == (expected, None)
    assert resolver.resolve_table(_table("db.s.customers")) == (
        _urn("db.s.customers"),
        {"id": "INT"},
    )


@pytest.mark.usefixtures("_clear_provider_cache")
def test_provider_in_shadow_keeps_schemaless_datasets_out_of_v1(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(_ENV_VAR, "shadow")
    graph = _graph()
    with patch.object(
        graph,
        "_bulk_fetch_dataset_schemas",
        return_value=iter([(_urn("db.s.ORDERS"), None)]),
    ):
        resolver = SchemaResolverProvider(graph=graph).get(
            platform="snowflake", platform_instance=None, env="PROD"
        )

    # Not even as a None entry: shadow must not grow v1's cache.
    assert _urn("db.s.ORDERS") not in resolver._schema_cache
    # v1 never saw the schemaless ORDERS and answers with the miss URN; v2,
    # running alongside, picks it.
    assert resolver.resolve_table(_table("db.s.Orders")) == (_urn("db.s.orders"), None)
    assert resolver.report.v2_rule_counts == {"only_casing": 1}


def test_aggregator_report_carries_the_resolver_report(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(_ENV_VAR, "true")
    aggregator = SqlParsingAggregator(
        platform="snowflake",
        generate_lineage=True,
        generate_queries=False,
        generate_usage_statistics=False,
        generate_operations=False,
    )
    assert aggregator.report.schema_resolver is aggregator._schema_resolver.report
    assert aggregator.report.as_obj()["schema_resolver"]["lookup_version"] == "v2"
    aggregator.close()
