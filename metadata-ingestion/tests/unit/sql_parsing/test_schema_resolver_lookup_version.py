import logging
from typing import Iterator, Type
from unittest.mock import patch

import pytest

from datahub.ingestion.graph.client import DataHubGraph
from datahub.ingestion.graph.config import DatahubClientConfig
from datahub.ingestion.source.dbt.dbt_common import _TwoTierSchemaResolver
from datahub.ingestion.source.dremio.dremio_naming import (
    DbtDremioSchemaResolver,
    DremioSchemaResolver,
)
from datahub.sql_parsing._models import _TableName
from datahub.sql_parsing.schema_resolver import SchemaResolver, SchemaResolverReport
from datahub.sql_parsing.schema_resolver_provider import (
    _warn_gms_without_dataset_aliases,
    lookup_version_for,
    make_schema_resolver,
)
from datahub.utilities.server_config_util import RestServiceConfig

_ENV_VAR = "DATAHUB_SCHEMA_RESOLVER_LOOKUP_V2"
_PROVIDER_LOGGER = "datahub.sql_parsing.schema_resolver_provider"


@pytest.fixture(autouse=True)
def _flag_unset(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    monkeypatch.delenv(_ENV_VAR, raising=False)
    _warn_gms_without_dataset_aliases.cache_clear()
    yield


def _graph(version: str = "v1.8.0", server_env: str = "core") -> DataHubGraph:
    with patch("datahub.emitter.rest_emitter.DataHubRestEmitter.test_connection"):
        graph = DataHubGraph(DatahubClientConfig(server="http://fake-domain.local"))
    graph._server_config = RestServiceConfig(
        raw_config={
            "versions": {"acryldata/datahub": {"version": version}},
            "datahub": {"serverEnv": server_env},
        }
    )
    return graph


_GMS_WITHOUT_ALIASES = [
    ("v1.7.0", "core"),
    ("v2.1.0", "cloud"),
    ("null", "core"),
    ("a1b2c3d", "core"),  # does not parse
]
_GMS_WITH_ALIASES = [("v1.8.0", "core"), ("v1.9.0rc1", "core"), ("v2.2.0", "cloud")]


@pytest.mark.parametrize("version, server_env", _GMS_WITHOUT_ALIASES)
@pytest.mark.parametrize("mode", ["true", "shadow"])
def test_gms_without_dataset_aliases_runs_v1_with_one_warning(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    mode: str,
    version: str,
    server_env: str,
) -> None:
    monkeypatch.setenv(_ENV_VAR, mode)
    graph = _graph(version, server_env)
    with caplog.at_level(logging.WARNING):
        for _ in range(3):
            assert (
                make_schema_resolver(platform="snowflake", graph=graph).lookup_version
                == "v1"
            )
    warnings = [r for r in caplog.records if r.name == _PROVIDER_LOGGER]
    assert len(warnings) == 1


@pytest.mark.parametrize("version, server_env", _GMS_WITH_ALIASES)
@pytest.mark.parametrize("mode, expected", [("true", "v2"), ("shadow", "shadow")])
def test_gms_with_dataset_aliases_runs_the_configured_version(
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
    expected: str,
    version: str,
    server_env: str,
) -> None:
    monkeypatch.setenv(_ENV_VAR, mode)
    graph = _graph(version, server_env)
    resolver = make_schema_resolver(platform="snowflake", graph=graph)
    assert lookup_version_for(graph) == resolver.lookup_version == expected


@pytest.mark.parametrize("mode", ["", "false", "off"])
def test_flag_off_never_reads_the_server_config(
    monkeypatch: pytest.MonkeyPatch, mode: str
) -> None:
    monkeypatch.setenv(_ENV_VAR, mode)
    graph = _graph()
    with patch.object(graph, "fetch_server_config") as fetch_server_config:
        resolver = make_schema_resolver(platform="snowflake", graph=graph)
        assert lookup_version_for(graph) == "v1"
    fetch_server_config.assert_not_called()
    assert resolver.lookup_version == "v1"


@pytest.mark.parametrize(
    "mode, expected", [("", "v1"), ("true", "v2"), ("shadow", "shadow")]
)
def test_no_graph_runs_the_configured_version(
    monkeypatch: pytest.MonkeyPatch, mode: str, expected: str
) -> None:
    # Without a graph nothing is searched, so the GMS version does not apply.
    monkeypatch.setenv(_ENV_VAR, mode)
    resolver = make_schema_resolver(platform="snowflake", graph=None)
    assert resolver.lookup_version == expected


@pytest.mark.parametrize("version, expected", [("v1.8.0", "v2"), ("v1.7.0", "v1")])
def test_detached_resolver_follows_the_graph_without_calling_it(
    monkeypatch: pytest.MonkeyPatch, version: str, expected: str
) -> None:
    monkeypatch.setenv(_ENV_VAR, "true")
    resolver = make_schema_resolver(
        platform="snowflake", graph=_graph(version), attach_graph=False
    )
    assert resolver.lookup_version == expected
    assert resolver.graph is None


def test_graph_client_resolver_without_its_graph_follows_the_marker(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(_ENV_VAR, "true")
    graph = _graph()
    with patch.object(
        graph,
        "get_aspect",
        return_value=DataHubUpgradeResultClass(
            timestampMs=0, state=DataHubUpgradeStateClass.SUCCEEDED
        ),
    ):
        resolver = graph._make_schema_resolver(
            platform="snowflake",
            platform_instance=None,
            env="PROD",
            include_graph=False,
        )
    assert resolver.lookup_version == "v2"
    assert resolver.graph is None


def test_direct_construction_runs_v1(monkeypatch: pytest.MonkeyPatch) -> None:
    # Only the factory decides a version; a resolver built directly stays on v1.
    monkeypatch.setenv(_ENV_VAR, "true")
    resolver = SchemaResolver(platform="snowflake", graph=_graph())
    assert resolver.lookup_version == "v1"


@pytest.mark.parametrize(
    "resolver_cls",
    [_TwoTierSchemaResolver, DremioSchemaResolver, DbtDremioSchemaResolver],
)
def test_factory_builds_each_subclass_passed_to_it(
    monkeypatch: pytest.MonkeyPatch, resolver_cls: Type[SchemaResolver]
) -> None:
    monkeypatch.setenv(_ENV_VAR, "true")
    resolver = make_schema_resolver(
        platform="snowflake", graph=_graph(), resolver_cls=resolver_cls
    )
    assert type(resolver) is resolver_cls
    assert resolver.lookup_version == "v2"


def test_factory_passes_its_arguments_on() -> None:
    report = SchemaResolverReport()
    resolver = make_schema_resolver(
        platform="snowflake",
        graph=None,
        platform_instance="Prod",
        env="DEV",
        report=report,
        keep_platform_instance_case=True,
    )
    assert resolver.report is report
    assert (
        resolver.get_urn_for_unresolved_table(
            _TableName(database="DB", db_schema="S", table="T")
        )
        == "urn:li:dataset:(urn:li:dataPlatform:snowflake,Prod.db.s.t,DEV)"
    )
