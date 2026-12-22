import gc
import logging
import weakref
from typing import Iterator, Optional, Type
from unittest.mock import patch

import pytest
from avro.errors import AvroTypeException
from requests import HTTPError, Response

from datahub.configuration.common import GraphError
from datahub.ingestion.graph.client import DataHubGraph
from datahub.ingestion.graph.config import DatahubClientConfig
from datahub.ingestion.source.dbt.dbt_common import _TwoTierSchemaResolver
from datahub.ingestion.source.dremio.dremio_naming import (
    DbtDremioSchemaResolver,
    DremioSchemaResolver,
)
from datahub.metadata.schema_classes import (
    DataHubUpgradeResultClass,
    DataHubUpgradeStateClass,
)
from datahub.sql_parsing._models import _TableName
from datahub.sql_parsing.schema_resolver import SchemaResolver, SchemaResolverReport
from datahub.sql_parsing.schema_resolver_provider import (
    lookup_version_for,
    make_schema_resolver,
)

_ENV_VAR = "DATAHUB_SCHEMA_RESOLVER_LOOKUP_V2"


@pytest.fixture(autouse=True)
def _flag_unset(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    monkeypatch.delenv(_ENV_VAR, raising=False)
    yield


def _graph() -> DataHubGraph:
    with patch("datahub.emitter.rest_emitter.DataHubRestEmitter.test_connection"):
        return DataHubGraph(DatahubClientConfig(server="http://fake-domain.local"))


def _http_error(status: int) -> HTTPError:
    response = Response()
    response.status_code = status
    return HTTPError(f"{status} error", response=response)


@pytest.mark.parametrize("mode", ["true", "shadow"])
def test_unfinished_backfill_runs_v1_with_one_warning(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, mode: str
) -> None:
    monkeypatch.setenv(_ENV_VAR, mode)
    graph = _graph()
    with (
        patch.object(graph, "get_aspect", return_value=None),
        caplog.at_level(logging.WARNING),
    ):
        for _ in range(3):
            assert (
                make_schema_resolver(platform="snowflake", graph=graph).lookup_version
                == "v1"
            )
    assert caplog.text.count("dataset-aliases-v1") == 1


@pytest.mark.parametrize("mode", ["", "false", "off"])
def test_flag_off_never_reads_the_marker(
    monkeypatch: pytest.MonkeyPatch, mode: str
) -> None:
    monkeypatch.setenv(_ENV_VAR, mode)
    graph = _graph()
    with patch.object(graph, "get_aspect") as get_aspect:
        resolver = make_schema_resolver(platform="snowflake", graph=graph)
        assert lookup_version_for(graph) == "v1"
    get_aspect.assert_not_called()
    assert resolver.lookup_version == "v1"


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
    with patch.object(graph, "get_aspect", return_value=marker) as get_aspect:
        resolver = make_schema_resolver(platform="snowflake", graph=graph)
        version = lookup_version_for(graph)
    if expected == "v2" and mode == "shadow":
        expected = "shadow"
    assert version == resolver.lookup_version == expected
    # Read once per graph, whatever it says.
    assert get_aspect.call_count == 1
    assert get_aspect.call_args.args[0] == "urn:li:dataHubUpgrade:dataset-aliases-v1"


@pytest.mark.parametrize(
    "error",
    [
        _http_error(401),
        _http_error(500),
        ConnectionError("refused"),
        AvroTypeException("Datum NEW_STATE cannot be parsed"),
    ],
    ids=["401", "500", "connection", "unknown_state"],
)
def test_unreadable_marker_fails_rather_than_falling_back(
    monkeypatch: pytest.MonkeyPatch, error: Exception
) -> None:
    monkeypatch.setenv(_ENV_VAR, "true")
    graph = _graph()
    with patch.object(graph, "get_aspect", side_effect=error) as get_aspect:
        for _ in range(2):
            with pytest.raises(GraphError, match="DATAHUB_SCHEMA_RESOLVER_LOOKUP_V2"):
                make_schema_resolver(platform="snowflake", graph=graph)
    # Every caller fails; none falls back to v1 on the cached answer of another.
    assert get_aspect.call_count == 2


@pytest.mark.parametrize("mode", ["true", "shadow"])
def test_a_token_refused_the_marker_runs_v1_and_reads_once(
    monkeypatch: pytest.MonkeyPatch, mode: str
) -> None:
    monkeypatch.setenv(_ENV_VAR, mode)
    graph = _graph()
    with patch.object(graph, "get_aspect", side_effect=_http_error(403)) as get_aspect:
        for _ in range(3):
            resolver = make_schema_resolver(platform="snowflake", graph=graph)
            assert resolver.lookup_version == "v1"
    assert get_aspect.call_count == 1


@pytest.mark.parametrize(
    "error",
    [
        _http_error(500),
        ConnectionError("refused"),
        AvroTypeException("Datum NEW_STATE cannot be parsed"),
    ],
    ids=["500", "connection", "unknown_state"],
)
def test_unreadable_marker_in_shadow_runs_v1_and_reads_once(
    monkeypatch: pytest.MonkeyPatch, error: Exception
) -> None:
    monkeypatch.setenv(_ENV_VAR, "shadow")
    graph = _graph()
    with patch.object(graph, "get_aspect", side_effect=error) as get_aspect:
        for _ in range(3):
            resolver = make_schema_resolver(platform="snowflake", graph=graph)
            assert resolver.lookup_version == "v1"
    assert get_aspect.call_count == 1


@pytest.mark.parametrize("mode", ["true", "shadow"])
def test_a_bug_reading_the_marker_propagates(
    monkeypatch: pytest.MonkeyPatch, mode: str
) -> None:
    monkeypatch.setenv(_ENV_VAR, mode)
    graph = _graph()
    with (
        patch.object(graph, "get_aspect", side_effect=AttributeError("bug")),
        pytest.raises(AttributeError),
    ):
        make_schema_resolver(platform="snowflake", graph=graph)


@pytest.mark.parametrize(
    "mode, expected", [("", "v1"), ("true", "v2"), ("shadow", "shadow")]
)
def test_no_graph_runs_the_configured_version(
    monkeypatch: pytest.MonkeyPatch, mode: str, expected: str
) -> None:
    # Without a graph nothing is searched, so there is no backfill to wait for.
    monkeypatch.setenv(_ENV_VAR, mode)
    resolver = make_schema_resolver(platform="snowflake", graph=None)
    assert resolver.lookup_version == expected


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
    graph = _graph()
    with patch.object(graph, "get_aspect") as get_aspect:
        resolver = SchemaResolver(platform="snowflake", graph=graph)
    get_aspect.assert_not_called()
    assert resolver.lookup_version == "v1"


@pytest.mark.parametrize(
    "resolver_cls",
    [_TwoTierSchemaResolver, DremioSchemaResolver, DbtDremioSchemaResolver],
)
def test_factory_builds_each_subclass_passed_to_it(
    monkeypatch: pytest.MonkeyPatch, resolver_cls: Type[SchemaResolver]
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
        resolver = make_schema_resolver(
            platform="snowflake", graph=graph, resolver_cls=resolver_cls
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


@pytest.mark.parametrize("mode", ["", "true"])
def test_a_dropped_graph_is_not_kept_alive(
    monkeypatch: pytest.MonkeyPatch, mode: str
) -> None:
    monkeypatch.setenv(_ENV_VAR, mode)
    graph = _graph()
    with patch.object(graph, "get_aspect", return_value=None):
        lookup_version_for(graph)
    graph.close()
    graph_ref = weakref.ref(graph)
    del graph
    gc.collect()
    assert graph_ref() is None
