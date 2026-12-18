import logging
from typing import Iterator, Optional
from unittest.mock import patch

import pytest
from requests import HTTPError, Response

from datahub.configuration.common import GraphError
from datahub.ingestion.graph.client import DataHubGraph
from datahub.ingestion.graph.config import DatahubClientConfig
from datahub.metadata.schema_classes import (
    DataHubUpgradeResultClass,
    DataHubUpgradeStateClass,
)
from datahub.sql_parsing.schema_resolver import SchemaResolver
from datahub.sql_parsing.schema_resolver_provider import (
    make_schema_resolver,
    schema_resolver_marker_read_failed,
    schema_resolver_version,
    schema_resolver_version_used,
)
from datahub.utilities.urn_aliases.resolver import register_run_graph

_ENV_VAR = "DATAHUB_SCHEMA_RESOLVER_V2"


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
    assert resolver.version == "v1"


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
    assert version == resolver.version == expected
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
    assert resolver.version == "v1"


def test_no_graph_runs_v1(monkeypatch: pytest.MonkeyPatch) -> None:
    # Without a graph there is no marker to read and nothing to search.
    monkeypatch.setenv(_ENV_VAR, "true")
    resolver = make_schema_resolver(platform="snowflake", graph=None)
    assert resolver.version == "v1"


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
    assert resolver.version == expected
    assert resolver.graph is None


def test_direct_construction_runs_v1(monkeypatch: pytest.MonkeyPatch) -> None:
    # Only the factory decides a version; a resolver built directly stays on v1.
    monkeypatch.setenv(_ENV_VAR, "true")
    graph = _graph()
    with patch.object(graph, "get_aspect") as get_aspect:
        resolver = SchemaResolver(platform="snowflake", graph=graph)
    get_aspect.assert_not_called()
    assert resolver.version == "v1"


def test_factory_records_the_version_and_failed_reads(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(_ENV_VAR, "true")
    graph = _graph()
    with patch.object(graph, "get_aspect", side_effect=_http_error(500)):
        with pytest.raises(GraphError):
            make_schema_resolver(platform="snowflake", graph=graph)
    assert schema_resolver_marker_read_failed(graph)
    assert schema_resolver_version_used(graph) is None

    with patch.object(graph, "get_aspect", return_value=None):
        make_schema_resolver(platform="snowflake", graph=graph)
    assert schema_resolver_version_used(graph) == "v1"


def test_factory_builds_the_given_class(monkeypatch: pytest.MonkeyPatch) -> None:
    class _Custom(SchemaResolver):
        pass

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
            platform="snowflake", graph=graph, resolver_cls=_Custom
        )
    assert isinstance(resolver, _Custom)
    assert resolver.version == "v2"
