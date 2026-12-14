import threading
import time
from typing import Any, Dict, List, Optional, Tuple
from unittest.mock import patch

import pytest
from requests import HTTPError, Response

from datahub.configuration.env_vars import get_schema_resolver_v2_mode
from datahub.ingestion.graph.client import DatahubClientConfig, DataHubGraph
from datahub.ingestion.graph.filters import dataset_key_filters
from datahub.metadata.schema_classes import (
    DataHubUpgradeResultClass,
    DataHubUpgradeStateClass,
)

_KEY = "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.s.orders,PROD)"
_MARKER_URN = "urn:li:dataHubUpgrade:dataset-aliases-v1"


def _graph() -> DataHubGraph:
    with patch("datahub.emitter.rest_emitter.DataHubRestEmitter.test_connection"):
        return DataHubGraph(DatahubClientConfig(server="http://fake-domain.local"))


def _marker(state: str) -> DataHubUpgradeResultClass:
    return DataHubUpgradeResultClass(timestampMs=0, state=state)


def _http_error(status: int) -> HTTPError:
    response = Response()
    response.status_code = status
    return HTTPError(f"{status} error", response=response)


@pytest.mark.parametrize(
    "value, mode",
    [
        (None, "off"),
        ("", "off"),
        ("false", "off"),
        ("no", "off"),
        ("on", "off"),
        ("yes", "off"),
        ("TRUE", "on"),
        ("1", "on"),
        ("shadow", "shadow"),
        ("Shadow", "shadow"),
    ],
)
def test_v2_mode_env_var(
    monkeypatch: pytest.MonkeyPatch, value: Optional[str], mode: str
) -> None:
    if value is None:
        monkeypatch.delenv("DATAHUB_SCHEMA_RESOLVER_V2", raising=False)
    else:
        monkeypatch.setenv("DATAHUB_SCHEMA_RESOLVER_V2", value)
    assert get_schema_resolver_v2_mode() == mode


@pytest.mark.parametrize(
    "marker, ready",
    [
        (_marker(DataHubUpgradeStateClass.SUCCEEDED), True),
        (_marker(DataHubUpgradeStateClass.IN_PROGRESS), False),
        (None, False),
    ],
    ids=["succeeded", "in_progress", "absent"],
)
def test_dataset_aliases_ready_reads_the_backfill_marker(
    marker: Optional[DataHubUpgradeResultClass], ready: bool
) -> None:
    graph = _graph()
    with patch.object(graph, "get_aspect", return_value=marker) as get_aspect:
        assert graph.dataset_aliases_ready() is ready
        assert graph.dataset_aliases_ready() is ready
    assert get_aspect.call_count == 1
    assert get_aspect.call_args.args[0] == _MARKER_URN


@pytest.mark.parametrize(
    "error",
    [_http_error(403), _http_error(500), ConnectionError("refused")],
    ids=["403", "500", "connection"],
)
def test_a_failed_marker_read_raises_and_is_read_again(error: Exception) -> None:
    # A long-lived graph (actions, executor) recovers once GMS answers again.
    graph = _graph()
    with patch.object(
        graph,
        "get_aspect",
        side_effect=[error, _marker(DataHubUpgradeStateClass.SUCCEEDED)],
    ) as get_aspect:
        with pytest.raises(type(error)):
            graph.dataset_aliases_ready()
        assert graph.dataset_aliases_ready()
        assert graph.dataset_aliases_ready()
    assert get_aspect.call_count == 2


def test_the_marker_is_read_once_per_graph_across_threads() -> None:
    graph = _graph()
    results: List[bool] = []

    def slow_read(*args: object) -> DataHubUpgradeResultClass:
        # Long enough that every thread arrives while the first read is in flight.
        time.sleep(0.2)
        return _marker(DataHubUpgradeStateClass.SUCCEEDED)

    with patch.object(graph, "get_aspect", side_effect=slow_read) as get_aspect:
        threads = [
            threading.Thread(
                target=lambda: results.append(graph.dataset_aliases_ready())
            )
            for _ in range(16)
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=30)
    assert results == [True] * 16
    assert get_aspect.call_count == 1


_SCHEMA = {"fields": [{"fieldPath": "a", "nativeDataType": "INT"}]}
_ENTITIES = [
    {"urn": "urn:with-schema", "schemaMetadata": _SCHEMA},
    {"urn": "urn:schemaless", "schemaMetadata": None},
]


@pytest.mark.parametrize("include_schemaless", [False, True])
def test_bulk_fetch_yields_schemaless_datasets_only_when_asked(
    include_schemaless: bool,
) -> None:
    graph = _graph()
    with patch.object(graph, "_scroll_across_entities", return_value=iter(_ENTITIES)):
        results = list(
            graph._bulk_fetch_schema_info_by_filter(
                platform="snowflake", include_schemaless=include_schemaless
            )
        )
    expected: List[Tuple[str, Optional[Dict[str, Any]]]] = [
        ("urn:with-schema", _SCHEMA)
    ]
    if include_schemaless:
        expected.append(("urn:schemaless", None))
    assert results == expected


def test_bulk_fetch_matches_the_key_on_the_alias_or_the_urn() -> None:
    graph = _graph()
    with patch.object(
        graph, "_scroll_across_entities", return_value=iter([])
    ) as scroll:
        list(
            graph._bulk_fetch_schema_info_by_filter(
                platform="snowflake", extra_or_filters=dataset_key_filters(_KEY)
            )
        )
    or_filters = scroll.call_args.args[1]["orFilters"]
    key_rules = sorted(
        (rule["field"], tuple(rule["values"]))
        for branch in or_filters
        for rule in branch["and"]
        if rule["field"] in ("lowercasedUrn", "urn")
    )
    assert key_rules == [("lowercasedUrn", (_KEY,)), ("urn", (_KEY,))]
    # Each branch still carries the platform filter.
    for branch in or_filters:
        assert any(rule["field"] == "platform.keyword" for rule in branch["and"]), (
            branch
        )
