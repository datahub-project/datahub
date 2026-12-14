from typing import Optional
from unittest.mock import MagicMock

import pytest
import requests

from datahub.ingestion.graph.client import DataHubGraph
from datahub.ingestion.graph.entity_versioning import is_version_snapshot_marker
from datahub.metadata.schema_classes import VersionPropertiesClass, VersionTagClass

HEAD = "urn:li:dataset:(urn:li:dataPlatform:hive,db.t,PROD)"
SNAPSHOT = "urn:li:dataset:(urn:li:dataPlatform:hive,db.t~v1,PROD)"
VERSION_SET = "urn:li:versionSet:(abc,dataset)"


def _graph(set_properties: Optional[dict]) -> MagicMock:
    graph = MagicMock(spec=DataHubGraph)
    graph.get_aspect.return_value = VersionPropertiesClass(
        versionSet=VERSION_SET,
        version=VersionTagClass(versionTag="HEAD"),
        sortId="AAAAAAAA",
    )
    aspects = (
        {}
        if set_properties is None
        else {"versionSetProperties": {"value": set_properties}}
    )
    graph.get_entity_raw.return_value = {"aspects": aspects}
    return graph


@pytest.mark.parametrize(
    ("set_properties", "expected"),
    [
        ({"head": HEAD, "latest": SNAPSHOT}, True),
        # No snapshot left: the server points latest back at HEAD.
        ({"head": HEAD, "latest": HEAD}, False),
        # An ordinary version set has no head.
        ({"latest": HEAD}, False),
        ({"head": SNAPSHOT, "latest": SNAPSHOT}, False),
        (None, False),
    ],
)
def test_is_version_set_head_with_snapshots(
    set_properties: Optional[dict], expected: bool
) -> None:
    graph = _graph(set_properties)

    assert DataHubGraph.is_version_set_head_with_snapshots(graph, HEAD) is expected


def test_entity_outside_a_version_set_is_not_a_head() -> None:
    graph = MagicMock(spec=DataHubGraph)
    graph.get_aspect.return_value = None

    assert not DataHubGraph.is_version_set_head_with_snapshots(graph, HEAD)
    graph.get_entity_raw.assert_not_called()


def test_head_whose_version_set_is_gone_has_no_snapshots() -> None:
    graph = _graph(None)
    missing = requests.Response()
    missing.status_code = 404
    graph.get_entity_raw.side_effect = requests.HTTPError(response=missing)

    assert not DataHubGraph.is_version_set_head_with_snapshots(graph, HEAD)


def test_only_a_marker_naming_the_entity_itself_marks_a_snapshot() -> None:
    assert is_version_snapshot_marker({"versionSnapshot": SNAPSHOT}, SNAPSHOT)
    # Side effects copy a snapshot's system metadata onto writes to HEAD.
    assert not is_version_snapshot_marker({"versionSnapshot": SNAPSHOT}, HEAD)
    assert not is_version_snapshot_marker(None, SNAPSHOT)
    assert not is_version_snapshot_marker("not a dict", SNAPSHOT)
