import json
import pathlib

import pytest

from datahub.cli import timeline_cli
from datahub.cli.cli_utils import guess_entity_type, post_entity
from datahub.emitter.rest_emitter import EmitMode
from datahub.ingestion.source.file import read_metadata_file
from tests.e2e.utils import wait_for_writes_to_sync
from utilities.domains import Domain

pytestmark = [pytest.mark.no_cypress_suite1, pytest.mark.domain(Domain.CATALOG)]


@pytest.mark.p0
def test_all(graph_client):
    platform = "urn:li:dataPlatform:kafka"
    dataset_name = "test-timeline-sample-kafka"
    env = "PROD"
    dataset_urn = f"urn:li:dataset:({platform},{dataset_name},{env})"

    # Each file is one dataset version. The timeline groups aspects written at the same
    # time, so each version goes in one synchronous batch to become one timeline change.
    for version_file in [
        "timeline_test_data.json",
        "timeline_test_datav2.json",
        "timeline_test_datav3.json",
    ]:
        mcps = list(read_metadata_file(pathlib.Path(__file__).parent / version_file))
        graph_client.emit_mcps(mcps, emit_mode=EmitMode.SYNC_PRIMARY)

    res_data = timeline_cli.get_timeline(
        dataset_urn,
        ["TAG", "DOCUMENTATION", "TECHNICAL_SCHEMA", "GLOSSARY_TERM", "OWNERSHIP"],
        None,
        None,
        False,
        graph=graph_client,
    )
    graph_client.hard_delete_entity(urn=dataset_urn)

    assert res_data
    assert len(res_data) == 3
    assert res_data[0]["semVerChange"] == "MINOR"
    assert len(res_data[0]["changeEvents"]) == 10
    assert res_data[1]["semVerChange"] == "MAJOR"
    assert len(res_data[1]["changeEvents"]) == 9
    assert res_data[2]["semVerChange"] == "MAJOR"
    assert len(res_data[2]["changeEvents"]) == 6
    assert res_data[2]["semVer"] == "2.0.0-computed"


def _aspect_timeline(graph_client, aspect: str, resource: str, category: str):
    platform = "urn:li:dataPlatform:kafka"
    dataset_name = "test-timeline-sample-kafka"
    env = "PROD"
    dataset_urn = f"urn:li:dataset:({platform},{dataset_name},{env})"

    for suffix in ("", "v2", "v3"):
        put(
            graph_client,
            dataset_urn,
            aspect,
            f"test_resources/timeline/{resource}{suffix}.json",
        )
    res_data = timeline_cli.get_timeline(
        dataset_urn, [category], None, None, False, graph=graph_client
    )
    graph_client.hard_delete_entity(urn=dataset_urn)
    return res_data


def test_schema(graph_client):
    res_data = _aspect_timeline(
        graph_client, "schemaMetadata", "newschema", "TECHNICAL_SCHEMA"
    )
    assert res_data
    assert len(res_data) == 3
    assert res_data[0]["semVerChange"] == "MINOR"
    assert len(res_data[0]["changeEvents"]) == 6
    assert res_data[1]["semVerChange"] == "MAJOR"
    assert len(res_data[1]["changeEvents"]) == 3
    assert res_data[2]["semVerChange"] == "MAJOR"
    assert len(res_data[2]["changeEvents"]) == 3
    assert res_data[2]["semVer"] == "2.0.0-computed"


def _assert_minor_changes(res_data, *, final_events: int) -> None:
    assert res_data
    assert len(res_data) == 3
    assert res_data[0]["semVerChange"] == "MINOR"
    assert len(res_data[0]["changeEvents"]) == 1
    assert res_data[1]["semVerChange"] == "MINOR"
    assert len(res_data[1]["changeEvents"]) == 1
    assert res_data[2]["semVerChange"] == "MINOR"
    assert len(res_data[2]["changeEvents"]) == final_events
    assert res_data[2]["semVer"] == "0.2.0-computed"


def test_glossary(graph_client):
    res_data = _aspect_timeline(
        graph_client, "glossaryTerms", "newglossary", "GLOSSARY_TERM"
    )
    _assert_minor_changes(res_data, final_events=2)


def test_documentation(graph_client):
    res_data = _aspect_timeline(
        graph_client, "institutionalMemory", "newdocumentation", "DOCUMENTATION"
    )
    _assert_minor_changes(res_data, final_events=3)


def test_tags(graph_client):
    res_data = _aspect_timeline(graph_client, "globalTags", "newtags", "TAG")
    _assert_minor_changes(res_data, final_events=2)


def test_ownership(graph_client):
    res_data = _aspect_timeline(graph_client, "ownership", "newownership", "OWNERSHIP")
    assert res_data
    assert len(res_data) == 3
    assert res_data[0]["semVerChange"] == "MINOR"
    assert len(res_data[0]["changeEvents"]) == 2
    assert res_data[1]["semVerChange"] == "MINOR"
    assert len(res_data[1]["changeEvents"]) == 1
    assert res_data[2]["semVerChange"] == "MINOR"
    assert len(res_data[2]["changeEvents"]) == 2
    assert res_data[2]["semVer"] == "0.2.0-computed"


def put(graph_client, urn: str, aspect: str, aspect_data: str) -> None:
    """Update a single aspect of an entity"""
    client = graph_client
    entity_type = guess_entity_type(urn)
    with open(aspect_data) as fp:
        aspect_obj = json.load(fp)
        post_entity(
            session=client._session,
            gms_host=client.config.server,
            urn=urn,
            aspect_name=aspect,
            entity_type=entity_type,
            aspect_value=aspect_obj,
        )
        wait_for_writes_to_sync(mcp_only=True)
