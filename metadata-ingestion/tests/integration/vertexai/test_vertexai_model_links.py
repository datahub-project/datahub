import json
from pathlib import Path
from typing import Any, Dict, List, Set, Tuple

from pytest import Config

from datahub.ingestion.sink.file import write_metadata_file
from datahub.ingestion.source.vertexai.vertexai_constants import (
    TASK_RUN_FAILED_JOB_RECORDS,
    TASK_RUN_JOB_SEPARATOR,
    TASK_RUN_MAIN_JOB_RECORD,
    ResourceKinds,
)
from datahub.testing import mce_helpers
from tests.integration.vertexai.mock_vertexai import run_model_links_world

# The calls the model links world made before model links were added, so the links add
# no call. A List key counts the SDK class built from a listing, so classes that share
# one RPC (training jobs, datasets) count once each; the other keys count RPCs.
HEAD_API_CALLS: Dict[str, int] = {
    "ListCustomJob": 1,
    "ListCustomTrainingJob": 1,
    "ListCustomContainerTrainingJob": 1,
    "ListCustomPythonPackageTrainingJob": 1,
    "ListAutoMLTabularTrainingJob": 1,
    "ListTextDataset": 1,
    "ListTabularDataset": 1,
    "ListImageDataset": 1,
    "ListTimeSeriesDataset": 1,
    "ListVideoDataset": 1,
    "ListAutoMLTextTrainingJob": 1,
    "ListAutoMLImageTrainingJob": 1,
    "ListAutoMLVideoTrainingJob": 1,
    "ListAutoMLForecastingTrainingJob": 1,
    "ListPipelineJob": 1,
    "ListModel": 1,
    "ListEndpoint": 1,
    "GetPipelineJob": 1,
    "GetModel": 1,
    "ListModelVersions": 2,
}

# Task run properties that name a job record whenever custom jobs are listed, written or not.
JOB_RECORD_PROPERTIES = (TASK_RUN_MAIN_JOB_RECORD, TASK_RUN_FAILED_JOB_RECORDS)
EDGE_LISTS = {
    "dataProcessInstanceInput": "inputEdges",
    "dataProcessInstanceOutput": "outputEdges",
}
VERTEX_URN_PREFIXES = (
    "urn:li:dataProcessInstance:",
    "urn:li:mlModel:(urn:li:dataPlatform:vertexai,",
    "urn:li:mlModelGroup:(urn:li:dataPlatform:vertexai,",
)


def test_model_links_world_api_call_count_matches_head(tmp_path: Path) -> None:
    calls: Dict[str, int] = {}

    run_model_links_world(str(tmp_path / "mcps.json"), calls=calls)

    assert calls == HEAD_API_CALLS


def _edges(mcps: List[Dict[str, Any]]) -> Set[Tuple[str, str]]:
    return {
        (mcp["entityUrn"], edge["destinationUrn"])
        for mcp in mcps
        if mcp["aspectName"] in EDGE_LISTS
        for edge in mcp["aspect"]["json"].get(EDGE_LISTS[mcp["aspectName"]], [])
    }


def _named_vertex_urns(mcps: List[Dict[str, Any]]) -> Set[str]:
    named = {destination for _, destination in _edges(mcps)}
    for mcp in mcps:
        if mcp["aspectName"] == "mlModelProperties":
            named.update(mcp["aspect"]["json"].get("trainingJobs", []))
    return {urn for urn in named if urn.startswith(VERTEX_URN_PREFIXES)}


def _task_run_model_edges(mcps: List[Dict[str, Any]]) -> Set[str]:
    return {
        destination
        for entity, destination in _edges(mcps)
        if f".{ResourceKinds.PIPELINE_TASK_RUN}." in entity
        and destination.startswith("urn:li:mlModel:")
    }


def _known_job_records(mcps: List[Dict[str, Any]]) -> Set[str]:
    known: Set[str] = set()
    for mcp in mcps:
        if mcp["aspectName"] != "dataProcessInstanceProperties":
            continue
        properties = mcp["aspect"]["json"].get("customProperties", {})
        for name in JOB_RECORD_PROPERTIES:
            known.update(
                filter(None, properties.get(name, "").split(TASK_RUN_JOB_SEPARATOR))
            )
    return known


def test_no_edge_names_an_unwritten_urn(tmp_path: Path) -> None:
    sink = tmp_path / "mcps.json"

    run_model_links_world(str(sink))

    mcps = json.loads(sink.read_text())
    written = {mcp["entityUrn"] for mcp in mcps}
    named = _named_vertex_urns(mcps)
    assert _task_run_model_edges(mcps)
    assert not named - written - _known_job_records(mcps)


LINK_ASPECTS = {
    "dataProcessInstanceInput",
    "dataProcessInstanceOutput",
    "mlModelProperties",
    "mlModelGroupProperties",
}


def test_model_links_world_golden(pytestconfig: Config, tmp_path: Path) -> None:
    sink = tmp_path / "vertexai_model_links_mcps.json"
    run_model_links_world(str(sink))
    # Only the link aspects: the two other Vertex AI goldens pin the rest of what this world writes.
    output = tmp_path / "vertexai_model_links_only.json"
    mcps = json.loads(sink.read_text())
    write_metadata_file(
        output, [m for m in mcps if m.get("aspectName") in LINK_ASPECTS]
    )

    mce_helpers.check_golden_file(
        pytestconfig=pytestconfig,
        output_path=output,
        golden_path=pytestconfig.rootpath
        / "tests/integration/vertexai/vertexai_model_links_golden.json",
    )
