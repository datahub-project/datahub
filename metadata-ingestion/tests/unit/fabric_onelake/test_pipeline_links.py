import base64
import json
from typing import Any, Dict
from unittest.mock import MagicMock

import pytest
from pydantic import ValidationError

from datahub.ingestion.source.fabric.common.models import FabricWorkspace
from datahub.ingestion.source.fabric.common.urn_generator import (
    make_activity_job_urn,
    make_pipeline_flow_urn,
)
from datahub.ingestion.source.fabric.onelake.client import OneLakeClient
from datahub.ingestion.source.fabric.onelake.config import FabricOneLakeSourceConfig
from datahub.ingestion.source.fabric.onelake.report import FabricOneLakeSourceReport
from datahub.ingestion.source.fabric.onelake.source import FabricOneLakeSource

WS = "11111111-1111-1111-1111-111111111111"
NB = "22222222-2222-2222-2222-222222222222"
NB_WS = "33333333-3333-3333-3333-333333333333"
PIPELINE = "44444444-4444-4444-4444-444444444444"

_CONTENT: Dict[str, Any] = {
    "properties": {
        "activities": [
            {
                "name": "run_gold",
                "type": "TridentNotebook",
                "typeProperties": {"notebookId": NB, "workspaceId": NB_WS},
            }
        ]
    }
}


def _definition_body() -> Dict[str, Any]:
    payload = base64.b64encode(json.dumps(_CONTENT).encode()).decode()
    return {
        "definition": {
            "parts": [
                {"path": ".platform", "payload": ""},
                {"path": "pipeline-content.json", "payload": payload},
            ]
        }
    }


def test_client_decodes_the_pipeline_content_part() -> None:
    client = OneLakeClient.__new__(OneLakeClient)
    response = MagicMock(status_code=200)
    response.json.return_value = _definition_body()
    client.post = MagicMock(return_value=response)  # type: ignore[method-assign]

    assert client.get_data_pipeline_content(WS, PIPELINE) == _CONTENT


def test_client_rejects_pipeline_content_that_is_not_an_object() -> None:
    client = OneLakeClient.__new__(OneLakeClient)
    response = MagicMock(status_code=200)
    payload = base64.b64encode(json.dumps([1]).encode()).decode()
    response.json.return_value = {
        "definition": {"parts": [{"path": "pipeline-content.json", "payload": payload}]}
    }
    client.post = MagicMock(return_value=response)  # type: ignore[method-assign]

    with pytest.raises(ValueError):
        client.get_data_pipeline_content(WS, PIPELINE)


def test_client_waits_for_a_long_running_definition() -> None:
    client = OneLakeClient.__new__(OneLakeClient)
    client.post = MagicMock(return_value=MagicMock(status_code=202))  # type: ignore[method-assign]
    client._await_operation_result = MagicMock(  # type: ignore[method-assign]
        return_value=_definition_body()
    )

    assert client.get_data_pipeline_content(WS, PIPELINE) == _CONTENT


def _source(client: MagicMock) -> FabricOneLakeSource:
    source = FabricOneLakeSource.__new__(FabricOneLakeSource)
    source.config = FabricOneLakeSourceConfig.model_validate(
        {
            "credential": {"authentication_method": "default"},
            "include_notebooks": True,
            "include_notebook_execution": True,
            "include_pipeline_links": True,
        }
    )
    source.report = FabricOneLakeSourceReport()
    source.client = client
    source._pipeline_notebook_steps = {}
    source._pipeline_notebook_steps_complete = True
    return source


def test_source_maps_each_notebook_to_the_activity_urn_data_factory_emits() -> None:
    client = MagicMock()
    client.list_data_pipelines.return_value = iter([(PIPELINE, "gold")])
    client.get_data_pipeline_content.return_value = _CONTENT
    source = _source(client)

    source._collect_pipeline_notebook_steps(
        FabricWorkspace(id=WS, name="sales", type="Workspace")
    )

    # The Fabric Data Factory source names an activity job this way.
    expected = str(
        make_activity_job_urn(
            "run_gold",
            make_pipeline_flow_urn(WS, PIPELINE, "fabric-data-factory", "PROD"),
        )
    )
    assert source._pipeline_notebook_steps == {(NB_WS, NB): [expected]}
    assert source._pipeline_notebook_steps_complete is True
    assert source.report.pipeline_notebook_steps_found == 1


def test_an_unreadable_pipeline_is_reported_and_skipped() -> None:
    client = MagicMock()
    client.list_data_pipelines.return_value = iter([(PIPELINE, "gold")])
    client.get_data_pipeline_content.side_effect = RuntimeError("boom")
    source = _source(client)

    source._collect_pipeline_notebook_steps(
        FabricWorkspace(id=WS, name="sales", type="Workspace")
    )

    assert source._pipeline_notebook_steps == {}
    assert source._pipeline_notebook_steps_complete is False
    assert any(
        w.title == "Failed to Get Data Pipeline Definition"
        for w in source.report.warnings
    )


def test_pipeline_links_require_notebook_execution() -> None:
    with pytest.raises(ValidationError, match="include_pipeline_links"):
        FabricOneLakeSourceConfig.model_validate(
            {
                "credential": {"authentication_method": "default"},
                "include_notebooks": True,
                "include_pipeline_links": True,
            }
        )


def test_a_definition_without_pipeline_content_has_no_steps() -> None:
    client = MagicMock()
    client.list_data_pipelines.return_value = iter([(PIPELINE, "gold")])
    client.get_data_pipeline_content.return_value = None
    source = _source(client)

    source._collect_pipeline_notebook_steps(
        FabricWorkspace(id=WS, name="sales", type="Workspace")
    )

    assert source._pipeline_notebook_steps == {}
    assert source._pipeline_notebook_steps_complete is True
    assert not source.report.warnings
