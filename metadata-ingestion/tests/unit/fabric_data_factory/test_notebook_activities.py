from typing import Any, Dict, List

from datahub.ingestion.source.azure.azure_auth import AzureCredentialConfig
from datahub.ingestion.source.fabric.common.models import FabricItem, WorkspaceKey
from datahub.ingestion.source.fabric.common.pipeline_notebooks import (
    PipelineNotebookStep,
    pipeline_notebook_steps,
    resolve_notebook_target,
)
from datahub.ingestion.source.fabric.data_factory.config import (
    FabricDataFactorySourceConfig,
)
from datahub.ingestion.source.fabric.data_factory.models import PipelineActivity
from datahub.ingestion.source.fabric.data_factory.report import (
    FabricDataFactorySourceReport,
)
from datahub.ingestion.source.fabric.data_factory.source import FabricDataFactorySource
from datahub.metadata.schema_classes import DataJobInputOutputClass
from datahub.sdk.dataflow import DataFlow
from datahub.sdk.datajob import DataJob

WS = "11111111-1111-1111-1111-111111111111"
NB = "22222222-2222-2222-2222-222222222222"
OTHER_WS = "33333333-3333-3333-3333-333333333333"
FLOW = f"urn:li:dataFlow:(fabric-onelake,{WS}.{NB},PROD)"


def test_notebook_in_the_pipeline_workspace() -> None:
    assert resolve_notebook_target({"notebookId": NB}, WS) == (WS, NB)
    assert resolve_notebook_target(
        {"notebookId": NB, "workspaceId": "00000000-0000-0000-0000-000000000000"}, WS
    ) == (WS, NB)


def test_notebook_in_another_workspace() -> None:
    assert resolve_notebook_target({"notebookId": NB, "workspaceId": OTHER_WS}, WS) == (
        OTHER_WS,
        NB,
    )


def test_notebook_or_workspace_chosen_by_an_expression_is_not_resolved() -> None:
    expression = {"value": "@pipeline().parameters.nb", "type": "Expression"}
    assert resolve_notebook_target({"notebookId": expression}, WS) is None
    assert (
        resolve_notebook_target({"notebookId": "@pipeline().parameters.nb"}, WS) is None
    )
    assert (
        resolve_notebook_target({"notebookId": NB, "workspaceId": expression}, WS)
        is None
    )


def test_pipeline_notebook_steps_lists_top_level_notebook_activities() -> None:
    content: Dict[str, Any] = {
        "properties": {
            "activities": [
                {"name": "prep", "type": "Wait"},
                {
                    "name": "run_notebook",
                    "type": "TridentNotebook",
                    "typeProperties": {"notebookId": NB},
                },
                {
                    "name": "dynamic",
                    "type": "TridentNotebook",
                    "typeProperties": {"notebookId": {"value": "@x"}},
                },
                "not-an-activity",
            ]
        }
    }

    assert pipeline_notebook_steps(content, WS, "pl-1") == [
        PipelineNotebookStep(WS, "pl-1", "run_notebook", WS, NB)
    ]


def _source() -> FabricDataFactorySource:
    source = FabricDataFactorySource.__new__(FabricDataFactorySource)
    source.config = FabricDataFactorySourceConfig(
        credential=AzureCredentialConfig(), include_execution_history=False
    )
    source.report = FabricDataFactorySourceReport()
    source._cross_pipeline_edges = {}
    return source


def _emit_jobs(
    source: FabricDataFactorySource, activity: PipelineActivity
) -> List[DataJob]:
    source._pipeline_activities_cache = {(WS, "pl-1"): [activity]}
    pipeline = FabricItem(id="pl-1", name="pipe", type="DataPipeline", workspace_id=WS)
    dataflow = DataFlow(platform="fabric-data-factory", name=f"{WS}.pl-1", env="PROD")
    emitted = source._emit_pipeline_activities(
        pipeline, dataflow, WorkspaceKey(workspace_id=WS, env="PROD"), {}
    )
    return [e for e in emitted if isinstance(e, DataJob)]


def test_notebook_step_links_to_its_notebook_without_copying_tables() -> None:
    source = _source()
    activity = PipelineActivity(
        name="run_notebook",
        type="TridentNotebook",
        type_properties={"notebookId": NB},
    )

    [job] = _emit_jobs(source, activity)

    props = job.custom_properties or {}
    assert props["notebook_pipeline_urn"] == FLOW
    assert props["notebook_urn"] == (
        f"urn:li:dataset:(urn:li:dataPlatform:fabric-onelake,{WS}.{NB},PROD)"
    )
    assert job._get_aspect(DataJobInputOutputClass) is None
    assert source.report.notebook_activities_linked == 1


def test_notebook_step_with_an_expression_is_reported() -> None:
    source = _source()
    activity = PipelineActivity(
        name="run_notebook",
        type="TridentNotebook",
        type_properties={"notebookId": {"value": "@x", "type": "Expression"}},
    )

    [job] = _emit_jobs(source, activity)

    assert "notebook_id" not in (job.custom_properties or {})
    assert list(source.report.notebook_activities_not_linked) == ["pipe.run_notebook"]


def test_ids_are_lowercased_and_non_object_type_properties_ignored() -> None:
    assert resolve_notebook_target({"notebookId": NB.upper()}, WS) == (WS, NB)
    assert resolve_notebook_target(["not", "a", "mapping"], WS) is None  # type: ignore[arg-type]


def test_expression_with_leading_whitespace_and_non_string_names_are_skipped() -> None:
    assert resolve_notebook_target({"notebookId": "  @pipeline().nb"}, WS) is None
    content = {
        "properties": {
            "activities": [
                {
                    "name": 7,
                    "type": "TridentNotebook",
                    "typeProperties": {"notebookId": NB},
                }
            ]
        }
    }
    assert pipeline_notebook_steps(content, WS, "pl-1") == []
