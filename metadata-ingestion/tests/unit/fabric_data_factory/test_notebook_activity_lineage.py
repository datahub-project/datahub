from typing import Any, Dict, List, Optional
from unittest.mock import MagicMock

from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.azure.azure_auth import AzureCredentialConfig
from datahub.ingestion.source.fabric.common.models import FabricItem, WorkspaceKey
from datahub.ingestion.source.fabric.data_factory.config import (
    FabricDataFactorySourceConfig,
)
from datahub.ingestion.source.fabric.data_factory.lineage import (
    NotebookActivityLineageResolver,
)
from datahub.ingestion.source.fabric.data_factory.models import (
    ActivityDependency,
    PipelineActivity,
)
from datahub.ingestion.source.fabric.data_factory.report import (
    FabricDataFactorySourceReport,
)
from datahub.ingestion.source.fabric.data_factory.source import FabricDataFactorySource
from datahub.metadata.schema_classes import DataJobInputOutputClass, EdgeClass
from datahub.sdk.dataflow import DataFlow
from datahub.sdk.datajob import DataJob

WS = "11111111-1111-1111-1111-111111111111"
NB = "22222222-2222-2222-2222-222222222222"
OTHER_WS = "33333333-3333-3333-3333-333333333333"
FLOW = f"urn:li:dataFlow:(fabric-onelake,{WS}.{NB},PROD)"
SOURCE_TABLE = "urn:li:dataset:(urn:li:dataPlatform:fabric-onelake,src,PROD)"
STAGE_TABLE = "urn:li:dataset:(urn:li:dataPlatform:fabric-onelake,stage,PROD)"
GOLD_TABLE = "urn:li:dataset:(urn:li:dataPlatform:fabric-onelake,gold,PROD)"


def _activity(type_properties: Dict[str, Any]) -> PipelineActivity:
    return PipelineActivity(
        name="run_notebook", type="TridentNotebook", type_properties=type_properties
    )


def _graph(jobs: Dict[str, Optional[DataJobInputOutputClass]]) -> MagicMock:
    graph = MagicMock()
    graph.get_urns_by_filter.return_value = list(jobs)
    graph.get_aspect.side_effect = lambda urn, _cls: jobs[urn]
    return graph


def _resolver(graph: Optional[MagicMock]) -> NotebookActivityLineageResolver:
    return NotebookActivityLineageResolver(
        graph=graph, report=FabricDataFactorySourceReport(), env="PROD"
    )


def test_notebook_activity_gets_the_notebook_jobs_table_lineage() -> None:
    # The notebook writes stage from src, then gold from stage: stage is an
    # intermediate output, so only src is a source of the activity.
    graph = _graph(
        {
            f"urn:li:dataJob:({FLOW},stage)": DataJobInputOutputClass(
                inputDatasets=[SOURCE_TABLE], outputDatasets=[STAGE_TABLE]
            ),
            f"urn:li:dataJob:({FLOW},gold)": DataJobInputOutputClass(
                inputDatasets=[STAGE_TABLE], outputDatasets=[GOLD_TABLE]
            ),
        }
    )

    lineage = _resolver(graph).resolve(_activity({"notebookId": NB}), WS)

    assert lineage is not None
    assert lineage.input_urns == [SOURCE_TABLE]
    assert lineage.output_urns == sorted([STAGE_TABLE, GOLD_TABLE])
    filters = graph.get_urns_by_filter.call_args.kwargs["extraFilters"]
    assert filters[0]["values"] == [FLOW]
    assert lineage.custom_properties["notebook_pipeline_urn"] == FLOW
    assert lineage.custom_properties["notebook_urn"] == (
        f"urn:li:dataset:(urn:li:dataPlatform:fabric-onelake,{WS}.{NB},PROD)"
    )


def test_all_zero_workspace_means_the_pipeline_workspace() -> None:
    lineage = _resolver(_graph({})).resolve(
        _activity(
            {"notebookId": NB, "workspaceId": "00000000-0000-0000-0000-000000000000"}
        ),
        WS,
    )

    assert lineage is not None
    assert lineage.custom_properties["notebook_workspace_id"] == WS


def test_a_notebook_in_another_workspace_keeps_that_workspace() -> None:
    lineage = _resolver(_graph({})).resolve(
        _activity({"notebookId": NB, "workspaceId": OTHER_WS}), WS
    )

    assert lineage is not None
    assert lineage.custom_properties["notebook_workspace_id"] == OTHER_WS


def test_a_parameterised_notebook_reference_is_not_linked() -> None:
    expression = {"value": "@pipeline().parameters.nb", "type": "Expression"}

    assert (
        _resolver(_graph({})).resolve(_activity({"notebookId": expression}), WS) is None
    )


def test_without_a_graph_the_activity_is_linked_without_lineage() -> None:
    lineage = _resolver(None).resolve(_activity({"notebookId": NB}), WS)

    assert lineage is not None
    assert lineage.input_urns == []
    assert lineage.output_urns == []
    assert lineage.custom_properties["notebook_id"] == NB


def test_each_notebook_is_looked_up_once() -> None:
    graph = _graph({})
    resolver = _resolver(graph)

    resolver.resolve(_activity({"notebookId": NB}), WS)
    resolver.resolve(_activity({"notebookId": NB}), WS)

    assert graph.get_urns_by_filter.call_count == 1


def _source(graph: MagicMock) -> FabricDataFactorySource:
    source = FabricDataFactorySource.__new__(FabricDataFactorySource)
    source.config = FabricDataFactorySourceConfig(
        credential=AzureCredentialConfig(), include_execution_history=False
    )
    source.report = FabricDataFactorySourceReport()
    source._notebook_lineage_resolver = NotebookActivityLineageResolver(
        graph=graph, report=source.report, env="PROD"
    )
    source._copy_lineage_extractor = MagicMock()
    source._cross_pipeline_edges = {}
    source._pipeline_activities_cache = {(WS, "pl-1"): [_activity({"notebookId": NB})]}
    return source


def _emit_jobs(source: FabricDataFactorySource) -> List[DataJob]:
    pipeline = FabricItem(id="pl-1", name="pipe", type="DataPipeline", workspace_id=WS)
    dataflow = DataFlow(platform="fabric-data-factory", name=f"{WS}.pl-1", env="PROD")
    emitted = source._emit_pipeline_activities(
        pipeline, dataflow, WorkspaceKey(workspace_id=WS, env="PROD"), {}
    )
    return [e for e in emitted if isinstance(e, DataJob)]


def test_pipeline_notebook_step_carries_the_notebook_lineage() -> None:
    graph = _graph(
        {
            f"urn:li:dataJob:({FLOW},gold)": DataJobInputOutputClass(
                inputDatasets=[SOURCE_TABLE], outputDatasets=[GOLD_TABLE]
            )
        }
    )
    source = _source(graph)

    [job] = _emit_jobs(source)

    assert [str(u) for u in job.inlets] == [SOURCE_TABLE]
    assert [str(u) for u in job.outlets] == [GOLD_TABLE]
    assert (job.custom_properties or {})["notebook_pipeline_urn"] == FLOW
    assert source.report.notebook_activities_linked == 1


def test_a_failed_lookup_still_emits_the_notebook_step() -> None:
    graph = MagicMock()
    graph.get_urns_by_filter.side_effect = ConnectionError("DataHub unreachable")
    source = _source(graph)

    [job] = _emit_jobs(source)

    # The lineage aspect is left out, so the lineage an earlier run wrote stays.
    assert job._get_aspect(DataJobInputOutputClass) is None
    assert (job.custom_properties or {})["notebook_pipeline_urn"] == FLOW
    assert source.report.warnings
    assert source.report.notebook_activities_linked == 0


def test_a_failed_lookup_is_not_repeated() -> None:
    graph = MagicMock()
    graph.get_urns_by_filter.side_effect = ConnectionError("DataHub unreachable")
    resolver = _resolver(graph)

    first = resolver.resolve(_activity({"notebookId": NB}), WS)
    resolver.resolve(_activity({"notebookId": NB}), WS)

    assert first is not None and first.lookup_failed
    assert graph.get_urns_by_filter.call_count == 1


def test_incremental_lineage_edges_are_read() -> None:
    # OneLake with incremental_lineage writes only the edge lists.
    graph = _graph(
        {
            f"urn:li:dataJob:({FLOW},gold)": DataJobInputOutputClass(
                inputDatasets=[],
                outputDatasets=[],
                inputDatasetEdges=[EdgeClass(destinationUrn=SOURCE_TABLE)],
                outputDatasetEdges=[EdgeClass(destinationUrn=GOLD_TABLE)],
            )
        }
    )

    lineage = _resolver(graph).resolve(_activity({"notebookId": NB}), WS)

    assert lineage is not None
    assert lineage.input_urns == [SOURCE_TABLE]
    assert lineage.output_urns == [GOLD_TABLE]


def test_workspace_chosen_by_an_expression_is_not_linked() -> None:
    graph = _graph({})
    activity = _activity(
        {
            "notebookId": NB,
            "workspaceId": {"value": "@pipeline().parameters.ws", "type": "Expression"},
        }
    )

    assert _resolver(graph).resolve(activity, WS) is None
    graph.get_urns_by_filter.assert_not_called()


def test_a_table_a_job_merges_into_stays_an_input() -> None:
    graph = _graph(
        {
            f"urn:li:dataJob:({FLOW},gold)": DataJobInputOutputClass(
                inputDatasets=[SOURCE_TABLE, GOLD_TABLE], outputDatasets=[GOLD_TABLE]
            )
        }
    )

    lineage = _resolver(graph).resolve(_activity({"notebookId": NB}), WS)

    assert lineage is not None
    assert lineage.input_urns == sorted([SOURCE_TABLE, GOLD_TABLE])


def test_notebook_id_given_as_an_expression_string_is_not_linked() -> None:
    graph = _graph({})

    lineage = _resolver(graph).resolve(
        _activity({"notebookId": "@pipeline().parameters.nb"}), WS
    )

    assert lineage is None
    graph.get_urns_by_filter.assert_not_called()


def _source_with_dependency(graph: MagicMock) -> FabricDataFactorySource:
    source = _source(graph)
    notebook = _activity({"notebookId": NB})
    notebook.depends_on = [ActivityDependency(activity="prep")]
    source._pipeline_activities_cache = {
        (WS, "pl-1"): [PipelineActivity(name="prep", type="Wait"), notebook]
    }
    return source


def _emit_all(source: FabricDataFactorySource) -> List[Any]:
    pipeline = FabricItem(id="pl-1", name="pipe", type="DataPipeline", workspace_id=WS)
    dataflow = DataFlow(platform="fabric-data-factory", name=f"{WS}.pl-1", env="PROD")
    return list(
        source._emit_pipeline_activities(
            pipeline, dataflow, WorkspaceKey(workspace_id=WS, env="PROD"), {}
        )
    )


def test_a_failed_lookup_still_writes_the_dependency_edges_by_patch() -> None:
    graph = MagicMock()
    graph.get_urns_by_filter.side_effect = ConnectionError("DataHub unreachable")

    emitted = _emit_all(_source_with_dependency(graph))

    notebook_job = next(
        e for e in emitted if isinstance(e, DataJob) and e.name == "run_notebook"
    )
    assert notebook_job._get_aspect(DataJobInputOutputClass) is None
    patches = [e for e in emitted if isinstance(e, MetadataWorkUnit)]
    assert len(patches) == 1
    assert patches[0].metadata.aspectName == "dataJobInputOutput"
    assert "inputDatajobEdges" in patches[0].metadata.aspect.value.decode()


def test_a_lookup_that_finds_no_tables_keeps_earlier_lineage() -> None:
    emitted = _emit_all(_source_with_dependency(_graph({})))

    notebook_job = next(
        e for e in emitted if isinstance(e, DataJob) and e.name == "run_notebook"
    )
    assert notebook_job._get_aspect(DataJobInputOutputClass) is None
    assert [e for e in emitted if isinstance(e, MetadataWorkUnit)]
