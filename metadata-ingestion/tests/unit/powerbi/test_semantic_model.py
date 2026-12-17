from typing import Any, Dict, Iterable, List, Optional, Set

import pytest

from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.source.common.subtypes import DatasetSubTypes
from datahub.ingestion.source.powerbi.config import (
    PowerBiDashboardSourceConfig,
    PowerBiDashboardSourceReport,
)
from datahub.ingestion.source.powerbi.dataplatform_instance_resolver import (
    ResolvePlatformInstanceFromDatasetTypeMapping,
)
from datahub.ingestion.source.powerbi.powerbi import Mapper, PowerBiDashboardSource
from datahub.ingestion.source.powerbi.powerbi_semantic_model import DatasetMcp
from datahub.ingestion.source.powerbi.rest_api_wrapper.data_classes import (
    Column,
    DatasetRefresh,
    FabricArtifact,
    Measure,
    PowerBIDataset,
    Table,
    Workspace,
)
from datahub.metadata.schema_classes import (
    ContainerClass,
    DatasetProfileClass,
    DatasetPropertiesClass,
    GlobalTagsClass,
    MetadataChangeProposalClass,
    MetricInfoClass,
    MetricRelationshipsClass,
    MetricUpstreamsClass,
    NumberTypeClass,
    OperationClass,
    SchemaMetadataClass,
    SemanticFieldAnnotationClass,
    SemanticFieldTypeClass,
    SemanticModelInfoClass,
    SemanticModelPropertiesClass,
    StatusClass,
    StringTypeClass,
    SubTypesClass,
    UpstreamLineageClass,
)

_ARTIFACT_ID = "2afa2dbd-555b-48c8-b082-35d94f4b7836"
_WORKSPACE_ID = "ff23fbe3-7418-42f8-a675-9f10eb2b78cb"
_DS_URN = (
    "urn:li:dataset:(urn:li:dataPlatform:powerbi,"
    "TestWorkspace.TestDataset.green_tripdata_2017,PROD)"
)


def _build_mapper(**config_overrides: object) -> Mapper:
    config = PowerBiDashboardSourceConfig(
        tenant_id="test-tenant-id",
        client_id="test-client-id",
        client_secret="test-client-secret",
        emit_semantic_model_entities=True,
        **config_overrides,
    )
    return Mapper(
        ctx=PipelineContext(run_id="test-run-id"),
        config=config,
        reporter=PowerBiDashboardSourceReport(),
        dataplatform_instance_resolver=ResolvePlatformInstanceFromDatasetTypeMapping(
            config
        ),
    )


@pytest.fixture
def mapper() -> Mapper:
    return _build_mapper()


def _workspace() -> Workspace:
    artifact = FabricArtifact(
        id=_ARTIFACT_ID,
        name="TestLakehouse",
        artifact_type="Lakehouse",
        workspace_id=_WORKSPACE_ID,
        physical_item_ids=None,
    )
    return Workspace(
        id=_WORKSPACE_ID,
        name="TestWorkspace",
        type="Workspace",
        webUrl=f"https://app.powerbi.com/groups/{_WORKSPACE_ID}",
        datasets={},
        dashboards={},
        reports={},
        report_endorsements={},
        dashboard_endorsements={},
        scan_result={},
        independent_datasets={},
        app=None,
        fabric_artifacts={_ARTIFACT_ID: artifact},
    )


def _other_workspace() -> Workspace:
    workspace = _workspace()
    workspace.id = "00000000-0000-0000-0000-000000000001"
    workspace.name = "OtherWorkspace"
    return workspace


def _dataset() -> PowerBIDataset:
    dataset = PowerBIDataset(
        id="ds-123",
        name="TestDataset",
        description="Test dataset",
        webUrl="https://app.powerbi.com/datasets/ds-123",
        workspace_id=_WORKSPACE_ID,
        workspace_name="TestWorkspace",
        parameters={},
        tables=[],
        tags=[],
        configuredBy=None,
        dependent_on_artifact_id=_ARTIFACT_ID,
    )
    # DirectLake table gives a deterministic warehouse upstream without the
    # M-Query engine, so the full lineage chain can be asserted in a unit test.
    table = Table(
        name="green_tripdata_2017",
        full_name="TestWorkspace.TestDataset.green_tripdata_2017",
        storage_mode="DirectLake",
        source_schema="dbo",
        source_expression="green_tripdata_2017",
        columns=[
            Column(
                name="pickup_date",
                dataType="DateTime",
                isHidden=False,
                datahubDataType=StringTypeClass(),
            )
        ],
        measures=[
            Measure(
                name="Total Trips",
                expression="COUNTROWS(green_tripdata_2017)",
                isHidden=False,
                datahubDataType=NumberTypeClass(),
                description="Row count",
            )
        ],
    )
    table.dataset = dataset
    dataset.tables = [table]
    return dataset


def _aspects_of(mcps: Iterable[DatasetMcp], cls: type) -> List[Any]:
    return [mcp.aspect for mcp in mcps if isinstance(mcp.aspect, cls)]


def _urns_with(mcps: Iterable[DatasetMcp], cls: type) -> Set[Optional[str]]:
    return {mcp.entityUrn for mcp in mcps if isinstance(mcp.aspect, cls)}


def test_emits_semantic_model_metric_and_logical_dataset(mapper: Mapper) -> None:
    mcps = mapper.to_datahub_dataset(_dataset(), _workspace())

    # A semanticModel entity replaces the "Semantic Model" container.
    sm_infos = _aspects_of(mcps, SemanticModelInfoClass)
    assert len(sm_infos) == 1
    assert sm_infos[0].name == "TestDataset"
    sm_urn = next(
        mcp.entityUrn for mcp in mcps if isinstance(mcp.aspect, SemanticModelInfoClass)
    )
    assert sm_urn is not None
    assert sm_urn.startswith("urn:li:semanticModel:")

    # The table keeps its dataset URN but becomes a Semantic Model Dataset.
    subtypes = [
        mcp.aspect
        for mcp in mcps
        if mcp.entityUrn == _DS_URN and isinstance(mcp.aspect, SubTypesClass)
    ]
    assert subtypes[0].typeNames == [DatasetSubTypes.SEMANTIC_MODEL_DATASET]

    props = [
        mcp.aspect
        for mcp in mcps
        if mcp.entityUrn == _DS_URN
        and isinstance(mcp.aspect, SemanticModelPropertiesClass)
    ]
    assert props[0].alias == "green_tripdata_2017"
    assert props[0].semanticModel == sm_urn


def test_field_annotations_distinguish_measure_from_dimension(mapper: Mapper) -> None:
    mcps = mapper.to_datahub_dataset(_dataset(), _workspace())

    annotations = {
        mcp.entityUrn: mcp.aspect
        for mcp in mcps
        if isinstance(mcp.aspect, SemanticFieldAnnotationClass)
        and mcp.entityUrn is not None
    }
    measure_ann = next(a for urn, a in annotations.items() if "Total Trips" in urn)
    dim_ann = next(a for urn, a in annotations.items() if "pickup_date" in urn)

    assert measure_ann.type == SemanticFieldTypeClass.MEASURE
    assert dim_ann.type == SemanticFieldTypeClass.DIMENSION
    # A DateTime column is flagged as a time dimension.
    assert dim_ann.dimension is not None and dim_ann.dimension.isTime is True


def test_lineage_chain_metric_to_logical_to_physical(mapper: Mapper) -> None:
    mcps = mapper.to_datahub_dataset(_dataset(), _workspace())

    # Metric -> Semantic Model Dataset: the metric reads from the logical dataset.
    metric_upstreams = _aspects_of(mcps, MetricUpstreamsClass)
    assert len(metric_upstreams) == 1
    assert [e.destinationUrn for e in metric_upstreams[0].datasetUpstreams] == [_DS_URN]

    metric_info = _aspects_of(mcps, MetricInfoClass)[0]
    assert "COUNTROWS" in metric_info.expression.dialects[0].expression

    # Semantic Model Dataset -> physical table: the same logical dataset carries
    # the warehouse upstream lineage (unchanged from the classic path).
    upstreams = [
        mcp.aspect
        for mcp in mcps
        if mcp.entityUrn == _DS_URN and isinstance(mcp.aspect, UpstreamLineageClass)
    ]
    assert len(upstreams) == 1
    assert upstreams[0].upstreams[0].dataset == (
        "urn:li:dataset:(urn:li:dataPlatform:fabric-onelake,"
        f"{_WORKSPACE_ID}.{_ARTIFACT_ID}.dbo.green_tripdata_2017,PROD)"
    )


def test_report_counts_semantic_entities(mapper: Mapper) -> None:
    mapper.to_datahub_dataset(_dataset(), _workspace())
    report = mapper._Mapper__reporter  # type: ignore[attr-defined]
    assert report.semantic_models_emitted == 1
    assert report.semantic_model_datasets_emitted == 1
    assert report.metrics_emitted == 1


def test_report_counts_a_shared_dataset_once(mapper: Mapper) -> None:
    # A dataset used by several reports/tiles is mapped once per use.
    mapper.to_datahub_dataset(_dataset(), _workspace())
    mapper.to_datahub_dataset(_dataset(), _workspace())
    report = mapper._Mapper__reporter  # type: ignore[attr-defined]
    assert report.semantic_models_emitted == 1
    assert report.semantic_model_datasets_emitted == 1
    assert report.metrics_emitted == 1


def test_dataset_shared_into_another_workspace_keeps_one_identity(
    mapper: Mapper,
) -> None:
    home = _workspace()
    other = _other_workspace()

    from_home = mapper.to_datahub_dataset(_dataset(), home)
    from_other = mapper.to_datahub_dataset(_dataset(), other)

    # Model and metric URNs come from the dataset's own workspace, not the one
    # whose report reached it, so a shared dataset is one model, not two.
    assert _urns_with(from_other, SemanticModelInfoClass) == _urns_with(
        from_home, SemanticModelInfoClass
    )
    assert _urns_with(from_other, MetricInfoClass) == _urns_with(
        from_home, MetricInfoClass
    )
    containers = _aspects_of(from_other, ContainerClass)
    assert [c.container for c in containers] == [
        mapper.make_container_urn_for_workspace(home)
    ]


def test_shared_dataset_home_container_emitted_when_home_not_ingested(
    mapper: Mapper,
) -> None:
    # The home workspace is filtered out: the model is still filed under it,
    # and the mapper emits that container itself, as for classic tables.
    home = _workspace()
    other = _other_workspace()

    mcps = mapper.to_datahub_dataset(_dataset(), other)

    home_urn = mapper.make_container_urn_for_workspace(home)
    containers = _aspects_of(mcps, ContainerClass)
    assert [c.container for c in containers] == [home_urn]
    assert {wu.get_urn() for wu in mapper.generate_missing_owner_containers()} == {
        home_urn
    }


def test_logical_dataset_joins_workspace_container(mapper: Mapper) -> None:
    workspace = _workspace()
    mcps = mapper.to_datahub_dataset(_dataset(), workspace)

    # The logical dataset stays a member of its workspace container (parity with
    # the classic path), so it does not drop off the workspace container page.
    containers = [
        mcp.aspect
        for mcp in mcps
        if mcp.entityUrn == _DS_URN and isinstance(mcp.aspect, ContainerClass)
    ]
    assert len(containers) == 1
    assert containers[0].container == mapper.make_container_urn_for_workspace(workspace)


def test_container_skipped_when_workspaces_to_containers_disabled() -> None:
    mapper = _build_mapper(extract_workspaces_to_containers=False)
    mcps = mapper.to_datahub_dataset(_dataset(), _workspace())
    assert not _aspects_of(mcps, ContainerClass)


def test_schema_skipped_when_extract_dataset_schema_disabled() -> None:
    # Column-level lineage requires schema, so it must be off to disable schema.
    mapper = _build_mapper(
        extract_dataset_schema=False, extract_column_level_lineage=False
    )
    mcps = mapper.to_datahub_dataset(_dataset(), _workspace())
    assert not _aspects_of(mcps, SchemaMetadataClass)
    assert not _aspects_of(mcps, SemanticFieldAnnotationClass)


def test_platform_instance_scopes_model_and_metric_urns() -> None:
    mapper = _build_mapper(platform_instance="my_instance")
    mcps = mapper.to_datahub_dataset(_dataset(), _workspace())

    sm_urn = next(
        mcp.entityUrn for mcp in mcps if isinstance(mcp.aspect, SemanticModelInfoClass)
    )
    metric_urn = next(
        mcp.entityUrn for mcp in mcps if isinstance(mcp.aspect, MetricInfoClass)
    )
    assert sm_urn is not None and metric_urn is not None
    # The instance is embedded in the shared identity path exactly once (the key
    # aspects have no instance field of their own), so instances that reuse the
    # same workspace/dataset IDs no longer collide.
    assert sm_urn.count("my_instance") == 1
    assert metric_urn.count("my_instance") == 1


def test_profiling_emitted_for_logical_dataset() -> None:
    mapper = _build_mapper(profiling={"enabled": True})
    dataset = _dataset()
    dataset.tables[0].row_count = 42
    mcps = mapper.to_datahub_dataset(dataset, _workspace())

    profiles = [
        mcp.aspect
        for mcp in mcps
        if mcp.entityUrn == _DS_URN and isinstance(mcp.aspect, DatasetProfileClass)
    ]
    assert len(profiles) == 1
    assert profiles[0].rowCount == 42


def test_metric_relationships_patch_reaches_the_workunits() -> None:
    # The patch is what indexes hasParentMetric=false, which lists the metric as
    # top-level in its semantic model. It is a raw MetadataChangeProposalClass,
    # so check it survives the conversion to workunits, not only the mapper.
    mapper = _build_mapper(extract_independent_datasets=True)
    metric_urn = next(
        mcp.entityUrn
        for mcp in mapper.to_datahub_dataset(_dataset(), _workspace())
        if isinstance(mcp.aspect, MetricInfoClass)
    )
    workspace = _workspace()
    workspace.independent_datasets = {"ds-123": _dataset()}
    source = PowerBiDashboardSource.__new__(PowerBiDashboardSource)
    source.source_config = mapper._Mapper__config  # type: ignore[attr-defined]
    source.mapper = mapper
    patches = [
        wu.metadata
        for wu in source.extract_independent_datasets(workspace)
        if isinstance(wu.metadata, MetadataChangeProposalClass)
        and wu.metadata.aspectName == MetricRelationshipsClass.ASPECT_NAME
    ]
    assert [p.entityUrn for p in patches] == [metric_urn]


def test_table_description_preferred_over_dataset_description(mapper: Mapper) -> None:
    dataset = _dataset()
    dataset.tables[0].description = "Green taxi trips"
    mcps = mapper.to_datahub_dataset(dataset, _workspace())

    props = [
        mcp.aspect
        for mcp in mcps
        if mcp.entityUrn == _DS_URN and isinstance(mcp.aspect, DatasetPropertiesClass)
    ]
    assert [p.description for p in props] == ["Green taxi trips"]


def test_refresh_operation_emitted_for_logical_dataset() -> None:
    mapper = _build_mapper(extract_refresh_history=True)
    dataset = _dataset()
    dataset.last_refresh = DatasetRefresh(
        "req",
        "Scheduled",
        "Completed",
        "2022-02-01T20:56:55.927Z",
        "2022-02-01T20:57:05.053Z",
    )
    mcps = mapper.to_datahub_dataset(dataset, _workspace())

    operations = [
        mcp.aspect
        for mcp in mcps
        if mcp.entityUrn == _DS_URN and isinstance(mcp.aspect, OperationClass)
    ]
    assert len(operations) == 1


def _model_and_metric_urns(mcps: Iterable[DatasetMcp]) -> List[Optional[str]]:
    return [
        next(m.entityUrn for m in mcps if isinstance(m.aspect, SemanticModelInfoClass)),
        next(m.entityUrn for m in mcps if isinstance(m.aspect, MetricInfoClass)),
    ]


@pytest.mark.parametrize(
    "config_overrides, expected",
    [
        pytest.param(
            {},
            [
                "urn:li:semanticModel:(urn:li:dataPlatform:powerbi,testworkspace,ds-123)",
                "urn:li:metric:(urn:li:dataPlatform:powerbi,testworkspace.ds-123.green_tripdata_2017,Total Trips)",
            ],
            id="default",
        ),
        pytest.param(
            {"platform_instance": "my_instance"},
            [
                "urn:li:semanticModel:(urn:li:dataPlatform:powerbi,my_instance.testworkspace,ds-123)",
                "urn:li:metric:(urn:li:dataPlatform:powerbi,my_instance.testworkspace.ds-123.green_tripdata_2017,Total Trips)",
            ],
            id="platform_instance",
        ),
        pytest.param(
            {"workspace_id_as_urn_part": True},
            [
                "urn:li:semanticModel:(urn:li:dataPlatform:powerbi,ff23fbe3-7418-42f8-a675-9f10eb2b78cb,ds-123)",
                "urn:li:metric:(urn:li:dataPlatform:powerbi,ff23fbe3-7418-42f8-a675-9f10eb2b78cb.ds-123.green_tripdata_2017,Total Trips)",
            ],
            id="workspace_id_as_urn_part",
        ),
    ],
)
def test_semantic_model_and_metric_urns_are_stable(
    config_overrides: Dict[str, object], expected: List[str]
) -> None:
    # These URNs are public identities: a change to their format orphans the
    # entities earlier runs emitted, so the full strings are pinned.
    mapper = _build_mapper(**config_overrides)
    mcps = mapper.to_datahub_dataset(_dataset(), _workspace())
    assert _model_and_metric_urns(mcps) == expected


def test_schema_and_annotations_emitted_when_extract_dataset_schema_enabled() -> None:
    mapper = _build_mapper(extract_dataset_schema=True)
    mcps = mapper.to_datahub_dataset(_dataset(), _workspace())
    assert _urns_with(mcps, SchemaMetadataClass) == {_DS_URN}
    assert _aspects_of(mcps, SemanticFieldAnnotationClass)


def _same_named_dataset_in_other_workspace() -> PowerBIDataset:
    # Same dataset and table names as _dataset(), so with
    # include_workspace_name_in_dataset_urn off its table gets the same URN.
    dataset = _dataset()
    other = _other_workspace()
    dataset.id = "ds-456"
    dataset.workspace_id = other.id
    dataset.workspace_name = other.name
    return dataset


def _model_links(mcps: Iterable[DatasetMcp]) -> List[str]:
    return [
        m.aspect.semanticModel
        for m in mcps
        if m.entityUrn == _DS_URN and isinstance(m.aspect, SemanticModelPropertiesClass)
    ]


@pytest.mark.parametrize(
    "other_first", [False, True], ids=["test_first", "other_first"]
)
def test_same_named_datasets_in_two_workspaces_keep_one_model(
    other_first: bool,
) -> None:
    mapper = _build_mapper()
    other = _same_named_dataset_in_other_workspace()
    mapper.find_shared_semantic_model_tables([_dataset(), other])
    calls = [(_dataset(), _workspace()), (other, _other_workspace())]
    if other_first:
        calls.reverse()
    inline = {ds.id: mapper.to_datahub_dataset(ds, ws) for ds, ws in calls}
    # A second report or tile on a model maps it again.
    mapper.to_datahub_dataset(*calls[1])
    shared = list(mapper.emit_shared_semantic_model_tables())

    test_model, test_metric = _model_and_metric_urns(inline["ds-123"])
    other_model, _ = _model_and_metric_urns(inline["ds-456"])
    assert other_model is not None and test_model is not None
    assert other_model < test_model
    # Neither model writes the shared table while mapping, but both return its
    # URN, which chart inputs and report lineage are built from...
    field_urn = f"urn:li:schemaField:({_DS_URN},pickup_date)"
    for mcps in inline.values():
        assert {_DS_URN, field_urn} <= {m.entityUrn for m in mcps}
        assert not _model_links(mcps)
        assert not _aspects_of(mcps, ContainerClass)
    # ...and only the model whose URN sorts first writes it, whatever the order.
    assert _model_links(shared) == [other_model]
    assert _urns_with(shared, ContainerClass) == {_DS_URN}
    # A later workspace's stale-removal job may have soft-deleted a field the
    # owner keeps, so the held aspects mark it live again.
    assert field_urn in _urns_with(shared, StatusClass)
    # The other model keeps its own metrics on the shared table.
    assert test_metric == (
        "urn:li:metric:(urn:li:dataPlatform:powerbi,"
        "testworkspace.ds-123.green_tripdata_2017,Total Trips)"
    )
    report = mapper._Mapper__reporter  # type: ignore[attr-defined]
    assert report.semantic_model_tables_skipped == 1
    assert [w.title for w in report.warnings] == ["Semantic Model Table URN Shared"]


def test_shared_table_returns_its_tag_urns_while_mapping() -> None:
    # With modified_since each workspace's stale-removal job records only its
    # own stream, and the table's globalTags aspect is written after the last
    # workspace: the tag must still be in the workspace stream.
    mapper = _build_mapper(extract_endorsements_to_tags=True)
    dataset = _dataset()
    dataset.tags = ["Certified"]
    mapper.find_shared_semantic_model_tables(
        [dataset, _same_named_dataset_in_other_workspace()]
    )
    inline = mapper.to_datahub_dataset(dataset, _workspace())
    assert "urn:li:tag:Certified" in {m.entityUrn for m in inline}
    assert not _aspects_of(inline, GlobalTagsClass)
    # The owner's held aspects write the tag and mark it live again.
    shared = list(mapper.emit_shared_semantic_model_tables())
    assert _urns_with(shared, GlobalTagsClass) == {_DS_URN}
    assert "urn:li:tag:Certified" in _urns_with(shared, StatusClass)


def test_shared_table_mapped_by_one_model_this_run_goes_to_that_model() -> None:
    # The model that sorts first is not mapped (no report uses it, say), so the
    # table goes to the model that is, without a warning.
    mapper = _build_mapper()
    mapper.find_shared_semantic_model_tables(
        [_dataset(), _same_named_dataset_in_other_workspace()]
    )
    inline = mapper.to_datahub_dataset(_dataset(), _workspace())
    test_model, _ = _model_and_metric_urns(inline)
    assert _model_links(mapper.emit_shared_semantic_model_tables()) == [test_model]
    report = mapper._Mapper__reporter  # type: ignore[attr-defined]
    assert report.semantic_model_tables_skipped == 0
    assert not report.warnings


def test_same_dataset_mapped_twice_is_not_a_collision() -> None:
    mapper = _build_mapper()
    mapper.to_datahub_dataset(_dataset(), _workspace())
    again = mapper.to_datahub_dataset(_dataset(), _other_workspace())
    assert _DS_URN in _urns_with(again, SemanticModelPropertiesClass)
    assert _aspects_of(again, MetricInfoClass)
    report = mapper._Mapper__reporter  # type: ignore[attr-defined]
    assert report.semantic_model_tables_skipped == 0


def test_shared_table_check_skips_a_dataset_whose_model_urn_fails() -> None:
    mapper = _build_mapper()
    broken = _same_named_dataset_in_other_workspace()
    broken.id = ""
    mapper.find_shared_semantic_model_tables([broken, _dataset()])
    # The table is not held: the broken dataset never counted as a second model.
    inline = mapper.to_datahub_dataset(_dataset(), _workspace())
    assert _model_links(inline)
    report = mapper._Mapper__reporter  # type: ignore[attr-defined]
    assert [w.title for w in report.warnings] == ["Semantic Model URN Not Built"]
