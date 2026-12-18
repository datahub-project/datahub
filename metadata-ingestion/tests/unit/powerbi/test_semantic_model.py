from dataclasses import dataclass
from typing import Any, Dict, Iterable, List, Optional, Set, Union

import pytest

from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.source_helpers import auto_workunit
from datahub.ingestion.source.common.semantic_model_gate import ResolvedEmitDecision
from datahub.ingestion.source.common.subtypes import DatasetSubTypes
from datahub.ingestion.source.powerbi import (
    powerbi as powerbi_module,
    powerbi_semantic_model as powerbi_semantic_model_module,
)
from datahub.ingestion.source.powerbi.config import (
    PowerBiDashboardSourceConfig,
    PowerBiDashboardSourceReport,
)
from datahub.ingestion.source.powerbi.dataplatform_instance_resolver import (
    ResolvePlatformInstanceFromDatasetTypeMapping,
)
from datahub.ingestion.source.powerbi.powerbi import Mapper, PowerBiDashboardSource
from datahub.ingestion.source.powerbi.rest_api_wrapper.data_classes import (
    Column,
    DatasetRefresh,
    DaxFieldReference,
    FabricArtifact,
    Measure,
    PowerBIDataset,
    Relationship,
    Table,
    Workspace,
)
from datahub.metadata.schema_classes import (
    BrowsePathsV2Class,
    ContainerClass,
    DatasetProfileClass,
    GlobalTagsClass,
    MetadataChangeEventClass,
    MetadataChangeProposalClass,
    MetricInfoClass,
    MetricRelationshipsClass,
    MetricUpstreamsClass,
    NumberTypeClass,
    OperationClass,
    OwnershipClass,
    SchemaMetadataClass,
    SemanticFieldAnnotationClass,
    SemanticFieldTypeClass,
    SemanticModelInfoClass,
    SemanticModelPropertiesClass,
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
_ZONES_URN = (
    "urn:li:dataset:(urn:li:dataPlatform:powerbi,TestWorkspace.TestDataset.zones,PROD)"
)

Emitted = Union[
    MetadataChangeProposalWrapper, MetadataChangeProposalClass, MetadataChangeEventClass
]


@dataclass
class _Setup:
    mapper: Mapper
    report: PowerBiDashboardSourceReport
    config: PowerBiDashboardSourceConfig

    def emit(
        self, dataset: PowerBIDataset, workspace: Optional[Workspace] = None
    ) -> List[Emitted]:
        """Everything one mapping emits: the table MCPs it returns and the
        model and metric entities it queues, as the source turns them into
        workunits."""
        tables = self.mapper.to_datahub_dataset(dataset, workspace or _workspace())
        entities = self.mapper.take_semantic_model_workunits()
        emitted: List[Emitted] = []
        for wu in [*auto_workunit(tables), *entities]:
            assert isinstance(
                wu.metadata,
                (MetadataChangeProposalWrapper, MetadataChangeProposalClass),
            )
            emitted.append(wu.metadata)
        return emitted


def _config(**overrides: Any) -> PowerBiDashboardSourceConfig:
    values: Dict[str, Any] = {
        "tenant_id": "test-tenant-id",
        "client_id": "test-client-id",
        "client_secret": "test-client-secret",
        "emit_semantic_model_entities": True,
        "include_workspace_name_in_dataset_urn": True,
    }
    values.update(overrides)
    return PowerBiDashboardSourceConfig(**values)


def _setup(**overrides: Any) -> _Setup:
    config = _config(**overrides)
    report = PowerBiDashboardSourceReport()
    mapper = Mapper(
        ctx=PipelineContext(run_id="test-run-id"),
        config=config,
        reporter=report,
        dataplatform_instance_resolver=ResolvePlatformInstanceFromDatasetTypeMapping(
            config
        ),
    )
    return _Setup(mapper=mapper, report=report, config=config)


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


def _dataset_with_zones() -> PowerBIDataset:
    """A measure that reads a column of its own table and one of another."""
    dataset = _dataset()
    zones = Table(
        name="zones",
        full_name="TestWorkspace.TestDataset.zones",
        columns=[
            Column(
                name="zone_id",
                dataType="Int64",
                isHidden=False,
                datahubDataType=NumberTypeClass(),
            )
        ],
        measures=[],
    )
    zones.dataset = dataset
    dataset.tables.append(zones)
    dataset.tables[0].measures = [
        Measure(
            name="Trips Per Zone",
            expression=(
                "DIVIDE(COUNT('green_tripdata_2017'[pickup_date]), "
                "DISTINCTCOUNT('zones'[zone_id]))"
            ),
            isHidden=False,
            datahubDataType=NumberTypeClass(),
            references=[
                DaxFieldReference(table="green_tripdata_2017", field="pickup_date"),
                DaxFieldReference(table="zones", field="zone_id"),
            ],
        )
    ]
    return dataset


def _aspects_of(mcps: Iterable[Emitted], cls: type) -> List[Any]:
    return [
        mcp.aspect
        for mcp in mcps
        if isinstance(mcp, MetadataChangeProposalWrapper)
        and isinstance(mcp.aspect, cls)
    ]


def _urns_with(mcps: Iterable[Emitted], cls: type) -> Set[Optional[str]]:
    return {
        mcp.entityUrn
        for mcp in mcps
        if isinstance(mcp, MetadataChangeProposalWrapper)
        and isinstance(mcp.aspect, cls)
    }


def _table_aspects(mcps: Iterable[Emitted], urn: str, cls: type) -> List[Any]:
    return [
        mcp.aspect
        for mcp in mcps
        if isinstance(mcp, MetadataChangeProposalWrapper)
        and mcp.entityUrn == urn
        and isinstance(mcp.aspect, cls)
    ]


def _model_urn(mcps: Iterable[Emitted]) -> str:
    (urn,) = _urns_with(mcps, SemanticModelInfoClass)
    assert urn is not None
    return urn


def test_emits_semantic_model_metric_and_logical_dataset() -> None:
    mcps = _setup().emit(_dataset())

    (model_info,) = _aspects_of(mcps, SemanticModelInfoClass)
    assert model_info.name == "TestDataset"
    assert model_info.externalUrl == "https://app.powerbi.com/datasets/ds-123"
    model_urn = _model_urn(mcps)

    # The table keeps its dataset URN but becomes a Semantic Model Dataset.
    (subtypes,) = _table_aspects(mcps, _DS_URN, SubTypesClass)
    assert subtypes.typeNames == [DatasetSubTypes.SEMANTIC_MODEL_DATASET]
    (props,) = _table_aspects(mcps, _DS_URN, SemanticModelPropertiesClass)
    assert props.alias == "green_tripdata_2017"
    assert props.semanticModel == model_urn
    (browse,) = _table_aspects(mcps, _DS_URN, BrowsePathsV2Class)
    assert [entry.urn for entry in browse.path][1] == model_urn


def test_table_keeps_the_classic_schema() -> None:
    # The SDK would type Power BI columns as NullType; the classic schema keeps
    # the Power BI type mapping.
    mcps = _setup().emit(_dataset())
    (schema,) = _table_aspects(mcps, _DS_URN, SchemaMetadataClass)
    types = {f.fieldPath: type(f.type.type) for f in schema.fields}
    assert types == {
        "pickup_date": StringTypeClass,
        "Total Trips": NumberTypeClass,
    }


def test_field_annotations_distinguish_measure_from_dimension() -> None:
    mcps = _setup().emit(_dataset())

    annotations = {
        mcp.entityUrn: mcp.aspect
        for mcp in mcps
        if isinstance(mcp, MetadataChangeProposalWrapper)
        and isinstance(mcp.aspect, SemanticFieldAnnotationClass)
    }
    assert annotations[f"urn:li:schemaField:({_DS_URN},Total Trips)"].type == (
        SemanticFieldTypeClass.MEASURE
    )
    dimension = annotations[f"urn:li:schemaField:({_DS_URN},pickup_date)"]
    assert dimension.type == SemanticFieldTypeClass.DIMENSION
    # A DateTime column is flagged as a time dimension.
    assert dimension.dimension is not None and dimension.dimension.isTime


def test_schema_and_annotations_skipped_when_extract_dataset_schema_disabled() -> None:
    # Column-level lineage requires schema, so it must be off to disable schema.
    mcps = _setup(
        extract_dataset_schema=False, extract_column_level_lineage=False
    ).emit(_dataset())
    assert not _aspects_of(mcps, SchemaMetadataClass)
    assert not _aspects_of(mcps, SemanticFieldAnnotationClass)
    assert _urns_with(mcps, SemanticModelPropertiesClass) == {_DS_URN}


def test_lineage_chain_metric_to_logical_to_physical() -> None:
    mcps = _setup().emit(_dataset())

    (metric_upstreams,) = _aspects_of(mcps, MetricUpstreamsClass)
    assert [e.destinationUrn for e in metric_upstreams.datasetUpstreams] == [_DS_URN]
    (metric_info,) = _aspects_of(mcps, MetricInfoClass)
    assert "COUNTROWS" in metric_info.expression.dialects[0].expression

    # The logical dataset carries the warehouse lineage of the classic shape.
    (upstreams,) = _table_aspects(mcps, _DS_URN, UpstreamLineageClass)
    assert upstreams.upstreams[0].dataset == (
        "urn:li:dataset:(urn:li:dataPlatform:fabric-onelake,"
        f"{_WORKSPACE_ID}.{_ARTIFACT_ID}.dbo.green_tripdata_2017,PROD)"
    )


def test_metric_reads_the_fields_its_dax_references() -> None:
    mcps = _setup().emit(_dataset_with_zones())

    (metric_upstreams,) = _aspects_of(mcps, MetricUpstreamsClass)
    assert [e.destinationUrn for e in metric_upstreams.datasetUpstreams] == [
        _DS_URN,
        _ZONES_URN,
    ]
    assert [e.destinationUrn for e in metric_upstreams.fieldUpstreams or []] == [
        f"urn:li:schemaField:({_DS_URN},pickup_date)",
        f"urn:li:schemaField:({_ZONES_URN},zone_id)",
    ]


def test_metric_field_lineage_follows_extract_column_level_lineage() -> None:
    mcps = _setup(extract_column_level_lineage=False).emit(_dataset_with_zones())

    (metric_upstreams,) = _aspects_of(mcps, MetricUpstreamsClass)
    assert len(metric_upstreams.datasetUpstreams) == 2
    assert not metric_upstreams.fieldUpstreams


def test_metric_lineage_cleared_when_extract_lineage_disabled() -> None:
    mcps = _setup(extract_lineage=False, extract_column_level_lineage=False).emit(
        _dataset_with_zones()
    )

    (metric_upstreams,) = _aspects_of(mcps, MetricUpstreamsClass)
    assert not metric_upstreams.datasetUpstreams
    assert not metric_upstreams.fieldUpstreams


def test_dataset_mapped_twice_is_counted_and_emitted_once_per_take() -> None:
    setup = _setup()
    # A dataset used by several reports and tiles is mapped once per use.
    setup.mapper.to_datahub_dataset(_dataset(), _workspace())
    again = setup.emit(_dataset())

    assert len(_aspects_of(again, SemanticModelInfoClass)) == 1
    assert len(_aspects_of(again, MetricInfoClass)) == 1
    assert setup.report.semantic_models_emitted == 1
    assert setup.report.semantic_model_datasets_emitted == 1
    assert setup.report.metrics_emitted == 1
    assert setup.report.semantic_model_tables_skipped == 0


def test_dataset_shared_into_another_workspace_keeps_one_identity() -> None:
    setup = _setup()
    from_home = setup.emit(_dataset(), _workspace())
    from_other = setup.emit(_dataset(), _other_workspace())

    # Model and metric URNs come from the dataset's own workspace, not the one
    # whose report reached it, so a shared dataset is one model, not two.
    assert _urns_with(from_other, SemanticModelInfoClass) == _urns_with(
        from_home, SemanticModelInfoClass
    )
    assert _urns_with(from_other, MetricInfoClass) == _urns_with(
        from_home, MetricInfoClass
    )
    (container,) = _table_aspects(from_other, _DS_URN, ContainerClass)
    assert container.container == setup.mapper.make_container_urn_for_workspace(
        _workspace()
    )


def test_home_container_emitted_when_the_home_workspace_is_not_ingested() -> None:
    # The home workspace is filtered out: the model is still filed under it,
    # and the mapper emits that container itself, as for classic tables.
    setup = _setup()
    home_urn = setup.mapper.make_container_urn_for_workspace(_workspace())

    mcps = setup.emit(_dataset(), _other_workspace())

    assert [c.container for c in _aspects_of(mcps, ContainerClass)] == [home_urn]
    assert {
        wu.get_urn() for wu in setup.mapper.generate_missing_owner_containers()
    } == {home_urn}


def test_no_container_or_container_link_when_workspace_containers_disabled() -> None:
    mcps = _setup(extract_workspaces_to_containers=False).emit(_dataset())

    assert not _aspects_of(mcps, ContainerClass)
    (browse,) = _table_aspects(mcps, _DS_URN, BrowsePathsV2Class)
    assert browse.path[0].urn is None


def test_same_named_datasets_in_one_workspace_keep_the_first_model() -> None:
    setup = _setup()
    twin = _dataset()
    twin.id = "ds-456"

    first = setup.emit(_dataset())
    second = setup.emit(twin)
    # A dataset is mapped once per report or tile that uses it.
    setup.emit(twin)

    assert _table_aspects(first, _DS_URN, SemanticModelPropertiesClass)
    # The second model returns the table URN (chart inputs are built from it)
    # but writes nothing over the first model's aspects.
    assert _urns_with(second, SemanticModelPropertiesClass) == set()
    assert _DS_URN in {
        m.entityUrn for m in second if not isinstance(m, MetadataChangeEventClass)
    }
    assert _aspects_of(second, MetricInfoClass)
    assert setup.report.semantic_model_tables_skipped == 1
    # Warnings group by title; each repeat would add a context.
    (warning,) = setup.report.warnings
    assert len(warning.context) == 1


def test_a_table_that_fails_does_not_stop_the_others(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    setup = _setup()
    dataset = _dataset_with_zones()
    table_mcps = setup.mapper.table_mcps

    def fail_on_first_table(*args: Any, **kwargs: Any) -> Any:
        if args[1].name == "green_tripdata_2017":
            raise RuntimeError("boom")
        return table_mcps(*args, **kwargs)

    monkeypatch.setattr(setup.mapper, "table_mcps", fail_on_first_table)

    mcps = setup.emit(dataset)

    assert _urns_with(mcps, SemanticModelPropertiesClass) == {_ZONES_URN}
    # The failed table's measures are not emitted either.
    assert not _aspects_of(mcps, MetricInfoClass)
    setup.emit(dataset)
    assert setup.report.semantic_model_datasets_failed == 1
    (failure,) = setup.report.failures
    assert len(failure.context) == 1


def test_a_metric_that_fails_does_not_stop_its_table(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    setup = _setup()

    def fail(*args: Any, **kwargs: Any) -> Any:
        raise RuntimeError("boom")

    monkeypatch.setattr(setup.mapper, "measure_upstreams", fail)

    mcps = setup.emit(_dataset())

    assert _urns_with(mcps, SemanticModelPropertiesClass) == {_DS_URN}
    assert not _aspects_of(mcps, MetricInfoClass)
    assert setup.report.metrics_failed == 1
    assert setup.report.failures


def test_a_model_that_fails_emits_nothing_for_its_dataset(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    setup = _setup()

    def fail(*args: Any, **kwargs: Any) -> Any:
        raise RuntimeError("boom")

    monkeypatch.setattr(setup.mapper, "dataset_owners", fail)

    mcps = setup.emit(_dataset())
    setup.emit(_dataset())

    assert not _urns_with(mcps, SemanticModelPropertiesClass)
    assert not _aspects_of(mcps, SemanticModelInfoClass)
    assert not _aspects_of(mcps, MetricInfoClass)
    assert setup.report.semantic_model_datasets_failed == len(_dataset().tables)
    (failure,) = setup.report.failures
    assert failure.title == "Semantic Model Not Built"
    assert len(failure.context) == 1


def test_profiling_emitted_for_logical_dataset() -> None:
    dataset = _dataset()
    dataset.tables[0].row_count = 42
    mcps = _setup(profiling={"enabled": True}).emit(dataset)

    (profile,) = _table_aspects(mcps, _DS_URN, DatasetProfileClass)
    assert profile.rowCount == 42


def test_refresh_operation_emitted_for_logical_dataset() -> None:
    dataset = _dataset()
    dataset.last_refresh = DatasetRefresh(
        "req",
        "Scheduled",
        "Completed",
        "2022-02-01T20:56:55.927Z",
        "2022-02-01T20:57:05.053Z",
    )
    mcps = _setup(extract_refresh_history=True).emit(dataset)

    assert len(_table_aspects(mcps, _DS_URN, OperationClass)) == 1


def test_workspace_stream_carries_the_model_and_metric_relationships_patch() -> None:
    # The patch is what lists the metric as top-level in its semantic model; it
    # is a raw MetadataChangeProposalClass, so check it reaches the workspace's
    # workunits through the source, not only the mapper.
    setup = _setup(extract_independent_datasets=True)
    workspace = _workspace()
    workspace.independent_datasets = {"ds-123": _dataset()}
    source = PowerBiDashboardSource.__new__(PowerBiDashboardSource)
    source.source_config = setup.config
    source.mapper = setup.mapper
    source.reporter = setup.report

    metadata = [wu.metadata for wu in source.get_workspace_workunit(workspace)]

    assert _urns_with(metadata, SemanticModelInfoClass)
    (metric_urn,) = _urns_with(metadata, MetricInfoClass)
    patches = [
        m
        for m in metadata
        if isinstance(m, MetadataChangeProposalClass)
        and m.aspectName == MetricRelationshipsClass.ASPECT_NAME
    ]
    assert [p.entityUrn for p in patches] == [metric_urn]


def _model_and_metric_urns(mcps: Iterable[Emitted]) -> List[Optional[str]]:
    (metric_urn,) = _urns_with(mcps, MetricInfoClass)
    return [_model_urn(mcps), metric_urn]


@pytest.mark.parametrize(
    "config_overrides, measure_name, expected",
    [
        pytest.param(
            {},
            "Total Trips",
            [
                "urn:li:semanticModel:(urn:li:dataPlatform:powerbi,testworkspace,ds-123)",
                "urn:li:metric:(urn:li:dataPlatform:powerbi,testworkspace.ds-123.green_tripdata_2017,Total Trips)",
            ],
            id="default",
        ),
        pytest.param(
            {"platform_instance": "my_instance"},
            "Total Trips",
            [
                "urn:li:semanticModel:(urn:li:dataPlatform:powerbi,my_instance.testworkspace,ds-123)",
                "urn:li:metric:(urn:li:dataPlatform:powerbi,my_instance.testworkspace.ds-123.green_tripdata_2017,Total Trips)",
            ],
            id="platform_instance",
        ),
        pytest.param(
            {"workspace_id_as_urn_part": True},
            "Total Trips",
            [
                "urn:li:semanticModel:(urn:li:dataPlatform:powerbi,ff23fbe3-7418-42f8-a675-9f10eb2b78cb,ds-123)",
                "urn:li:metric:(urn:li:dataPlatform:powerbi,ff23fbe3-7418-42f8-a675-9f10eb2b78cb.ds-123.green_tripdata_2017,Total Trips)",
            ],
            id="workspace_id_as_urn_part",
        ),
        pytest.param(
            {"convert_urns_to_lowercase": True},
            "Total Trips",
            [
                "urn:li:semanticModel:(urn:li:dataPlatform:powerbi,testworkspace,ds-123)",
                "urn:li:metric:(urn:li:dataPlatform:powerbi,testworkspace.ds-123.green_tripdata_2017,total trips)",
            ],
            id="convert_urns_to_lowercase",
        ),
        pytest.param(
            {},
            "Margin %",
            [
                "urn:li:semanticModel:(urn:li:dataPlatform:powerbi,testworkspace,ds-123)",
                "urn:li:metric:(urn:li:dataPlatform:powerbi,testworkspace.ds-123.green_tripdata_2017,Margin %25)",
            ],
            id="percent_escaped",
        ),
    ],
)
def test_semantic_model_and_metric_urns_are_stable(
    config_overrides: Dict[str, Any], measure_name: str, expected: List[str]
) -> None:
    # These URNs are public identities: a change to their format orphans the
    # entities earlier runs emitted, so the full strings are pinned.
    dataset = _dataset()
    measures = dataset.tables[0].measures
    assert measures is not None
    measures[0].name = measure_name
    mcps = _setup(**config_overrides).emit(dataset)
    assert _model_and_metric_urns(mcps) == expected


def test_lowercased_urns_keep_tables_with_a_mixed_case_instance() -> None:
    # The classic table URN lowercases the instance prefix too; the logical
    # dataset must land on that same URN rather than fail the table.
    setup = _setup(platform_instance="My_Instance", convert_urns_to_lowercase=True)

    mcps = setup.emit(_dataset())

    assert _urns_with(mcps, SemanticModelPropertiesClass) == {
        "urn:li:dataset:(urn:li:dataPlatform:powerbi,my_instance.testworkspace.testdataset.green_tripdata_2017,PROD)"
    }
    assert not setup.report.failures


def test_model_and_metric_follow_the_configured_platform() -> None:
    # Tables use platform_name, so the model and metric must too or the
    # membership and lineage links point at another platform.
    mcps = _setup(platform_name="my_powerbi").emit(_dataset())
    model_urn, metric_urn = _model_and_metric_urns(mcps)
    assert model_urn is not None and "urn:li:dataPlatform:my_powerbi" in model_urn
    assert metric_urn is not None and "urn:li:dataPlatform:my_powerbi" in metric_urn
    assert _urns_with(mcps, SemanticModelPropertiesClass) == {
        _DS_URN.replace("dataPlatform:powerbi", "dataPlatform:my_powerbi")
    }


def test_explicit_true_requires_workspace_in_table_urns() -> None:
    with pytest.raises(ValueError, match="include_workspace_name_in_dataset_urn"):
        _config(include_workspace_name_in_dataset_urn=False)


@pytest.mark.parametrize("include_workspace", [True, False])
def test_server_auto_enable_needs_workspace_in_table_urns(
    monkeypatch: pytest.MonkeyPatch, include_workspace: bool
) -> None:
    probes: List[Any] = []

    def resolve(*args: Any, **kwargs: Any) -> ResolvedEmitDecision:
        probes.append(args)
        return ResolvedEmitDecision(
            enabled=True,
            reason="server auto-enabled",
            is_saas=True,
            version=None,
            metrics_enabled=True,
            entity_types_capable=True,
        )

    monkeypatch.setattr(powerbi_module, "resolve_and_report_emission", resolve)
    source = PowerBiDashboardSource.__new__(PowerBiDashboardSource)
    source.source_config = _config(
        emit_semantic_model_entities=None,
        include_workspace_name_in_dataset_urn=include_workspace,
    )
    source.reporter = PowerBiDashboardSourceReport()

    source._resolve_semantic_model_emission(PipelineContext(run_id="test-run-id"))

    # Turning it on without the workspace in table URNs would change every
    # table URN, so that path keeps the classic shape without asking the server.
    assert source.source_config.emit_semantic_model_entities is include_workspace
    assert bool(probes) is include_workspace
    assert not source.reporter.warnings


def test_dataset_containers_ignored_with_a_warning() -> None:
    source = PowerBiDashboardSource.__new__(PowerBiDashboardSource)
    source.source_config = _config(extract_datasets_to_containers=True)
    source.reporter = PowerBiDashboardSourceReport()

    source._resolve_semantic_model_emission(PipelineContext(run_id="test-run-id"))

    # No graph is the OSS path, where an explicit true is honoured.
    assert source.source_config.emit_semantic_model_entities is True
    assert source.reporter.warnings


def _dataset_with_relationship() -> PowerBIDataset:
    dataset = _dataset_with_zones()
    trips = dataset.tables[0]
    assert trips.columns is not None
    # Key columns are usually hidden; the join must still resolve.
    trips.columns.append(
        Column(
            name="zone_id",
            dataType="Int64",
            isHidden=True,
            datahubDataType=NumberTypeClass(),
        )
    )
    dataset.relationships = [
        Relationship("r1", "GREEN_TRIPDATA_2017", "ZONE_ID", "zones", "zone_id"),
        Relationship("r2", "green_tripdata_2017", "zone_id", "missing", "id"),
    ]
    return dataset


def _relationships_setup() -> _Setup:
    return _setup(extract_model_relationships=True, enrich_from_item_definitions=True)


def test_model_carries_the_relationships_between_its_tables() -> None:
    setup = _relationships_setup()
    mcps = setup.emit(_dataset_with_relationship())

    (model_info,) = _aspects_of(mcps, SemanticModelInfoClass)
    (relationship,) = model_info.relationships
    # Aliases are the logical datasets' aliases, in the model's spelling.
    assert relationship.from_ == "green_tripdata_2017"
    assert relationship.fromColumns == ["zone_id"]
    assert relationship.to == "zones"
    assert relationship.toColumns == ["zone_id"]
    # The foreign-key path and the model resolve the same relationships.
    assert setup.report.relationships_unresolved == 1


def test_model_relationships_follow_extract_model_relationships() -> None:
    mcps = _setup().emit(_dataset_with_relationship())
    (model_info,) = _aspects_of(mcps, SemanticModelInfoClass)
    assert not model_info.relationships


def test_inactive_relationships_are_skipped_and_counted() -> None:
    setup = _relationships_setup()
    dataset = _dataset_with_relationship()
    dataset.relationships[0].is_active = False
    mcps = setup.emit(dataset)

    (model_info,) = _aspects_of(mcps, SemanticModelInfoClass)
    assert not model_info.relationships
    assert setup.report.semantic_model_inactive_relationships_skipped == 1


def test_relationship_to_a_table_of_another_model_is_dropped() -> None:
    setup = _relationships_setup()
    setup.emit(_dataset())
    twin = _dataset_with_relationship()
    twin.id = "ds-456"
    twin.relationships += [
        Relationship("r3", "zones", "zone_id", "green_tripdata_2017", "zone_id"),
        Relationship(
            "r4",
            "green_tripdata_2017",
            "zone_id",
            "zones",
            "zone_id",
            is_active=False,
        ),
    ]

    # green_tripdata_2017 stays with the first model.
    mcps = setup.emit(twin)
    (model_info,) = _aspects_of(mcps, SemanticModelInfoClass)
    assert not model_info.relationships
    # r1 starts at the other model's table and r3 ends there; r2's target is
    # not in the dataset, and r4 is inactive.
    assert setup.report.semantic_model_relationships_dropped == 2
    assert setup.report.semantic_model_inactive_relationships_skipped == 1
    # The other model's table is not resolved here, so r2 raises no warning.
    assert setup.report.relationships_unresolved == 0


def test_tables_sharing_a_urn_keep_only_the_join_paths_of_the_held_alias() -> None:
    setup = _relationships_setup()
    dataset = _dataset_with_relationship()
    trips = dataset.tables[0]
    twin = Table(
        name="green tripdata 2017",
        full_name=trips.full_name,
        columns=trips.columns,
        measures=[],
    )
    twin.dataset = dataset
    # The SDK keeps the alias attached last for the shared URN.
    dataset.tables.insert(0, twin)
    dataset.relationships = [
        Relationship("r1", "green tripdata 2017", "zone_id", "zones", "zone_id")
    ]

    mcps = setup.emit(dataset)

    (model_info,) = _aspects_of(mcps, SemanticModelInfoClass)
    assert not model_info.relationships
    assert not setup.report.failures


def test_relationships_that_fail_leave_the_tables_and_model(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    setup = _relationships_setup()

    def fail(*args: Any, **kwargs: Any) -> Any:
        raise RuntimeError("boom")

    monkeypatch.setattr(
        powerbi_semantic_model_module.SemanticModel, "set_relationships", fail
    )

    mcps = setup.emit(_dataset_with_relationship())

    assert _urns_with(mcps, SemanticModelPropertiesClass) == {_DS_URN, _ZONES_URN}
    (model_info,) = _aspects_of(mcps, SemanticModelInfoClass)
    assert not model_info.relationships
    assert setup.report.semantic_model_relationships_failed == 1
    assert [f.title for f in setup.report.failures] == [
        "Semantic Model Relationships Not Built"
    ]


def test_an_entity_that_fails_validation_does_not_stop_the_others(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    setup = _setup()

    def fail(*args: Any, **kwargs: Any) -> Any:
        raise RuntimeError("boom")

    monkeypatch.setattr(powerbi_semantic_model_module.SemanticModel, "as_mcps", fail)

    mcps = setup.emit(_dataset())

    assert not _aspects_of(mcps, SemanticModelInfoClass)
    assert _aspects_of(mcps, MetricInfoClass)
    assert setup.report.semantic_entities_failed == 1
    assert setup.report.semantic_models_emitted == 0
    assert setup.report.metrics_emitted == 1
    assert [f.title for f in setup.report.failures] == ["Semantic Entity Not Emitted"]


def test_unresolved_relationships_are_counted_per_dataset() -> None:
    # Classic shape: two datasets with the same table and relationship names.
    setup = _relationships_setup()
    setup.config.emit_semantic_model_entities = False
    for dataset_id in ("ds-1", "ds-2"):
        dataset = _dataset_with_relationship()
        dataset.id = dataset_id
        setup.emit(dataset)
        setup.emit(dataset)
    assert setup.report.relationships_unresolved == 2


def test_model_carries_the_dataset_owner_and_endorsement_tags() -> None:
    dataset = _dataset()
    dataset.configuredBy = "owner@example.com"
    dataset.tags = ["Certified"]
    mcps = _setup(
        extract_ownership=True,
        ownership={"dataset_configured_by_as_owner": True},
        extract_endorsements_to_tags=True,
    ).emit(dataset)
    model_urn = _model_urn(mcps)

    (ownership,) = _table_aspects(mcps, model_urn, OwnershipClass)
    # The same owner as the model's tables.
    assert [o.owner for o in ownership.owners] == [
        o.owner for o in _table_aspects(mcps, _DS_URN, OwnershipClass)[0].owners
    ]
    (tags,) = _table_aspects(mcps, model_urn, GlobalTagsClass)
    assert [t.tag for t in tags.tags] == ["urn:li:tag:Certified"]


def test_model_has_no_owner_or_tags_when_their_extraction_is_off() -> None:
    dataset = _dataset()
    dataset.configuredBy = "owner@example.com"
    dataset.tags = ["Certified"]
    mcps = _setup().emit(dataset)
    model_urn = _model_urn(mcps)
    assert not _table_aspects(mcps, model_urn, OwnershipClass)
    assert not _table_aspects(mcps, model_urn, GlobalTagsClass)


def _dataset_with_hidden_fields() -> PowerBIDataset:
    dataset = _dataset()
    table = dataset.tables[0]
    assert table.columns is not None and table.measures is not None
    table.columns.append(
        Column(
            name="vendor_key",
            dataType="Int64",
            isHidden=True,
            datahubDataType=NumberTypeClass(),
        )
    )
    table.measures.append(
        Measure(
            name="Helper",
            expression="SUM(green_tripdata_2017[vendor_key])",
            isHidden=True,
            datahubDataType=NumberTypeClass(),
        )
    )
    return dataset


_HIDDEN_FIELD_URNS = {
    f"urn:li:schemaField:({_DS_URN},vendor_key)",
    f"urn:li:schemaField:({_DS_URN},Helper)",
}


def test_hidden_measures_are_not_metrics_but_stay_annotated_fields() -> None:
    setup = _setup()
    mcps = setup.emit(_dataset_with_hidden_fields())

    assert [m.name for m in _aspects_of(mcps, MetricInfoClass)] == ["Total Trips"]
    assert setup.report.hidden_measures_skipped == 1
    # Annotated, so stale-entity removal keeps their schemaField entities.
    assert _urns_with(mcps, SemanticFieldAnnotationClass) >= _HIDDEN_FIELD_URNS


def test_include_hidden_measures_as_metrics() -> None:
    setup = _setup(include_hidden_measures_as_metrics=True)
    mcps = setup.emit(_dataset_with_hidden_fields())

    assert {m.name for m in _aspects_of(mcps, MetricInfoClass)} == {
        "Total Trips",
        "Helper",
    }
    assert setup.report.hidden_measures_skipped == 0
