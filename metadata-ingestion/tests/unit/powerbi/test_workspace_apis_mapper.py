"""Mapper behaviour added for metadata_api_mode: workspace_apis."""

from typing import Any, List, Optional
from unittest.mock import MagicMock, patch

from datahub.ingestion.source.powerbi.config import (
    Constant,
    PowerBiDashboardSourceConfig,
    PowerBiDashboardSourceReport,
    SupportedDataPlatform,
)
from datahub.ingestion.source.powerbi.dataplatform_instance_resolver import (
    create_dataplatform_instance_resolver,
)
from datahub.ingestion.source.powerbi.m_query.data_classes import (
    DataPlatformTable,
    Lineage,
)
from datahub.ingestion.source.powerbi.powerbi import Mapper
from datahub.ingestion.source.powerbi.rest_api_wrapper.data_classes import (
    Column,
    DatasetRefresh,
    FabricArtifact,
    Measure,
    MeasureReference,
    Page,
    PageFieldReference,
    PowerBIDataset,
    Relationship,
    Report,
    ReportType,
    Table,
    Workspace,
)
from datahub.metadata.schema_classes import (
    InputFieldsClass,
    NumberTypeClass,
    OperationClass,
    OperationTypeClass,
    SchemaMetadataClass,
    UpstreamLineageClass,
)
from datahub.sql_parsing.sqlglot_lineage import (
    ColumnLineageInfo,
    ColumnRef,
    DownstreamColumnRef,
)

SNOWFLAKE_A = "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.sch.a,PROD)"
SNOWFLAKE_B = "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.sch.b,PROD)"


def _config(**overrides: Any) -> PowerBiDashboardSourceConfig:
    base = {
        "client_id": "foo",
        "client_secret": "bar",
        "tenant_id": "0B0C960B-FCDF-4D0F-8C45-2E03BB59DDEB",
        "convert_lineage_urns_to_lowercase": False,
        "metadata_api_mode": "workspace_apis",
    }
    base.update(overrides)
    return PowerBiDashboardSourceConfig.model_validate(base)


def _mapper(config: Optional[PowerBiDashboardSourceConfig] = None) -> Mapper:
    config = config or _config()
    return Mapper(
        ctx=MagicMock(),
        config=config,
        reporter=PowerBiDashboardSourceReport(),
        dataplatform_instance_resolver=create_dataplatform_instance_resolver(config),
    )


def _workspace() -> Workspace:
    return Workspace(
        id="ws-1",
        name="demo-workspace",
        type="Workspace",
        webUrl=None,
        datasets={},
        dashboards={},
        reports={},
        report_endorsements={},
        dashboard_endorsements={},
        scan_result={},
        independent_datasets={},
        app=None,
    )


def _column(name: str) -> Column:
    return Column(
        name=name, dataType="Int64", isHidden=False, datahubDataType=NumberTypeClass()
    )


def _dataset(tables: List[Table], **overrides: Any) -> PowerBIDataset:
    dataset = PowerBIDataset(
        id="ds-1",
        name="Model",
        description="",
        webUrl=None,
        workspace_id="ws-1",
        workspace_name="demo-workspace",
        parameters={},
        tables=tables,
        tags=[],
        **overrides,
    )
    for table in tables:
        table.dataset = dataset
    return dataset


def _urn(mapper: Mapper, table: Table) -> str:
    return mapper.make_dataset_urn_for_table(table)


def _lineage_aspect(mcps: List[Any]) -> Optional[UpstreamLineageClass]:
    for mcp in mcps:
        if isinstance(mcp.aspect, UpstreamLineageClass):
            return mcp.aspect
    return None


def test_fine_grained_lineage_emitted_once_per_lineage_not_per_upstream() -> None:
    """Regression: column lineage used to be appended once per upstream table."""
    mapper = _mapper()
    table = Table(name="Orders", full_name="Model.Orders", expression="let ...")
    dataset = _dataset([table])
    lineage = Lineage(
        upstreams=[
            DataPlatformTable(SupportedDataPlatform.SNOWFLAKE.value, SNOWFLAKE_A),
            DataPlatformTable(SupportedDataPlatform.SNOWFLAKE.value, SNOWFLAKE_B),
        ],
        column_lineage=[
            ColumnLineageInfo(
                downstream=DownstreamColumnRef(table=None, column="id"),
                upstreams=[ColumnRef(table=SNOWFLAKE_A, column="id")],
            ),
            ColumnLineageInfo(
                downstream=DownstreamColumnRef(table=None, column="amount"),
                upstreams=[ColumnRef(table=SNOWFLAKE_B, column="amount")],
            ),
        ],
    )
    with patch(
        "datahub.ingestion.source.powerbi.powerbi.parser.get_upstream_tables",
        return_value=[lineage],
    ):
        aspect = _lineage_aspect(
            mapper.extract_lineage(table, _urn(mapper, table), _workspace())
        )

    assert aspect is not None
    assert len(aspect.upstreams) == 2
    assert aspect.fineGrainedLineages is not None
    assert len(aspect.fineGrainedLineages) == 2
    assert dataset.tables == [table]


def test_measure_references_become_cross_table_fine_grained_lineage() -> None:
    mapper = _mapper()
    policies = Table(
        name="Policies", full_name="Model.Policies", columns=[_column("Premium")]
    )
    kpis = Table(
        name="KPIs",
        full_name="Model.KPIs",
        columns=[_column("Value")],
        measures=[
            Measure(
                name="Total Premium",
                expression="SUM('Policies'[Premium])",
                isHidden=False,
                references=[MeasureReference("Policies", "Premium")],
            ),
            Measure(
                name="Self Ref",
                expression="SUM('KPIs'[Value])",
                isHidden=False,
                references=[MeasureReference("KPIs", "Value")],
            ),
            Measure(
                name="Ghost",
                expression="SUM('Policies'[Renamed])",
                isHidden=False,
                references=[MeasureReference("Policies", "Renamed")],
            ),
            Measure(
                name="Ratio",
                expression="[Total Premium] / 2",
                isHidden=False,
                references=[MeasureReference(None, "Total Premium")],
            ),
        ],
    )
    _dataset([policies, kpis])
    with patch(
        "datahub.ingestion.source.powerbi.powerbi.parser.get_upstream_tables",
        return_value=[],
    ):
        aspect = _lineage_aspect(
            mapper.extract_lineage(kpis, _urn(mapper, kpis), _workspace())
        )

    assert aspect is not None
    assert [u.dataset for u in aspect.upstreams] == [_urn(mapper, policies)]
    assert aspect.fineGrainedLineages is not None
    # Only the resolvable cross-table reference produces an edge: the
    # same-table reference, the bare measure reference and the reference to a
    # column Policies does not expose are skipped.
    assert len(aspect.fineGrainedLineages) == 1
    edge = aspect.fineGrainedLineages[0]
    assert edge.downstreams == [
        f"urn:li:schemaField:({_urn(mapper, kpis)},Total Premium)"
    ]
    assert edge.upstreams == [f"urn:li:schemaField:({_urn(mapper, policies)},Premium)"]
    assert mapper._Mapper__reporter.measure_references_unresolved == 1  # type: ignore[attr-defined]


def test_measure_references_match_model_names_case_insensitively() -> None:
    mapper = _mapper()
    policies = Table(
        name="Policies", full_name="Model.Policies", columns=[_column("Premium")]
    )
    kpis = Table(
        name="KPIs",
        full_name="Model.KPIs",
        measures=[
            Measure(
                name="Total Premium",
                expression="SUM('policies'[premium])",
                isHidden=False,
                references=[MeasureReference("policies", "premium")],
            ),
            Measure(
                name="Missing Table",
                expression="SUM('Claims'[Amount])",
                isHidden=False,
                references=[MeasureReference("Claims", "Amount")],
            ),
        ],
    )
    _dataset([policies, kpis])
    with patch(
        "datahub.ingestion.source.powerbi.powerbi.parser.get_upstream_tables",
        return_value=[],
    ):
        aspect = _lineage_aspect(
            mapper.extract_lineage(kpis, _urn(mapper, kpis), _workspace())
        )

    assert aspect is not None
    assert aspect.fineGrainedLineages is not None
    # Edges carry the model's own casing, so they land on the emitted fields.
    assert [e.upstreams for e in aspect.fineGrainedLineages] == [
        [f"urn:li:schemaField:({_urn(mapper, policies)},Premium)"]
    ]
    assert mapper._Mapper__reporter.measure_references_unresolved == 1  # type: ignore[attr-defined]


def _directlake_tables() -> List[Table]:
    policies = Table(
        name="Policies", full_name="Model.Policies", columns=[_column("Premium")]
    )
    kpis = Table(
        name="KPIs",
        full_name="Model.KPIs",
        storage_mode=Constant.DIRECT_LAKE,
        source_expression="kpis",
        measures=[
            Measure(
                name="Total Premium",
                expression="SUM('Policies'[Premium])",
                isHidden=False,
                references=[MeasureReference("Policies", "Premium")],
            )
        ],
    )
    _dataset([policies, kpis], dependent_on_artifact_id="lh-1")
    return [policies, kpis]


def test_directlake_lineage_withheld_when_onelake_source_unresolved() -> None:
    """Without the OneLake edge, an aspect holding only model-internal edges
    would replace the OneLake lineage written by earlier runs."""
    mapper = _mapper()
    _, kpis = _directlake_tables()

    mcps = mapper.extract_lineage(kpis, _urn(mapper, kpis), _workspace())

    assert _lineage_aspect(mcps) is None
    assert mapper._Mapper__reporter.directlake_lineage_withheld == 1  # type: ignore[attr-defined]


def test_directlake_lineage_withheld_when_sql_endpoint_unknown() -> None:
    """The model's SQL endpoint could not be read (expressions part failed),
    so the dataset has no artifact id; the stored OneLake edge still stays."""
    mapper = _mapper()
    _, kpis = _directlake_tables()
    assert kpis.dataset is not None
    kpis.dataset.dependent_on_artifact_id = None

    mcps = mapper.extract_lineage(kpis, _urn(mapper, kpis), _workspace())

    assert _lineage_aspect(mcps) is None
    assert mapper._Mapper__reporter.directlake_lineage_withheld == 1  # type: ignore[attr-defined]


def test_directlake_lineage_withheld_when_partition_source_unparsed() -> None:
    mapper = _mapper()
    _, kpis = _directlake_tables()
    kpis.source_expression = None

    mcps = mapper.extract_lineage(kpis, _urn(mapper, kpis), _workspace())

    assert _lineage_aspect(mcps) is None
    assert mapper._Mapper__reporter.directlake_lineage_withheld == 1  # type: ignore[attr-defined]


def test_directlake_lineage_unresolved_is_reported_without_model_edges() -> None:
    """With no model-internal edges nothing would be withheld, but the
    missing OneLake edge must still reach the report."""
    mapper = _mapper()
    _, kpis = _directlake_tables()
    kpis.measures = []

    mcps = mapper.extract_lineage(kpis, _urn(mapper, kpis), _workspace())

    reporter = mapper._Mapper__reporter  # type: ignore[attr-defined]
    assert _lineage_aspect(mcps) is None
    assert reporter.directlake_lineage_unresolved == 1
    assert reporter.directlake_lineage_withheld == 0
    assert any(w.title == "DirectLake Lineage Not Resolved" for w in reporter.warnings)


def test_directlake_lineage_merges_onelake_and_model_internal_edges() -> None:
    mapper = _mapper()
    policies, kpis = _directlake_tables()
    workspace = _workspace()
    # The TMDL's artifact id ("lh-1") need not share the Fabric API's casing.
    workspace.fabric_artifacts = {
        "LH-1": FabricArtifact(
            id="LH-1", name="Lake", artifact_type="Lakehouse", workspace_id="ws-1"
        )
    }

    aspect = _lineage_aspect(
        mapper.extract_lineage(kpis, _urn(mapper, kpis), workspace)
    )

    assert aspect is not None
    upstreams = [u.dataset for u in aspect.upstreams]
    assert len(upstreams) == 2
    assert "fabric-onelake" in upstreams[0]
    assert upstreams[1] == _urn(mapper, policies)
    assert aspect.fineGrainedLineages is not None
    assert mapper._Mapper__reporter.directlake_lineage_withheld == 0  # type: ignore[attr-defined]
    assert mapper._Mapper__reporter.directlake_lineage_unresolved == 0  # type: ignore[attr-defined]


def _fact_with_measure() -> List[Table]:
    policies = Table(
        name="Policies", full_name="Model.Policies", columns=[_column("Premium")]
    )
    orders = Table(
        name="Orders",
        full_name="Model.Orders",
        expression="let Source = Snowflake.Databases(...) in Source",
        measures=[
            Measure(
                name="Total Premium",
                expression="SUM('Policies'[Premium])",
                isHidden=False,
                references=[MeasureReference("Policies", "Premium")],
            )
        ],
    )
    _dataset([policies, orders])
    return [policies, orders]


def test_model_internal_lineage_withheld_when_m_source_unresolved() -> None:
    """An aspect with only same-model edges would replace the external
    lineage stored by earlier runs when this run's M parse found nothing."""
    mapper = _mapper()
    _, orders = _fact_with_measure()
    with patch(
        "datahub.ingestion.source.powerbi.powerbi.parser.get_upstream_tables",
        return_value=[],
    ):
        mcps = mapper.extract_lineage(orders, _urn(mapper, orders), _workspace())

    assert _lineage_aspect(mcps) is None
    assert mapper._Mapper__reporter.model_internal_lineage_withheld == 1  # type: ignore[attr-defined]


def test_model_internal_lineage_merged_with_resolved_m_source() -> None:
    mapper = _mapper()
    policies, orders = _fact_with_measure()
    lineage = Lineage(
        upstreams=[
            DataPlatformTable(SupportedDataPlatform.SNOWFLAKE.value, SNOWFLAKE_A)
        ],
        column_lineage=[],
    )
    with patch(
        "datahub.ingestion.source.powerbi.powerbi.parser.get_upstream_tables",
        return_value=[lineage],
    ):
        aspect = _lineage_aspect(
            mapper.extract_lineage(orders, _urn(mapper, orders), _workspace())
        )

    assert aspect is not None
    assert [u.dataset for u in aspect.upstreams] == [
        SNOWFLAKE_A,
        _urn(mapper, policies),
    ]
    assert mapper._Mapper__reporter.model_internal_lineage_withheld == 0  # type: ignore[attr-defined]


def test_calculated_table_depends_on_referenced_model_tables() -> None:
    mapper = _mapper()
    policies = Table(name="Policies", full_name="Model.Policies")
    claims = Table(name="Claims", full_name="Model.Claims")
    by_state = Table(
        name="By State",
        full_name="Model.By_State",
        calculated_expression="SUMMARIZE('Policies', 'Policies'[State], \"N\", COUNTROWS('Claims'))",
    )
    _dataset([policies, claims, by_state])
    with patch(
        "datahub.ingestion.source.powerbi.powerbi.parser.get_upstream_tables",
        return_value=[],
    ):
        aspect = _lineage_aspect(
            mapper.extract_lineage(by_state, _urn(mapper, by_state), _workspace())
        )
    assert aspect is not None
    assert [u.dataset for u in aspect.upstreams] == [
        _urn(mapper, policies),
        _urn(mapper, claims),
    ]
    assert aspect.fineGrainedLineages is None


def test_relationships_become_foreign_keys_with_datahub_field_semantics() -> None:
    mapper = _mapper(_config(extract_model_relationships=True))
    policies = Table(
        name="Policies", full_name="Model.Policies", columns=[_column("PolicyId")]
    )
    claims = Table(
        name="Claims", full_name="Model.Claims", columns=[_column("PolicyId")]
    )
    _dataset(
        [policies, claims],
        relationships=[
            Relationship("r1", "Claims", "PolicyId", "Policies", "PolicyId"),
            Relationship("r2", "Claims", "PolicyId", "Missing", "Id", is_active=False),
            # A renamed column: no key to a schema field that does not exist.
            Relationship("r3", "Claims", "OldPolicyId", "Policies", "PolicyId"),
        ],
    )
    claims_urn = _urn(mapper, claims)
    schema = mapper.extract_dataset_schema(claims, claims_urn)[0].aspect
    assert isinstance(schema, SchemaMetadataClass)
    assert schema.foreignKeys is not None
    assert len(schema.foreignKeys) == 1
    fk = schema.foreignKeys[0]
    assert fk.name == "Claims.PolicyId -> Policies.PolicyId"
    # sourceFields are on this dataset, foreignFields on the referenced one.
    assert fk.sourceFields == [f"urn:li:schemaField:({claims_urn},PolicyId)"]
    assert fk.foreignDataset == _urn(mapper, policies)
    assert fk.foreignFields == [
        f"urn:li:schemaField:({_urn(mapper, policies)},PolicyId)"
    ]
    reporter = mapper._Mapper__reporter  # type: ignore[attr-defined]
    assert reporter.relationships_unresolved == 2
    # Same-title warnings are aggregated into one entry by the reporter.
    assert [w.title for w in reporter.warnings] == ["Relationship Not Mapped"]

    # The `from` side owns the constraint; the `to` table gets none.
    policies_schema = mapper.extract_dataset_schema(policies, _urn(mapper, policies))[
        0
    ].aspect
    assert isinstance(policies_schema, SchemaMetadataClass)
    assert not policies_schema.foreignKeys


def test_refresh_operation_only_for_completed_refresh_with_parseable_time() -> None:
    mapper = _mapper(_config(extract_refresh_history=True))
    table = Table(name="T", full_name="Model.T")

    completed = _dataset(
        [table],
        last_refresh=DatasetRefresh(
            "req",
            "Scheduled",
            "Completed",
            "2022-02-01T20:56:55.927Z",
            "2022-02-01T20:57:05.053Z",
        ),
    )
    mcp = mapper._refresh_operation_mcp(completed, _urn(mapper, table))
    assert mcp is not None
    assert isinstance(mcp.aspect, OperationClass)
    assert mcp.aspect.operationType == OperationTypeClass.CUSTOM
    assert mcp.aspect.customOperationType == "REFRESH"
    assert mcp.aspect.lastUpdatedTimestamp == 1643749025053
    assert mcp.aspect.customProperties == {
        "refreshType": "Scheduled",
        "status": "Completed",
        "requestId": "req",
        "startTime": "2022-02-01T20:56:55.927Z",
    }

    failed = _dataset(
        [table],
        last_refresh=DatasetRefresh(
            "req", "Scheduled", "Failed", None, "2022-02-01T20:57:05Z"
        ),
    )
    assert mapper._refresh_operation_mcp(failed, _urn(mapper, table)) is None

    unparseable = _dataset(
        [table],
        last_refresh=DatasetRefresh("req", "Scheduled", "Completed", None, "yesterday"),
    )
    assert mapper._refresh_operation_mcp(unparseable, _urn(mapper, table)) is None
    assert mapper._Mapper__reporter.refresh_history_unparseable == 1  # type: ignore[attr-defined]

    assert _mapper()._refresh_operation_mcp(completed, _urn(mapper, table)) is None


def test_page_input_fields_resolve_against_dataset_schema() -> None:
    mapper = _mapper(_config(extract_report_field_usage=True))
    policies = Table(
        name="Policies",
        full_name="Model.Policies",
        columns=[_column("State")],
        measures=[Measure(name="Total", expression="1", isHidden=False)],
    )
    dataset = _dataset([policies])
    page = Page(
        id="r1.p1",
        displayName="Overview",
        name="p1",
        order=0,
        field_references=[
            PageFieldReference("Policies", "State", "column"),
            # Visual references resolve case-insensitively, as in Power BI.
            PageFieldReference("policies", "TOTAL", "measure"),
            PageFieldReference("Policies", "Gone", "column"),
            PageFieldReference("Other", "X", "column"),
        ],
        visual_count=2,
        visual_types=["card"],
    )
    report = Report(
        id="r1",
        name="Report",
        type=ReportType.PowerBIReport,
        webUrl=None,
        embedUrl=None,
        description="",
        dataset_id=dataset.id,
        dataset=dataset,
        pages=[page],
        users=[],
        tags=[],
    )
    mcp = mapper._page_input_fields_mcp(
        page, report, "urn:li:chart:(powerbi,pages.r1.p1)"
    )
    assert mcp is not None
    assert isinstance(mcp.aspect, InputFieldsClass)
    policies_urn = _urn(mapper, policies)
    assert [f.schemaFieldUrn for f in mcp.aspect.fields] == [
        f"urn:li:schemaField:({policies_urn},State)",
        f"urn:li:schemaField:({policies_urn},Total)",
    ]
    assert [f.schemaField.fieldPath for f in mcp.aspect.fields if f.schemaField] == [
        "State",
        "Total",
    ]
    assert mapper._Mapper__reporter.report_field_references_unresolved == 2  # type: ignore[attr-defined]


def test_extract_report_visual_charts_emits_column_lineage_before_pages() -> None:
    from datahub.ingestion.source.common.subtypes import BIAssetSubTypes
    from datahub.ingestion.source.powerbi.rest_api_wrapper.data_classes import (
        Visual,
        Workspace,
    )
    from datahub.metadata.schema_classes import (
        ChartInfoClass,
        DashboardInfoClass,
        SubTypesClass,
    )

    mapper = _mapper(_config(extract_report_visual_charts=True))
    policies = Table(
        name="Policies",
        full_name="Model.Policies",
        columns=[_column("State")],
        measures=[Measure(name="Total", expression="1", isHidden=False)],
    )
    dataset = _dataset([policies])
    visual = Visual(
        id="vis1",
        name="barChart",
        visual_type="barChart",
        field_references=[
            PageFieldReference("Policies", "State", "column"),
            PageFieldReference("policies", "TOTAL", "measure"),
        ],
    )
    page = Page(
        id="r1.p1",
        displayName="Overview",
        name="p1",
        order=0,
        field_references=visual.field_references,
        visual_count=1,
        visual_types=["barChart"],
        visuals=[visual],
    )
    report = Report(
        id="r1",
        name="Report",
        type=ReportType.PowerBIReport,
        webUrl=None,
        embedUrl=None,
        description="",
        dataset_id=dataset.id,
        dataset=dataset,
        pages=[page],
        users=[],
        tags=[],
    )
    workspace = Workspace(
        id="ws1",
        name="Workspace",
        type="Workspace",
        dashboards=[],
        reports=[report],
        datasets={},
        report_endorsements={},
        dashboard_endorsements={},
        scan_result={},
        independent_datasets=[],
        app=None,
    )

    ds_mcps = mapper.to_datahub_dataset(dataset, workspace)
    chart_mcps = mapper.pages_to_chart([page], workspace, ds_mcps, report)
    report_mcps = mapper.report_to_dashboard(workspace, report, chart_mcps, [], [])

    policies_urn = _urn(mapper, policies)
    visual_urn = "urn:li:chart:(powerbi,pages.r1.p1.visuals.vis1)"
    page_urn = "urn:li:chart:(powerbi,pages.r1.p1)"

    visual_info = next(
        m.aspect
        for m in chart_mcps
        if m.entityUrn == visual_urn and isinstance(m.aspect, ChartInfoClass)
    )
    assert visual_info.inputs == [policies_urn]
    assert visual_info.customProperties == {
        "visualId": "vis1",
        "visualType": "barChart",
    }

    visual_input_fields = next(
        m.aspect
        for m in chart_mcps
        if m.entityUrn == visual_urn and isinstance(m.aspect, InputFieldsClass)
    )
    assert [f.schemaFieldUrn for f in visual_input_fields.fields] == [
        f"urn:li:schemaField:({policies_urn},State)",
        f"urn:li:schemaField:({policies_urn},Total)",
    ]

    visual_subtype = next(
        m.aspect
        for m in chart_mcps
        if m.entityUrn == visual_urn and isinstance(m.aspect, SubTypesClass)
    )
    assert visual_subtype.typeNames == [BIAssetSubTypes.POWERBI_VISUAL]

    page_info = next(
        m.aspect
        for m in chart_mcps
        if m.entityUrn == page_urn and isinstance(m.aspect, ChartInfoClass)
    )
    assert page_info.inputs is None
    assert page_info.inputEdges is not None
    assert [edge.destinationUrn for edge in page_info.inputEdges] == [visual_urn]

    dashboard_info = next(
        m.aspect for m in report_mcps if isinstance(m.aspect, DashboardInfoClass)
    )
    assert dashboard_info.charts == [page_urn]
