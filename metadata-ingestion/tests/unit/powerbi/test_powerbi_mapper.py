"""Unit tests for the PowerBI ``Mapper`` and the source-level emission paths.

These cover the PowerBI -> DataHub mapping branches (endorsement filter,
containers, ownership, profiling, dashboard/report/app emission) without
any HTTP: the mapper is driven from hand-built data classes.
"""

import json
from typing import Any, Dict, Iterable, List, Optional, Tuple
from unittest import mock

import pytest

from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.powerbi.config import (
    PowerBiDashboardSourceConfig,
    PowerBiDashboardSourceReport,
)
from datahub.ingestion.source.powerbi.powerbi import (
    FILTER_PROPERTY_KEYS,
    PowerBiDashboardSource,
)
from datahub.ingestion.source.powerbi.rest_api_wrapper.data_classes import (
    App,
    AppDashboard,
    AppReport,
    Measure,
    MeasureProfile,
    Page,
    PowerBIDataset,
    ReportFilter,
    ReportType,
    Tile,
    Visual,
    Workspace,
)
from datahub.ingestion.workunit_processors.auto_stale_entity_removal import (
    AutoStaleEntityRemovalProcessor,
)
from datahub.metadata.schema_classes import (
    ChangeAuditStampsClass,
    ChartInfoClass,
    ContainerClass,
    DashboardInfoClass,
    DatasetProfileClass,
    GlobalTagsClass,
    MetadataChangeProposalClass,
    OwnershipClass,
    SubTypesClass,
    UpstreamLineageClass,
    ViewPropertiesClass,
)
from datahub.specific.dashboard import DashboardPatchBuilder
from tests.unit.powerbi.conftest import (
    POWERBI_BASE_CONFIG,
    MsalStub,
    make_column,
    make_dashboard,
    make_dataset as _bare_dataset,
    make_mapper,
    make_report,
    make_table,
    make_tile,
    make_user,
    make_workspace,
    powerbi_config,
)

_ORDERS_URN = "urn:li:dataset:(urn:li:dataPlatform:powerbi,Model.Orders,PROD)"


def _dataset(
    dataset_id: str = "ds-1",
    tags: Optional[List[str]] = None,
    expression: Optional[str] = None,
    configured_by: Optional[str] = None,
) -> PowerBIDataset:
    """A ``Model`` dataset with one ``Orders`` table carrying an ``amount`` column."""
    dataset = _bare_dataset(dataset_id, tags=tags, configured_by=configured_by)
    dataset.tables = [
        make_table(
            "Orders",
            expression=expression,
            columns=[make_column("amount")],
            dataset=dataset,
        )
    ]
    return dataset


def _aspects(mcps: Iterable[MetadataChangeProposalWrapper], cls: type) -> List[Any]:
    return [m.aspect for m in mcps if isinstance(m.aspect, cls)]


def _wu_aspects(wus: Iterable[MetadataWorkUnit], cls: Any) -> List[Any]:
    found = [wu.get_aspect_of_type(cls) for wu in wus]
    return [a for a in found if a is not None]


# --- datasets ---------------------------------------------------------------


def test_dataset_outside_the_endorsement_filter_is_skipped() -> None:
    config = powerbi_config(filter_dataset_endorsements={"allow": ["Certified"]})
    mapper = make_mapper(config)
    assert (
        mapper.to_datahub_dataset(_dataset(tags=["Promoted"]), make_workspace()) == []
    )
    assert mapper.to_datahub_dataset(_dataset(tags=["Certified"]), make_workspace())


def test_dataset_tables_carry_view_logic_and_configured_by_owner() -> None:
    """``#(lf)`` escapes in the M expression are unescaped for viewLogic, the
    dataset's configuredBy becomes the owner, and every table is attached to
    the workspace container by default."""
    config = powerbi_config(
        extract_ownership=True,
        ownership={"dataset_configured_by_as_owner": True, "remove_email_suffix": True},
    )
    workspace = make_workspace()
    mapper = make_mapper(config)
    mcps = mapper.to_datahub_dataset(
        _dataset(expression='ROW("a",#(lf)1)', configured_by="bob@example.com"),
        workspace,
    )
    views = _aspects(mcps, ViewPropertiesClass)
    assert [v.viewLogic for v in views] == ['ROW("a",\n1)']
    owners = _aspects(mcps, OwnershipClass)
    assert [o.owner for o in owners[0].owners] == ["urn:li:corpuser:bob"]
    containers = _aspects(mcps, ContainerClass)
    assert [c.container for c in containers] == [
        mapper.make_container_urn_for_workspace(workspace)
    ]


def test_dataset_tables_are_grouped_under_a_dataset_container_when_enabled() -> None:
    config = powerbi_config(
        extract_datasets_to_containers=True,
        extract_endorsements_to_tags=True,
    )
    workspace = make_workspace()
    mapper = make_mapper(config)
    dataset = _dataset(tags=["Certified"])
    mcps = mapper.to_datahub_dataset(dataset, workspace)

    dataset_container_urn = mapper.make_container_key_for_dataset(dataset).as_urn()
    table_containers = [
        m.aspect.container
        for m in mcps
        if isinstance(m.aspect, ContainerClass) and m.entityUrn == _ORDERS_URN
    ]
    assert table_containers == [dataset_container_urn]
    # The dataset container itself is emitted and parented to the workspace.
    parent_links = [
        m.aspect.container
        for m in mcps
        if isinstance(m.aspect, ContainerClass) and m.entityUrn == dataset_container_urn
    ]
    assert parent_links == [mapper.make_container_urn_for_workspace(workspace)]
    tags = _aspects(mcps, GlobalTagsClass)
    assert [t.tag for t in tags[0].tags] == ["urn:li:tag:Certified"]


def test_profile_aspect_skips_hidden_and_denied_columns() -> None:
    config = powerbi_config(
        profiling={"enabled": True},
        profile_pattern={"deny": [".*\\.denied$"]},
    )
    mapper = make_mapper(config)
    dataset = _dataset()
    table = dataset.tables[0]
    table.row_count, table.column_count = 42, 1
    stats = MeasureProfile(min="1", max="9", unique_count=3, sample_values=["1", "9"])
    table.columns = [
        make_column("amount"),
        make_column("hidden", hidden=True),
        make_column("denied"),
    ]
    for column in table.columns:
        column.measure_profile = stats

    mcps: List[MetadataChangeProposalWrapper] = []
    mapper.extract_profile(mcps, dataset, table, "urn:li:dataset:x")
    profiles = _aspects(mcps, DatasetProfileClass)
    assert len(profiles) == 1
    assert (profiles[0].rowCount, profiles[0].columnCount) == (42, 1)
    assert profiles[0].fieldProfiles is not None
    assert [f.fieldPath for f in profiles[0].fieldProfiles] == ["amount"]
    field = profiles[0].fieldProfiles[0]
    assert (field.min, field.max, field.uniqueCount, field.sampleValues) == (
        "1",
        "9",
        3,
        ["1", "9"],
    )


def test_profile_aspect_is_not_emitted_when_profiling_is_off() -> None:
    mapper = make_mapper(powerbi_config())
    dataset = _dataset()
    mcps: List[MetadataChangeProposalWrapper] = []
    mapper.extract_profile(mcps, dataset, dataset.tables[0], "urn:x")
    assert mcps == []


def test_cross_workspace_profiling_matches_owner_name() -> None:
    config = powerbi_config(
        profiling={"enabled": True},
        profile_pattern={"allow": [r"Sales\.Model\.Orders(?:\.amount)?$"]},
    )
    consumer = make_workspace(ws_id="consumer", name="Consumer")
    mapper = make_mapper(config)
    dataset = _dataset()
    table = dataset.tables[0]
    assert table.columns
    table.columns[0].measure_profile = MeasureProfile(unique_count=3)

    [profile] = _aspects(
        mapper.to_datahub_dataset(dataset, consumer), DatasetProfileClass
    )
    assert [field.fieldPath for field in profile.fieldProfiles] == ["amount"]


# --- dashboards and reports ------------------------------------------------


def test_dashboard_work_units_wire_charts_to_datasets_and_reports() -> None:
    """A tile created from a report becomes a chart whose inputs are the
    report's dataset tables and whose dashboard links back to the report;
    with create_corp_user off the owner is named without a corpuser entity."""
    config = powerbi_config(
        extract_ownership=True, ownership={"create_corp_user": False}
    )
    workspace = make_workspace()
    mapper = make_mapper(config)
    dataset = _dataset()
    report = make_report(dataset)
    wus = mapper.to_datahub_work_units(
        make_dashboard([make_tile(dataset, report)], users=[make_user()]), workspace
    )

    charts = _wu_aspects(wus, ChartInfoClass)
    assert len(charts) == 1
    assert charts[0].inputs == [_ORDERS_URN]
    assert charts[0].externalUrl == report.webUrl
    assert charts[0].customProperties["reportId"] == "r-1"

    dashboards = _wu_aspects(wus, DashboardInfoClass)
    assert len(dashboards) == 1
    assert dashboards[0].charts == ["urn:li:chart:(powerbi,charts.t-1)"]
    assert dashboards[0].dashboards is not None
    assert [e.destinationUrn for e in dashboards[0].dashboards] == [
        mapper.make_dashboard_urn_for_report(report)
    ]
    assert dashboards[0].customProperties["chartCount"] == "1"

    owners = _wu_aspects(wus, OwnershipClass)
    assert [o.owner for o in owners[0].owners] == ["urn:li:corpuser:alice@example.com"]
    assert all(wu.is_primary_source for wu in wus)
    assert not any("corpuser" in wu.get_urn() for wu in wus)


def test_dashboard_user_work_units_are_secondary_when_users_are_created() -> None:
    """Stateful ingestion must never soft-delete users PowerBI stops listing,
    so the corpuser work units are flagged as non-primary."""
    config = powerbi_config(
        extract_ownership=True,
        ownership={"create_corp_user": True, "use_powerbi_email": True},
    )
    workspace = make_workspace()
    mapper = make_mapper(config)
    wus = mapper.to_datahub_work_units(make_dashboard(users=[make_user()]), workspace)

    user_wus = [wu for wu in wus if wu.get_urn() == "urn:li:corpuser:alice@example.com"]
    assert user_wus
    assert not any(wu.is_primary_source for wu in user_wus)
    owners = _wu_aspects(wus, OwnershipClass)
    assert [o.owner for o in owners[0].owners] == ["urn:li:corpuser:alice@example.com"]


@pytest.mark.parametrize("emit_report_dataset_edges", [True, False])
def test_report_work_units_make_pages_charts_with_dataset_edges(
    emit_report_dataset_edges: bool,
) -> None:
    workspace = make_workspace()
    config = (
        powerbi_config()
        if emit_report_dataset_edges
        else powerbi_config(emit_report_dataset_edges=False)
    )
    source = _source(config, workspace)
    dataset = _dataset()
    pages = [Page(id="r-1.Summary", displayName="Summary", name="Summary", order=2)]
    report = make_report(dataset, pages=pages)
    workspace.reports = {report.id: report}
    wus = list(source.mapper.report_to_datahub_work_units(report, workspace))

    charts = _wu_aspects(wus, ChartInfoClass)
    assert [(c.title, c.customProperties["order"]) for c in charts] == [
        ("Summary", "2")
    ]
    assert charts[0].inputs == [_ORDERS_URN]
    subtypes: Dict[str, List[str]] = {}
    for wu in wus:
        subtype = wu.get_aspect_of_type(SubTypesClass)
        if subtype is not None:
            subtypes[wu.get_urn()] = subtype.typeNames
    assert subtypes["urn:li:chart:(powerbi,pages.r-1.Summary)"] == ["PowerBI Page"]
    assert subtypes["urn:li:dashboard:(powerbi,reports.r-1)"] == [
        ReportType.PowerBIReport.value
    ]
    dashboards = _wu_aspects(wus, DashboardInfoClass)
    assert dashboards[0].charts == ["urn:li:chart:(powerbi,pages.r-1.Summary)"]
    assert dashboards[0].datasetEdges is not None
    if emit_report_dataset_edges:
        assert [e.destinationUrn for e in dashboards[0].datasetEdges] == [_ORDERS_URN]
    else:
        assert dashboards[0].datasetEdges == []

    [patch] = [
        wu.metadata
        for wu in source.get_workspace_workunit(workspace)
        if isinstance(wu.metadata, MetadataChangeProposalClass)
        and wu.metadata.aspectName == "dashboardInfo"
    ]
    assert patch.changeType == "PATCH"
    assert patch.aspect is not None
    operations = json.loads(patch.aspect.value)
    assert any(op["path"].startswith("/charts/") for op in operations)
    dataset_operations = [
        op for op in operations if op["path"].startswith("/datasetEdges")
    ]
    if emit_report_dataset_edges:
        assert len(dataset_operations) == 1
        assert dataset_operations[0]["value"]["destinationUrn"] == _ORDERS_URN
    else:
        assert dataset_operations == [
            {"op": "add", "path": "/datasetEdges", "value": []}
        ]


def test_paginated_report_keeps_dataset_edges_when_opted_out() -> None:
    workspace = make_workspace()
    mapper = make_mapper(powerbi_config(emit_report_dataset_edges=False))
    report = make_report(_dataset())
    report.type = ReportType.PaginatedReport

    wus = list(mapper.report_to_datahub_work_units(report, workspace))

    [dashboard] = _wu_aspects(wus, DashboardInfoClass)
    assert dashboard.charts == []
    assert dashboard.datasetEdges is not None
    assert [edge.destinationUrn for edge in dashboard.datasetEdges] == [_ORDERS_URN]


# --- source-level emission --------------------------------------------------


def _source(
    config: PowerBiDashboardSourceConfig, workspace: Workspace
) -> PowerBiDashboardSource:
    # Bypass __init__: it would build a PowerBiAPI (MSAL + HTTP).
    source = PowerBiDashboardSource.__new__(PowerBiDashboardSource)
    source.source_config = config
    source.reporter = PowerBiDashboardSourceReport()
    source.mapper = make_mapper(config)
    return source


def _app_workspace() -> Workspace:
    workspace = make_workspace()
    workspace.app = App(
        id="app-1",
        name="Sales App",
        description=None,
        last_update="2024-05-01T10:00:00.000Z",
        dashboards=[AppDashboard(id="d-app", original_dashboard_id="d-1")],
        reports=[AppReport(id="r-app", original_report_id="r-1")],
    )
    return workspace


def test_app_is_not_emitted_unless_opted_in() -> None:
    workspace = _app_workspace()
    source = _source(powerbi_config(), workspace)
    assert list(source.emit_app(workspace)) == []
    assert any(i.title == "App Ingestion Is Disabled" for i in source.reporter.infos)


def test_app_links_to_original_assets_and_uses_the_configured_url_pattern() -> None:
    """App dashboards/reports are copies; the app entity must link to the
    original workspace assets, not to the copies' ids."""
    workspace = _app_workspace()
    source = _source(
        powerbi_config(extract_app=True, app_url_pattern="REDIRECT_BASED"), workspace
    )
    mcps = list(source.emit_app(workspace))

    info = _aspects(mcps, DashboardInfoClass)[0]
    assert (
        info.dashboardUrl
        == "https://app.powerbi.com/Redirect?action=OpenApp&appId=app-1"
    )
    assert info.dashboards is not None
    assert sorted(e.destinationUrn for e in info.dashboards) == [
        "urn:li:dashboard:(powerbi,dashboards.d-1)",
        "urn:li:dashboard:(powerbi,reports.r-1)",
    ]
    assert info.lastModified.lastModified is not None
    assert {m.entityUrn for m in mcps} == {"urn:li:dashboard:(powerbi,apps.app-1)"}


def test_app_url_defaults_to_the_workspace_based_pattern() -> None:
    workspace = _app_workspace()
    source = _source(powerbi_config(extract_app=True), workspace)
    info = _aspects(source.emit_app(workspace), DashboardInfoClass)[0]
    assert info.dashboardUrl == "https://app.powerbi.com/groups/ws-1/apps/app-1"


def test_independent_datasets_are_reported_but_not_emitted_by_default() -> None:
    workspace = make_workspace()
    workspace.independent_datasets = {"ds-1": _dataset()}
    source = _source(powerbi_config(), workspace)
    assert list(source.extract_independent_datasets(workspace)) == []
    assert any(
        i.title == "Skipped Independent Dataset" and "Model" in str(i.context)
        for i in source.reporter.infos
    )

    source = _source(powerbi_config(extract_independent_datasets=True), workspace)
    wus = list(source.extract_independent_datasets(workspace))
    assert {wu.get_urn() for wu in wus} == {_ORDERS_URN}


@pytest.mark.parametrize("patch_metadata", [True, False])
def test_dashboard_info_is_patched_only_when_enabled(patch_metadata: bool) -> None:
    """Only dashboardInfo is converted into a PATCH (so other sources' chart
    lists survive); every other aspect passes through untouched."""
    workspace = make_workspace()
    source = _source(powerbi_config(patch_metadata=patch_metadata), workspace)
    info_wu = MetadataChangeProposalWrapper(
        entityUrn="urn:li:dashboard:(powerbi,reports.r-1)",
        aspect=DashboardInfoClass(
            title="Report",
            description="",
            charts=[],
            lastModified=ChangeAuditStampsClass(),
        ),
    ).as_workunit()
    other_wu = MetadataChangeProposalWrapper(
        entityUrn="urn:li:dashboard:(powerbi,reports.r-1)",
        aspect=SubTypesClass(typeNames=["Report"]),
    ).as_workunit()

    patched = source._get_dashboard_patch_work_unit(info_wu)
    assert patched is not None
    assert isinstance(
        patched.metadata, (MetadataChangeProposalClass, MetadataChangeProposalWrapper)
    )
    assert (patched.metadata.changeType == "PATCH") is patch_metadata
    assert source._get_dashboard_patch_work_unit(other_wu) is other_wu


def test_dashboard_patch_removes_filter_keys_this_run_does_not_emit() -> None:
    """The patch only adds custom properties, so with report field usage on,
    filter keys absent from this run are removed rather than left stale."""
    workspace = make_workspace()
    source = _source(
        powerbi_config(
            metadata_api_mode="workspace_apis", extract_report_field_usage=True
        ),
        workspace,
    )
    info_wu = MetadataChangeProposalWrapper(
        entityUrn="urn:li:dashboard:(powerbi,reports.r-1)",
        aspect=DashboardInfoClass(
            title="Report",
            description="",
            charts=[],
            lastModified=ChangeAuditStampsClass(),
            customProperties={"filters": "[]", "filterCount": "1"},
        ),
    ).as_workunit()

    with mock.patch.object(
        DashboardPatchBuilder,
        "remove_custom_property",
        autospec=True,
        side_effect=DashboardPatchBuilder.remove_custom_property,
    ) as remove:
        patched = source._get_dashboard_patch_work_unit(
            info_wu, report_filter_keys="replace"
        )
        assert patched is not None
        assert isinstance(patched.metadata, MetadataChangeProposalClass)
        assert patched.metadata.changeType == "PATCH"
        # The keys this run sets are added; only the one it does not set is removed.
        assert [c.args[1] for c in remove.call_args_list] == ["filtersTruncated"]

        # A tile dashboard never gets filter properties from this connector,
        # so its patch must not remove a value someone else set under them.
        remove.reset_mock()
        patched = source._get_dashboard_patch_work_unit(info_wu)
        assert patched is not None
        assert isinstance(patched.metadata, MetadataChangeProposalClass)
        assert patched.metadata.changeType == "PATCH"
        assert remove.call_args_list == []


@pytest.mark.parametrize(
    "extract_report_filters, filters_read, replaces_filter_keys",
    [
        pytest.param(True, True, True, id="definition_read"),
        # A refused, failed, skipped or partial read must neither erase nor
        # overwrite the filters stored by an earlier run.
        pytest.param(True, False, False, id="definition_not_fully_read"),
        # Without the flag the patch emits what it did before the flag
        # existed: no filter keys at all.
        pytest.param(False, False, False, id="filters_off"),
    ],
)
def test_report_patch_touches_filter_keys_only_when_this_run_owns_them(
    extract_report_filters: bool, filters_read: bool, replaces_filter_keys: bool
) -> None:
    workspace = make_workspace()
    source = _source(
        powerbi_config(
            metadata_api_mode="workspace_apis",
            extract_report_field_usage=extract_report_filters,
            extract_report_filters=extract_report_filters,
        ),
        workspace,
    )
    report = make_report(_dataset())
    report.filters_read = filters_read
    if extract_report_filters:
        # What a partial read still parsed.
        report.filters = [
            ReportFilter(
                scope="report",
                name="f_status",
                filter_type="Categorical",
                target=None,
                fields=[],
                condition=None,
            )
        ]
    workspace.reports = {report.id: report}

    [patch] = [
        wu.metadata
        for wu in source.get_workspace_workunit(workspace)
        if isinstance(wu.metadata, MetadataChangeProposalClass)
        and wu.metadata.aspectName == "dashboardInfo"
    ]
    assert patch.aspect is not None
    filter_paths = {f"/customProperties/{key}" for key in FILTER_PROPERTY_KEYS}
    touched = {
        (op["op"], op["path"])
        for op in json.loads(patch.aspect.value)
        if op["path"] in filter_paths
    }
    if not replaces_filter_keys:
        assert touched == set()
    else:
        assert touched == {
            ("add", "/customProperties/filters"),
            ("add", "/customProperties/filterCount"),
            ("remove", "/customProperties/filtersTruncated"),
        }


def test_full_upsert_writes_the_filters_a_partial_read_parsed() -> None:
    """Without patch_metadata the aspect is replaced, so leaving the filters
    out would delete them; the partial read is the best this run has."""
    workspace = make_workspace()
    source = _source(
        powerbi_config(
            metadata_api_mode="workspace_apis",
            extract_report_field_usage=True,
            extract_report_filters=True,
            patch_metadata=False,
        ),
        workspace,
    )
    report = make_report(_dataset())
    report.filters = [
        ReportFilter(
            scope="report",
            name="f_status",
            filter_type="Categorical",
            target=None,
            fields=[],
            condition=None,
        )
    ]
    workspace.reports = {report.id: report}

    [info] = _wu_aspects(
        list(source.get_workspace_workunit(workspace)), DashboardInfoClass
    )
    assert info.customProperties["filterCount"] == "1"


def test_unknown_dataset_type_mapping_platform_is_rejected() -> None:
    workspace = make_workspace()
    source = _source(
        powerbi_config(dataset_type_mapping={"Teradata": "teradata"}), workspace
    )
    with pytest.raises(ValueError, match="Teradata"):
        source.validate_dataset_type_mapping()


def test_stale_entity_removal_runs_per_workspace_under_modified_since() -> None:
    """A modified_since run only sees changed workspaces, so the global
    stale-entity processor would wipe every workspace not in this run."""
    workspace = make_workspace()
    source = _source(
        powerbi_config(modified_since="2024-01-01T00:00:00.0000000Z"), workspace
    )
    assert source.get_excluded_workunit_processors() == [
        AutoStaleEntityRemovalProcessor
    ]
    assert source.get_workunit_processors() == []


# --- lineage and schema -----------------------------------------------------

_MSSQL_M_QUERY = (
    'let\n Source = Sql.Database("sql-host", "library"),\n'
    ' tbl = Source{[Schema="dbo",Item="book_issue"]}[Data]\nin\n tbl'
)


def test_extract_lineage_emits_upstream_and_column_lineage_for_mquery_tables() -> None:
    config = powerbi_config(extract_column_level_lineage=True)
    workspace = make_workspace()
    mapper = make_mapper(config)
    dataset = _dataset(expression=_MSSQL_M_QUERY)
    ds_urn = "urn:li:dataset:(urn:li:dataPlatform:powerbi,model.orders,PROD)"

    mcps = mapper.extract_lineage(dataset.tables[0], ds_urn, workspace)

    lineage = _aspects(mcps, UpstreamLineageClass)
    assert len(lineage) == 1
    assert [u.dataset for u in lineage[0].upstreams] == [
        "urn:li:dataset:(urn:li:dataPlatform:mssql,library.dbo.book_issue,PROD)"
    ]
    assert lineage[0].fineGrainedLineages is not None
    assert [f.downstreams for f in lineage[0].fineGrainedLineages] == [
        [f"urn:li:schemaField:({ds_urn},amount)"]
    ]


def test_extract_lineage_skips_platforms_outside_dataset_type_mapping() -> None:
    config = powerbi_config(
        dataset_type_mapping={"PostgreSQL": "postgres"},
        extract_column_level_lineage=False,
    )
    workspace = make_workspace()
    mapper = make_mapper(config)
    dataset = _dataset(expression=_MSSQL_M_QUERY)

    assert (
        mapper.extract_lineage(dataset.tables[0], "urn:li:dataset:x", workspace) == []
    )


def _odbc_navigation_m_query(driver: str, levels: List[Tuple[str, str]]) -> str:
    steps = [
        f'Source = Odbc.DataSource("driver={{{driver}}};server=db-host;dsn=sales_dsn", '
        "[HierarchicalNavigation=true])"
    ]
    previous = "Source"
    for index, (name, kind) in enumerate(levels):
        step = f"Step{index}"
        steps.append(f'{step} = {previous}{{[Name="{name}",Kind="{kind}"]}}[Data]')
        previous = step
    return "let\n " + ",\n ".join(steps) + f"\nin\n {previous}"


_DATABASE_SCHEMA_TABLE = [
    ("SalesDB", "Database"),
    ("dbo", "Schema"),
    ("orders", "Table"),
]


@pytest.mark.parametrize(
    "driver, levels, expected_upstream",
    [
        pytest.param(
            "PostgreSQL Unicode",
            _DATABASE_SCHEMA_TABLE,
            "urn:li:dataset:(urn:li:dataPlatform:postgres,salesdb.dbo.orders,PROD)",
            id="postgres",
        ),
        pytest.param(
            "ODBC Driver 17 for SQL Server",
            _DATABASE_SCHEMA_TABLE,
            "urn:li:dataset:(urn:li:dataPlatform:mssql,salesdb.dbo.orders,PROD)",
            id="mssql",
        ),
        pytest.param(
            "IBM DB2 ODBC DRIVER",
            _DATABASE_SCHEMA_TABLE,
            "urn:li:dataset:(urn:li:dataPlatform:db2,salesdb.dbo.orders,PROD)",
            id="db2",
        ),
        pytest.param(
            "IBM INFORMIX ODBC DRIVER",
            _DATABASE_SCHEMA_TABLE,
            "urn:li:dataset:(urn:li:dataPlatform:informix,salesdb.dbo.orders,PROD)",
            id="informix",
        ),
        pytest.param(
            "Teradata Database ODBC Driver 17.20",
            [("SalesDB", "Database"), ("orders", "Table")],
            "urn:li:dataset:(urn:li:dataPlatform:teradata,salesdb.orders,PROD)",
            id="teradata",
        ),
    ],
)
def test_extract_lineage_emits_odbc_navigation_upstream(
    driver: str, levels: List[Tuple[str, str]], expected_upstream: str
) -> None:
    """ODBC upstreams carry the driver's platform name ("SQL Server", "IBM DB2",
    "Teradata", ...), which is not a dataset_type_mapping key, so the default
    mapping must not drop them."""
    config = powerbi_config(extract_column_level_lineage=False)
    workspace = make_workspace()
    mapper = make_mapper(config)
    dataset = _dataset(expression=_odbc_navigation_m_query(driver, levels))

    mcps = mapper.extract_lineage(dataset.tables[0], "urn:li:dataset:x", workspace)

    lineage = _aspects(mcps, UpstreamLineageClass)
    assert [u.dataset for item in lineage for u in item.upstreams] == [
        expected_upstream
    ]


@pytest.mark.parametrize(
    "driver",
    [
        pytest.param("Sybase ASE ODBC Driver", id="sybase"),
        pytest.param("Elasticsearch Driver", id="elasticsearch"),
        pytest.param("Microsoft Excel Driver (*.xls, *.xlsx)", id="excel"),
    ],
)
def test_extract_lineage_skips_odbc_only_platform_with_unmodeled_urn(
    driver: str,
) -> None:
    """Only ODBC-only platforms whose navigation URN shape is modeled follow the
    Odbc entry; for the others the URN would not join their own source, so the
    default mapping keeps filtering them out."""
    config = powerbi_config(extract_column_level_lineage=False)
    workspace = make_workspace()
    mapper = make_mapper(config)
    dataset = _dataset(
        expression=_odbc_navigation_m_query(driver, _DATABASE_SCHEMA_TABLE)
    )

    assert (
        mapper.extract_lineage(dataset.tables[0], "urn:li:dataset:x", workspace) == []
    )


def test_extract_lineage_emits_unmodeled_odbc_platform_mapped_explicitly() -> None:
    """A recipe that maps an unmodeled platform's PowerBI name explicitly gets its
    ODBC navigation lineage, keeping every navigation level as on master."""
    config = powerbi_config(
        dataset_type_mapping={"SAP Sybase": "sybase"},
        extract_column_level_lineage=False,
    )
    workspace = make_workspace()
    mapper = make_mapper(config)
    dataset = _dataset(
        expression=_odbc_navigation_m_query(
            "Sybase ASE ODBC Driver", _DATABASE_SCHEMA_TABLE
        )
    )

    mcps = mapper.extract_lineage(dataset.tables[0], "urn:li:dataset:x", workspace)

    lineage = _aspects(mcps, UpstreamLineageClass)
    assert [u.dataset for item in lineage for u in item.upstreams] == [
        "urn:li:dataset:(urn:li:dataPlatform:sybase,salesdb.dbo.orders,PROD)"
    ]


@pytest.mark.parametrize(
    "dataset_type_mapping, expected_upstreams",
    [
        pytest.param(
            {"MySQL": "mysql", "Odbc": "odbc"},
            ["urn:li:dataset:(urn:li:dataPlatform:mysql,analytics.users,PROD)"],
            id="target-mapped-athena-not",
        ),
        pytest.param(
            {"Amazon Athena": "athena", "Odbc": "odbc"},
            [],
            id="athena-mapped-target-not",
        ),
    ],
)
def test_extract_lineage_athena_override_is_filtered_by_target_platform(
    dataset_type_mapping: Dict[str, str], expected_upstreams: List[str]
) -> None:
    """An Athena override hands the upstream to the target platform, so the
    dataset_type_mapping filter must judge it by that platform, not Athena."""
    config = powerbi_config(
        dataset_type_mapping=dataset_type_mapping,
        athena_table_platform_override=[
            {"database": "analytics", "table": "users", "platform": "mysql"}
        ],
        extract_column_level_lineage=False,
    )
    workspace = make_workspace()
    mapper = make_mapper(config)
    dataset = _dataset(
        expression=_odbc_navigation_m_query(
            "Simba Amazon Athena ODBC Driver",
            [
                ("AwsDataCatalog", "Database"),
                ("analytics", "Schema"),
                ("users", "Table"),
            ],
        )
    )

    mcps = mapper.extract_lineage(dataset.tables[0], "urn:li:dataset:x", workspace)

    lineage = _aspects(mcps, UpstreamLineageClass)
    assert [u.dataset for item in lineage for u in item.upstreams] == (
        expected_upstreams
    )


def test_extract_lineage_skips_odbc_only_platform_when_odbc_is_not_mapped() -> None:
    config = powerbi_config(
        dataset_type_mapping={"PostgreSQL": "postgres"},
        extract_column_level_lineage=False,
    )
    workspace = make_workspace()
    mapper = make_mapper(config)
    dataset = _dataset(
        expression=_odbc_navigation_m_query(
            "IBM DB2 ODBC DRIVER", _DATABASE_SCHEMA_TABLE
        )
    )

    assert (
        mapper.extract_lineage(dataset.tables[0], "urn:li:dataset:x", workspace) == []
    )


def test_extract_lineage_odbc_only_platform_takes_odbc_mapping_instance() -> None:
    """An ODBC-only platform follows the Odbc dataset_type_mapping entry for the
    filter, so it must take that entry's platform_instance too."""
    config = powerbi_config(
        dataset_type_mapping={"Odbc": {"platform_instance": "odbc_inst"}},
        extract_column_level_lineage=False,
    )
    workspace = make_workspace()
    mapper = make_mapper(config)
    dataset = _dataset(
        expression=_odbc_navigation_m_query(
            "IBM DB2 ODBC DRIVER", _DATABASE_SCHEMA_TABLE
        )
    )

    mcps = mapper.extract_lineage(dataset.tables[0], "urn:li:dataset:x", workspace)

    lineage = _aspects(mcps, UpstreamLineageClass)
    assert [u.dataset for item in lineage for u in item.upstreams] == [
        "urn:li:dataset:(urn:li:dataPlatform:db2,odbc_inst.salesdb.dbo.orders,PROD)"
    ]


def test_extract_lineage_mssql_over_odbc_follows_sql_mapping() -> None:
    """The ODBC driver names MSSQL "SQL Server", but its dataset_type_mapping key
    is "Sql": the ODBC upstream takes the Sql entry's platform_instance, as
    Sql.Database does, not the Odbc entry's."""
    config = powerbi_config(
        dataset_type_mapping={
            "Sql": {"platform_instance": "mssql_prod"},
            "Odbc": {"platform_instance": "odbc_inst"},
        },
        extract_column_level_lineage=False,
    )
    workspace = make_workspace()
    mapper = make_mapper(config)
    dataset = _dataset(
        expression=_odbc_navigation_m_query(
            "ODBC Driver 17 for SQL Server", _DATABASE_SCHEMA_TABLE
        )
    )

    mcps = mapper.extract_lineage(dataset.tables[0], "urn:li:dataset:x", workspace)

    lineage = _aspects(mcps, UpstreamLineageClass)
    assert [u.dataset for item in lineage for u in item.upstreams] == [
        "urn:li:dataset:(urn:li:dataPlatform:mssql,mssql_prod.salesdb.dbo.orders,PROD)"
    ]


@pytest.mark.parametrize(
    "driver",
    [
        pytest.param("PostgreSQL Unicode", id="postgres"),
        # "Amazon Redshift" matches its "AmazonRedshift" key once spaces are removed.
        pytest.param("Amazon Redshift (x64)", id="redshift"),
        # "SQL Server" is not a key, but MSSQL's own key "Sql" is.
        pytest.param("ODBC Driver 17 for SQL Server", id="mssql"),
    ],
)
def test_extract_lineage_known_platform_does_not_follow_odbc_mapping(
    driver: str,
) -> None:
    """Only ODBC-only platforms fall back to the Odbc entry. A platform with its
    own dataset_type_mapping key is filtered by that key, even over ODBC."""
    config = powerbi_config(
        dataset_type_mapping={"Odbc": {"platform_instance": "odbc_inst"}},
        extract_column_level_lineage=False,
    )
    workspace = make_workspace()
    mapper = make_mapper(config)
    dataset = _dataset(
        expression=_odbc_navigation_m_query(driver, _DATABASE_SCHEMA_TABLE)
    )

    assert (
        mapper.extract_lineage(dataset.tables[0], "urn:li:dataset:x", workspace) == []
    )


def test_fine_grained_lineage_is_omitted_when_column_lineage_is_disabled() -> None:
    config = powerbi_config(extract_column_level_lineage=False)
    workspace = make_workspace()
    mapper = make_mapper(config)
    dataset = _dataset(expression=_MSSQL_M_QUERY)

    mcps = mapper.extract_lineage(dataset.tables[0], "urn:li:dataset:x", workspace)
    assert _aspects(mcps, UpstreamLineageClass)[0].fineGrainedLineages is None


def test_schema_fields_carry_column_and_measure_descriptions() -> None:
    mapper = make_mapper(powerbi_config())
    table = make_table(
        "Orders",
        columns=[make_column("amount", description="Order total")],
        measures=[
            Measure(
                name="total",
                expression="SUM(Orders[amount])",
                isHidden=False,
                description="Sum of totals",
            )
        ],
    )
    fields = {
        f.fieldPath: f.description for f in mapper.to_datahub_schema(table).fields
    }
    assert fields == {
        "amount": "Order total",
        "total": "SUM(Orders[amount]) Sum of totals",
    }


# --- ownership ---------------------------------------------------------------


def test_owner_criteria_keeps_only_users_with_a_matching_access_right() -> None:
    """Viewers and groups are dropped by the owner criteria even though the
    group has the right access level: only User principals become owners."""
    config = powerbi_config(
        extract_ownership=True,
        ownership={"create_corp_user": False, "owner_criteria": ["Owner"]},
    )
    workspace = make_workspace()
    mapper = make_mapper(config)
    owner = make_user("owner")
    viewer = make_user(
        "viewer", display_name="Vic", email="vic@example.com", access_right="Read"
    )
    group = make_user("grp", display_name="Group", email=None, principal_type="Group")

    wus = mapper.to_datahub_work_units(
        make_dashboard(users=[owner, viewer, group]), workspace
    )
    owners = _wu_aspects(wus, OwnershipClass)
    assert [o.owner for o in owners[0].owners] == ["urn:li:corpuser:alice@example.com"]


def test_report_owners_are_emitted_and_users_are_secondary_work_units() -> None:
    config = powerbi_config(
        extract_ownership=True,
        ownership={"create_corp_user": True, "remove_email_suffix": True},
    )
    workspace = make_workspace()
    mapper = make_mapper(config)
    report = make_report(_dataset(), users=[make_user()])

    wus = list(mapper.report_to_datahub_work_units(report, workspace))

    owners = _wu_aspects(wus, OwnershipClass)
    assert [o.owner for o in owners[0].owners] == ["urn:li:corpuser:alice"]
    user_wus = [wu for wu in wus if wu.get_urn() == "urn:li:corpuser:alice"]
    assert user_wus and not any(wu.is_primary_source for wu in user_wus)
    # A report without pages produces no chart children.
    assert _wu_aspects(wus, ChartInfoClass) == []


# --- containers and profiling -----------------------------------------------


def test_no_container_is_attached_when_containers_are_disabled() -> None:
    config = powerbi_config(extract_workspaces_to_containers=False)
    workspace = make_workspace()
    mapper = make_mapper(config)
    mcps = mapper.to_datahub_dataset(_dataset(), workspace)
    assert _aspects(mcps, ContainerClass) == []


def test_profile_is_skipped_for_tables_outside_the_profile_pattern() -> None:
    config = powerbi_config(
        profiling={"enabled": True},
        profile_pattern={"deny": ["Sales\\.Model\\.Orders"]},
    )
    mapper = make_mapper(config)
    dataset = _dataset()
    mcps: List[MetadataChangeProposalWrapper] = []
    mapper.extract_profile(mcps, dataset, dataset.tables[0], "urn:x")
    assert mcps == []


def test_tile_without_a_resolved_dataset_still_becomes_a_chart() -> None:
    workspace = make_workspace()
    mapper = make_mapper(powerbi_config())
    tile = make_tile(
        dataset_id="ds-missing", created_from=Tile.CreatedFrom.VISUALIZATION
    )
    wus = mapper.to_datahub_work_units(make_dashboard([tile]), workspace)
    charts = _wu_aspects(wus, ChartInfoClass)
    assert len(charts) == 1
    assert charts[0].inputs == []


# --- source-level emission --------------------------------------------------


def test_workspace_work_units_cover_container_dashboards_and_reports() -> None:
    workspace = make_workspace()
    config = powerbi_config(extract_workspaces_to_containers=True)
    source = _source(config, workspace)
    dataset = _dataset()
    workspace.datasets = {dataset.id: dataset}
    workspace.dashboards = {"d-1": make_dashboard()}
    workspace.reports = {"r-1": make_report(dataset)}

    # The container is a Phase 1 workunit, emitted even when Phase 2 fails.
    wus = [
        *source.get_phase1_workspace_workunits(workspace),
        *source.get_workspace_workunit(workspace),
    ]

    urns = {wu.get_urn() for wu in wus}
    assert source.mapper.make_container_urn_for_workspace(workspace) in urns
    assert "urn:li:dashboard:(powerbi,dashboards.d-1)" in urns
    assert "urn:li:dashboard:(powerbi,reports.r-1)" in urns
    assert source.reporter.dashboards_scanned == 1
    # Stale-entity removal stays global when no modified_since window is set.
    assert source.get_excluded_workunit_processors() == []


def test_test_connection_reports_authentication_outcome(msal_stub: MsalStub) -> None:
    ok = PowerBiDashboardSource.test_connection(dict(POWERBI_BASE_CONFIG))
    assert ok.basic_connectivity is not None and ok.basic_connectivity.capable

    with mock.patch(
        "msal.ConfidentialClientApplication",
        side_effect=RuntimeError("tenant not found"),
    ):
        failed = PowerBiDashboardSource.test_connection(dict(POWERBI_BASE_CONFIG))
    assert failed.basic_connectivity is not None
    assert not failed.basic_connectivity.capable
    assert "tenant not found" in str(failed.basic_connectivity.failure_reason)


def test_source_exits_when_the_powerbi_api_cannot_be_reached() -> None:
    with mock.patch(
        "msal.ConfidentialClientApplication",
        side_effect=RuntimeError("tenant not found"),
    ):
        with pytest.raises(SystemExit):
            PowerBiDashboardSource.create(
                dict(POWERBI_BASE_CONFIG), PipelineContext(run_id="t")
            )


def test_created_source_validates_mapping_and_closes_cleanly(
    msal_stub: MsalStub,
) -> None:
    source = PowerBiDashboardSource.create(
        {**POWERBI_BASE_CONFIG, "dataset_type_mapping": {"Sql": "mssql"}},
        PipelineContext(run_id="t"),
    )
    source.validate_dataset_type_mapping()
    assert source.get_workunit_processors()
    source.close()


@pytest.mark.parametrize("chained", [True, False])
def test_report_patch_unlists_visuals_only_when_they_chain_through_pages(
    chained: bool,
) -> None:
    """patch_metadata is on by default and only adds charts, so visuals listed
    by an earlier run must be removed or they keep a direct edge to the report."""
    page = Page(id="r-1.p1", displayName="Overview", name="p1", order=0)
    page.visuals = [Visual(name="v1", page_id=page.id)]
    report = make_report(_dataset(), pages=[page])
    workspace = make_workspace()
    workspace.reports = {report.id: report}
    source = _source(
        powerbi_config(
            metadata_api_mode="workspace_apis",
            extract_report_field_usage=True,
            extract_report_visuals=True,
            emit_visual_page_report_lineage=chained,
        ),
        workspace,
    )

    [patch] = [
        wu.metadata
        for wu in source.get_workspace_workunit(workspace)
        if isinstance(wu.metadata, MetadataChangeProposalClass)
        and wu.metadata.aspectName == "dashboardInfo"
    ]
    assert patch.aspect is not None
    chart_ops = {
        (op["op"], op["path"].removeprefix("/charts/"))
        for op in json.loads(patch.aspect.value)
        if op["path"].startswith("/charts/")
    }
    assert chart_ops == {
        ("add", "urn:li:chart:(powerbi,pages.r-1.p1)"),
        (
            "remove" if chained else "add",
            "urn:li:chart:(powerbi,visuals.r-1.p1.v1)",
        ),
    }
