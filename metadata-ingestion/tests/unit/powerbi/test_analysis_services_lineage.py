"""Lineage from Power BI to Azure Analysis Services models."""

from typing import Any, Dict, List, Optional
from unittest.mock import MagicMock, patch

import pytest

from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.source.azure_analysis_services.config import (
    AzureAnalysisServicesConfig,
)
from datahub.ingestion.source.azure_analysis_services.lineage import (
    AasLineageExtractor,
)
from datahub.ingestion.source.azure_analysis_services.mapper import AasMapper
from datahub.ingestion.source.azure_analysis_services.report import (
    AzureAnalysisServicesReport,
)
from datahub.ingestion.source.powerbi.config import (
    PowerBiDashboardSourceConfig,
    PowerBiDashboardSourceReport,
)
from datahub.ingestion.source.powerbi.dataplatform_instance_resolver import (
    create_dataplatform_instance_resolver,
)
from datahub.ingestion.source.powerbi.powerbi import Mapper
from datahub.ingestion.source.powerbi.rest_api_wrapper.data_classes import (
    AnalysisServicesModel,
    Page,
    PowerBIDataset,
    Report,
    ReportDatasource,
    ReportType,
    Table,
    Workspace,
)
from datahub.ingestion.source.powerbi.rest_api_wrapper.data_resolver import (
    DataResolverBase,
)
from datahub.ingestion.source.powerbi.rest_api_wrapper.powerbi_api import PowerBiAPI
from datahub.metadata.schema_classes import (
    ChartInfoClass,
    DashboardInfoClass,
    DatasetPropertiesClass,
    StatusClass,
    UpstreamLineageClass,
)

SERVER = "asazure://northeurope.asazure.windows.net/finance-server"
MODEL = AnalysisServicesModel(server=SERVER, database="Finance Model")
MODEL_URN = (
    "urn:li:dataset:(urn:li:dataPlatform:azure-analysis-services,finance model,PROD)"
)
TABLE_URN = "urn:li:dataset:(urn:li:dataPlatform:powerbi,Finance.Sales,PROD)"
SQL_EXPRESSION = (
    'let Source = Sql.Database("host", "db"), '
    'T = Source{[Schema="dbo",Item="Budget"]}[Data] in T'
)


def _config(**overrides: Any) -> PowerBiDashboardSourceConfig:
    return PowerBiDashboardSourceConfig.model_validate(
        {
            "client_id": "foo",
            "client_secret": "bar",
            "tenant_id": "0B0C960B-FCDF-4D0F-8C45-2E03BB59DDEB",
            **overrides,
        }
    )


def _mapper(
    graph: Optional[MagicMock] = None,
    reporter: Optional[PowerBiDashboardSourceReport] = None,
    **overrides: Any,
) -> Mapper:
    config = _config(**overrides)
    ctx = MagicMock()
    ctx.graph = graph
    return Mapper(
        ctx=ctx,
        config=config,
        reporter=reporter or PowerBiDashboardSourceReport(),
        dataplatform_instance_resolver=create_dataplatform_instance_resolver(config),
    )


def _graph(exists: Any) -> MagicMock:
    graph = MagicMock()
    graph.exists = MagicMock(side_effect=[exists])
    return graph


def _dataset(
    models: List[AnalysisServicesModel], tags: Optional[List[str]] = None
) -> PowerBIDataset:
    return PowerBIDataset(
        id="dataset-1",
        name="Finance",
        description="",
        webUrl=None,
        workspace_id="workspace-1",
        workspace_name="Finance",
        parameters={},
        tables=[],
        tags=tags or [],
        analysis_services_models=models,
    )


def _workspace() -> Workspace:
    return Workspace(
        id="workspace-1",
        name="Finance",
        type="Workspace",
        dashboards={},
        reports={},
        datasets={},
        report_endorsements={},
        dashboard_endorsements={},
        scan_result={},
        independent_datasets={},
        app=None,
    )


def _report(dataset: Optional[PowerBIDataset], pages: List[Page]) -> Report:
    return Report(
        id="report-1",
        name="Finance",
        type=ReportType.PowerBIReport,
        webUrl=None,
        embedUrl=None,
        description="",
        dataset_id="dataset-1",
        dataset=dataset,
        pages=pages,
        users=[],
        tags=[],
    )


def _report_edges(mapper: Mapper, report: Report) -> List[str]:
    aspects = [
        aspect
        for wu in mapper.report_to_datahub_work_units(report, _workspace())
        if (aspect := wu.get_aspect_of_type(DashboardInfoClass)) is not None
    ]
    assert len(aspects) == 1
    return [edge.destinationUrn for edge in aspects[0].datasetEdges or []]


def _table_upstreams(mapper: Mapper, expression: Optional[str]) -> List[str]:
    dataset = _dataset([MODEL])
    table = Table(
        name="Sales",
        full_name="Finance.Sales",
        expression=expression,
        dataset=dataset,
    )
    dataset.tables = [table]
    upstreams: List[str] = []
    for mcp in mapper.extract_lineage(table, TABLE_URN, _workspace()):
        assert isinstance(mcp.aspect, UpstreamLineageClass)
        upstreams.extend(upstream.dataset for upstream in mcp.aspect.upstreams)
    return upstreams


def _placeholder_aspects(mapper: Mapper) -> List[Any]:
    workunits = list(mapper.analysis_services_placeholder_workunits())
    assert all(wu.is_primary_source is False for wu in workunits)
    return [wu.metadata.aspect for wu in workunits if hasattr(wu.metadata, "aspect")]


def _datasource(server: str, datasource_id: str = "ds-1") -> Dict[str, Any]:
    return {
        "datasourceType": "AnalysisServices",
        "datasourceId": datasource_id,
        "connectionDetails": {"server": server, "database": "Finance Model"},
    }


def _scan_models(
    dataset: Dict[str, Any], instances: List[Dict[str, Any]], fallback: MagicMock
) -> PowerBiAPI:
    """Run one dataset through the scan path; the result is in the registry."""
    with (
        patch.object(DataResolverBase, "get_access_token", return_value="token"),
        patch("msal.ConfidentialClientApplication"),
    ):
        api = PowerBiAPI(
            config=_config(admin_apis_only=True),
            reporter=PowerBiDashboardSourceReport(),
        )
    scan = {
        "workspaces": [
            {
                "id": "workspace-1",
                "name": "Finance",
                "state": "Active",
                "type": "Workspace",
                "datasets": [{"id": "dataset-1", "name": "Finance", **dataset}],
            }
        ],
        "datasourceInstances": instances,
    }
    with (
        patch.object(api, "_get_scan_result", return_value=scan),
        patch.object(api._get_resolver(), "get_dataset_datasources", fallback),
    ):
        api.fill_metadata_from_scan_result([_workspace()])
    return api


def test_scan_resolves_live_connection_without_extra_request() -> None:
    fallback = MagicMock()
    api = _scan_models(
        {"tables": [], "datasourceUsages": [{"datasourceInstanceId": "ds-1"}]},
        [_datasource(SERVER), _datasource(SERVER + "-other", "ds-2")],
        fallback,
    )
    assert api.dataset_registry["dataset-1"].analysis_services_models == [MODEL]
    fallback.assert_not_called()


def test_datasources_api_is_only_called_for_datasets_without_tables() -> None:
    fallback = MagicMock(return_value=[_datasource(SERVER)])
    api = _scan_models({"tables": []}, [], fallback)
    assert api.dataset_registry["dataset-1"].analysis_services_models == [MODEL]
    fallback.assert_called_once_with("workspace-1", "dataset-1")

    fallback.reset_mock()
    _scan_models({"tables": [{"name": "Sales"}]}, [], fallback)
    fallback.assert_not_called()


def test_failed_datasources_request_is_reported() -> None:
    api = _scan_models({"tables": []}, [], MagicMock(side_effect=RuntimeError("429")))
    assert api.dataset_registry["dataset-1"].analysis_services_models == []
    assert [w.title for w in api.reporter.warnings] == [
        "Dataset Datasources Not Fetched"
    ]


@pytest.mark.parametrize(
    "server",
    [
        "powerbi://api.powerbi.com/v1.0/myorg/Finance",
        "pbiazure://api.powerbi.com/",
        "on-prem-ssas",
    ],
)
def test_only_azure_analysis_services_servers_get_lineage(server: str) -> None:
    api = _scan_models(
        {"tables": [], "datasourceUsages": [{"datasourceInstanceId": "ds-1"}]},
        [_datasource(server)],
        MagicMock(return_value=[]),
    )
    assert api.dataset_registry["dataset-1"].analysis_services_models == []

    report = _report(None, pages=[])
    report.datasources = [ReportDatasource("AnalysisServices", server, "Finance Model")]
    assert _mapper().paginated_report_datasource_urns(report) == []


def test_live_connection_links_report_and_pages_to_model() -> None:
    page = Page(id="page-1", displayName="Overview", name="Overview", order=0)
    report = _report(_dataset([MODEL]), pages=[page])
    mapper = _mapper()
    assert _report_edges(mapper, report) == [MODEL_URN]
    charts = [
        aspect
        for wu in mapper.report_to_datahub_work_units(report, _workspace())
        if (aspect := wu.get_aspect_of_type(ChartInfoClass)) is not None
    ]
    assert [chart.inputs for chart in charts] == [[MODEL_URN]]


def test_report_edge_setting_keeps_the_only_link_to_the_model() -> None:
    page = Page(id="page-1", displayName="Overview", name="Overview", order=0)
    mapper = _mapper(emit_report_dataset_edges=False)
    assert _report_edges(mapper, _report(_dataset([MODEL]), pages=[])) == [MODEL_URN]
    assert _report_edges(mapper, _report(_dataset([MODEL]), pages=[page])) == []


def test_dataset_excluded_by_endorsement_gets_no_model_edge() -> None:
    mapper = _mapper(
        extract_endorsements_to_tags=True,
        filter_dataset_endorsements={"allow": ["Certified"]},
    )
    assert _report_edges(mapper, _report(_dataset([MODEL]), pages=[])) == []
    certified = _dataset([MODEL], tags=["Certified"])
    assert _report_edges(mapper, _report(certified, pages=[])) == [MODEL_URN]


@pytest.mark.parametrize(
    "expression, expected",
    [
        pytest.param(None, [MODEL_URN], id="no-expression"),
        pytest.param(
            f'let Source = AnalysisServices.Database("{SERVER}", "Finance Model") in Source',
            [MODEL_URN],
            id="literal",
        ),
        pytest.param(
            "let Source = AnalysisServices.Database(Server, Db) in Source",
            [MODEL_URN],
            id="parameters",
        ),
        pytest.param(
            'let Source = AnalysisServices.Database("powerbi://api.powerbi.com/v1.0/myorg/W", "M") in Source',
            [],
            id="power-bi-model",
        ),
        pytest.param(
            SQL_EXPRESSION,
            ["urn:li:dataset:(urn:li:dataPlatform:mssql,db.dbo.budget,PROD)"],
            id="sql-table-in-mixed-dataset",
        ),
    ],
)
def test_table_reads_only_its_own_model(
    expression: Optional[str], expected: List[str]
) -> None:
    assert _table_upstreams(_mapper(), expression) == expected


def test_missing_model_gets_one_hidden_placeholder() -> None:
    mapper = _mapper(graph=_graph(False))
    report = _report(_dataset([MODEL]), pages=[])
    assert _report_edges(mapper, report) == [MODEL_URN]
    aspects = _placeholder_aspects(mapper)
    assert StatusClass(removed=True) in aspects
    assert (
        DatasetPropertiesClass(
            name="Finance Model", customProperties={"server": SERVER}
        )
        in aspects
    )
    # A second workspace reading the same model asks and writes nothing more.
    assert _report_edges(mapper, report) == [MODEL_URN]
    assert _placeholder_aspects(mapper) == []


@pytest.mark.parametrize(
    "graph, warnings",
    [
        pytest.param(None, [], id="no-graph"),
        pytest.param(_graph(True), [], id="model-exists"),
        pytest.param(
            _graph(RuntimeError("503")),
            ["Analysis Services Model Not Checked"],
            id="check-fails",
        ),
    ],
)
def test_model_is_never_hidden_unless_confirmed_missing(
    graph: Optional[MagicMock], warnings: List[str]
) -> None:
    reporter = PowerBiDashboardSourceReport()
    mapper = _mapper(graph=graph, reporter=reporter)
    report = _report(_dataset([MODEL]), pages=[])
    assert _report_edges(mapper, report) == [MODEL_URN]
    assert _placeholder_aspects(mapper) == []
    assert [w.title for w in reporter.warnings] == warnings


def test_model_urn_matches_the_analysis_services_connector() -> None:
    config = AzureAnalysisServicesConfig.model_validate(
        {
            "server": SERVER,
            "tenant_id": "tenant",
            "client_id": "client",
            "client_secret": "secret",
            "convert_urns_to_lowercase": True,
        }
    )
    ctx = PipelineContext(run_id="analysis-services-urn")
    report = AzureAnalysisServicesReport()
    connector = AasMapper(
        config=config,
        report=report,
        ctx=ctx,
        server_name="finance-server",
        lineage_extractor=AasLineageExtractor(config, report, ctx),
    )
    assert connector._dataset_urn(MODEL.database) == MODEL_URN


def test_server_mapping_sets_instance_and_env() -> None:
    mapper = _mapper(
        server_to_platform_instance={
            SERVER: {"platform_instance": "finance", "env": "DEV"}
        }
    )
    assert _report_edges(mapper, _report(_dataset([MODEL]), pages=[])) == [
        "urn:li:dataset:(urn:li:dataPlatform:azure-analysis-services,"
        "finance.finance model,DEV)"
    ]
