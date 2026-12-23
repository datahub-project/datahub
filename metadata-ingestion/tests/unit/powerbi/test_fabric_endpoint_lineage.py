"""Sql.Database queries over a Fabric SQL analytics endpoint host resolve to
the OneLake table behind the endpoint (Mapper.extract_lineage)."""

import dataclasses
from typing import Any, Dict, List, Optional

import pytest

from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.source.common.m_query.fabric_endpoint import (
    FABRIC_SQL_ENDPOINT_HOST_SUFFIX,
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
    Column,
    Dataflow,
    DataflowQuery,
    FabricArtifact,
    PowerBIDataset,
    Table,
    Workspace,
)
from datahub.ingestion.source.powerbi.rest_api_wrapper.powerbi_api import PowerBiAPI
from datahub.metadata.schema_classes import StringTypeClass, UpstreamLineageClass
from tests.unit.powerbi.powerbi_test_helpers import make_api, make_config

WORKSPACE_ID = "ff23fbe3-7418-42f8-a675-9f10eb2b78cb"
WAREHOUSE_ID = "9a8b7c6d-5e4f-4a3b-8c2d-1e0f9a8b7c6d"
LAKEHOUSE_ID = "3c4d5e6f-7a8b-4c9d-8e0f-1a2b3c4d5e6f"
SQL_ENDPOINT_ID = "6f2e7d8c-9b0a-4c1d-8e2f-3a4b5c6d7e8f"
ENDPOINT_HOST = f"my-fabric-endpoint{FABRIC_SQL_ENDPOINT_HOST_SUFFIX}"
DS_URN = (
    "urn:li:dataset:(urn:li:dataPlatform:powerbi,TestWorkspace.TestDataset.claims,PROD)"
)
NAVIGATION = 'Source{[Schema="dbo",Item="claims"]}[Data]'


def _m_query(
    server: str,
    database: str,
    navigation: str = NAVIGATION,
    record: str = "",
) -> str:
    return (
        "let\n"
        f'    Source = Sql.Database("{server}", "{database}"{record}),\n'
        f"    dbo_claims = {navigation}\n"
        "in\n"
        "    dbo_claims"
    )


def _mapper(
    powerbi_client: Optional[PowerBiAPI] = None, **config_overrides: Any
) -> Mapper:
    config = PowerBiDashboardSourceConfig(
        tenant_id="test-tenant-id",
        client_id="test-client-id",
        client_secret="test-client-secret",
        extract_lineage=True,
        extract_column_level_lineage=True,
        **{"extract_fabric_endpoint_lineage": True, **config_overrides},
    )
    return Mapper(
        ctx=PipelineContext(run_id="test-run-id"),
        config=config,
        reporter=PowerBiDashboardSourceReport(),
        dataplatform_instance_resolver=create_dataplatform_instance_resolver(config),
        powerbi_client=powerbi_client,
    )


def _report(mapper: Mapper) -> PowerBiDashboardSourceReport:
    return mapper._Mapper__reporter  # type: ignore[attr-defined]


def _workspace(artifacts: Optional[List[FabricArtifact]] = None) -> Workspace:
    return Workspace(
        id=WORKSPACE_ID,
        name="TestWorkspace",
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
        fabric_artifacts={a.id: a for a in artifacts or []},
    )


def _warehouse(
    item_id: str = WAREHOUSE_ID, name: str = "Claims_Warehouse"
) -> FabricArtifact:
    return FabricArtifact(
        id=item_id,
        name=name,
        artifact_type="Warehouse",
        workspace_id=WORKSPACE_ID,
    )


def _lakehouse_with_endpoint(name: str = "Claims_Lakehouse") -> List[FabricArtifact]:
    return [
        FabricArtifact(
            id=LAKEHOUSE_ID,
            name=name,
            artifact_type="Lakehouse",
            workspace_id=WORKSPACE_ID,
        ),
        FabricArtifact(
            id=SQL_ENDPOINT_ID,
            name=name,
            artifact_type="SQLAnalyticsEndpoint",
            workspace_id=WORKSPACE_ID,
            physical_item_ids=[LAKEHOUSE_ID],
        ),
    ]


def _table(expression: str) -> Table:
    dataset = PowerBIDataset(
        id="ds-123",
        name="TestDataset",
        description="Test dataset",
        webUrl=None,
        workspace_id=WORKSPACE_ID,
        workspace_name="TestWorkspace",
        parameters={},
        tables=[],
        tags=[],
        configuredBy=None,
    )
    table = Table(
        name="claims",
        full_name="TestWorkspace.TestDataset.claims",
        expression=expression,
        storage_mode="Import",
        columns=[
            Column(
                name="claim_id",
                dataType="String",
                isHidden=False,
                datahubDataType=StringTypeClass(),
            )
        ],
    )
    table.dataset = dataset
    return table


def _lineage(mapper: Mapper, workspace: Workspace, expression: str) -> Dict[str, Any]:
    mcps = mapper.extract_lineage(_table(expression), DS_URN, workspace)
    if not mcps:
        return {"upstreams": [], "column_upstreams": []}
    assert len(mcps) == 1
    aspect = mcps[0].aspect
    assert isinstance(aspect, UpstreamLineageClass)
    return {
        "upstreams": [u.dataset for u in aspect.upstreams],
        "column_upstreams": [
            u for f in aspect.fineGrainedLineages or [] for u in f.upstreams or []
        ],
    }


def _onelake_urn(
    item_id: str,
    platform_instance: str = "",
    env: str = "PROD",
    table: str = "dbo.claims",
) -> str:
    prefix = f"{platform_instance}." if platform_instance else ""
    return f"urn:li:dataset:(urn:li:dataPlatform:fabric-onelake,{prefix}{WORKSPACE_ID}.{item_id}.{table},{env})"


MSSQL_OTHER = (
    "urn:li:dataset:(urn:li:dataPlatform:mssql,other_lakehouse.dbo.claims,PROD)"
)


def test_warehouse_endpoint_by_id_resolves_to_onelake_table() -> None:
    mapper = _mapper()
    lineage = _lineage(
        mapper, _workspace([_warehouse()]), _m_query(ENDPOINT_HOST, WAREHOUSE_ID)
    )

    assert lineage["upstreams"] == [_onelake_urn(WAREHOUSE_ID)]
    assert lineage["column_upstreams"] == [
        f"urn:li:schemaField:({_onelake_urn(WAREHOUSE_ID)},claim_id)"
    ]
    report = _report(mapper)
    assert report.fabric_endpoint_references_resolved == 1
    assert report.fabric_endpoint_references_unresolved == 0
    assert report.warnings == []


def test_lakehouse_endpoint_by_display_name_resolves_to_lakehouse_table() -> None:
    mapper = _mapper()
    # Power BI Desktop writes the item's display name as the database; the
    # endpoint artifact maps it back to the lakehouse the OneLake URN needs.
    lineage = _lineage(
        mapper,
        _workspace(_lakehouse_with_endpoint()),
        _m_query(ENDPOINT_HOST, "claims_lakehouse"),
    )

    assert lineage["upstreams"] == [_onelake_urn(LAKEHOUSE_ID)]
    report = _report(mapper)
    assert report.fabric_endpoint_references_resolved == 1
    assert report.fabric_endpoint_references_unresolved == 0
    assert report.fabric_endpoint_references_ambiguous == 0
    assert report.fabric_endpoint_m_shapes_unsupported == 0
    assert report.warnings == []


def test_display_name_with_spaces_and_mixed_case_matches() -> None:
    mapper = _mapper()
    lineage = _lineage(
        mapper,
        _workspace([_warehouse(name="Sales Warehouse 2024")]),
        _m_query(ENDPOINT_HOST, "sales WAREHOUSE 2024"),
    )

    assert lineage["upstreams"] == [_onelake_urn(WAREHOUSE_ID)]


@pytest.mark.parametrize(
    "host",
    [
        pytest.param(
            f"abc123-def456.z01{FABRIC_SQL_ENDPOINT_HOST_SUFFIX}", id="region"
        ),
        pytest.param(
            "abc123-def456.env-datawarehouse.fabric.microsoft.com",
            id="environment_prefixed_label",
        ),
    ],
)
def test_region_prefixed_endpoint_host_is_recognised(host: str) -> None:
    mapper = _mapper()
    lineage = _lineage(mapper, _workspace([_warehouse()]), _m_query(host, WAREHOUSE_ID))

    assert lineage["upstreams"] == [_onelake_urn(WAREHOUSE_ID)]


def test_missing_schema_defaults_to_dbo() -> None:
    mapper = _mapper()
    lineage = _lineage(
        mapper,
        _workspace([_warehouse()]),
        _m_query(
            ENDPOINT_HOST, WAREHOUSE_ID, navigation='Source{[Item="claims"]}[Data]'
        ),
    )

    assert lineage["upstreams"] == [_onelake_urn(WAREHOUSE_ID)]


def test_missing_item_keeps_mssql_edge_and_reports_shape() -> None:
    mapper = _mapper()
    lineage = _lineage(
        mapper,
        _workspace([_warehouse()]),
        _m_query(
            ENDPOINT_HOST, WAREHOUSE_ID, navigation='Source{[Schema="dbo"]}[Data]'
        ),
    )

    assert not any("fabric-onelake" in urn for urn in lineage["upstreams"])
    assert all("mssql" in urn for urn in lineage["upstreams"])
    report = _report(mapper)
    assert report.fabric_endpoint_m_shapes_unsupported == 1
    assert report.fabric_endpoint_references_resolved == 0
    assert "Fabric Endpoint M Shape Unsupported" in {w.title for w in report.warnings}


def test_native_query_tables_are_swapped() -> None:
    mapper = _mapper()
    lineage = _lineage(
        mapper,
        _workspace([_warehouse()]),
        _m_query(
            ENDPOINT_HOST,
            "Claims_Warehouse",
            navigation="Source",
            record=', [Query="SELECT claim_id FROM dbo.claims"]',
        ),
    )

    assert lineage["upstreams"] == [_onelake_urn(WAREHOUSE_ID)]
    assert lineage["column_upstreams"] == [
        f"urn:li:schemaField:({_onelake_urn(WAREHOUSE_ID)},claim_id)"
    ]
    report = _report(mapper)
    assert report.fabric_endpoint_references_resolved == 1
    assert report.warnings == []


def test_sql_databases_navigation_keeps_mssql_edge_and_reports_shape() -> None:
    mapper = _mapper()
    expression = (
        "let\n"
        f'    Source = Sql.Databases("{ENDPOINT_HOST}"),\n'
        '    db = Source{[Name="Claims_Warehouse"]}[Data],\n'
        '    dbo_claims = db{[Schema="dbo",Item="claims"]}[Data]\n'
        "in\n"
        "    dbo_claims"
    )
    lineage = _lineage(mapper, _workspace([_warehouse()]), expression)

    assert lineage["upstreams"] == [
        "urn:li:dataset:(urn:li:dataPlatform:mssql,claims_warehouse.dbo.claims,PROD)"
    ]
    report = _report(mapper)
    assert report.fabric_endpoint_m_shapes_unsupported == 1
    assert "Fabric Endpoint M Shape Unsupported" in {w.title for w in report.warnings}

    # The same model mapped again (from a report or a tile) is not recounted.
    _lineage(mapper, _workspace([_warehouse()]), expression)
    assert report.fabric_endpoint_m_shapes_unsupported == 1


def test_endpoint_uses_server_to_platform_instance_keyed_by_workspace() -> None:
    mapper = _mapper(
        server_to_platform_instance={
            WORKSPACE_ID: {"platform_instance": "fabric_prod", "env": "DEV"}
        }
    )
    lineage = _lineage(
        mapper, _workspace([_warehouse()]), _m_query(ENDPOINT_HOST, WAREHOUSE_ID)
    )

    assert lineage["upstreams"] == [_onelake_urn(WAREHOUSE_ID, "fabric_prod", "DEV")]


def test_swapped_edge_survives_a_narrowed_dataset_type_mapping() -> None:
    # The admin-scan fixtures narrow dataset_type_mapping to Sql only: the
    # mssql edge used to pass that filter, so its OneLake replacement must
    # too, or an existing edge silently becomes none.
    mapper = _mapper(dataset_type_mapping={"Sql": "mssql"})
    lineage = _lineage(
        mapper, _workspace([_warehouse()]), _m_query(ENDPOINT_HOST, WAREHOUSE_ID)
    )

    assert lineage["upstreams"] == [_onelake_urn(WAREHOUSE_ID)]
    assert lineage["column_upstreams"] == [
        f"urn:li:schemaField:({_onelake_urn(WAREHOUSE_ID)},claim_id)"
    ]


def test_endpoint_outside_workspace_patterns_keeps_mssql_edge_and_warns() -> None:
    # A lakehouse in a workspace that workspace_id_pattern excluded is not
    # among this workspace's Fabric items, so only its name is known.
    mapper = _mapper()
    lineage = _lineage(
        mapper, _workspace([_warehouse()]), _m_query(ENDPOINT_HOST, "Other_Lakehouse")
    )

    assert lineage["upstreams"] == [MSSQL_OTHER]
    report = _report(mapper)
    assert report.fabric_endpoint_references_unresolved == 1
    assert report.fabric_endpoint_references_resolved == 0
    assert "Fabric Endpoint Not Resolved" in {w.title for w in report.warnings}

    # The same model mapped again (report + tile) is counted once.
    _lineage(
        mapper, _workspace([_warehouse()]), _m_query(ENDPOINT_HOST, "Other_Lakehouse")
    )
    assert report.fabric_endpoint_references_unresolved == 1


def test_same_name_on_another_host_is_counted_separately() -> None:
    """A reference is counted once per endpoint host: the same database,
    schema and table read through another workspace's host is a different
    endpoint, so its unresolved warning and counter are not swallowed."""
    mapper = _mapper()
    workspace = _workspace(_lakehouse_with_endpoint())
    workspace.fabric_sql_endpoint_hosts = {ENDPOINT_HOST}
    other_host = f"other-workspace{FABRIC_SQL_ENDPOINT_HOST_SUFFIX}"

    _lineage(mapper, workspace, _m_query(ENDPOINT_HOST, "Claims_Lakehouse"))
    lineage = _lineage(mapper, workspace, _m_query(other_host, "Claims_Lakehouse"))

    assert lineage["upstreams"] == [
        "urn:li:dataset:(urn:li:dataPlatform:mssql,claims_lakehouse.dbo.claims,PROD)"
    ]
    report = _report(mapper)
    assert report.fabric_endpoint_references_resolved == 1
    assert report.fabric_endpoint_references_unresolved == 1
    assert "Fabric Endpoint Not Resolved" in {w.title for w in report.warnings}


def test_display_name_shared_by_lakehouse_and_warehouse_is_ambiguous() -> None:
    mapper = _mapper()
    artifacts = _lakehouse_with_endpoint(name="Sales") + [_warehouse(name="Sales")]
    lineage = _lineage(mapper, _workspace(artifacts), _m_query(ENDPOINT_HOST, "Sales"))

    assert lineage["upstreams"] == [
        "urn:li:dataset:(urn:li:dataPlatform:mssql,sales.dbo.claims,PROD)"
    ]
    report = _report(mapper)
    assert report.fabric_endpoint_references_ambiguous == 1
    assert report.fabric_endpoint_references_resolved == 0
    assert "Fabric Endpoint Name Ambiguous" in {w.title for w in report.warnings}

    # Naming the warehouse by id is still unambiguous.
    lineage = _lineage(
        mapper, _workspace(artifacts), _m_query(ENDPOINT_HOST, WAREHOUSE_ID)
    )
    assert lineage["upstreams"] == [_onelake_urn(WAREHOUSE_ID)]


def test_display_name_on_another_workspace_host_is_not_resolved() -> None:
    """Display names are only unique within a workspace: with the
    workspace's endpoint host known, a same-named item reached through
    another workspace's host is not this workspace's item."""
    mapper = _mapper()
    workspace = _workspace(_lakehouse_with_endpoint())
    workspace.fabric_sql_endpoint_hosts = {ENDPOINT_HOST}
    other_host = f"other-workspace{FABRIC_SQL_ENDPOINT_HOST_SUFFIX}"

    lineage = _lineage(mapper, workspace, _m_query(other_host, "Claims_Lakehouse"))
    assert lineage["upstreams"] == [
        "urn:li:dataset:(urn:li:dataPlatform:mssql,claims_lakehouse.dbo.claims,PROD)"
    ]
    assert _report(mapper).fabric_endpoint_references_unresolved == 1

    lineage = _lineage(mapper, workspace, _m_query(ENDPOINT_HOST, "Claims_Lakehouse"))
    assert lineage["upstreams"] == [_onelake_urn(LAKEHOUSE_ID)]

    # An endpoint id is globally unique, so it resolves on any host.
    lineage = _lineage(mapper, workspace, _m_query(other_host, SQL_ENDPOINT_ID))
    assert lineage["upstreams"] == [_onelake_urn(LAKEHOUSE_ID)]


def test_navigation_without_a_table_reports_shape() -> None:
    mapper = _mapper()
    lineage = _lineage(
        mapper,
        _workspace([_warehouse()]),
        _m_query(ENDPOINT_HOST, WAREHOUSE_ID, navigation="Source"),
    )

    assert lineage["upstreams"] == []
    assert _report(mapper).fabric_endpoint_m_shapes_unsupported == 1


def test_native_query_table_with_a_dot_in_its_name_is_swapped() -> None:
    mapper = _mapper()
    lineage = _lineage(
        mapper,
        _workspace([_warehouse()]),
        _m_query(
            ENDPOINT_HOST,
            "Claims_Warehouse",
            navigation="Source",
            record=', [Query="SELECT claim_id FROM dbo.[v1.claims]"]',
        ),
    )

    assert lineage["upstreams"] == [_onelake_urn(WAREHOUSE_ID, table="dbo.v1.claims")]
    assert _report(mapper).fabric_endpoint_m_shapes_unsupported == 0


def test_native_query_with_platform_instance_named_like_the_database() -> None:
    """The mssql URN is ``instance.database.schema.table``; an instance that
    shares the database's name must be stripped, not read as the database."""
    mapper = _mapper(
        server_to_platform_instance={
            ENDPOINT_HOST: {"platform_instance": "claims_warehouse"}
        }
    )
    lineage = _lineage(
        mapper,
        _workspace([_warehouse()]),
        _m_query(
            ENDPOINT_HOST,
            "Claims_Warehouse",
            navigation="Source",
            record=', [Query="SELECT claim_id FROM dbo.claims"]',
        ),
    )

    assert lineage["upstreams"] == [_onelake_urn(WAREHOUSE_ID)]


def test_non_fabric_sql_server_is_untouched() -> None:
    mapper = _mapper()
    lineage = _lineage(
        mapper, _workspace([_warehouse()]), _m_query("sql.example.com", "claims_db")
    )

    assert lineage["upstreams"] == [
        "urn:li:dataset:(urn:li:dataPlatform:mssql,claims_db.dbo.claims,PROD)"
    ]
    report = _report(mapper)
    assert report.fabric_endpoint_references_unresolved == 0
    assert report.fabric_endpoint_references_resolved == 0
    assert report.fabric_endpoint_m_shapes_unsupported == 0


def test_dataflow_entity_over_endpoint_gets_onelake_edge() -> None:
    # A Dataflow Gen2 entity reading the warehouse endpoint is mapped the
    # same way as a semantic-model table, not left with an mssql edge.
    mapper = _mapper()
    workspace = _workspace([_warehouse()])
    dataflow = Dataflow(
        id="8b9c0d1e-2f3a-4b4c-8d5e-6f7a8b9c0d1e",
        name="Claims Dataflow",
        description=None,
        workspace_name=workspace.name,
        queries=[
            DataflowQuery(
                name="claims",
                expression=_m_query(ENDPOINT_HOST, WAREHOUSE_ID),
                is_shared=True,
                load_enabled=True,
            )
        ],
    )

    lineage_aspects = [
        mcp.aspect
        for mcp in mapper.to_datahub_dataflow(dataflow, workspace)
        if isinstance(mcp.aspect, UpstreamLineageClass)
    ]

    assert len(lineage_aspects) == 1
    assert [u.dataset for u in lineage_aspects[0].upstreams] == [
        _onelake_urn(WAREHOUSE_ID)
    ]
    report = _report(mapper)
    assert report.fabric_endpoint_references_resolved == 1
    assert report.warnings == []


def test_same_named_dataflows_in_two_workspaces_are_reported_apart() -> None:
    """Dataflow display names repeat across workspaces; an unsupported
    endpoint shape in each is its own table and is counted once each."""
    mapper = _mapper()
    expression = (
        "let\n"
        f'    Source = Sql.Databases("{ENDPOINT_HOST}"),\n'
        '    db = Source{[Name="Claims_Warehouse"]}[Data],\n'
        '    dbo_claims = db{[Schema="dbo",Item="claims"]}[Data]\n'
        "in\n"
        "    dbo_claims"
    )
    for workspace in (
        _workspace([_warehouse()]),
        dataclasses.replace(
            _workspace([_warehouse()]),
            id="0f1e2d3c-4b5a-4968-8776-655443322110",
            name="Other Workspace",
        ),
    ):
        dataflow = Dataflow(
            id=f"dataflow-{workspace.id}",
            name="Claims Dataflow",
            description=None,
            workspace_name=workspace.name,
            queries=[
                DataflowQuery(
                    name="claims",
                    expression=expression,
                    is_shared=True,
                    load_enabled=True,
                )
            ],
        )
        mapper.to_datahub_dataflow(dataflow, workspace)

    assert _report(mapper).fabric_endpoint_m_shapes_unsupported == 2


def test_swapped_endpoint_keeps_source_column_lineage_of_a_renamed_field() -> None:
    # A field the model renamed keeps its TMDL sourceColumn on the upstream
    # side; the endpoint swap must carry that edge onto the OneLake table
    # rather than leaving it on the mssql URN the coarse edge no longer has.
    mapper = _mapper()
    table = _table(_m_query(ENDPOINT_HOST, WAREHOUSE_ID))
    table.columns = [
        Column(
            name="Claim Number",
            dataType="String",
            isHidden=False,
            datahubDataType=StringTypeClass(),
            source_column="CLAIM_ID",
        )
    ]
    mcps = mapper.extract_lineage(table, DS_URN, _workspace([_warehouse()]))
    assert len(mcps) == 1
    aspect = mcps[0].aspect
    assert isinstance(aspect, UpstreamLineageClass)
    assert [u.dataset for u in aspect.upstreams] == [_onelake_urn(WAREHOUSE_ID)]
    assert [
        (edge.downstreams, edge.upstreams) for edge in aspect.fineGrainedLineages or []
    ] == [
        (
            [f"urn:li:schemaField:({DS_URN},Claim Number)"],
            [f"urn:li:schemaField:({_onelake_urn(WAREHOUSE_ID)},CLAIM_ID)"],
        )
    ]


def _query_m(source: str) -> str:
    return f"let\n    Source = {source}\nin\n    Source"


@pytest.mark.parametrize(
    "expression",
    [
        pytest.param(
            _m_query(
                ENDPOINT_HOST,
                "Claims.Warehouse",
                navigation="Source",
                record=', [Query="SELECT claim_id FROM dbo.claims"]',
            ),
            id="sql_database_query",
        ),
        pytest.param(
            _query_m(
                'Odbc.Query("driver={ODBC Driver 18 for SQL Server};'
                f'server={ENDPOINT_HOST};database=Claims.Warehouse", '
                '"SELECT claim_id FROM dbo.claims")'
            ),
            id="odbc_query",
        ),
    ],
)
def test_database_with_a_dot_in_its_name_is_kept_whole(expression: str) -> None:
    mapper = _mapper()
    lineage = _lineage(
        mapper,
        _workspace([_warehouse(name="Claims.Warehouse")]),
        expression,
    )

    assert lineage["upstreams"] == [_onelake_urn(WAREHOUSE_ID)]
    assert _report(mapper).fabric_endpoint_references_resolved == 1


ODBC_CONNECT = (
    "driver={{ODBC Driver 18 for SQL Server}};server={server};dsn=fabric_endpoint"
)


@pytest.mark.parametrize(
    "server",
    [
        pytest.param(f"tcp:{ENDPOINT_HOST},1433", id="tcp_prefix_and_port"),
        pytest.param(f"{ENDPOINT_HOST.upper()}:1433", id="upper_case_and_port"),
    ],
)
def test_connection_string_server_forms_resolve_by_display_name(server: str) -> None:
    """The host check and the workspace host match both see the bare host,
    so a display-name lookup still works with the workspace host known."""
    mapper = _mapper()
    workspace = _workspace(_lakehouse_with_endpoint())
    workspace.fabric_sql_endpoint_hosts = {ENDPOINT_HOST}

    lineage = _lineage(mapper, workspace, _m_query(server, "Claims_Lakehouse"))

    assert lineage["upstreams"] == [_onelake_urn(LAKEHOUSE_ID)]
    assert _report(mapper).fabric_endpoint_references_resolved == 1


@pytest.mark.parametrize(
    "table",
    [
        pytest.param("dbo.claims", id="schema_qualified"),
        # Unqualified tables default to dbo, as for [Query=...].
        pytest.param("claims", id="unqualified"),
    ],
)
def test_value_native_query_over_endpoint_is_swapped(table: str) -> None:
    mapper = _mapper()
    lineage = _lineage(
        mapper,
        _workspace([_warehouse()]),
        _query_m(
            f'Value.NativeQuery(Sql.Database("{ENDPOINT_HOST}", "Claims_Warehouse"),'
            f' "SELECT claim_id FROM {table}", null, [EnableFolding=true])'
        ),
    )

    assert lineage["upstreams"] == [_onelake_urn(WAREHOUSE_ID)]
    report = _report(mapper)
    assert report.fabric_endpoint_references_resolved == 1
    assert report.warnings == []


@pytest.mark.parametrize(
    "connect",
    [
        pytest.param(
            ODBC_CONNECT.format(server=f"tcp:{ENDPOINT_HOST},1433"), id="with_dsn"
        ),
        pytest.param(
            "driver={ODBC Driver 18 for SQL Server};"
            f"server=tcp:{ENDPOINT_HOST},1433;database=Claims_Warehouse",
            id="driver_and_server_only",
        ),
    ],
)
def test_odbc_query_over_endpoint_is_swapped(connect: str) -> None:
    mapper = _mapper()
    lineage = _lineage(
        mapper,
        _workspace([_warehouse()]),
        _query_m(
            f'Odbc.Query("{connect}", '
            '"SELECT claim_id FROM Claims_Warehouse.dbo.claims")'
        ),
    )

    assert lineage["upstreams"] == [_onelake_urn(WAREHOUSE_ID)]
    assert _report(mapper).fabric_endpoint_references_resolved == 1


@pytest.mark.parametrize(
    "connect",
    [
        pytest.param(
            "driver={ODBC Driver 18 for SQL Server};"
            f"server={ENDPOINT_HOST};database=Claims_Warehouse",
            id="database",
        ),
        pytest.param(
            "driver={ODBC Driver 18 for SQL Server};"
            f"server={ENDPOINT_HOST};Initial Catalog={{Claims_Warehouse}}",
            id="initial_catalog",
        ),
        pytest.param(
            f"dsn=Sales;server={ENDPOINT_HOST};database=Claims_Warehouse",
            id="dsn_mapped",
        ),
    ],
)
@pytest.mark.parametrize("table", ["dbo.claims", "claims"])
def test_odbc_query_takes_database_from_connect_string(
    connect: str, table: str
) -> None:
    """The warehouse is named only in the connect string and the SQL leaves out
    the database (and the dbo schema)."""
    mapper = _mapper(dsn_to_platform_name={"Sales": "mssql"})
    lineage = _lineage(
        mapper,
        _workspace([_warehouse()]),
        _query_m(f'Odbc.Query("{connect}", "SELECT claim_id FROM {table}")'),
    )

    assert lineage["upstreams"] == [_onelake_urn(WAREHOUSE_ID)]
    assert _report(mapper).fabric_endpoint_references_resolved == 1


@pytest.mark.parametrize(
    "server_to_platform_instance",
    [
        pytest.param({}, id="no_instance"),
        # Keyed by the DSN, which is what the mssql URN was built with.
        pytest.param({"Sales": {"platform_instance": "sales_dsn"}}, id="dsn_instance"),
    ],
)
def test_dsn_mapped_odbc_query_over_endpoint_is_swapped(
    server_to_platform_instance: Dict[str, Any],
) -> None:
    """Without a driver the platform comes from dsn_to_platform_name and the
    DSN stands in for the server; the endpoint host is still in Server=."""
    mapper = _mapper(
        dsn_to_platform_name={"Sales": "mssql"},
        server_to_platform_instance=server_to_platform_instance,
    )
    lineage = _lineage(
        mapper,
        _workspace([_warehouse()]),
        _query_m(
            f'Odbc.Query("dsn=Sales;server={ENDPOINT_HOST};database=Claims_Warehouse", '
            '"SELECT claim_id FROM Claims_Warehouse.dbo.claims")'
        ),
    )

    assert lineage["upstreams"] == [_onelake_urn(WAREHOUSE_ID)]
    assert _report(mapper).fabric_endpoint_references_resolved == 1


@pytest.mark.parametrize(
    "connect",
    [
        pytest.param(ODBC_CONNECT.format(server=ENDPOINT_HOST), id="with_dsn"),
        pytest.param(
            f"driver={{ODBC Driver 18 for SQL Server}};server={ENDPOINT_HOST}",
            id="driver_and_server_only",
        ),
    ],
)
def test_odbc_navigation_over_endpoint_is_swapped(connect: str) -> None:
    mapper = _mapper()
    expression = (
        "let\n"
        f'    Source = Odbc.DataSource("{connect}", [HierarchicalNavigation=true]),\n'
        '    db = Source{[Name="Claims_Warehouse",Kind="Database"]}[Data],\n'
        '    sch = db{[Name="dbo",Kind="Schema"]}[Data],\n'
        '    tbl = sch{[Name="claims",Kind="Table"]}[Data]\n'
        "in\n"
        "    tbl"
    )

    lineage = _lineage(mapper, _workspace([_warehouse()]), expression)

    assert lineage["upstreams"] == [_onelake_urn(WAREHOUSE_ID)]
    assert _report(mapper).fabric_endpoint_references_resolved == 1


def test_odbc_navigation_from_schema_takes_database_from_connect_string() -> None:
    mapper = _mapper()
    connect = (
        "driver={ODBC Driver 18 for SQL Server};"
        f"server={ENDPOINT_HOST};database=Claims_Warehouse"
    )
    expression = (
        "let\n"
        f'    Source = Odbc.DataSource("{connect}", [HierarchicalNavigation=true]),\n'
        '    sch = Source{[Name="dbo",Kind="Schema"]}[Data],\n'
        '    tbl = sch{[Name="claims",Kind="Table"]}[Data]\n'
        "in\n"
        "    tbl"
    )

    lineage = _lineage(mapper, _workspace([_warehouse()]), expression)

    assert lineage["upstreams"] == [_onelake_urn(WAREHOUSE_ID)]
    assert _report(mapper).fabric_endpoint_references_resolved == 1


OTHER_WAREHOUSE_ID = "0b1c2d3e-4f5a-4b6c-8d7e-9f0a1b2c3d4e"


@pytest.mark.parametrize("table", ["dbo.claims", "claims"])
def test_odbc_query_database_in_connect_string_wins_over_dsn_mapping(
    table: str,
) -> None:
    """A shared DSN mapped to one warehouse, opened on another with Database=:
    the connect string decides, as it does in ODBC."""
    mapper = _mapper(
        dsn_to_platform_name={"Sales": "mssql"},
        dsn_to_database_schema={"Sales": "Other_Warehouse"},
    )
    lineage = _lineage(
        mapper,
        _workspace([_warehouse(), _warehouse(OTHER_WAREHOUSE_ID, "Other_Warehouse")]),
        _query_m(
            f'Odbc.Query("dsn=Sales;server={ENDPOINT_HOST};database=Claims_Warehouse", '
            f'"SELECT claim_id FROM {table}")'
        ),
    )

    assert lineage["upstreams"] == [_onelake_urn(WAREHOUSE_ID)]
    assert _report(mapper).fabric_endpoint_references_resolved == 1


@pytest.mark.parametrize(
    "connect",
    [
        pytest.param(
            f"driver={{ODBC Driver 18 for SQL Server}};server={ENDPOINT_HOST}",
            id="no_database",
        ),
        pytest.param(
            f"driver={{ODBC Driver 18 for SQL Server}};server={ENDPOINT_HOST};"
            "database=Claims",
            id="other_database",
        ),
    ],
)
def test_odbc_navigation_to_dotted_item_name_is_not_split(connect: str) -> None:
    """A navigated item named `Claims.Warehouse` must not split into an item
    `Claims` with schema `Warehouse`, nor bind to an item named `Claims`."""
    mapper = _mapper()
    expression = (
        "let\n"
        f'    Source = Odbc.DataSource("{connect}", [HierarchicalNavigation=true]),\n'
        '    db = Source{[Name="Claims.Warehouse",Kind="Database"]}[Data],\n'
        '    sch = db{[Name="dbo",Kind="Schema"]}[Data],\n'
        '    tbl = sch{[Name="claims",Kind="Table"]}[Data]\n'
        "in\n"
        "    tbl"
    )

    lineage = _lineage(
        mapper,
        _workspace(
            [
                _warehouse(name="Claims.Warehouse"),
                _warehouse(OTHER_WAREHOUSE_ID, "Claims"),
            ]
        ),
        expression,
    )

    assert lineage["upstreams"] == [_onelake_urn(WAREHOUSE_ID)]
    assert _report(mapper).fabric_endpoint_references_resolved == 1


def test_odbc_over_plain_sql_server_is_untouched() -> None:
    mapper = _mapper()
    connect = ODBC_CONNECT.format(server="tcp:sql.example.com,1433")
    lineage = _lineage(
        mapper,
        _workspace([_warehouse()]),
        _query_m(
            f'Odbc.Query("{connect}", "SELECT claim_id FROM claims_db.dbo.claims")'
        ),
    )

    assert lineage["upstreams"] == [
        "urn:li:dataset:(urn:li:dataPlatform:mssql,claims_db.dbo.claims,PROD)"
    ]
    assert _report(mapper).fabric_endpoint_references_resolved == 0


REPORT_WORKSPACE_ID = "0d1e2f3a-4b5c-4d6e-8f7a-8b9c0d1e2f3a"
REPORT_WAREHOUSE_ID = "1e2f3a4b-5c6d-4e7f-8a9b-0c1d2e3f4a5b"


def _report_workspace() -> Workspace:
    """Another workspace whose report renders the shared model; it holds a
    warehouse with the same display name and reports no endpoint host."""
    workspace = _workspace(
        [_warehouse(item_id=REPORT_WAREHOUSE_ID, name="Claims_Warehouse")]
    )
    workspace.id = REPORT_WORKSPACE_ID
    workspace.name = "ReportWorkspace"
    return workspace


@pytest.mark.parametrize(
    "model_workspace_in_run",
    [
        pytest.param(True, id="model_workspace_ingested"),
        pytest.param(False, id="model_workspace_outside_run"),
    ],
)
def test_shared_model_resolves_endpoint_in_its_own_workspace(
    model_workspace_in_run: bool,
) -> None:
    """A model mapped through another workspace's report resolves its
    Sql.Database query against the workspace that owns it, never against a
    same-named item of the report's workspace."""
    api = make_api(make_config())
    if model_workspace_in_run:
        api.register_fabric_workspace_items(_workspace([_warehouse()]))
    mapper = _mapper(api)

    lineage = _lineage(
        mapper, _report_workspace(), _m_query(ENDPOINT_HOST, "Claims_Warehouse")
    )

    if model_workspace_in_run:
        assert lineage["upstreams"] == [_onelake_urn(WAREHOUSE_ID)]
        assert _report(mapper).fabric_endpoint_references_resolved == 1
    else:
        assert REPORT_WAREHOUSE_ID not in str(lineage["upstreams"])
        assert _report(mapper).fabric_endpoint_references_unresolved == 1


@pytest.mark.parametrize(
    "expression,upstreams,warning_titles",
    [
        pytest.param(
            _m_query(ENDPOINT_HOST, WAREHOUSE_ID),
            [
                f"urn:li:dataset:(urn:li:dataPlatform:mssql,{WAREHOUSE_ID}.dbo.claims,PROD)"
            ],
            [],
            id="navigation",
        ),
        pytest.param(
            _query_m(
                f'Value.NativeQuery(Sql.Database("{ENDPOINT_HOST}", "Claims_Warehouse"),'
                ' "SELECT claim_id FROM claims", null, [EnableFolding=true])'
            ),
            ["urn:li:dataset:(urn:li:dataPlatform:mssql,claims,PROD)"],
            [],
            id="native_query_unqualified",
        ),
        pytest.param(
            _query_m(
                'Odbc.Query("driver={ODBC Driver 18 for SQL Server};'
                f'server={ENDPOINT_HOST};database=Claims_Warehouse", '
                '"SELECT claim_id FROM claims")'
            ),
            [],
            ["Can not determine ODBC DSN"],
            id="odbc_without_dsn",
        ),
    ],
)
def test_endpoint_queries_are_left_alone_without_the_flag(
    expression: str, upstreams: List[str], warning_titles: List[str]
) -> None:
    """With extract_fabric_endpoint_lineage off an endpoint host is an
    ordinary SQL Server: no OneLake swap, no dbo or database defaults, no
    host-as-DSN fallback and no Fabric warnings."""
    mapper = _mapper(extract_fabric_endpoint_lineage=False)
    lineage = _lineage(mapper, _workspace([_warehouse()]), expression)

    assert lineage["upstreams"] == upstreams
    report = _report(mapper)
    assert [w.title for w in report.warnings] == warning_titles
    assert report.fabric_endpoint_references_resolved == 0
    assert report.fabric_endpoint_m_shapes_unsupported == 0
