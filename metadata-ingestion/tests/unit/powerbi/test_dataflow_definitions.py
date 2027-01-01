"""Dataflow Gen2 ingestion (``extract_dataflows`` in workspace_apis mode):
definition fetch and mashup parsing in PowerBiAPI, entity emission and
lineage in the Mapper, and the Phase 1 / Phase 2 split in the source."""

import base64
import json
from typing import Any, Dict, List, Optional
from unittest import mock
from unittest.mock import MagicMock

import pytest
import requests
import requests_mock

from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.common.m_query.data_classes import (
    DataflowReference,
    DataPlatformTable,
    FabricSqlEndpointReference,
    Lineage,
)
from datahub.ingestion.source.powerbi.config import (
    PowerBiDashboardSourceConfig,
    PowerBiDashboardSourceReport,
    SupportedDataPlatform,
)
from datahub.ingestion.source.powerbi.dataplatform_instance_resolver import (
    create_dataplatform_instance_resolver,
)
from datahub.ingestion.source.powerbi.powerbi import (
    Mapper,
    PowerBiDashboardSource,
)
from datahub.ingestion.source.powerbi.rest_api_wrapper.data_classes import (
    Dataflow,
    DataflowQuery,
    PowerBIDataset,
    Table,
    Workspace,
)
from datahub.ingestion.source.powerbi.rest_api_wrapper.dataflow_definition_parser import (
    bindings_used_by,
    compose_let_expression,
    parse_dataflow_definition,
    parse_section_document,
)
from datahub.ingestion.source.powerbi.rest_api_wrapper.fabric_resolver import (
    FABRIC_BASE_URL,
    DefinitionPart,
    FabricDefinitionResolver,
)
from datahub.ingestion.source.powerbi.rest_api_wrapper.powerbi_api import PowerBiAPI
from datahub.metadata.schema_classes import (
    ContainerClass,
    ContainerPropertiesClass,
    SubTypesClass,
    UpstreamLineageClass,
    ViewPropertiesClass,
)
from tests.unit.powerbi.powerbi_test_helpers import (
    WORKSPACE_ID,
    FakeMsal,
    make_api,
    make_config,
    make_workspace,
)

OTHER_WORKSPACE_ID = "11111111-2222-4333-8444-555555555555"
DATAFLOW_ID = "8b9c0d1e-2f3a-4b4c-8d5e-6f7a8b9c0d1e"
SECOND_DATAFLOW_ID = "9c0d1e2f-3a4b-4c5d-8e6f-7a8b9c0d1e2f"
OTHER_DATAFLOW_ID = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"
MODEL_ID = "05169cd2-e713-41e6-9600-1d8066d95445"

ITEMS_URL = f"{FABRIC_BASE_URL}/workspaces/{WORKSPACE_ID}/items"


def definition_url(dataflow_id: str) -> str:
    return f"{FABRIC_BASE_URL}/workspaces/{WORKSPACE_ID}/dataflows/{dataflow_id}/getDefinition"


DEFINITION_URL = definition_url(DATAFLOW_ID)

SNOWFLAKE_POLICIES = (
    "urn:li:dataset:(urn:li:dataPlatform:snowflake,sales_db.public.policies,PROD)"
)
MSSQL_AGENTS = "urn:li:dataset:(urn:li:dataPlatform:mssql,agency.dbo.agents,PROD)"
MODEL_TABLE_URN = "urn:li:dataset:(urn:li:dataPlatform:powerbi,Insurance_Model.Dataflow_Policies,PROD)"


def entity_urn(dataflow_id: str, entity: str) -> str:
    return f"urn:li:dataset:(urn:li:dataPlatform:powerbi,dataflows.{dataflow_id}.{entity},PROD)"


POLICIES_ENTITY_URN = entity_urn(DATAFLOW_ID, "Policies")
ACTIVE_AGENTS_ENTITY_URN = entity_urn(DATAFLOW_ID, "Active_Agents")

MASHUP = """section Section1;
shared Policies = let
    Source = Snowflake.Databases("my-account.snowflakecomputing.com","COMPUTE_WH"),
    Db = Source{[Name="SALES_DB",Kind="Database"]}[Data],
    Sch = Db{[Name="PUBLIC",Kind="Schema"]}[Data],
    Tbl = Sch{[Name="POLICIES",Kind="Table"]}[Data]
in
    Tbl;
// A helper query feeding the loaded one below; not an entity.
Agents_Staging = let
    Source = Sql.Database("sql-host.example.com", "Agency"),
    Agents = Source{[Schema="dbo",Item="Agents"]}[Data]
in
    Agents;
[StagingDefinition = [Kind = "FastCopy"]]
shared #"Active Agents" = let
    Source = Agents_Staging,
    Active = Table.SelectRows(Source, each [Status] = "Active; Licensed")
in
    Active;
"""

QUERY_METADATA = {
    "formatVersion": "202502",
    "queriesMetadata": {
        "Policies": {"queryName": "Policies", "loadEnabled": True},
        "Agents_Staging": {"queryName": "Agents_Staging", "loadEnabled": False},
        "Active Agents": {"queryName": "Active Agents", "loadEnabled": True},
    },
}


def dataflow_table_expression(
    workspace_id: str, dataflow_id: str, entity: str = "Policies"
) -> str:
    return f"""let
    Source = PowerPlatform.Dataflows(null),
    Workspaces = Source{{[Id="Workspaces"]}}[Data],
    Workspace = Workspaces{{[workspaceId="{workspace_id}"]}}[Data],
    Dataflow = Workspace{{[dataflowId="{dataflow_id}"]}}[Data],
    Entity = Dataflow{{[entity="{entity}",version=""]}}[Data]
in
    Entity"""


def _config(**overrides: Any) -> PowerBiDashboardSourceConfig:
    defaults: Dict[str, Any] = {
        "metadata_api_mode": "workspace_apis",
        "extract_dataflows": True,
        "extract_column_level_lineage": False,
        "convert_lineage_urns_to_lowercase": True,
    }
    return make_config(**{**defaults, **overrides})


def _workspace() -> Workspace:
    return make_workspace(web_url=f"https://app.powerbi.com/groups/{WORKSPACE_ID}")


def _definition_body(
    mashup: Optional[str] = MASHUP, query_metadata: Optional[Dict[str, Any]] = None
) -> Dict[str, Any]:
    parts: List[Dict[str, str]] = []
    if mashup is not None:
        parts.append(
            {
                "path": "mashup.pq",
                "payload": base64.b64encode(mashup.encode()).decode(),
                "payloadType": "InlineBase64",
            }
        )
    metadata = QUERY_METADATA if query_metadata is None else query_metadata
    parts.append(
        {
            "path": "queryMetadata.json",
            "payload": base64.b64encode(json.dumps(metadata).encode()).decode(),
            "payloadType": "InlineBase64",
        }
    )
    return {"definition": {"parts": parts}}


def _api(config: Optional[PowerBiDashboardSourceConfig] = None) -> PowerBiAPI:
    """Real Fabric resolver (HTTP through requests_mock), mocked Power BI
    resolver."""
    regular = MagicMock()
    regular.get_datasets.return_value = []
    return make_api(
        config or _config(),
        regular_resolver=regular,
        fabric_resolver=FabricDefinitionResolver(
            msal_client=FakeMsal(),  # type: ignore[arg-type]
            request_session=requests.Session(),
            lro_timeout_seconds=10,
        ),
    )


def _item(dataflow_id: str, name: str) -> Dict[str, str]:
    return {
        "id": dataflow_id,
        "type": "Dataflow",
        "displayName": name,
        "description": "Curated policies",
        "workspaceId": WORKSPACE_ID,
    }


def _register_items(
    m: requests_mock.Mocker, items: Optional[List[Dict[str, str]]] = None
) -> None:
    rows = items if items is not None else [_item(DATAFLOW_ID, "Policies Dataflow")]
    rows.append(
        {
            "id": MODEL_ID,
            "type": "SemanticModel",
            "displayName": "Insurance Model",
            "workspaceId": WORKSPACE_ID,
        }
    )
    m.get(ITEMS_URL, json={"value": rows})


def _mapper(
    api: PowerBiAPI, config: Optional[PowerBiDashboardSourceConfig] = None
) -> Mapper:
    config = config or _config()
    mapper = Mapper(
        ctx=MagicMock(),
        config=config,
        reporter=api.reporter,
        dataplatform_instance_resolver=create_dataplatform_instance_resolver(config),
        powerbi_client=api,
    )
    return mapper


def _fetched_dataflow(api: PowerBiAPI, workspace: Workspace) -> Dataflow:
    with requests_mock.Mocker() as m:
        _register_items(m)
        m.post(DEFINITION_URL, json=_definition_body())
        api.fill_metadata_from_definitions([workspace])
    return workspace.dataflows[DATAFLOW_ID]


def _lineage_by_urn(mcps: List[Any]) -> Dict[str, List[str]]:
    return {
        mcp.entityUrn: sorted(u.dataset for u in mcp.aspect.upstreams)
        for mcp in mcps
        if isinstance(mcp.aspect, UpstreamLineageClass)
    }


def _model_table(expression: str) -> Table:
    dataset = PowerBIDataset(
        id=MODEL_ID,
        name="Insurance Model",
        description="",
        webUrl=None,
        workspace_id=WORKSPACE_ID,
        workspace_name="demo-workspace",
        parameters={},
        tables=[],
        tags=[],
    )
    table = Table(
        name="Dataflow Policies",
        full_name="Insurance_Model.Dataflow_Policies",
        expression=expression,
        dataset=dataset,
    )
    dataset.tables.append(table)
    return table


# --- PowerBiAPI: fetch and parse ------------------------------------------


def test_dataflow_entities_are_emitted_with_upstream_lineage() -> None:
    api = _api()
    workspace = _workspace()
    dataflow = _fetched_dataflow(api, workspace)

    assert api.reporter.dataflows_fetched == 1
    assert api.reporter.dataflow_definitions_fetched == 1
    assert api.reporter.fabric_definitions_fetched == 0
    assert api.reporter.dataflow_entities_parsed == 2
    assert [q.name for q in dataflow.entities()] == ["Policies", "Active Agents"]
    assert [q.name for q in dataflow.queries if not q.is_entity] == ["Agents_Staging"]
    assert api.get_ingested_dataflow(DATAFLOW_ID.upper()) is dataflow
    assert dataflow.webUrl is not None and dataflow.webUrl.endswith(
        f"/dataflows/{DATAFLOW_ID}"
    )

    mcps = _mapper(api).to_datahub_dataflow(dataflow, workspace)

    container_urn = next(
        mcp.entityUrn
        for mcp in mcps
        if isinstance(mcp.aspect, ContainerPropertiesClass)
    )
    subtypes = {
        mcp.entityUrn: mcp.aspect.typeNames
        for mcp in mcps
        if isinstance(mcp.aspect, SubTypesClass)
    }
    assert subtypes[container_urn] == ["Dataflow"]
    assert subtypes[POLICIES_ENTITY_URN] == ["Dataflow Entity"]
    assert subtypes[ACTIVE_AGENTS_ENTITY_URN] == ["Dataflow Entity"]
    assert all(
        mcp.aspect.container == container_urn
        for mcp in mcps
        if isinstance(mcp.aspect, ContainerClass) and mcp.entityUrn != container_urn
    )
    # The helper query is not an entity, but the entity built on it still
    # resolves to the helper's source.
    assert _lineage_by_urn(mcps) == {
        POLICIES_ENTITY_URN: [SNOWFLAKE_POLICIES],
        ACTIVE_AGENTS_ENTITY_URN: [MSSQL_AGENTS],
    }
    assert api.reporter.dataflow_queries_unparseable == 0
    assert not api.reporter.warnings


def test_view_logic_keeps_empty_m_strings_only_on_dataflow_entities() -> None:
    """A dataflow entity's viewLogic keeps M's ``""`` so it stays valid M; a
    semantic-model table keeps the viewLogic it always had, with ``""``
    collapsed, so a recipe without extract_dataflows emits what it did before."""
    expression = 'let Source = Table.SelectRows(T, each [Id] <> "") in Source'
    api = _api()
    workspace = _workspace()
    dataflow = _fetched_dataflow(api, workspace)
    entity = dataflow.entities()[0]
    entity.expression = expression
    mapper = _mapper(api)

    entity_views = {
        mcp.entityUrn: mcp.aspect.viewLogic
        for mcp in mapper.to_datahub_dataflow(dataflow, workspace)
        if isinstance(mcp.aspect, ViewPropertiesClass)
    }
    table = _model_table(expression)
    model_views = [
        mcp.aspect.viewLogic
        for mcp in mapper.to_datahub_dataset(table.dataset, workspace)
        if isinstance(mcp.aspect, ViewPropertiesClass)
    ]

    assert entity_views[POLICIES_ENTITY_URN] == expression
    assert model_views == [expression.replace('""', '"')]


@pytest.mark.parametrize("workspace_containers", [True, False])
def test_dataflow_container_parent_follows_workspace_containers(
    workspace_containers: bool,
) -> None:
    """The parent is derived from the dataflow's own workspace, never from
    whatever workspace container the mapper emitted last."""
    config = _config(extract_workspaces_to_containers=workspace_containers)
    api = _api(config)
    workspace = _workspace()
    dataflow = _fetched_dataflow(api, workspace)
    mapper = _mapper(api, config)

    mcps = mapper.to_datahub_dataflow(dataflow, workspace)

    container_urn = next(
        mcp.entityUrn
        for mcp in mcps
        if isinstance(mcp.aspect, ContainerPropertiesClass)
    )
    parents = [
        mcp.aspect.container
        for mcp in mcps
        if isinstance(mcp.aspect, ContainerClass) and mcp.entityUrn == container_urn
    ]
    expected = (
        [mapper.make_container_urn_for_workspace(workspace)]
        if workspace_containers
        else []
    )
    assert parents == expected


def test_two_dataflows_with_the_same_entity_name_get_distinct_urns() -> None:
    api = _api()
    workspace = _workspace()
    with requests_mock.Mocker() as m:
        _register_items(
            m,
            [_item(DATAFLOW_ID, "Policies"), _item(SECOND_DATAFLOW_ID, "Policies")],
        )
        m.post(DEFINITION_URL, json=_definition_body())
        m.post(definition_url(SECOND_DATAFLOW_ID), json=_definition_body())
        api.fill_metadata_from_definitions([workspace])

    mapper = _mapper(api)
    urns = {
        mcp.entityUrn
        for dataflow in workspace.dataflows.values()
        for mcp in mapper.to_datahub_dataflow(dataflow, workspace)
    }
    assert entity_urn(DATAFLOW_ID, "Policies") in urns
    assert entity_urn(SECOND_DATAFLOW_ID, "Policies") in urns


def test_unparseable_query_is_a_warning_and_does_not_block_the_others() -> None:
    api = _api()
    workspace = _workspace()
    broken = MASHUP.replace("Agents = Source{[Schema", "Agents = Source{{[Schema")
    with requests_mock.Mocker() as m:
        _register_items(m)
        m.post(DEFINITION_URL, json=_definition_body(mashup=broken))
        api.fill_metadata_from_definitions([workspace])
    dataflow = workspace.dataflows[DATAFLOW_ID]

    mcps = _mapper(api).to_datahub_dataflow(dataflow, workspace)

    assert _lineage_by_urn(mcps) == {POLICIES_ENTITY_URN: [SNOWFLAKE_POLICIES]}
    assert api.reporter.dataflow_queries_unparseable == 1
    assert [w.title for w in api.reporter.warnings] == ["Dataflow Query Not Parsed"]
    # Both entities are still emitted; only the lineage through the broken
    # helper is missing.
    assert ACTIVE_AGENTS_ENTITY_URN in {mcp.entityUrn for mcp in mcps}


def test_unrecognised_member_is_a_failure_but_keeps_the_others() -> None:
    """The unrecognised member may be a load-enabled entity, so its loss must
    keep stale-entity removal disarmed; the parsed members are still kept."""
    api = _api()
    workspace = _workspace()
    with requests_mock.Mocker() as m:
        _register_items(m)
        m.post(
            DEFINITION_URL,
            json=_definition_body(mashup=MASHUP + "this is not a member;\n"),
        )
        api.fill_metadata_from_definitions([workspace])
    assert [q.name for q in workspace.dataflows[DATAFLOW_ID].entities()] == [
        "Policies",
        "Active Agents",
    ]
    assert api.reporter.dataflow_queries_unparseable == 1
    assert [f.title for f in api.reporter.failures] == ["Dataflow Query Not Parsed"]

    api = _api()
    workspace = _workspace()
    with requests_mock.Mocker() as m:
        _register_items(m)
        m.post(
            DEFINITION_URL,
            json=_definition_body(mashup="section Section1;\nnot a member;"),
        )
        api.fill_metadata_from_definitions([workspace])
    assert workspace.dataflows == {}
    assert [f.title for f in api.reporter.failures] == ["Dataflow Mashup Not Parsed"]


@pytest.mark.parametrize(
    "status,title",
    [
        (403, "Fabric API Permission Denied"),
        (500, "Dataflow Definition Not Fetched"),
    ],
)
def test_definition_fetch_failure_is_a_failure(status: int, title: str) -> None:
    api = _api()
    workspace = _workspace()
    with requests_mock.Mocker() as m:
        _register_items(m)
        m.post(DEFINITION_URL, status_code=status, json={"errorCode": "x"})
        api.fill_metadata_from_definitions([workspace])

    assert workspace.dataflows == {}
    assert api.get_ingested_dataflow(DATAFLOW_ID) is None
    assert api.was_dataflow_listed(DATAFLOW_ID)
    assert api.reporter.fabric_definitions_failed == 1
    assert [f.title for f in api.reporter.failures] == [title]


@pytest.mark.parametrize(
    "mashup",
    [
        pytest.param(None, id="no_mashup_part"),
        pytest.param("section Section1;", id="empty_section"),
    ],
)
def test_definition_without_mashup_is_a_failure(mashup: Optional[str]) -> None:
    api = _api()
    workspace = _workspace()
    with requests_mock.Mocker() as m:
        _register_items(m)
        m.post(DEFINITION_URL, json=_definition_body(mashup=mashup))
        api.fill_metadata_from_definitions([workspace])

    assert workspace.dataflows == {}
    assert [f.title for f in api.reporter.failures] == ["Dataflow Mashup Not Parsed"]


def test_broken_query_metadata_falls_back_to_shared_keyword() -> None:
    api = _api()
    workspace = _workspace()
    with requests_mock.Mocker() as m:
        _register_items(m)
        body = _definition_body()
        body["definition"]["parts"][1]["payload"] = base64.b64encode(
            b"{not json"
        ).decode()
        m.post(DEFINITION_URL, json=body)
        api.fill_metadata_from_definitions([workspace])

    dataflow = workspace.dataflows[DATAFLOW_ID]
    assert [q.name for q in dataflow.entities()] == ["Policies", "Active Agents"]
    assert [w.title for w in api.reporter.warnings] == ["Dataflow Part Not Parsed"]


def test_item_listing_failure_is_a_failure_when_dataflows_are_on() -> None:
    api = _api()
    workspace = _workspace()
    with requests_mock.Mocker() as m:
        m.get(ITEMS_URL, status_code=500, json={})
        api.fill_metadata_from_definitions([workspace])
    assert "Fabric Items Not Listed" in [f.title for f in api.reporter.failures]

    api = _api(_config(extract_dataflows=False))
    with requests_mock.Mocker() as m:
        m.get(ITEMS_URL, status_code=500, json={})
        api.fill_metadata_from_definitions([_workspace()])
    assert not api.reporter.failures
    assert "Fabric Items Not Listed" in [w.title for w in api.reporter.warnings]


def test_reference_into_a_workspace_whose_listing_failed_points_at_that_failure() -> (
    None
):
    api = _api()
    workspace = _workspace()
    with requests_mock.Mocker() as m:
        m.get(ITEMS_URL, status_code=500, json={})
        api.fill_metadata_from_definitions([workspace])
    table = _model_table(dataflow_table_expression(WORKSPACE_ID.upper(), DATAFLOW_ID))

    _mapper(api).extract_lineage(table, MODEL_TABLE_URN, workspace)

    entry = next(w for w in api.reporter.warnings if w.title == "Dataflow Not Ingested")
    assert "Fabric Items Not Listed" in entry.context[0]
    assert "workspace_id_pattern" not in entry.context[0]


# --- Mapper: semantic-model table -> dataflow entity -----------------------


def test_semantic_model_table_links_to_the_dataflow_entity() -> None:
    api = _api()
    workspace = _workspace()
    _fetched_dataflow(api, workspace)
    # Upper-cased id in the M reference: GUIDs are case-insensitive.
    table = _model_table(dataflow_table_expression(WORKSPACE_ID, DATAFLOW_ID.upper()))

    mapper = _mapper(api)
    mcps = mapper.extract_lineage(table, MODEL_TABLE_URN, workspace)
    # Mapped a second time (report + tile): one edge each, counted once.
    mapper.extract_lineage(table, MODEL_TABLE_URN, workspace)

    assert _lineage_by_urn(mcps) == {MODEL_TABLE_URN: [POLICIES_ENTITY_URN]}
    assert api.reporter.dataflow_references_resolved == 1
    assert not api.reporter.warnings


def test_powerbi_dataflows_function_is_also_recognized() -> None:
    api = _api()
    workspace = _workspace()
    _fetched_dataflow(api, workspace)
    table = _model_table(
        f"""let
    Source = PowerBI.Dataflows(null),
    Ws = Source{{[workspaceId="{WORKSPACE_ID}"]}}[Data],
    Df = Ws{{[dataflowId="{DATAFLOW_ID}"]}}[Data],
    Policies = Df{{[entity="Policies"]}}[Data]
in
    Policies"""
    )

    mcps = _mapper(api).extract_lineage(table, MODEL_TABLE_URN, workspace)

    assert _lineage_by_urn(mcps) == {MODEL_TABLE_URN: [POLICIES_ENTITY_URN]}


def test_navigation_without_dataflow_id_warns() -> None:
    api = _api()
    workspace = _workspace()
    table = _model_table(
        """let
    Source = PowerPlatform.Dataflows(null),
    Workspaces = Source{[Id="Workspaces"]}[Data],
    Entity = Workspaces{[entity=SomeParameter]}[Data]
in
    Entity"""
    )

    mcps = _mapper(api).extract_lineage(table, MODEL_TABLE_URN, workspace)

    assert mcps == []
    assert api.reporter.dataflow_references_unresolved == 1
    assert [w.title for w in api.reporter.warnings] == [
        "Dataflow Reference Not Resolved"
    ]


def test_navigation_without_dataflow_id_is_silent_without_extract_dataflows() -> None:
    config = _config(extract_dataflows=False)
    api = _api(config)
    workspace = _workspace()
    table = _model_table(
        """let
    Source = PowerPlatform.Dataflows(null),
    Workspaces = Source{[Id="Workspaces"]}[Data],
    Entity = Workspaces{[entity=SomeParameter]}[Data]
in
    Entity"""
    )

    mcps = _mapper(api, config).extract_lineage(table, MODEL_TABLE_URN, workspace)

    assert mcps == []
    assert api.reporter.dataflow_references_unresolved == 0
    assert "Dataflow Reference Not Resolved" not in {
        w.title for w in api.reporter.warnings
    }


@pytest.mark.parametrize(
    "mode,extract_dataflows,listed,advice,is_warning",
    [
        pytest.param(
            "workspace_apis",
            False,
            False,
            "Enable extract_dataflows",
            False,
            id="flag_off",
        ),
        pytest.param(
            "admin_scan", False, False, "workspace_apis", False, id="admin_scan"
        ),
        pytest.param(
            "workspace_apis",
            True,
            False,
            "workspace_id_pattern",
            True,
            id="other_workspace",
        ),
        pytest.param(
            "workspace_apis",
            True,
            True,
            "could not be fetched",
            True,
            id="fetch_failed",
        ),
    ],
)
def test_reference_to_dataflow_outside_the_run_skips_the_edge(
    mode: str, extract_dataflows: bool, listed: bool, advice: str, is_warning: bool
) -> None:
    """A skipped edge is only a warning when dataflows are being ingested; with
    extract_dataflows off (always so in admin_scan) it is expected on every run
    and reported as info, with advice that fits the mode."""
    config = _config(metadata_api_mode=mode, extract_dataflows=extract_dataflows)
    api = _api(config)
    workspace = _workspace()
    if listed:
        with requests_mock.Mocker() as m:
            _register_items(m, [_item(OTHER_DATAFLOW_ID, "Broken")])
            m.post(definition_url(OTHER_DATAFLOW_ID), status_code=500, json={})
            api.fill_metadata_from_definitions([workspace])
    table = _model_table(
        dataflow_table_expression(OTHER_WORKSPACE_ID, OTHER_DATAFLOW_ID)
    )

    mapper = _mapper(api, config)
    mcps = mapper.extract_lineage(table, MODEL_TABLE_URN, workspace)
    # The same table is mapped again for every report and tile that reads it.
    mapper.extract_lineage(table, MODEL_TABLE_URN, workspace)

    assert mcps == []
    assert api.reporter.dataflow_references_not_ingested == 1
    assert api.reporter.dataflow_references_resolved == 0
    reported_as = api.reporter.warnings if is_warning else api.reporter.infos
    other = api.reporter.infos if is_warning else api.reporter.warnings
    entry = next(e for e in reported_as if e.title == "Dataflow Not Ingested")
    assert len(entry.context) == 1
    assert advice in entry.context[0]
    assert OTHER_DATAFLOW_ID in entry.context[0]
    assert "Dataflow Not Ingested" not in {e.title for e in other}


def test_reference_to_an_entity_the_dataflow_does_not_load_warns() -> None:
    api = _api()
    workspace = _workspace()
    _fetched_dataflow(api, workspace)
    table = _model_table(
        dataflow_table_expression(WORKSPACE_ID, DATAFLOW_ID, entity="Agents_Staging")
    )

    mcps = _mapper(api).extract_lineage(table, MODEL_TABLE_URN, workspace)

    assert mcps == []
    assert api.reporter.dataflow_references_not_ingested == 1
    assert [w.title for w in api.reporter.warnings] == ["Dataflow Not Ingested"]


SNOWFLAKE_URN = (
    "urn:li:dataset:(urn:li:dataPlatform:snowflake,sales_db.public.orders,PROD)"
)


def _warehouse_and_dataflow_lineage(
    dataflow_id: str, workspace_id: Optional[str] = WORKSPACE_ID
) -> Lineage:
    """M lineage that reads a warehouse table and a dataflow entity."""
    return Lineage(
        upstreams=[
            DataPlatformTable(SupportedDataPlatform.SNOWFLAKE.value, SNOWFLAKE_URN)
        ],
        column_lineage=[],
        dataflow_references=[
            DataflowReference(
                workspace_id=workspace_id, dataflow_id=dataflow_id, entity="Policies"
            )
        ],
    )


def _fill_with_failing_dataflow(
    api: PowerBiAPI, workspace: Workspace, failure: str
) -> None:
    """DATAFLOW_ID fetches; OTHER_DATAFLOW_ID fails the way *failure* says."""
    with requests_mock.Mocker() as m:
        if failure.startswith("listing"):
            status = 403 if failure == "listing_refused" else 500
            m.get(ITEMS_URL, status_code=status, json={})
        else:
            _register_items(
                m,
                [
                    _item(DATAFLOW_ID, "Policies Dataflow"),
                    _item(OTHER_DATAFLOW_ID, "Broken"),
                ],
            )
            m.post(DEFINITION_URL, json=_definition_body())
            if failure == "mashup":
                m.post(
                    definition_url(OTHER_DATAFLOW_ID),
                    json=_definition_body(mashup=None),
                )
            else:
                m.post(
                    definition_url(OTHER_DATAFLOW_ID),
                    status_code=int(failure),
                    json={},
                )
        api.fill_metadata_from_definitions([workspace])


@pytest.mark.parametrize(
    "failure,reference_workspace_id,withheld",
    [
        pytest.param("500", WORKSPACE_ID, True, id="definition_fetch_failed"),
        pytest.param("mashup", WORKSPACE_ID, True, id="mashup_not_parsed"),
        pytest.param("listing", WORKSPACE_ID, True, id="item_listing_failed"),
        # A reference without a workspace may point into the one that failed.
        pytest.param("listing", None, True, id="item_listing_failed_no_workspace"),
        # A refused call fails on every run; withholding would keep stale
        # edges forever, so the other sources are emitted.
        pytest.param("403", WORKSPACE_ID, False, id="definition_refused"),
        pytest.param("listing_refused", WORKSPACE_ID, False, id="listing_refused"),
    ],
)
def test_table_lineage_withheld_when_a_dataflow_it_reads_failed(
    failure: str, reference_workspace_id: Optional[str], withheld: bool
) -> None:
    """A full-UPSERT aspect without the failed dataflow's edge would replace
    the edge an earlier run stored."""
    api = _api()
    workspace = _workspace()
    _fill_with_failing_dataflow(api, workspace, failure)
    table = _model_table("let Source = Snowflake.Databases(...) in Source")

    mapper = _mapper(api)
    with mock.patch(
        "datahub.ingestion.source.powerbi.powerbi.parser.get_upstream_tables",
        return_value=[
            _warehouse_and_dataflow_lineage(OTHER_DATAFLOW_ID, reference_workspace_id)
        ],
    ):
        mcps = mapper.extract_lineage(table, MODEL_TABLE_URN, workspace)
        # Mapped again for every report and tile that reads the model.
        mapper.extract_lineage(table, MODEL_TABLE_URN, workspace)

    if withheld:
        assert mcps == []
        assert api.reporter.dataflow_lineage_withheld == 1
    else:
        assert _lineage_by_urn(mcps) == {MODEL_TABLE_URN: [SNOWFLAKE_URN]}
        assert api.reporter.dataflow_lineage_withheld == 0


@pytest.mark.parametrize(
    "unrecognised_member,withheld",
    [
        # The unrecognised member may be the entity the table reads.
        pytest.param(True, True, id="unrecognised_member"),
        # A fully parsed dataflow without the entity fails on every run.
        pytest.param(False, False, id="entity_not_loaded"),
    ],
)
def test_table_lineage_withheld_when_its_entity_may_be_an_unparsed_member(
    unrecognised_member: bool, withheld: bool
) -> None:
    api = _api()
    workspace = _workspace()
    mashup = MASHUP + ("this is not a member;\n" if unrecognised_member else "")
    with requests_mock.Mocker() as m:
        _register_items(m)
        m.post(DEFINITION_URL, json=_definition_body(mashup=mashup))
        api.fill_metadata_from_definitions([workspace])
    lineage = _warehouse_and_dataflow_lineage(DATAFLOW_ID)
    lineage.dataflow_references[0] = DataflowReference(
        workspace_id=WORKSPACE_ID, dataflow_id=DATAFLOW_ID, entity="Claims"
    )
    table = _model_table("let Source = Snowflake.Databases(...) in Source")

    with mock.patch(
        "datahub.ingestion.source.powerbi.powerbi.parser.get_upstream_tables",
        return_value=[lineage],
    ):
        mcps = _mapper(api).extract_lineage(table, MODEL_TABLE_URN, workspace)

    if withheld:
        assert mcps == []
        assert api.reporter.dataflow_lineage_withheld == 1
    else:
        assert _lineage_by_urn(mcps) == {MODEL_TABLE_URN: [SNOWFLAKE_URN]}
        assert api.reporter.dataflow_lineage_withheld == 0


def test_endpoint_is_not_resolved_when_lineage_is_withheld_for_a_failed_dataflow() -> (
    None
):
    """The endpoint swap's counters and warnings describe an aspect that is
    not emitted when a dataflow the table reads failed."""
    api = _api()
    workspace = _workspace()
    _fill_with_failing_dataflow(api, workspace, "500")
    mssql_urn = (
        "urn:li:dataset:(urn:li:dataPlatform:mssql,claims_warehouse.dbo.claims,PROD)"
    )
    lineage = _warehouse_and_dataflow_lineage(OTHER_DATAFLOW_ID)
    lineage.upstreams = [
        DataPlatformTable(SupportedDataPlatform.MS_SQL.value, mssql_urn)
    ]
    lineage.fabric_endpoint_references = [
        FabricSqlEndpointReference(
            server="my-endpoint.datawarehouse.fabric.microsoft.com",
            database="Claims_Warehouse",
            schema_name="dbo",
            table_name="claims",
            mssql_urn=mssql_urn,
        )
    ]
    table = _model_table("let Source = Sql.Database(...) in Source")

    with mock.patch(
        "datahub.ingestion.source.powerbi.powerbi.parser.get_upstream_tables",
        return_value=[lineage],
    ):
        mcps = _mapper(api).extract_lineage(table, MODEL_TABLE_URN, workspace)

    assert mcps == []
    assert api.reporter.dataflow_lineage_withheld == 1
    assert api.reporter.fabric_endpoint_references_unresolved == 0
    assert "Fabric Endpoint Not Resolved" not in {
        w.title for w in api.reporter.warnings
    }


def test_workspace_less_reference_to_a_listed_dataflow_ignores_other_listing_failures() -> (
    None
):
    """A listed dataflow's own workspace listing succeeded, so another
    workspace's listing outage is not why it did not resolve."""
    api = _api()
    workspace = _workspace()
    other = make_workspace(workspace_id=OTHER_WORKSPACE_ID, name="other-workspace")
    with requests_mock.Mocker() as m:
        _register_items(m, [_item(OTHER_DATAFLOW_ID, "Refused")])
        m.post(definition_url(OTHER_DATAFLOW_ID), status_code=403, json={})
        m.get(
            f"{FABRIC_BASE_URL}/workspaces/{OTHER_WORKSPACE_ID}/items",
            status_code=500,
            json={},
        )
        api.fill_metadata_from_definitions([workspace, other])
    table = _model_table("let Source = Snowflake.Databases(...) in Source")

    with mock.patch(
        "datahub.ingestion.source.powerbi.powerbi.parser.get_upstream_tables",
        return_value=[_warehouse_and_dataflow_lineage(OTHER_DATAFLOW_ID, None)],
    ):
        mcps = _mapper(api).extract_lineage(table, MODEL_TABLE_URN, workspace)

    assert _lineage_by_urn(mcps) == {MODEL_TABLE_URN: [SNOWFLAKE_URN]}
    assert api.reporter.dataflow_lineage_withheld == 0


def test_chained_dataflow_entity_lineage_withheld_when_its_dataflow_failed() -> None:
    api = _api()
    workspace = _workspace()
    _fill_with_failing_dataflow(api, workspace, "500")
    dataflow = workspace.dataflows[DATAFLOW_ID]
    entity = dataflow.get_entity("Policies")
    assert entity is not None

    with mock.patch(
        "datahub.ingestion.source.powerbi.powerbi.parser.get_upstream_tables",
        return_value=[_warehouse_and_dataflow_lineage(OTHER_DATAFLOW_ID)],
    ):
        mcps = _mapper(api).extract_dataflow_entity_lineage(
            dataflow,
            entity,
            POLICIES_ENTITY_URN,
            {q.name: q.expression for q in dataflow.queries},
            workspace,
        )

    assert mcps == []
    assert api.reporter.dataflow_lineage_withheld == 1


# --- Source: dataflows survive a Phase 2 failure ---------------------------


def test_dataflows_are_emitted_even_when_their_workspace_fails_phase_2() -> None:
    """The registry is filled in Phase 1; if Phase 2 then fails for the
    dataflow's workspace, the dataflow entities must still be emitted so
    that the edge a model in another workspace gets is never dangling."""
    dataflow_workspace = make_workspace(workspace_id=WORKSPACE_ID, name="dataflows")
    model_workspace = make_workspace(workspace_id=OTHER_WORKSPACE_ID, name="models")
    dataflow = Dataflow(
        id=DATAFLOW_ID,
        name="Policies Dataflow",
        description=None,
        workspace_name=dataflow_workspace.name,
        queries=[
            DataflowQuery(
                name="Policies",
                expression='let Source = Snowflake.Databases("my-account.snowflakecomputing.com","WH") in Source',
                is_shared=True,
                load_enabled=True,
            )
        ],
    )
    table = _model_table(dataflow_table_expression(WORKSPACE_ID, DATAFLOW_ID))
    model = table.dataset
    assert model is not None

    def fill_phase1(workspaces: List[Workspace]) -> set:
        for ws in workspaces:
            if ws.id == WORKSPACE_ID:
                ws.dataflows = {dataflow.id: dataflow}
                source.powerbi_client.dataflow_registry[dataflow.id] = dataflow
                source.powerbi_client.dataflows_listed.add(dataflow.id)
            else:
                ws.independent_datasets = {MODEL_ID: model}
        return set()

    def fill_phase2(workspace: Workspace) -> None:
        if workspace.id == WORKSPACE_ID:
            raise requests.HTTPError("boom")

    with mock.patch("msal.ConfidentialClientApplication", return_value=FakeMsal()):
        source = PowerBiDashboardSource(
            config=_config(
                extract_independent_datasets=True,
                extract_lineage=True,
                extract_workspaces_to_containers=True,
            ),
            ctx=PipelineContext(run_id="dataflow-test"),
        )
    source.validate_dataset_type_mapping = MagicMock()  # type: ignore[method-assign]
    source.get_allowed_workspaces = MagicMock(  # type: ignore[method-assign]
        return_value=[dataflow_workspace, model_workspace]
    )
    source.powerbi_client.fill_metadata_from_definitions = MagicMock(  # type: ignore[method-assign]
        side_effect=fill_phase1
    )
    source.powerbi_client.fill_regular_metadata_detail = MagicMock(  # type: ignore[method-assign]
        side_effect=fill_phase2
    )

    workunits = list(source.get_workunits_internal())

    mcps = [
        wu.metadata
        for wu in workunits
        if isinstance(wu, MetadataWorkUnit)
        and isinstance(wu.metadata, MetadataChangeProposalWrapper)
    ]
    assert POLICIES_ENTITY_URN in {mcp.entityUrn for mcp in mcps}
    lineage = _lineage_by_urn(mcps)
    assert lineage[MODEL_TABLE_URN] == [POLICIES_ENTITY_URN]
    report = source.get_report()
    assert isinstance(report, PowerBiDashboardSourceReport)
    assert [f.title for f in report.failures] == ["Failed to Fetch Workspace Metadata"]
    assert report.dataflow_references_resolved == 1


# --- Pure functions ---------------------------------------------------------


@pytest.mark.parametrize(
    "text,expected",
    [
        pytest.param("", [], id="empty"),
        pytest.param("section S;", [], id="section_only"),
        pytest.param(
            'section Section1;\n/* block; comment */\nshared #"Order ""Lines""" = 1;',
            [('Order "Lines"', True, "1")],
            id="quoted_identifier_and_block_comment",
        ),
        pytest.param(
            '[Attr = [Nested = "a;b"]] shared B = let x = "s;t" in x; // tail; comment\nC = B;',
            [("B", True, 'let x = "s;t" in x'), ("C", False, "B")],
            id="attribute_record_strings_and_line_comment",
        ),
        pytest.param(
            "section S;\n\u00c5lder = 1;\n_Base = 2;",
            [("\u00c5lder", False, "1"), ("_Base", False, "2")],
            id="unicode_and_underscore_identifiers",
        ),
        pytest.param(
            "section S;\n\u0939\u093f\u0902\u0926\u0940 = 1;\n\u0e01\u0e33\u0e44\u0e23 = 2;",
            [
                ("\u0939\u093f\u0902\u0926\u0940", False, "1"),
                ("\u0e01\u0e33\u0e44\u0e23", False, "2"),
            ],
            id="combining_mark_identifiers",
        ),
        pytest.param(
            "section/*a*/S;\nshared/*note*/Policies = let/*b*/x = 1 in x;",
            [("Policies", True, "let x = 1 in x")],
            id="block_comment_as_only_separator",
        ),
        pytest.param(
            "sectionData = 1;\nsharedX = 2;",
            [("sectionData", False, "1"), ("sharedX", False, "2")],
            id="keyword_prefixed_names",
        ),
    ],
)
def test_parse_section_document(text: str, expected: List[Any]) -> None:
    document = parse_section_document(text)
    assert [(m.name, m.is_shared, m.expression) for m in document.members] == expected
    assert document.failed_members == []


def test_parse_section_document_collects_unrecognised_members() -> None:
    document = parse_section_document("section S;\nnot a member;\nA = 1;")
    assert [m.name for m in document.members] == ["A"]
    assert document.failed_members == ["not a member"]
    with pytest.raises(ValueError):
        parse_section_document('A = "unterminated;')


def test_unterminated_attribute_record_fails_only_its_member() -> None:
    document = parse_section_document("section S;\n[Attr = 1 shared B = 2;\nA = 1;")
    assert [m.name for m in document.members] == ["A"]
    assert document.failed_members == ["[Attr = 1 shared B = 2"]


def test_bindings_used_by_follows_references_transitively() -> None:
    bindings = {
        "Base": 'Sql.Database("host", "db")',
        "Staging Rows": "Base",
        "Unrelated": 'Snowflake.Databases("acct", "wh")',
        "Entity": 'Table.SelectRows(#"Staging Rows", each true)',
    }
    assert list(bindings_used_by(bindings, "Entity")) == [
        "Base",
        "Staging Rows",
        "Entity",
    ]


def test_bindings_used_by_matches_names_with_combining_marks() -> None:
    # Devanagari vowel signs are combining marks: the name must neither stop
    # at them nor match as a prefix of a longer name.
    base = "\u0939\u093f\u0902\u0926\u0940"
    bindings = {
        base: 'Sql.Database("host", "db")',
        "\u0939": 'Snowflake.Databases("acct", "wh")',
        "Entity": f"Table.SelectRows({base}, each true)",
    }
    assert list(bindings_used_by(bindings, "Entity")) == [base, "Entity"]


def test_compose_let_expression() -> None:
    assert compose_let_expression({"A": "1", "B": "A"}, "B") == (
        'let\n    #"A" = 1,\n    #"B" = A\nin\n    #"B"'
    )


@pytest.mark.parametrize(
    "metadata",
    [
        pytest.param({"formatVersion": "202502"}, id="no_queriesMetadata"),
        pytest.param({"queriesMetadata": {"A": {"queryName": "A"}}}, id="absent"),
        pytest.param({"queriesMetadata": {"A": {"loadEnabled": "yes"}}}, id="non_bool"),
    ],
)
def test_query_metadata_without_usable_load_flag_falls_back_to_shared(
    metadata: Dict[str, Any],
) -> None:
    parsed = parse_dataflow_definition(
        [
            DefinitionPart("mashup.pq", "section S;\nshared A = 1;\nB = 2;"),
            DefinitionPart("queryMetadata.json", json.dumps(metadata)),
        ]
    )
    assert parsed.has_mashup
    assert [(q.name, q.is_entity) for q in parsed.queries] == [
        ("A", True),
        ("B", False),
    ]


def test_field_access_or_string_naming_another_query_adds_no_lineage() -> None:
    # `[Status]` and "Status" match the helper query's name, so the helper is
    # composed into the entity's let, but the let output never reads it.
    mashup = """section Section1;
Status = Snowflake.Databases("my-account.snowflakecomputing.com","COMPUTE_WH"){[Name="SALES_DB",Kind="Database"]}[Data]{[Name="PUBLIC",Kind="Schema"]}[Data]{[Name="POLICIES",Kind="Table"]}[Data];
shared Agents = let
    Source = Sql.Database("sql-host.example.com", "Agency"),
    Agents = Source{[Schema="dbo",Item="Agents"]}[Data],
    Active = Table.SelectRows(Agents, each [Status] = "Status")
in
    Active;
"""
    api = _api()
    workspace = _workspace()
    with requests_mock.Mocker() as m:
        _register_items(m)
        m.post(DEFINITION_URL, json=_definition_body(mashup=mashup, query_metadata={}))
        api.fill_metadata_from_definitions([workspace])

    mcps = _mapper(api).to_datahub_dataflow(workspace.dataflows[DATAFLOW_ID], workspace)

    assert _lineage_by_urn(mcps) == {entity_urn(DATAFLOW_ID, "Agents"): [MSSQL_AGENTS]}


@pytest.mark.parametrize(
    "mashup",
    [
        pytest.param("section S;\nshared A = B;\nshared B = A;", id="circular"),
        pytest.param("section S;\nshared A = Missing;", id="missing_binding"),
    ],
)
def test_self_referencing_or_dangling_queries_yield_no_lineage(mashup: str) -> None:
    api = _api()
    workspace = _workspace()
    with requests_mock.Mocker() as m:
        _register_items(m)
        m.post(DEFINITION_URL, json=_definition_body(mashup=mashup, query_metadata={}))
        api.fill_metadata_from_definitions([workspace])

    mcps = _mapper(api).to_datahub_dataflow(workspace.dataflows[DATAFLOW_ID], workspace)

    assert _lineage_by_urn(mcps) == {}
    assert entity_urn(DATAFLOW_ID, "A") in {mcp.entityUrn for mcp in mcps}
