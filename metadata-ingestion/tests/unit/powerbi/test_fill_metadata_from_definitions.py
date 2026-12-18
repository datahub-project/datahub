"""PowerBiAPI.fill_metadata_from_definitions (metadata_api_mode: workspace_apis)."""

import json
from typing import Any, Dict, List, Optional
from unittest.mock import MagicMock, patch

import pytest
import requests

from datahub.ingestion.source.powerbi.config import (
    Constant,
    PowerBiDashboardSourceConfig,
)
from datahub.ingestion.source.powerbi.rest_api_wrapper.composite_model import (
    remote_model_key,
)
from datahub.ingestion.source.powerbi.rest_api_wrapper.data_classes import (
    FieldModelProperties,
    Page,
    PageFieldReference,
    PowerBIDataset,
    RefreshPolicy,
    RemoteModelReference,
    Report,
    ReportType,
    Workspace,
)
from datahub.ingestion.source.powerbi.rest_api_wrapper.fabric_resolver import (
    DefinitionPart,
    FabricDefinitionError,
    FabricItem,
    FabricLroTimeoutError,
    ItemDefinition,
    LakehouseSqlEndpoint,
)
from datahub.ingestion.source.powerbi.rest_api_wrapper.powerbi_api import (
    PowerBiAPI,
    registry_key,
)
from tests.unit.powerbi.powerbi_test_helpers import (
    make_api,
    make_config,
    make_workspace,
)

WORKSPACE_ID = "64ED5CAD-7C10-4684-8180-826122881108"
SECOND_WORKSPACE_ID = "2B7C4D1E-9F3A-4E6B-8C2D-5A1F0E9B7C3D"
MODEL_A = "05169CD2-E713-41E6-9600-1D8066D95445"
MODEL_B = "7A1B2C3D-4E5F-4A6B-8C7D-9E0F1A2B3C4D"
LAKEHOUSE_ID = "3C4D5E6F-7A8B-4C9D-8E0F-1A2B3C4D5E6F"
SQL_ENDPOINT_ID = "6F2E7D8C-9B0A-4C1D-8E2F-3A4B5C6D7E8F"
WAREHOUSE_ID = "9A8B7C6D-5E4F-4A3B-8C2D-1E0F9A8B7C6D"
ENDPOINT_HOST = "abc123.datawarehouse.fabric.microsoft.com"

TABLE_TMDL = """table Policies

\tcolumn PolicyId
\t\tdataType: int64
\t\tsourceColumn: POLICY_ID

\tcolumn PremiumBand = IF(Policies[PolicyId] > 10, "High", "Low")
\t\tdataType: string
\t\ttype: calculated

\tpartition Policies = m
\t\tmode: import
\t\tsource =
\t\t\t\tlet
\t\t\t\t    Source = Snowflake.Databases("my-account.snowflakecomputing.com","WH")
\t\t\t\tin
\t\t\t\t    Source
"""


COMPOSITE_TABLE_TMDL = """table Policies

\tcolumn PolicyId
\t\tdataType: int64
\t\tsourceColumn: PolicyId

\tpartition Policies = entity
\t\tmode: directQuery
\t\tsource
\t\t\tentityName: Policies
\t\t\texpressionSource: 'DirectQuery to AS - Insurance Model'
"""

OTHER_AS_EXPRESSIONS_TMDL = """expression 'DirectQuery to AS - Insurance Model' =
\t\tlet
\t\t    Source = AnalysisServices.Database("asazure://westus.asazure.windows.net/finance", "Insurance Model")
\t\tin
\t\t    Source
"""

COMPOSITE_EXPRESSIONS_TMDL = """expression 'DirectQuery to AS - Insurance Model' =
\t\tlet
\t\t    Source = AnalysisServices.Database("powerbi://api.powerbi.com/v1.0/myorg/demo-workspace", "Insurance Model"),
\t\t    Cubes = Table.Combine(Source[Data]),
\t\t    Cube = Cubes{[Id="Model"]}[Data]
\t\tin
\t\t    Cube
\tlineageTag: 00000020-1111-4222-8333-000000000020
"""


def _http_error(status: int) -> requests.HTTPError:
    response = requests.Response()
    response.status_code = status
    return requests.HTTPError(response=response)


def _config(**overrides: Any) -> PowerBiDashboardSourceConfig:
    defaults: Dict[str, Any] = {
        "metadata_api_mode": "workspace_apis",
        "extract_lineage": False,
        "extract_column_level_lineage": False,
    }
    return make_config(**{**defaults, **overrides})


def _workspace(workspace_type: str = "Workspace") -> Workspace:
    return make_workspace(workspace_id=WORKSPACE_ID, workspace_type=workspace_type)


def _definition(text: str = TABLE_TMDL) -> ItemDefinition:
    return ItemDefinition(
        format="TMDL",
        parts=[DefinitionPart("definition/tables/Policies.tmdl", text)],
    )


def _api(
    *,
    datasets: Optional[List[Dict[str, Any]]] = None,
    items: Optional[List[FabricItem]] = None,
    definitions: Optional[Dict[str, Any]] = None,
    config: Optional[PowerBiDashboardSourceConfig] = None,
) -> PowerBiAPI:
    """A PowerBiAPI with mocked resolvers; `definitions` maps item id to an
    ItemDefinition or an exception to raise for that item."""
    regular = MagicMock()
    regular.get_datasets.return_value = (
        datasets
        if datasets is not None
        else [{"id": MODEL_A, "name": "Insurance Model"}]
    )
    regular.get_dataset_parameters.return_value = {}

    fabric = MagicMock()
    fabric.list_items.return_value = items if items is not None else []
    fabric.get_lakehouse_sql_endpoint.return_value = LakehouseSqlEndpoint(
        id=SQL_ENDPOINT_ID, connection_string=ENDPOINT_HOST
    )
    fabric.get_warehouse_connection_string.return_value = ENDPOINT_HOST
    definitions = definitions if definitions is not None else {MODEL_A: _definition()}

    def get_item_definition(
        workspace_id: str, item_id: str, item_kind: str, definition_format: Any = None
    ) -> ItemDefinition:
        result = definitions[item_id]
        if isinstance(result, Exception):
            raise result
        return result

    fabric.get_item_definition.side_effect = get_item_definition
    return make_api(
        config or _config(), regular_resolver=regular, fabric_resolver=fabric
    )


def _endpoint_api(**kwargs: Any) -> PowerBiAPI:
    return _api(config=_config(extract_fabric_endpoint_lineage=True), **kwargs)


def test_workspace_type_filter_excludes_workspace_without_api_calls() -> None:
    api = _api()
    workspace = _workspace(workspace_type="PersonalGroup")

    excluded = api.fill_metadata_from_definitions([workspace])

    assert excluded == {WORKSPACE_ID}
    assert workspace.datasets == {}
    api._PowerBiAPI__fabric_resolver.list_items.assert_not_called()  # type: ignore[attr-defined]


def test_datasets_and_tables_come_from_definitions() -> None:
    api = _api()
    workspace = _workspace()

    assert api.fill_metadata_from_definitions([workspace]) == set()

    dataset = workspace.datasets[MODEL_A]
    assert [t.name for t in dataset.tables] == ["Policies"]
    assert dataset.tables[0].expression is not None
    assert dataset.tables[0].expression.startswith("let")
    columns = dataset.tables[0].columns
    assert columns is not None
    assert columns[0].dataType == "Int64"
    assert columns[0].source_column == "POLICY_ID"
    assert columns[0].columnType == "Data"
    assert columns[0].references == []
    assert columns[1].columnType == "Calculated"
    assert columns[1].source_column is None
    assert [(r.table, r.field) for r in columns[1].references] == [
        ("Policies", "PolicyId")
    ]
    assert api.dataset_registry[registry_key(MODEL_A)] is dataset
    assert api.reporter.fabric_definitions_fetched == 1
    assert api.reporter.tmdl_tables_parsed == 1


def test_one_forbidden_model_is_a_failure_but_does_not_abort_the_workspace() -> None:
    api = _api(
        datasets=[
            {"id": MODEL_A, "name": "Insurance Model"},
            {"id": MODEL_B, "name": "Protected Model"},
        ],
        definitions={MODEL_A: _definition(), MODEL_B: _http_error(403)},
    )
    workspace = _workspace()

    api.fill_metadata_from_definitions([workspace])

    assert set(workspace.datasets) == {MODEL_A, MODEL_B}
    assert workspace.datasets[MODEL_B].tables == []
    assert api.reporter.fabric_definitions_failed == 1
    assert api.reporter.fabric_definitions_fetched == 1
    assert [f.title for f in api.reporter.failures] == ["Fabric API Permission Denied"]
    # Not every definition failed, so the aggregate failure is not raised.
    assert not any(
        f.title == "No Item Definitions Fetched" for f in api.reporter.failures
    )


def _unsupported_http_error() -> requests.HTTPError:
    response = requests.Response()
    response.status_code = 400
    response._content = b'{"errorCode": "OperationNotSupportedForItem"}'
    return requests.HTTPError(response=response)


@pytest.mark.parametrize(
    "unsupported",
    [
        pytest.param(_unsupported_http_error(), id="http_400"),
        pytest.param(
            FabricDefinitionError(
                "operation failed", error_code="OperationNotSupportedForItem"
            ),
            id="lro_failed",
        ),
    ],
)
def test_model_without_a_definition_is_a_warning_not_a_failure(
    unsupported: Exception,
) -> None:
    """Push and streaming models never return TMDL; failing the run for them
    would disable stale-entity removal on every run."""
    api = _api(definitions={MODEL_A: unsupported})
    workspace = _workspace()

    api.fill_metadata_from_definitions([workspace])
    api.report_if_no_definitions_fetched()

    assert workspace.datasets[MODEL_A].tables == []
    assert api.reporter.semantic_model_definitions_unsupported == 1
    assert api.reporter.semantic_model_definitions_failed == 0
    assert not api.reporter.failures
    assert [w.title for w in api.reporter.warnings] == [
        "Semantic Model Definition Not Supported"
    ]


def test_push_dataset_skips_get_definition() -> None:
    api = _api(
        datasets=[
            {"id": MODEL_A, "name": "Insurance Model"},
            {"id": MODEL_B, "name": "Push Model", "addRowsAPIEnabled": True},
        ]
    )
    workspace = _workspace()

    api.fill_metadata_from_definitions([workspace])

    fabric = api._PowerBiAPI__fabric_resolver  # type: ignore[attr-defined]
    requested = [c.kwargs["item_id"] for c in fabric.get_item_definition.call_args_list]
    assert requested == [MODEL_A]
    assert set(workspace.datasets) == {MODEL_A, MODEL_B}
    assert api.reporter.semantic_model_definitions_unsupported == 1
    assert not api.reporter.failures


def test_lro_timeout_on_a_model_is_a_failure_and_all_failures_escalate() -> None:
    # A model without its definition has no tables this run; under stale-entity
    # removal a green run would soft-delete them, so even a timeout is a failure.
    api = _api(definitions={MODEL_A: FabricLroTimeoutError("too slow")})
    workspace = _workspace()

    api.fill_metadata_from_definitions([workspace])
    api.report_if_no_definitions_fetched()

    assert api.reporter.fabric_lro_timeouts == 1
    titles = [f.title for f in api.reporter.failures]
    assert "Semantic Model Definition Not Fetched" in titles
    assert "No Item Definitions Fetched" in titles


def test_all_definitions_failed_is_judged_across_batches() -> None:
    # With scan_batch_size=1 the first batch can fail entirely while later
    # ones succeed; the escalation must look at the whole run, so each batch
    # is filled separately against the same reporter and the check runs once.
    api = _api(definitions={MODEL_A: _http_error(500), MODEL_B: _definition()})
    first = _workspace()
    second = _workspace()
    second.id = SECOND_WORKSPACE_ID
    datasets_by_workspace = {
        first.id: [{"id": MODEL_A, "name": "Insurance Model"}],
        second.id: [{"id": MODEL_B, "name": "Other Model"}],
    }
    regular = api._PowerBiAPI__regular_api_resolver  # type: ignore[attr-defined]
    regular.get_datasets.side_effect = lambda workspace: datasets_by_workspace[
        workspace.id
    ]

    api.fill_metadata_from_definitions([first])
    # The first batch alone has only failures; filling it must not escalate.
    assert api.reporter.fabric_definitions_fetched == 0
    assert api.reporter.fabric_definitions_failed == 1
    api.fill_metadata_from_definitions([second])
    api.report_if_no_definitions_fetched()

    assert first.datasets[MODEL_A].tables == []
    assert [t.name for t in second.datasets[MODEL_B].tables] == ["Policies"]
    assert api.reporter.fabric_definitions_failed == 1
    assert api.reporter.fabric_definitions_fetched == 1
    assert not any(
        f.title == "No Item Definitions Fetched" for f in api.reporter.failures
    )


def test_unparsed_table_part_is_a_failure_but_other_parts_only_warn() -> None:
    # A table part that did not parse is a table missing from the run (a
    # soft-delete under stale-entity removal); a broken relationships part
    # only loses enrichment.
    good = _definition()
    good.failed_parts = ["definition/relationships.tmdl"]
    bad = _definition()
    bad.parts.append(
        DefinitionPart("definition/tables/Broken.tmdl", "annotation Only = 1\n")
    )
    api = _api(
        datasets=[
            {"id": MODEL_A, "name": "Insurance Model"},
            {"id": MODEL_B, "name": "Partly Broken Model"},
        ],
        definitions={MODEL_A: good, MODEL_B: bad},
    )
    workspace = _workspace()

    api.fill_metadata_from_definitions([workspace])

    assert api.reporter.tmdl_parts_failed == 2
    assert [w.title for w in api.reporter.warnings] == ["TMDL Part Not Parsed"]
    assert [f.title for f in api.reporter.failures] == ["TMDL Table Not Parsed"]
    # The model keeps the tables that did parse.
    assert [t.name for t in workspace.datasets[MODEL_B].tables] == ["Policies"]


def test_datasets_are_indexed_by_workspace_and_name_for_composite_models() -> None:
    api = _api(
        datasets=[
            {"id": MODEL_A, "name": "Insurance Model"},
            {"id": MODEL_B, "name": "Other Model"},
        ],
        definitions={MODEL_A: _definition(), MODEL_B: _definition()},
    )
    workspace = _workspace()

    api.fill_metadata_from_definitions([workspace])

    assert set(api.datasets_by_workspace_and_name) == {
        remote_model_key("demo-workspace", "insurance model"),
        remote_model_key("demo-workspace", "other model"),
    }
    # Names resolve case-insensitively; an id is authoritative and never
    # falls back to the name.
    found = api.find_remote_model(
        RemoteModelReference("Demo-Workspace", "insurance MODEL")
    )
    assert found.dataset is not None and found.dataset.id == MODEL_A
    missing = api.find_remote_model(
        RemoteModelReference("elsewhere", "Insurance Model")
    )
    assert missing.dataset is None and not missing.ambiguous
    by_id = api.find_remote_model(
        RemoteModelReference("elsewhere", "Renamed", dataset_id=MODEL_B)
    )
    assert by_id.dataset is not None and by_id.dataset.id == MODEL_B
    assert (
        api.find_remote_model(
            RemoteModelReference(
                "demo-workspace", "Insurance Model", dataset_id="not-ingested"
            )
        ).dataset
        is None
    )


def test_dataset_ids_resolve_regardless_of_guid_casing() -> None:
    api = _api()
    api.fill_metadata_from_definitions([_workspace()])

    assert api.dataset_registry[MODEL_A.casefold()].id == MODEL_A
    for spelled in (MODEL_A.lower(), MODEL_A.upper()):
        match = api.find_remote_model(
            RemoteModelReference("x", "y", dataset_id=spelled)
        )
        assert match.dataset is not None and match.dataset.id == MODEL_A


def test_same_name_twice_makes_the_name_ambiguous_and_never_resolves() -> None:
    api = _api(
        datasets=[
            {"id": MODEL_A, "name": "Insurance Model"},
            {"id": MODEL_B, "name": "insurance model"},
        ],
        definitions={MODEL_A: _definition(), MODEL_B: _definition()},
    )

    api.fill_metadata_from_definitions([_workspace()])
    # A later workspace listing the same model again does not revive it.
    again = _workspace()
    again.datasets = {}
    api._PowerBiAPI__regular_api_resolver.get_datasets.return_value = [  # type: ignore[attr-defined]
        {"id": MODEL_A, "name": "Insurance Model"}
    ]
    api.fill_metadata_from_definitions([again])

    assert api.datasets_by_workspace_and_name == {}
    assert api.ambiguous_remote_model_keys == {
        remote_model_key("demo-workspace", "insurance model")
    }
    match = api.find_remote_model(
        RemoteModelReference("demo-workspace", "Insurance Model")
    )
    assert match.ambiguous and match.dataset is None
    # The dataset id still identifies each of them.
    assert (
        api.find_remote_model(
            RemoteModelReference(
                "demo-workspace", "Insurance Model", dataset_id=MODEL_B
            )
        ).dataset
        is not None
    )


def test_composite_model_remote_table_is_classified_from_its_expression() -> None:
    composite = ItemDefinition(
        format="TMDL",
        parts=[
            DefinitionPart("definition/expressions.tmdl", COMPOSITE_EXPRESSIONS_TMDL),
            DefinitionPart("definition/tables/Policies.tmdl", COMPOSITE_TABLE_TMDL),
        ],
    )
    api = _api(
        datasets=[{"id": MODEL_B, "name": "Exec Composite Model"}],
        definitions={MODEL_B: composite},
    )
    workspace = _workspace()

    api.fill_metadata_from_definitions([workspace])

    table = workspace.datasets[MODEL_B].tables[0]
    assert table.storage_mode == Constant.DIRECT_QUERY
    assert table.remote_model == RemoteModelReference(
        workspace_name="demo-workspace", model_name="Insurance Model"
    )
    assert table.remote_table_name == "Policies"
    # Not DirectLake: no OneLake lineage inputs are set for it.
    assert table.source_expression is None
    assert workspace.datasets[MODEL_B].dependent_on_artifact_id is None


def test_table_over_another_analysis_services_server_is_directquery_without_model() -> (
    None
):
    # Azure Analysis Services / on-premises AS: DirectQuery like a composite
    # model, but there is no Power BI dataset to link and nothing to warn about.
    composite = ItemDefinition(
        format="TMDL",
        parts=[
            DefinitionPart("definition/expressions.tmdl", OTHER_AS_EXPRESSIONS_TMDL),
            DefinitionPart("definition/tables/Policies.tmdl", COMPOSITE_TABLE_TMDL),
        ],
    )
    api = _api(
        datasets=[{"id": MODEL_B, "name": "AAS Model"}],
        definitions={MODEL_B: composite},
    )
    workspace = _workspace()

    api.fill_metadata_from_definitions([workspace])

    table = workspace.datasets[MODEL_B].tables[0]
    assert table.storage_mode == Constant.DIRECT_QUERY
    assert table.remote_model is None
    assert table.source_expression is None
    assert api.reporter.warnings == []


def test_directquery_entity_partition_without_shared_expression_is_not_direct_lake() -> (
    None
):
    # The shared expression the partition names is missing from the
    # definition: the TMDL mode still says DirectQuery, so the table must not
    # take the DirectLake path and inherit a OneLake edge.
    composite = ItemDefinition(
        format="TMDL",
        parts=[
            DefinitionPart("definition/tables/Policies.tmdl", COMPOSITE_TABLE_TMDL),
        ],
    )
    api = _api(
        datasets=[{"id": MODEL_B, "name": "Exec Composite Model"}],
        definitions={MODEL_B: composite},
    )
    workspace = _workspace()

    api.fill_metadata_from_definitions([workspace])

    table = workspace.datasets[MODEL_B].tables[0]
    assert table.storage_mode == Constant.DIRECT_QUERY
    assert table.remote_model is None
    assert table.source_expression is None


def test_fabric_item_listing_failure_keeps_datasets() -> None:
    api = _api()
    api._PowerBiAPI__fabric_resolver.list_items.side_effect = _http_error(500)  # type: ignore[attr-defined]
    workspace = _workspace()

    api.fill_metadata_from_definitions([workspace])

    assert workspace.fabric_artifacts == {}
    assert MODEL_A in workspace.datasets
    assert any(w.title == "Fabric Items Not Listed" for w in api.reporter.warnings)


@pytest.mark.parametrize(
    "endpoint_lineage,title",
    [
        pytest.param(True, "Fabric Endpoint Not Resolved", id="endpoint_lineage"),
        pytest.param(
            False, "Lakehouse SQL Endpoint Not Resolved", id="directlake_only"
        ),
    ],
)
def test_lakehouse_endpoint_registered_and_failure_degrades_gracefully(
    endpoint_lineage: bool, title: str
) -> None:
    items = [
        FabricItem(LAKEHOUSE_ID, "Claims_Lakehouse", "Lakehouse", WORKSPACE_ID),
        FabricItem(SQL_ENDPOINT_ID, "Claims_Lakehouse", "SQLEndpoint", WORKSPACE_ID),
    ]
    api = _api(items=items)
    workspace = _workspace()
    api.fill_metadata_from_definitions([workspace])

    endpoint = workspace.fabric_artifacts[SQL_ENDPOINT_ID]
    assert endpoint.artifact_type == "SQLAnalyticsEndpoint"
    assert endpoint.physical_item_ids == [LAKEHOUSE_ID]
    assert workspace.fabric_artifacts[LAKEHOUSE_ID].artifact_type == "Lakehouse"

    api = _api(
        items=items,
        config=_config(extract_fabric_endpoint_lineage=endpoint_lineage),
    )
    api._PowerBiAPI__fabric_resolver.get_lakehouse_sql_endpoint.side_effect = (  # type: ignore[attr-defined]
        _http_error(500)
    )
    workspace = _workspace()
    api.fill_metadata_from_definitions([workspace])

    assert workspace.fabric_artifacts[SQL_ENDPOINT_ID].physical_item_ids is None
    assert api.reporter.fabric_lakehouse_endpoints_unresolved == 1
    assert api.reporter.fabric_lakehouse_endpoints_registered == 0
    assert title in {w.title for w in api.reporter.warnings}


def test_lakehouse_endpoint_host_is_recorded() -> None:
    items = [FabricItem(LAKEHOUSE_ID, "Sales", "Lakehouse", WORKSPACE_ID)]
    api = _api(items=items)
    workspace = _workspace()
    api.fill_metadata_from_definitions([workspace])
    assert workspace.fabric_sql_endpoint_hosts == {ENDPOINT_HOST}


@pytest.mark.parametrize(
    "endpoint",
    [
        pytest.param(LakehouseSqlEndpoint(id=SQL_ENDPOINT_ID), id="no_host"),
        pytest.param(None, id="no_endpoint"),
    ],
)
def test_lakehouse_only_workspace_without_host_is_warned(
    endpoint: Optional[LakehouseSqlEndpoint],
) -> None:
    api = _endpoint_api(
        items=[FabricItem(LAKEHOUSE_ID, "Sales", "Lakehouse", WORKSPACE_ID)]
    )
    api._PowerBiAPI__fabric_resolver.get_lakehouse_sql_endpoint.return_value = endpoint  # type: ignore[attr-defined]
    workspace = _workspace()
    api.fill_metadata_from_definitions([workspace])

    assert workspace.fabric_sql_endpoint_hosts == set()
    assert "Fabric Endpoint Host Unknown" in {w.title for w in api.reporter.warnings}


@pytest.mark.parametrize("endpoint_lineage", [True, False])
def test_lakehouse_without_sql_endpoint_is_counted_and_warned(
    endpoint_lineage: bool,
) -> None:
    items = [FabricItem(LAKEHOUSE_ID, "Sales", "Lakehouse", WORKSPACE_ID)]
    api = _api(
        items=items,
        config=_config(extract_fabric_endpoint_lineage=endpoint_lineage),
    )
    api._PowerBiAPI__fabric_resolver.get_lakehouse_sql_endpoint.return_value = None  # type: ignore[attr-defined]
    workspace = _workspace()
    api.fill_metadata_from_definitions([workspace])
    assert list(workspace.fabric_artifacts) == [LAKEHOUSE_ID]
    assert api.reporter.fabric_lakehouse_endpoints_unresolved == 1
    # Without the flag a lakehouse without an endpoint stays silent, as it
    # was before Sql.Database endpoint lineage.
    assert (
        "Fabric Endpoint Not Resolved" in {w.title for w in api.reporter.warnings}
    ) == endpoint_lineage


def test_warehouse_registered_as_its_own_endpoint() -> None:
    api = _api(
        items=[FabricItem(WAREHOUSE_ID, "Claims_Warehouse", "Warehouse", WORKSPACE_ID)]
    )
    workspace = _workspace()
    api.fill_metadata_from_definitions([workspace])

    # A warehouse's SQL endpoint id is the warehouse id: the DirectLake path
    # resolves the artifact directly, no properties call is needed.
    warehouse = workspace.fabric_artifacts[WAREHOUSE_ID]
    assert warehouse.artifact_type == "Warehouse"
    assert list(workspace.fabric_artifacts) == [WAREHOUSE_ID]
    assert api.reporter.fabric_warehouse_endpoints_registered == 1
    assert api.reporter.fabric_lakehouse_endpoints_unresolved == 0
    api._PowerBiAPI__fabric_resolver.get_lakehouse_sql_endpoint.assert_not_called()  # type: ignore[attr-defined]


def test_warehouse_only_workspace_records_endpoint_host() -> None:
    api = _endpoint_api(
        items=[FabricItem(WAREHOUSE_ID, "Claims_Warehouse", "Warehouse", WORKSPACE_ID)]
    )
    workspace = _workspace()
    api.fill_metadata_from_definitions([workspace])
    assert workspace.fabric_sql_endpoint_hosts == {ENDPOINT_HOST}

    api = _endpoint_api(
        items=[
            FabricItem(LAKEHOUSE_ID, "Sales", "Lakehouse", WORKSPACE_ID),
            FabricItem(WAREHOUSE_ID, "Claims_Warehouse", "Warehouse", WORKSPACE_ID),
        ]
    )
    workspace = _workspace()
    api.fill_metadata_from_definitions([workspace])
    assert workspace.fabric_sql_endpoint_hosts == {ENDPOINT_HOST}
    api._PowerBiAPI__fabric_resolver.get_warehouse_connection_string.assert_not_called()  # type: ignore[attr-defined]


def test_endpoint_host_is_not_fetched_without_endpoint_lineage() -> None:
    api = _api(
        items=[FabricItem(WAREHOUSE_ID, "Claims_Warehouse", "Warehouse", WORKSPACE_ID)]
    )
    workspace = _workspace()
    api.fill_metadata_from_definitions([workspace])

    assert workspace.fabric_sql_endpoint_hosts == set()
    assert WAREHOUSE_ID in workspace.fabric_artifacts
    assert "Fabric Endpoint Host Unknown" not in {
        w.title for w in api.reporter.warnings
    }
    api._PowerBiAPI__fabric_resolver.get_warehouse_connection_string.assert_not_called()  # type: ignore[attr-defined]


@pytest.mark.parametrize(
    "lakehouse_failure",
    [
        pytest.param(_http_error(500), id="http_error"),
        pytest.param(None, id="no_endpoint"),
    ],
)
def test_warehouse_supplies_host_when_lakehouse_endpoint_fails(
    lakehouse_failure: Optional[Exception],
) -> None:
    api = _endpoint_api(
        items=[
            FabricItem(LAKEHOUSE_ID, "Sales", "Lakehouse", WORKSPACE_ID),
            FabricItem(WAREHOUSE_ID, "Claims_Warehouse", "Warehouse", WORKSPACE_ID),
        ]
    )
    resolver = api._PowerBiAPI__fabric_resolver  # type: ignore[attr-defined]
    if lakehouse_failure is None:
        resolver.get_lakehouse_sql_endpoint.return_value = None
    else:
        resolver.get_lakehouse_sql_endpoint.side_effect = lakehouse_failure
    workspace = _workspace()
    api.fill_metadata_from_definitions([workspace])

    assert workspace.fabric_sql_endpoint_hosts == {ENDPOINT_HOST}
    resolver.get_warehouse_connection_string.assert_called_once()


@pytest.mark.parametrize(
    "failure",
    [
        pytest.param(_http_error(500), id="http_error"),
        pytest.param(None, id="no_connection_string"),
    ],
)
def test_warehouse_endpoint_host_unknown_leaves_hosts_empty(
    failure: Optional[Exception],
) -> None:
    api = _endpoint_api(
        items=[FabricItem(WAREHOUSE_ID, "Claims_Warehouse", "Warehouse", WORKSPACE_ID)]
    )
    resolver = api._PowerBiAPI__fabric_resolver  # type: ignore[attr-defined]
    if failure is None:
        resolver.get_warehouse_connection_string.return_value = None
    else:
        resolver.get_warehouse_connection_string.side_effect = failure
    workspace = _workspace()
    api.fill_metadata_from_definitions([workspace])

    assert workspace.fabric_sql_endpoint_hosts == set()
    assert WAREHOUSE_ID in workspace.fabric_artifacts
    assert "Fabric Endpoint Host Unknown" in {w.title for w in api.reporter.warnings}


@pytest.mark.parametrize(
    "status,title",
    [
        pytest.param(403, "Workspace Datasets Permission Denied", id="forbidden"),
        pytest.param(500, "Datasets Not Listed", id="server_error"),
    ],
)
def test_dataset_listing_error_is_a_failure(status: int, title: str) -> None:
    # Either way the workspace is emitted without tables, which stale-entity
    # removal would otherwise treat as deletions.
    api = _api()
    api._PowerBiAPI__regular_api_resolver.get_datasets.side_effect = _http_error(  # type: ignore[attr-defined]
        status
    )
    workspace = _workspace()

    api.fill_metadata_from_definitions([workspace])

    assert workspace.datasets == {}
    assert [f.title for f in api.reporter.failures] == [title]


def test_dataset_parameters_failure_is_reported_and_model_still_built() -> None:
    api = _api()
    api._PowerBiAPI__regular_api_resolver.get_dataset_parameters.side_effect = (  # type: ignore[attr-defined]
        _http_error(500)
    )
    workspace = _workspace()

    api.fill_metadata_from_definitions([workspace])

    assert MODEL_A in workspace.datasets
    assert api.reporter.dataset_parameters_failed == 1
    assert any(
        w.title == "Dataset Parameters Not Fetched" for w in api.reporter.warnings
    )


def test_unexpected_error_in_one_model_is_isolated() -> None:
    # An error outside the definition fetch (here: profiling) must not take
    # the rest of the workspace down, but the skipped model is a failure.
    api = _api(
        datasets=[
            {"id": MODEL_A, "name": "Insurance Model"},
            {"id": MODEL_B, "name": "Odd Model"},
        ],
        definitions={MODEL_A: _definition(), MODEL_B: _definition()},
        config=_config(profiling={"enabled": True}),
    )
    regular = api._PowerBiAPI__regular_api_resolver  # type: ignore[attr-defined]

    def profile_dataset(dataset: Any, *args: Any, **kwargs: Any) -> None:
        if dataset.id == MODEL_B:
            raise RuntimeError("boom")

    regular.profile_dataset.side_effect = profile_dataset
    workspace = _workspace()

    api.fill_metadata_from_definitions([workspace])

    assert MODEL_A in workspace.datasets
    assert MODEL_B not in workspace.datasets
    assert api.reporter.semantic_models_not_processed == 1
    assert [f.title for f in api.reporter.failures] == ["Semantic Model Not Processed"]


PROPERTIES_TABLE_TMDL = """table Policies

\tcolumn PolicyId
\t\tdataType: int64
\t\tisKey
\t\tsourceColumn: POLICY_ID

\tcolumn State
\t\tdataType: string
\t\tsourceColumn: STATE

\tmeasure Premium = SUM('Policies'[Amount])
\t\tformatString: $#,##0

\trefreshPolicy
\t\tpolicyType: basic
\t\trollingWindowGranularity: year
\t\trollingWindowPeriods: 2

\tpartition Policies = m
\t\tmode: directQuery
\t\tsource = Sql.Database("server", "db")
"""

ROLE_TMDL = """role 'Regional Managers'
\tmodelPermission: read

\ttablePermission policies = 'Policies'[State] = "CA"

\ttablePermission Missing = TRUE()

\tmember 'regional-managers@example.com'
\t\tidentityProvider: AzureAD
"""


def _properties_definition() -> ItemDefinition:
    return ItemDefinition(
        format="TMDL",
        parts=[
            DefinitionPart("definition/tables/Policies.tmdl", PROPERTIES_TABLE_TMDL),
            DefinitionPart("definition/roles/Regional Managers.tmdl", ROLE_TMDL),
            DefinitionPart("definition/roles/Broken.tmdl", "annotation Only = 1\n"),
        ],
        failed_parts=["definition/roles/Undecodable.tmdl"],
    )


def test_partitions_in_different_modes_are_hybrid() -> None:
    hybrid_tmdl = PROPERTIES_TABLE_TMDL + (
        "\n\tpartition Policies-Live = m\n"
        "\t\tmode: import\n"
        '\t\tsource = Sql.Database("server", "db")\n'
    )
    api = _api(
        definitions={
            MODEL_A: ItemDefinition(
                format="TMDL",
                parts=[DefinitionPart("definition/tables/Policies.tmdl", hybrid_tmdl)],
            )
        },
        config=_config(extract_model_properties=True),
    )
    workspace = _workspace()

    api.fill_metadata_from_definitions([workspace])

    table = workspace.datasets[MODEL_A].tables[0]
    assert table.storage_mode == "Hybrid"
    assert table.partition_count == 2


def test_model_properties_attach_rls_filters_and_count() -> None:
    api = _api(
        definitions={MODEL_A: _properties_definition()},
        config=_config(extract_model_properties=True),
    )
    api._PowerBiAPI__regular_api_resolver.get_dataset_parameters.return_value = {  # type: ignore[attr-defined]
        "Environment": "prod",
        "Api Token": "abc",
    }
    workspace = _workspace()

    api.fill_metadata_from_definitions([workspace])

    table = workspace.datasets[MODEL_A].tables[0]
    assert table.storage_mode == "DirectQuery"
    assert table.partition_count == 1
    assert table.refresh_policy == RefreshPolicy(
        rolling_window_granularity="year", rolling_window_periods="2"
    )
    # Only the filter on a table of the model is attached, matched
    # case-insensitively (`policies` -> Policies); members never are.
    assert [(f.role, f.filter) for f in table.rls_filters] == [
        ("Regional Managers", "'Policies'[State] = \"CA\"")
    ]
    columns = {c.name: c.model_properties for c in table.columns or []}
    assert columns["PolicyId"] == FieldModelProperties(is_key=True)
    assert columns["State"] == FieldModelProperties()
    measures = {m.name: m.model_properties for m in table.measures or []}
    assert measures["Premium"] == FieldModelProperties(format_string="$#,##0")

    assert api.reporter.rls_roles_parsed == 1
    # Broken.tmdl did not parse and Undecodable.tmdl did not decode.
    assert api.reporter.tmdl_roles_failed == 2
    # The `Missing` table filter is reported, not silently dropped.
    assert api.reporter.rls_filters_unresolved == 1
    assert api.reporter.dataset_parameters_emitted == 2
    # PolicyId (isKey) and Premium (formatString); State has no properties.
    assert api.reporter.model_fields_with_properties == 2
    assert sorted(w.title or "" for w in api.reporter.warnings) == [
        "RLS Filter Table Not Found",
        "TMDL Role Not Parsed",
    ]
    # A broken role part is enrichment loss, never a failed table part.
    assert api.reporter.tmdl_parts_failed == 0
    assert api.reporter.failures == []


def test_model_properties_off_leaves_roles_and_counters_untouched() -> None:
    api = _api(definitions={MODEL_A: _properties_definition()})
    workspace = _workspace()

    api.fill_metadata_from_definitions([workspace])

    table = workspace.datasets[MODEL_A].tables[0]
    assert table.rls_filters == []
    assert api.reporter.rls_roles_parsed == 0
    assert api.reporter.tmdl_roles_failed == 0
    assert api.reporter.rls_filters_unresolved == 0
    assert api.reporter.model_fields_with_properties == 0
    assert api.reporter.warnings == []


def test_direct_lake_mode_on_a_non_entity_partition_is_not_direct_lake() -> None:
    # Only an `entity` partition is DirectLake; the storage mode of any other
    # partition kind is recorded as written so lineage routing is unchanged.
    text = PROPERTIES_TABLE_TMDL.replace("mode: directQuery", "mode: directLake")
    api = _api(definitions={MODEL_A: _definition(text)})
    workspace = _workspace()

    api.fill_metadata_from_definitions([workspace])

    table = workspace.datasets[MODEL_A].tables[0]
    assert table.storage_mode is None
    assert table.expression == 'Sql.Database("server", "db")'

    unknown = PROPERTIES_TABLE_TMDL.replace("mode: directQuery", "mode: future")
    api = _api(definitions={MODEL_A: _definition(unknown)})
    workspace = _workspace()
    api.fill_metadata_from_definitions([workspace])
    assert workspace.datasets[MODEL_A].tables[0].storage_mode == "future"


# --- paginated report RDL binding ------------------------------------------


def _paginated_report() -> Report:
    return Report(
        id="rdl-1",
        name="Paginated",
        type=ReportType.PaginatedReport,
        webUrl=None,
        embedUrl=None,
        description="",
        dataset_id=None,
        dataset=None,
        pages=[],
        users=[],
        tags=[],
    )


def _rdl_definition(dataset_id: str) -> ItemDefinition:
    rdl = (
        "<Report><ConnectString>Data Source=pbiazure://api.powerbi.com;"
        f"Initial Catalog=sobe_wowvirtualserver-{dataset_id};</ConnectString></Report>"
    )
    return ItemDefinition(format=None, parts=[DefinitionPart("report.rdl", rdl)])


def _registered_dataset() -> PowerBIDataset:
    return PowerBIDataset(
        id=MODEL_A,
        name="Insurance Model",
        description="",
        webUrl=None,
        workspace_id=WORKSPACE_ID,
        workspace_name="demo-workspace",
        parameters={},
        tables=[],
        tags=[],
    )


def test_paginated_report_bound_through_rdl_definition() -> None:
    api = _api(definitions={"rdl-1": _rdl_definition(MODEL_A)})
    api.dataset_registry[registry_key(MODEL_A)] = _registered_dataset()
    report = _paginated_report()

    api._resolve_paginated_report_lineage(report, _workspace())

    assert report.dataset_id == MODEL_A
    assert report.dataset is not None
    api._PowerBiAPI__regular_api_resolver.get_report_datasources.assert_not_called()  # type: ignore[attr-defined]


def test_paginated_report_rdl_binding_matches_registry_regardless_of_case() -> None:
    # The RDL's GUID casing need not match the REST API's dataset ids.
    api = _api(definitions={"rdl-1": _rdl_definition(MODEL_A.lower())})
    api.dataset_registry[registry_key(MODEL_A)] = _registered_dataset()
    report = _paginated_report()

    api._resolve_paginated_report_lineage(report, _workspace())

    assert report.dataset_id == MODEL_A
    assert report.dataset is not None


def test_paginated_report_rdl_binding_to_unknown_dataset_is_reported() -> None:
    api = _api(definitions={"rdl-1": _rdl_definition(MODEL_B)})
    report = _paginated_report()

    api._resolve_paginated_report_lineage(report, _workspace())

    assert report.dataset_id == MODEL_B
    assert report.dataset is None
    assert any(
        i.title == "Missing Lineage For Paginated Report" for i in api.reporter.infos
    )


@pytest.mark.parametrize(
    "status,title",
    [
        pytest.param(500, "Report Definition Not Fetched", id="server_error"),
        pytest.param(403, "Report Definition Permission Denied", id="forbidden"),
    ],
)
def test_paginated_report_definition_failure_is_a_warning_with_fallback(
    status: int, title: str
) -> None:
    # A report definition only enriches existing entities, so even a 403
    # (an encrypted sensitivity label, say) must not fail the run.
    api = _api(definitions={"rdl-1": _http_error(status)})
    api._get_resolver = MagicMock()  # type: ignore[method-assign]
    api._get_resolver.return_value.get_report_datasources.return_value = []
    report = _paginated_report()

    api._resolve_paginated_report_lineage(report, _workspace())

    assert api.reporter.fabric_definitions_failed == 1
    assert not api.reporter.failures
    assert [w.title for w in api.reporter.warnings] == [title]
    api._get_resolver.return_value.get_report_datasources.assert_called_once()


def test_paginated_report_without_a_dataset_binding_falls_back_to_datasources() -> None:
    external = ItemDefinition(
        format=None,
        parts=[
            DefinitionPart(
                "report.rdl",
                "<Report><ConnectString>Data Source=sqlhost;Initial Catalog=sales;"
                "</ConnectString></Report>",
            )
        ],
    )
    api = _api(definitions={"rdl-1": external})
    api._get_resolver = MagicMock()  # type: ignore[method-assign]
    api._get_resolver.return_value.get_report_datasources.return_value = []
    report = _paginated_report()

    api._resolve_paginated_report_lineage(report, _workspace())

    assert report.dataset_id is None
    api._get_resolver.return_value.get_report_datasources.assert_called_once()


def test_report_definitions_do_not_decide_the_all_models_failed_check() -> None:
    # A fetched report definition must not hide that every model failed.
    api = _api(
        definitions={MODEL_A: _http_error(500), "rdl-1": _rdl_definition(MODEL_A)}
    )
    api.fill_metadata_from_definitions([_workspace()])
    api._resolve_paginated_report_lineage(_paginated_report(), _workspace())
    api.report_if_no_definitions_fetched()

    assert api.reporter.fabric_definitions_fetched == 1
    assert any(f.title == "No Item Definitions Fetched" for f in api.reporter.failures)


def test_failed_report_definition_alone_does_not_escalate() -> None:
    api = _api(definitions={"rdl-1": _http_error(500)})
    api._get_resolver = MagicMock()  # type: ignore[method-assign]
    api._get_resolver.return_value.get_report_datasources.return_value = []

    api._resolve_paginated_report_lineage(_paginated_report(), _workspace())
    api.report_if_no_definitions_fetched()

    assert api.reporter.fabric_definitions_failed == 1
    assert not api.reporter.failures


def test_incomplete_table_part_is_a_warning_and_keeps_the_table() -> None:
    broken = _definition(TABLE_TMDL + "\tcolumn Broken Name\n\t\tdataType: string\n")
    api = _api(definitions={MODEL_A: broken})
    workspace = _workspace()

    api.fill_metadata_from_definitions([workspace])

    assert [t.name for t in workspace.datasets[MODEL_A].tables] == ["Policies"]
    assert api.reporter.tmdl_parts_incomplete == 1
    assert not api.reporter.failures
    assert [w.title for w in api.reporter.warnings] == ["TMDL Object Not Parsed"]


# --- report field usage -----------------------------------------------------


def test_report_definition_the_parser_cannot_handle_is_a_warning() -> None:
    # Valid JSON of an unexpected nested shape (a section that is not an
    # object) must not escape and take the workspace's reports down with it.
    report = Report(
        id="report-1",
        name="Claims Overview",
        type=ReportType.PowerBIReport,
        webUrl=None,
        embedUrl=None,
        description="",
        dataset_id=MODEL_A,
        dataset=None,
        pages=[Page(id="p1", displayName="Overview", name="p1", order=0)],
        users=[],
        tags=[],
    )
    malformed = ItemDefinition(
        format=None,
        parts=[DefinitionPart("report.json", '{"sections": [1]}')],
    )
    api = _api(definitions={report.id: malformed})

    api._fill_report_field_usage(_workspace(), report)

    assert api.reporter.report_definitions_failed == 1
    assert api.reporter.report_definitions_parsed == 0
    assert not api.reporter.failures
    assert [w.title for w in api.reporter.warnings] == ["Report Definition Not Parsed"]
    assert report.pages[0].field_references == []


# --- report filters -----------------------------------------------------------


def _column_ref(entity: str, prop: str) -> Dict[str, Any]:
    return {
        "Column": {"Expression": {"SourceRef": {"Entity": entity}}, "Property": prop}
    }


@pytest.mark.parametrize(
    "extract_report_filters, bad_filter",
    [
        (True, None),
        (True, "report"),
        (True, "page"),
        (False, None),
    ],
)
def test_report_and_page_filters_are_applied_and_bad_filters_only_warn(
    extract_report_filters: bool, bad_filter: Optional[str]
) -> None:
    report_part = json.dumps(
        {
            "filterConfig": {
                "filters": [
                    {
                        "name": "f_status",
                        "field": _column_ref("Claims", "Status"),
                        "type": "Categorical",
                        "filter": {
                            "Where": [
                                {
                                    "Condition": {
                                        "In": {
                                            "Expressions": [
                                                _column_ref("Claims", "Status")
                                            ],
                                            "Values": [
                                                [{"Literal": {"Value": "'Open'"}}]
                                            ],
                                        }
                                    }
                                }
                            ]
                        },
                    },
                ]
                # Not an object: reported, the rest of the report is kept.
                + ([42] if bad_filter == "report" else [])
            }
        }
    )
    page_part = json.dumps(
        {
            "name": "p1",
            "displayName": "Overview",
            "filterConfig": {
                "filters": [
                    {
                        "name": "f_state",
                        "field": _column_ref("Policies", "State"),
                        "type": "Categorical",
                    }
                ]
                + ([42] if bad_filter == "page" else [])
            },
        }
    )
    visual_part = json.dumps(
        {
            "name": "v1",
            "visual": {
                "visualType": "card",
                "query": {
                    "queryState": {
                        "Values": {
                            "projections": [
                                {"field": _column_ref("Policies", "WrittenPremium")}
                            ]
                        }
                    }
                },
            },
        }
    )
    definition = ItemDefinition(
        format="PBIR",
        parts=[
            DefinitionPart("definition/report.json", report_part),
            DefinitionPart("definition/pages/p1/page.json", page_part),
            DefinitionPart("definition/pages/p1/visuals/v1/visual.json", visual_part),
        ],
    )
    api = _api(
        definitions={"r1": definition},
        config=_config(
            extract_report_field_usage=True,
            extract_report_filters=extract_report_filters,
        ),
    )
    page = Page(id="r1.p1", displayName="Overview", name="p1", order=0)
    # A REST page the definition does not describe.
    unmatched = Page(id="r1.p2", displayName="Appendix", name="p2", order=1)
    report = Report(
        id="r1",
        name="Loss Report",
        type=ReportType.PowerBIReport,
        webUrl=None,
        embedUrl=None,
        description="",
        dataset_id=MODEL_A,
        dataset=None,
        pages=[page, unmatched],
        users=[],
        tags=[],
    )

    api._fill_report_field_usage(_workspace(), report)

    # Only a complete read of the report-level filters may replace the stored
    # ones: a report filter that failed could have been one of them, a page
    # filter could not.
    assert report.filters_read is (extract_report_filters and bad_filter != "report")
    if extract_report_filters:
        assert [(f.scope, f.name, f.condition) for f in report.filters] == [
            ("report", "f_status", 'In ["Open"]')
        ]
        assert [(f.scope, f.name, f.condition) for f in page.filters] == [
            ("page", "f_state", None)
        ]
    else:
        # Conditions carry literal values, so the filters are opt-in; the
        # fields they read are still lineage.
        assert report.filters == []
        assert page.filters == []
    # Visual fields, then page-filter targets, then report-filter targets.
    assert page.field_references == [
        PageFieldReference("Policies", "WrittenPremium", "column"),
        PageFieldReference("Policies", "State", "column"),
        PageFieldReference("Claims", "Status", "column"),
    ]
    assert page.visual_count == 1
    # Report-level filters apply to every page, matched or not.
    assert unmatched.field_references == [
        PageFieldReference("Claims", "Status", "column")
    ]
    assert api.reporter.report_pages_unmatched == 1
    assert api.reporter.report_filters_parsed == 2
    assert api.reporter.report_filters_failed == int(bad_filter is not None)
    # A failed filter leaves the matched page's field usage incomplete, and p2
    # is not in the definition at all: neither narrows its chart inputs then.
    assert page.field_usage_complete is (bad_filter is None)
    assert not unmatched.field_usage_complete
    assert [w.title for w in api.reporter.warnings] == (
        ["Report Filter Not Parsed"] if bad_filter else []
    )
    assert not api.reporter.failures


@pytest.mark.parametrize(
    "visual_text, broken, complete",
    [
        pytest.param(None, None, True, id="complete"),
        pytest.param("{", None, False, id="visual_part_unparseable"),
        # report.json may hold report-level filters every page reads.
        pytest.param(None, "no_report_json", False, id="report_json_missing"),
        pytest.param(None, "visual_filter", False, id="visual_filter_unparseable"),
        pytest.param(None, "no_page_json", False, id="page_json_missing"),
    ],
)
def test_page_field_usage_is_complete_only_when_its_definition_parsed(
    visual_text: Optional[str], broken: Optional[str], complete: bool
) -> None:
    visual_part = visual_text or json.dumps(
        {
            "name": "v1",
            **(
                {"filterConfig": "not a filter block"}
                if broken == "visual_filter"
                else {}
            ),
            "visual": {
                "visualType": "card",
                "query": {
                    "queryState": {
                        "Values": {
                            "projections": [
                                {"field": _column_ref("Policies", "WrittenPremium")}
                            ]
                        }
                    }
                },
            },
        }
    )
    parts = [
        DefinitionPart("definition/report.json", json.dumps({})),
        DefinitionPart(
            "definition/pages/p1/page.json",
            json.dumps({"name": "p1", "displayName": "Overview"}),
        ),
        DefinitionPart("definition/pages/p1/visuals/v1/visual.json", visual_part),
    ]
    if broken == "no_report_json":
        parts = parts[1:]
    elif broken == "no_page_json":
        # The page is known only from its visual's folder.
        parts = [parts[0], parts[2]]
    definition = ItemDefinition(format="PBIR", parts=parts)
    api = _api(
        definitions={"r1": definition},
        config=_config(extract_report_field_usage=True),
    )
    page = Page(id="r1.p1", displayName="Overview", name="p1", order=0)
    report = Report(
        id="r1",
        name="Loss Report",
        type=ReportType.PowerBIReport,
        webUrl=None,
        embedUrl=None,
        description="",
        dataset_id=MODEL_A,
        dataset=None,
        pages=[page],
        users=[],
        tags=[],
    )

    api._fill_report_field_usage(_workspace(), report)

    assert page.field_usage_complete is complete


def test_report_definition_parser_crash_is_a_warning_for_that_report_only() -> None:
    api = _api(
        definitions={"r1": ItemDefinition(format="PBIR", parts=[])},
        config=_config(extract_report_field_usage=True),
    )
    page = Page(id="r1.p1", displayName="Overview", name="p1", order=0)
    report = Report(
        id="r1",
        name="Loss Report",
        type=ReportType.PowerBIReport,
        webUrl=None,
        embedUrl=None,
        description="",
        dataset_id=MODEL_A,
        dataset=None,
        pages=[page],
        users=[],
        tags=[],
    )

    with patch(
        "datahub.ingestion.source.powerbi.rest_api_wrapper.powerbi_api.parse_report_definition",
        side_effect=TypeError("boom"),
    ):
        api._fill_report_field_usage(_workspace(), report)

    assert report.pages == [page]
    assert page.field_references == []
    assert report.filters == []
    assert api.reporter.report_definitions_failed == 1
    assert api.reporter.report_definitions_parsed == 0
    assert [w.title for w in api.reporter.warnings] == ["Report Definition Not Parsed"]
    assert not api.reporter.failures


def _fill_visuals(
    definition: Any, extract_report_visuals: bool, extract_report_filters: bool = True
) -> Any:
    """`definition` is an ItemDefinition, or an exception the definition
    fetch raises."""
    api = _api(
        definitions={"r1": definition},
        config=_config(
            extract_report_field_usage=True,
            extract_report_filters=extract_report_filters,
            extract_report_visuals=extract_report_visuals,
        ),
    )
    page = Page(id="r1.p1", displayName="Overview", name="p1", order=0)
    report = Report(
        id="r1",
        name="Loss Report",
        type=ReportType.PowerBIReport,
        webUrl=None,
        embedUrl=None,
        description="",
        dataset_id=MODEL_A,
        dataset=None,
        pages=[page],
        users=[],
        tags=[],
    )
    api._fill_report_field_usage(_workspace(), report)
    return api, page


def _visual_part(name: str, **extra: Any) -> str:
    return json.dumps(
        {
            "name": name,
            "visual": {
                "visualType": "card",
                "query": {
                    "queryState": {
                        "Values": {
                            "projections": [
                                {"field": _column_ref("Policies", "WrittenPremium")}
                            ]
                        }
                    }
                },
            },
            **extra,
        }
    )


def test_visuals_are_attached_to_pages_only_with_the_flag_and_only_when_parsed() -> (
    None
):
    definition = ItemDefinition(
        format="PBIR",
        parts=[
            DefinitionPart(
                "definition/pages/p1/page.json",
                json.dumps({"name": "p1", "displayName": "Overview"}),
            ),
            DefinitionPart(
                "definition/pages/p1/visuals/v1/visual.json",
                _visual_part(
                    "v1",
                    filterConfig={
                        "filters": [{"field": _column_ref("Policies", "State")}]
                    },
                ),
            ),
            DefinitionPart("definition/pages/p1/visuals/v2/visual.json", "{bad"),
        ],
    )

    api, off = _fill_visuals(definition, extract_report_visuals=False)
    assert off.visuals == []
    assert off.visual_count == 2
    assert [w.title for w in api.reporter.warnings] == [
        "Report Definition Part Not Parsed"
    ]
    assert api.reporter.report_filters_parsed == 0

    api, on = _fill_visuals(definition, extract_report_visuals=True)
    # The unparsed visual is counted on the page but gets no chart.
    assert on.visual_count == 2
    assert [v.name for v in on.visuals] == ["v1"]
    visual = on.visuals[0]
    assert visual.page_id == "r1.p1"
    assert visual.visual_type == "card"
    assert visual.field_references == [
        PageFieldReference("Policies", "WrittenPremium", "column"),
        PageFieldReference("Policies", "State", "column"),
    ]
    assert [f.scope for f in visual.filters] == ["visual"]
    assert api.reporter.report_filters_parsed == 1

    # Visual filter conditions hold literal values, so they need their own flag.
    _, unfiltered = _fill_visuals(
        definition, extract_report_visuals=True, extract_report_filters=False
    )
    assert [v.name for v in unfiltered.visuals] == ["v1"]
    assert unfiltered.visuals[0].filters == []


def test_visual_filter_failures_groups_unnamed_and_duplicates_are_reported() -> None:
    definition = ItemDefinition(
        format="PBIR",
        parts=[
            DefinitionPart(
                "definition/pages/p1/visuals/v1/visual.json",
                _visual_part("v1", filterConfig={"filters": "not a list"}),
            ),
            # Same name as v1 (the folder differs): only the first is kept.
            DefinitionPart(
                "definition/pages/p1/visuals/v1-copy/visual.json", _visual_part("v1")
            ),
            DefinitionPart(
                "definition/pages/p1/visuals/v3/visual.json",
                json.dumps({"name": "v3", "visualGroup": {"displayName": "G"}}),
            ),
        ],
    )
    legacy = ItemDefinition(
        format="PBIR-Legacy",
        parts=[
            DefinitionPart(
                "report.json",
                json.dumps(
                    {
                        "sections": [
                            {
                                "name": "p1",
                                "displayName": "Overview",
                                "visualContainers": [
                                    # Parsed config without a name.
                                    {"config": json.dumps({"singleVisual": {}})}
                                ],
                            }
                        ]
                    }
                ),
            )
        ],
    )

    api, off_page = _fill_visuals(definition, extract_report_visuals=False)
    # With visual charts off the failure still costs the page its narrowed
    # inputs, so it is still warned on.
    assert [w.title for w in api.reporter.warnings] == [
        "Report Visual Filter Not Parsed"
    ]
    assert api.reporter.report_filters_failed == 0
    assert api.reporter.report_visual_filters_failed == 1
    assert not off_page.field_usage_complete

    api, page = _fill_visuals(definition, extract_report_visuals=True)
    assert [v.name for v in page.visuals] == ["v1"]
    assert sorted(w.title for w in api.reporter.warnings) == [
        "Report Visual Filter Not Parsed",
        "Report Visual Name Duplicated",
    ]
    assert api.reporter.report_filters_failed == 0
    assert api.reporter.report_visual_filters_failed == 1
    assert api.reporter.report_visual_groups_skipped == 1
    assert api.reporter.report_visuals_duplicate_name == 1

    api, page = _fill_visuals(legacy, extract_report_visuals=True)
    assert page.visuals == []
    assert api.reporter.report_visuals_skipped_unnamed == 1
    assert [w.title for w in api.reporter.warnings] == ["Report Visual Without Name"]


@pytest.mark.parametrize(
    "definition",
    [
        _http_error(500),
        _http_error(403),
        # The page is described, but its only visual part is not valid JSON.
        ItemDefinition(
            format="PBIR",
            parts=[
                DefinitionPart(
                    "definition/pages/p1/page.json",
                    json.dumps({"name": "p1", "displayName": "Overview"}),
                ),
                DefinitionPart("definition/pages/p1/visuals/v1/visual.json", "{"),
            ],
        ),
        # A part that never reached the parser (not decodable).
        ItemDefinition(
            format="PBIR",
            parts=[
                DefinitionPart(
                    "definition/pages/p1/page.json",
                    json.dumps({"name": "p1", "displayName": "Overview"}),
                )
            ],
            failed_parts=["definition/pages/p1/visuals/v1/visual.json"],
        ),
        # The REST page is not in the definition at all.
        ItemDefinition(
            format="PBIR",
            parts=[
                DefinitionPart(
                    "definition/pages/other/page.json",
                    json.dumps({"name": "other", "displayName": "Other"}),
                )
            ],
        ),
    ],
)
def test_lost_visual_charts_fail_the_run_only_when_emitted(definition: Any) -> None:
    # Visual charts exist only when the definition is read; a green run that
    # misses them would let stale-entity removal soft-delete them.
    api, _ = _fill_visuals(definition, extract_report_visuals=True)
    assert [f.title for f in api.reporter.failures] == ["Report Visuals Not Emitted"]
    assert api.reporter.report_visual_definitions_lost == 1

    api, _ = _fill_visuals(definition, extract_report_visuals=False)
    assert not api.reporter.failures
    assert api.reporter.report_visual_definitions_lost == 0


def test_missing_fabric_token_fails_the_run_with_visual_charts_on() -> None:
    # enrich_from_item_definitions without a Fabric token: no definition can
    # be read, so every report's visual charts are missing this run.
    api = _api(
        config=_config(extract_report_field_usage=True, extract_report_visuals=True)
    )
    api._PowerBiAPI__fabric_resolver = None  # type: ignore[attr-defined]
    report = Report(
        id="r1",
        name="Loss Report",
        type=ReportType.PowerBIReport,
        webUrl=None,
        embedUrl=None,
        description="",
        dataset_id=MODEL_A,
        dataset=None,
        pages=[Page(id="r1.p1", displayName="Overview", name="p1", order=0)],
        users=[],
        tags=[],
    )
    api._fill_report_field_usage(_workspace(), report)
    assert [f.title for f in api.reporter.failures] == ["Report Visuals Not Emitted"]


def test_unparseable_definition_fails_the_run_with_visual_charts_on() -> None:
    with patch(
        "datahub.ingestion.source.powerbi.rest_api_wrapper.powerbi_api.parse_report_definition",
        side_effect=TypeError("boom"),
    ):
        api, _ = _fill_visuals(
            ItemDefinition(format="PBIR", parts=[]), extract_report_visuals=True
        )
    assert [f.title for f in api.reporter.failures] == ["Report Visuals Not Emitted"]
    assert api.reporter.report_definitions_failed == 1


# --- workspace users as ownership -------------------------------------------


def test_workspace_users_are_cached_and_failure_yields_no_owners() -> None:
    api = _api(config=_config(extract_ownership=True))
    regular = api._PowerBiAPI__regular_api_resolver  # type: ignore[attr-defined]
    regular.get_workspace_users.return_value = [MagicMock()]

    assert len(api.get_report_users(WORKSPACE_ID, "r1")) == 1
    assert len(api.get_report_users(WORKSPACE_ID, "r2")) == 1
    regular.get_workspace_users.assert_called_once_with(WORKSPACE_ID)

    api = _api(config=_config(extract_ownership=True))
    api._PowerBiAPI__regular_api_resolver.get_workspace_users.side_effect = (  # type: ignore[attr-defined]
        _http_error(403)
    )
    assert api.get_report_users(WORKSPACE_ID, "r1") == []
    assert any(w.title == "Workspace Users Not Fetched" for w in api.reporter.warnings)
