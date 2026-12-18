"""Integration tests for Fabric OneLake source.

These tests use mocked REST API responses to verify the full ingestion pipeline
produces the expected metadata events.
"""

import json
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Iterator, Tuple
from unittest.mock import MagicMock, patch

import pytest
import time_machine

from datahub.ingestion.run.pipeline import Pipeline
from datahub.ingestion.source.fabric.common.models import FabricWorkspace
from datahub.ingestion.source.fabric.onelake.client import OneLakeClient
from datahub.ingestion.source.fabric.onelake.models import (
    FabricColumn,
    FabricLakehouse,
    FabricQueryInsightsRow,
    FabricTable,
    FabricView,
    FabricWarehouse,
)
from datahub.ingestion.source.fabric.onelake.source import FabricOneLakeSource
from datahub.metadata.schema_classes import (
    DatasetFieldProfileClass,
    DatasetProfileClass,
    PartitionSpecClass,
    PartitionTypeClass,
)
from datahub.testing import mce_helpers

FROZEN_TIME = datetime(2024, 1, 15, 12, 0, 0, tzinfo=timezone.utc)


@pytest.fixture(autouse=True)
def _no_unstubbed_lakehouse_calls() -> Iterator[None]:
    # The source reads these per lakehouse; unstubbed, each is a real token
    # request and GET. Tests that need shortcuts patch list_shortcuts again.
    with (
        patch.object(OneLakeClient, "is_lakehouse_schemas_enabled", return_value=False),
        patch.object(OneLakeClient, "list_shortcuts", return_value=[]),
    ):
        yield


@time_machine.travel(FROZEN_TIME, tick=False)
@pytest.mark.integration
def test_fabric_onelake_workspace_ingestion() -> None:
    """Test ingestion of a single workspace."""
    with tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete=False) as tmp:
        output_file = tmp.name

    try:
        with (
            patch.object(
                OneLakeClient,
                "list_workspaces",
                return_value=[
                    FabricWorkspace(
                        id="ws-123",
                        name="Test Workspace",
                        description="Test description",
                    )
                ],
            ),
            patch.object(OneLakeClient, "list_lakehouses", return_value=[]),
            patch.object(OneLakeClient, "list_warehouses", return_value=[]),
        ):
            # Run pipeline
            pipeline = Pipeline.create(
                {
                    "source": {
                        "type": "fabric-onelake",
                        "config": {
                            "credential": {
                                "authentication_method": "service_principal",
                                "client_id": "test-client",
                                "client_secret": "test-secret",
                                "tenant_id": "test-tenant",
                            }
                        },
                    },
                    "sink": {
                        "type": "file",
                        "config": {"filename": output_file},
                    },
                }
            )

            pipeline.run()
            pipeline.raise_from_status()

            # Verify output file was created and contains expected data
            assert Path(output_file).exists()
            with open(output_file) as f:
                data = json.load(f)
                # Should contain at least one workspace container
                assert len(data) > 0

    finally:
        Path(output_file).unlink(missing_ok=True)


@time_machine.travel(FROZEN_TIME, tick=False)
@pytest.mark.integration
def test_fabric_onelake_lakehouse_with_tables(pytestconfig: pytest.Config) -> None:
    """Test ingestion of a lakehouse with tables."""
    with tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete=False) as tmp:
        output_file = tmp.name

    try:
        with (
            patch.object(
                OneLakeClient,
                "list_workspaces",
                return_value=[FabricWorkspace(id="ws-123", name="Test Workspace")],
            ),
            patch.object(
                OneLakeClient,
                "list_lakehouses",
                return_value=[
                    FabricLakehouse(
                        id="lh-456",
                        name="Test Lakehouse",
                        workspace_id="ws-123",
                        type="Lakehouse",
                    )
                ],
            ),
            patch.object(OneLakeClient, "list_warehouses", return_value=[]),
            patch.object(
                OneLakeClient,
                "list_lakehouse_tables",
                return_value=[
                    FabricTable(
                        name="customers",
                        schema_name="dbo",
                        item_id="lh-456",
                        workspace_id="ws-123",
                    ),
                    FabricTable(
                        name="orders",
                        schema_name="dbo",
                        item_id="lh-456",
                        workspace_id="ws-123",
                    ),
                ],
            ),
        ):
            # Run pipeline
            pipeline = Pipeline.create(
                {
                    "source": {
                        "type": "fabric-onelake",
                        "config": {
                            "credential": {
                                "authentication_method": "service_principal",
                                "client_id": "test-client",
                                "client_secret": "test-secret",
                                "tenant_id": "test-tenant",
                            }
                        },
                    },
                    "sink": {
                        "type": "file",
                        "config": {"filename": output_file},
                    },
                }
            )

            pipeline.run()
            pipeline.raise_from_status()

            # Validate against golden file
            golden_path = (
                Path(__file__).parent
                / "golden"
                / "test_fabric_onelake_lakehouse_with_tables_golden.json"
            )
            mce_helpers.check_golden_file(
                pytestconfig,
                output_path=output_file,
                golden_path=str(golden_path),
            )

    finally:
        Path(output_file).unlink(missing_ok=True)


@time_machine.travel(FROZEN_TIME, tick=False)
@pytest.mark.integration
def test_fabric_onelake_lakehouse_with_views(pytestconfig: pytest.Config) -> None:
    """View extraction emits a view dataset with definition and View subtype.

    Views are discovered via INFORMATION_SCHEMA.VIEWS over the SQL Analytics
    Endpoint, so we patch _create_schema_client to return a mock client whose
    get_all_views() yields one view, and _fetch_schema_map to return the
    matching column metadata.
    """
    view = FabricView(
        name="v_active_customers",
        schema_name="dbo",
        item_id="lh-456",
        workspace_id="ws-123",
        view_definition=(
            "SELECT customer_id, name FROM dbo.customers WHERE active = 1"
        ),
    )
    schema_map = {
        ("dbo", "v_active_customers"): [
            FabricColumn(name="customer_id", data_type="int", is_nullable=False),
            FabricColumn(name="name", data_type="varchar", is_nullable=True),
        ],
    }

    mock_schema_client = MagicMock()
    mock_schema_client.get_all_views.return_value = [view]

    with tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete=False) as tmp:
        output_file = tmp.name

    try:
        with (
            patch.object(
                OneLakeClient,
                "list_workspaces",
                return_value=[FabricWorkspace(id="ws-123", name="Test Workspace")],
            ),
            patch.object(
                OneLakeClient,
                "list_lakehouses",
                return_value=[
                    FabricLakehouse(
                        id="lh-456",
                        name="Test Lakehouse",
                        workspace_id="ws-123",
                        type="Lakehouse",
                    )
                ],
            ),
            patch.object(OneLakeClient, "list_warehouses", return_value=[]),
            patch.object(OneLakeClient, "list_lakehouse_tables", return_value=[]),
            patch.object(
                FabricOneLakeSource,
                "_create_schema_client",
                return_value=mock_schema_client,
            ),
            patch.object(
                FabricOneLakeSource,
                "_fetch_schema_map",
                return_value=schema_map,
            ),
        ):
            pipeline = Pipeline.create(
                {
                    "source": {
                        "type": "fabric-onelake",
                        "config": {
                            "credential": {
                                "authentication_method": "service_principal",
                                "client_id": "test-client",
                                "client_secret": "test-secret",
                                "tenant_id": "test-tenant",
                            },
                        },
                    },
                    "sink": {
                        "type": "file",
                        "config": {"filename": output_file},
                    },
                }
            )

            pipeline.run()
            pipeline.raise_from_status()

            golden_path = (
                Path(__file__).parent
                / "golden"
                / "test_fabric_onelake_lakehouse_with_views_golden.json"
            )
            mce_helpers.check_golden_file(
                pytestconfig,
                output_path=output_file,
                golden_path=str(golden_path),
            )

    finally:
        Path(output_file).unlink(missing_ok=True)


@time_machine.travel(FROZEN_TIME, tick=False)
@pytest.mark.integration
def test_fabric_onelake_warehouse_with_views(pytestconfig: pytest.Config) -> None:
    """View extraction works on warehouses, not just lakehouses.

    Mirrors test_fabric_onelake_lakehouse_with_views but exercises the warehouse
    code path (`_process_warehouse` -> `_process_item_views`) to guard against
    regressions where view discovery is wired up for lakehouses only.
    """
    view = FabricView(
        name="v_total_orders",
        schema_name="dbo",
        item_id="wh-789",
        workspace_id="ws-123",
        view_definition=(
            "SELECT order_id, SUM(amount) AS total FROM dbo.orders GROUP BY order_id"
        ),
    )
    schema_map = {
        ("dbo", "v_total_orders"): [
            FabricColumn(name="order_id", data_type="int", is_nullable=False),
            FabricColumn(name="total", data_type="decimal", is_nullable=True),
        ],
    }

    mock_schema_client = MagicMock()
    mock_schema_client.get_all_views.return_value = [view]

    with tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete=False) as tmp:
        output_file = tmp.name

    try:
        with (
            patch.object(
                OneLakeClient,
                "list_workspaces",
                return_value=[FabricWorkspace(id="ws-123", name="Test Workspace")],
            ),
            patch.object(OneLakeClient, "list_lakehouses", return_value=[]),
            patch.object(
                OneLakeClient,
                "list_warehouses",
                return_value=[
                    FabricWarehouse(
                        id="wh-789",
                        name="Test Warehouse",
                        workspace_id="ws-123",
                        type="Warehouse",
                    )
                ],
            ),
            patch.object(OneLakeClient, "list_warehouse_tables", return_value=[]),
            patch.object(
                FabricOneLakeSource,
                "_create_schema_client",
                return_value=mock_schema_client,
            ),
            patch.object(
                FabricOneLakeSource,
                "_fetch_schema_map",
                return_value=schema_map,
            ),
        ):
            pipeline = Pipeline.create(
                {
                    "source": {
                        "type": "fabric-onelake",
                        "config": {
                            "credential": {
                                "authentication_method": "service_principal",
                                "client_id": "test-client",
                                "client_secret": "test-secret",
                                "tenant_id": "test-tenant",
                            },
                        },
                    },
                    "sink": {
                        "type": "file",
                        "config": {"filename": output_file},
                    },
                }
            )

            pipeline.run()
            pipeline.raise_from_status()

            golden_path = (
                Path(__file__).parent
                / "golden"
                / "test_fabric_onelake_warehouse_with_views_golden.json"
            )
            mce_helpers.check_golden_file(
                pytestconfig,
                output_path=output_file,
                golden_path=str(golden_path),
            )

    finally:
        Path(output_file).unlink(missing_ok=True)


@time_machine.travel(FROZEN_TIME, tick=False)
@pytest.mark.integration
def test_fabric_onelake_with_usage_statistics(pytestconfig: pytest.Config) -> None:
    """Usage extraction emits datasetUsageStatistics for queried tables.

    Patches `stream_usage_history` to yield a small set of queryinsights rows
    (a SELECT against `customers`) and verifies the SQL aggregator drains
    `datasetUsageStatistics` aspects through the pipeline. The query's
    `default_db` matches the URN scheme `<workspace_id>.<item_id>` so the
    parser resolves `dbo.customers` to the same dataset URN we emit.
    """
    table = FabricTable(
        name="customers",
        schema_name="dbo",
        item_id="lh-456",
        workspace_id="ws-123",
    )
    schema_map = {
        ("dbo", "customers"): [
            FabricColumn(name="customer_id", data_type="int", is_nullable=False),
            FabricColumn(name="email", data_type="varchar", is_nullable=True),
        ],
    }

    # Pick a timestamp comfortably inside the default usage window
    # (default end_time = FROZEN_TIME, default start_time = FROZEN_TIME - 1 day floored to UTC midnight).
    query_ts = FROZEN_TIME - timedelta(hours=2)
    usage_rows = [
        FabricQueryInsightsRow(
            start_time=query_ts,
            statement_type="SELECT",
            login_name="alice@example.com",
            row_count=42,
            status="Succeeded",
            command="SELECT customer_id, email FROM dbo.customers WHERE customer_id > 0",
        ),
    ]

    mock_schema_client = MagicMock()
    mock_schema_client.get_all_views.return_value = []
    mock_schema_client.stream_usage_history.return_value = iter(usage_rows)

    with tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete=False) as tmp:
        output_file = tmp.name

    try:
        with (
            patch.object(
                OneLakeClient,
                "list_workspaces",
                return_value=[FabricWorkspace(id="ws-123", name="Test Workspace")],
            ),
            patch.object(
                OneLakeClient,
                "list_lakehouses",
                return_value=[
                    FabricLakehouse(
                        id="lh-456",
                        name="Test Lakehouse",
                        workspace_id="ws-123",
                        type="Lakehouse",
                    )
                ],
            ),
            patch.object(OneLakeClient, "list_warehouses", return_value=[]),
            patch.object(
                OneLakeClient,
                "list_lakehouse_tables",
                return_value=[table],
            ),
            patch.object(
                FabricOneLakeSource,
                "_create_schema_client",
                return_value=mock_schema_client,
            ),
            patch.object(
                FabricOneLakeSource,
                "_fetch_schema_map",
                return_value=schema_map,
            ),
        ):
            pipeline = Pipeline.create(
                {
                    "source": {
                        "type": "fabric-onelake",
                        "config": {
                            "credential": {
                                "authentication_method": "service_principal",
                                "client_id": "test-client",
                                "client_secret": "test-secret",
                                "tenant_id": "test-tenant",
                            },
                            "usage": {
                                "include_usage_statistics": True,
                                "include_operational_stats": True,
                            },
                        },
                    },
                    "sink": {
                        "type": "file",
                        "config": {"filename": output_file},
                    },
                }
            )

            pipeline.run()
            pipeline.raise_from_status()

            assert isinstance(pipeline.source, FabricOneLakeSource)
            assert pipeline.source.report.num_usage_queries_fetched == 1
            assert mock_schema_client.stream_usage_history.called

            golden_path = (
                Path(__file__).parent
                / "golden"
                / "test_fabric_onelake_with_usage_statistics_golden.json"
            )
            mce_helpers.check_golden_file(
                pytestconfig,
                output_path=output_file,
                golden_path=str(golden_path),
            )

    finally:
        Path(output_file).unlink(missing_ok=True)


@time_machine.travel(FROZEN_TIME, tick=False)
@pytest.mark.integration
def test_fabric_onelake_dml_emits_operation_aspect() -> None:
    """A DML query (INSERT) should produce an `operation` aspect for the target table."""
    table = FabricTable(
        name="customers",
        schema_name="dbo",
        item_id="lh-456",
        workspace_id="ws-123",
    )
    schema_map = {
        ("dbo", "customers"): [
            FabricColumn(name="customer_id", data_type="int", is_nullable=False),
            FabricColumn(name="email", data_type="varchar", is_nullable=True),
        ],
    }

    query_ts = FROZEN_TIME - timedelta(hours=2)
    usage_rows = [
        FabricQueryInsightsRow(
            start_time=query_ts,
            statement_type="INSERT",
            login_name="alice@example.com",
            row_count=1,
            status="Succeeded",
            command=(
                "INSERT INTO dbo.customers (customer_id, email) "
                "VALUES (1, 'foo@bar.com')"
            ),
        ),
    ]

    mock_schema_client = MagicMock()
    mock_schema_client.get_all_views.return_value = []
    mock_schema_client.stream_usage_history.return_value = iter(usage_rows)

    with tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete=False) as tmp:
        output_file = tmp.name

    try:
        with (
            patch.object(
                OneLakeClient,
                "list_workspaces",
                return_value=[FabricWorkspace(id="ws-123", name="Test Workspace")],
            ),
            patch.object(
                OneLakeClient,
                "list_lakehouses",
                return_value=[
                    FabricLakehouse(
                        id="lh-456",
                        name="Test Lakehouse",
                        workspace_id="ws-123",
                        type="Lakehouse",
                    )
                ],
            ),
            patch.object(OneLakeClient, "list_warehouses", return_value=[]),
            patch.object(
                OneLakeClient,
                "list_lakehouse_tables",
                return_value=[table],
            ),
            patch.object(
                FabricOneLakeSource,
                "_create_schema_client",
                return_value=mock_schema_client,
            ),
            patch.object(
                FabricOneLakeSource,
                "_fetch_schema_map",
                return_value=schema_map,
            ),
        ):
            pipeline = Pipeline.create(
                {
                    "source": {
                        "type": "fabric-onelake",
                        "config": {
                            "credential": {
                                "authentication_method": "service_principal",
                                "client_id": "test-client",
                                "client_secret": "test-secret",
                                "tenant_id": "test-tenant",
                            },
                            "usage": {
                                "include_usage_statistics": True,
                                "include_operational_stats": True,
                            },
                        },
                    },
                    "sink": {
                        "type": "file",
                        "config": {"filename": output_file},
                    },
                }
            )

            pipeline.run()
            pipeline.raise_from_status()

            with Path(output_file).open() as f:
                events = json.load(f)

            operation_events = [
                event for event in events if event.get("aspectName") == "operation"
            ]
            assert operation_events, (
                "Expected at least one `operation` aspect for the INSERT query; "
                "got none. This means the generate_operations path is not "
                "actually wired up for DML queries."
            )
            # Operation must target the customers dataset (parser resolves
            # `dbo.customers` via default_db=<workspace>.<item> and default_schema=dbo).
            target_urns = {event.get("entityUrn") for event in operation_events}
            assert any("customers" in (urn or "") for urn in target_urns), (
                f"Operation aspects emitted but none target the customers "
                f"dataset; got entityUrns={target_urns!r}"
            )

    finally:
        Path(output_file).unlink(missing_ok=True)


@time_machine.travel(FROZEN_TIME, tick=False)
@pytest.mark.integration
def test_fabric_onelake_schema_pattern_filters_schemas() -> None:
    """Schema pattern should exclude tables and schema containers for denied schemas."""
    with tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete=False) as tmp:
        output_file = tmp.name

    try:
        with (
            patch.object(
                OneLakeClient,
                "list_workspaces",
                return_value=[FabricWorkspace(id="ws-123", name="Test Workspace")],
            ),
            patch.object(
                OneLakeClient,
                "list_lakehouses",
                return_value=[
                    FabricLakehouse(
                        id="lh-456",
                        name="Test Lakehouse",
                        workspace_id="ws-123",
                        type="Lakehouse",
                    )
                ],
            ),
            patch.object(OneLakeClient, "list_warehouses", return_value=[]),
            patch.object(
                OneLakeClient,
                "list_lakehouse_tables",
                return_value=[
                    FabricTable(
                        name="customers",
                        schema_name="dbo",
                        item_id="lh-456",
                        workspace_id="ws-123",
                    ),
                    FabricTable(
                        name="orders",
                        schema_name="dbo",
                        item_id="lh-456",
                        workspace_id="ws-123",
                    ),
                    FabricTable(
                        name="raw_events",
                        schema_name="staging",
                        item_id="lh-456",
                        workspace_id="ws-123",
                    ),
                    FabricTable(
                        name="raw_users",
                        schema_name="staging",
                        item_id="lh-456",
                        workspace_id="ws-123",
                    ),
                ],
            ),
        ):
            pipeline = Pipeline.create(
                {
                    "source": {
                        "type": "fabric-onelake",
                        "config": {
                            "credential": {
                                "authentication_method": "service_principal",
                                "client_id": "test-client",
                                "client_secret": "test-secret",
                                "tenant_id": "test-tenant",
                            },
                            "schema_pattern": {
                                "allow": ["^dbo$"],
                            },
                        },
                    },
                    "sink": {
                        "type": "file",
                        "config": {"filename": output_file},
                    },
                }
            )

            pipeline.run()
            pipeline.raise_from_status()

            with Path(output_file).open() as f:
                events = json.load(f)

            # Collect all entity URNs from emitted events
            dataset_urns = {
                event["entityUrn"]
                for event in events
                if event.get("entityType") == "dataset"
            }

            # dbo tables should be present
            assert any("dbo.customers" in urn for urn in dataset_urns), (
                f"Expected dbo.customers dataset; got {dataset_urns}"
            )
            assert any("dbo.orders" in urn for urn in dataset_urns), (
                f"Expected dbo.orders dataset; got {dataset_urns}"
            )

            # staging tables should be filtered out
            assert not any("staging" in urn for urn in dataset_urns), (
                f"staging tables should be excluded by schema_pattern; got {dataset_urns}"
            )

            # Verify no staging schema container was emitted
            schema_containers = [
                event
                for event in events
                if event.get("aspectName") == "containerProperties"
                and "staging" in event.get("aspect", {}).get("json", {}).get("name", "")
            ]
            assert not schema_containers, (
                "staging schema container should not be emitted when denied by schema_pattern"
            )

    finally:
        Path(output_file).unlink(missing_ok=True)


def _shortcut_schema_client(
    workspace: FabricWorkspace,
    item_id: str,
    item_type: str,
    item_display_name: str,
) -> MagicMock:
    columns = {
        "lh-origin": {
            ("sales", "orders"): [
                FabricColumn(name="OrderId", data_type="varchar", is_nullable=False),
                FabricColumn(name="Amount", data_type="decimal", is_nullable=True),
            ]
        },
        "lh-src": {
            ("dbo", "customers"): [
                FabricColumn(name="orderid", data_type="varchar", is_nullable=False),
                FabricColumn(name="amount", data_type="decimal", is_nullable=True),
                FabricColumn(name="note", data_type="varchar", is_nullable=True),
            ],
            ("dbo", "events"): [
                FabricColumn(name="id", data_type="varchar", is_nullable=False),
            ],
        },
    }
    schema_client = MagicMock()
    schema_client.get_all_table_columns.return_value = columns.get(item_id, {})
    return schema_client


def _shortcut_tables(
    workspace_id: str, lakehouse_id: str, **_: object
) -> list[FabricTable]:
    if lakehouse_id == "lh-origin":
        return [
            FabricTable(
                name="orders",
                schema_name="sales",
                item_id="lh-origin",
                workspace_id="ws-123",
            )
        ]
    if lakehouse_id == "lh-src":
        return [
            FabricTable(
                name="customers",
                schema_name="dbo",
                item_id="lh-src",
                workspace_id="ws-123",
            ),
            FabricTable(
                name="events",
                schema_name="dbo",
                item_id="lh-src",
                workspace_id="ws-123",
            ),
        ]
    return []


def _shortcut_payloads(workspace_id: str, lakehouse_id: str) -> list[dict]:
    if lakehouse_id != "lh-src":
        return []
    return [
        {
            "path": "Tables/dbo",
            "name": "customers",
            "target": {
                "type": "OneLake",
                "oneLake": {
                    "workspaceId": "ws-123",
                    "itemId": "lh-origin",
                    "path": "Tables/sales/orders",
                },
            },
        },
        {
            "path": "Tables/dbo",
            "name": "events",
            "target": {
                "type": "AdlsGen2",
                "adlsGen2": {
                    "location": "https://account.dfs.core.windows.net",
                    "subpath": "container/raw/events",
                },
            },
        },
    ]


@time_machine.travel(FROZEN_TIME, tick=False)
@pytest.mark.integration
def test_fabric_onelake_lakehouse_shortcuts(pytestconfig: pytest.Config) -> None:
    """OneLake shortcut lineage and an ADLS shortcut that stays a tag only."""
    with tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete=False) as tmp:
        output_file = tmp.name

    try:
        with (
            patch.object(
                OneLakeClient,
                "list_workspaces",
                return_value=[FabricWorkspace(id="ws-123", name="Test Workspace")],
            ),
            patch.object(
                OneLakeClient,
                "list_lakehouses",
                return_value=[
                    FabricLakehouse(
                        id="lh-origin",
                        name="Origin Lakehouse",
                        workspace_id="ws-123",
                        type="Lakehouse",
                    ),
                    FabricLakehouse(
                        id="lh-src",
                        name="Shortcut Lakehouse",
                        workspace_id="ws-123",
                        type="Lakehouse",
                    ),
                ],
            ),
            patch.object(OneLakeClient, "list_warehouses", return_value=[]),
            patch.object(
                OneLakeClient,
                "list_lakehouse_tables",
                side_effect=_shortcut_tables,
            ),
            patch.object(
                OneLakeClient,
                "list_shortcuts",
                side_effect=_shortcut_payloads,
            ),
            patch.object(
                OneLakeClient,
                "get_workspace_display_name",
                return_value="Test Workspace",
            ),
            patch.object(
                OneLakeClient,
                "get_item_display_name",
                return_value="Origin Lakehouse",
            ),
            patch.object(
                FabricOneLakeSource,
                "_create_schema_client",
                side_effect=_shortcut_schema_client,
            ),
        ):
            pipeline = Pipeline.create(
                {
                    "source": {
                        "type": "fabric-onelake",
                        "config": {
                            "credential": {
                                "authentication_method": "service_principal",
                                "client_id": "test-client",
                                "client_secret": "test-secret",
                                "tenant_id": "test-tenant",
                            },
                            "extract_views": False,
                            "usage": {"include_usage_statistics": False},
                            "shortcuts": {"include_lineage": True},
                        },
                    },
                    "sink": {
                        "type": "file",
                        "config": {"filename": output_file},
                    },
                }
            )

            pipeline.run()
            pipeline.raise_from_status()

            golden_path = (
                Path(__file__).parent
                / "golden"
                / "test_fabric_onelake_lakehouse_shortcuts_golden.json"
            )
            mce_helpers.check_golden_file(
                pytestconfig,
                output_path=output_file,
                golden_path=str(golden_path),
            )

    finally:
        Path(output_file).unlink(missing_ok=True)


def _sql_server_profile() -> DatasetProfileClass:
    """Profile shape emitted by the SQL Server profiler for a full table."""
    return DatasetProfileClass(
        timestampMillis=int(FROZEN_TIME.timestamp() * 1000),
        rowCount=5,
        columnCount=2,
        partitionSpec=PartitionSpecClass(
            type=PartitionTypeClass.FULL_TABLE,
            partition="FULL_TABLE_SNAPSHOT",
        ),
        fieldProfiles=[
            DatasetFieldProfileClass(
                fieldPath="id",
                uniqueCount=5,
                uniqueProportion=1.0,
                nullCount=0,
                nullProportion=0.0,
                min="1",
                max="5",
                mean="3.0",
                median="3.0",
                stdev="1.5811388300841898",
                sampleValues=["1", "2", "3", "4", "5"],
            ),
            DatasetFieldProfileClass(
                fieldPath="name",
                uniqueCount=5,
                uniqueProportion=1.0,
                nullCount=0,
                nullProportion=0.0,
                sampleValues=["a", "b", "c", "d", "e"],
            ),
        ],
    )


class _SqlServerProfiler:
    """Stand-in for SQLAlchemyProfiler. Fabric selects it with platform mssql."""

    def __init__(
        self,
        conn: object,
        report: object,
        config: object,
        platform: str,
        env: str = "PROD",
        field_path_transform: object = None,
    ) -> None:
        self.platform = platform
        self.env = env

    def generate_profiles(
        self,
        requests: list,
        max_workers: int,
        platform: str | None = None,
        profiler_args: object = None,
    ) -> Iterator[Tuple[object, DatasetProfileClass]]:
        assert self.platform == "mssql"
        assert platform == "mssql"
        yield requests[0], _sql_server_profile()


@time_machine.travel(FROZEN_TIME, tick=False)
@pytest.mark.integration
def test_fabric_onelake_lakehouse_profiling(pytestconfig: pytest.Config) -> None:
    """A profiled lakehouse table gets the SQL Server profiler's datasetProfile."""
    schema_client = MagicMock()
    schema_client.get_all_table_columns.return_value = {
        ("dbo", "orders"): [
            FabricColumn(name="id", data_type="int", is_nullable=False),
            FabricColumn(name="name", data_type="varchar", is_nullable=True),
        ]
    }
    schema_client.get_engine.return_value = MagicMock()

    with tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete=False) as tmp:
        output_file = tmp.name

    try:
        with (
            patch.object(
                OneLakeClient,
                "list_workspaces",
                return_value=[FabricWorkspace(id="ws-123", name="Test Workspace")],
            ),
            patch.object(
                OneLakeClient,
                "list_lakehouses",
                return_value=[
                    FabricLakehouse(
                        id="lh-456",
                        name="Test Lakehouse",
                        workspace_id="ws-123",
                        type="Lakehouse",
                    )
                ],
            ),
            patch.object(OneLakeClient, "list_warehouses", return_value=[]),
            patch.object(OneLakeClient, "list_shortcuts", return_value=[]),
            patch.object(
                OneLakeClient,
                "list_lakehouse_tables",
                return_value=[
                    FabricTable(
                        name="orders",
                        schema_name="dbo",
                        item_id="lh-456",
                        workspace_id="ws-123",
                    )
                ],
            ),
            patch.object(
                FabricOneLakeSource,
                "_create_schema_client",
                return_value=schema_client,
            ),
            patch(
                "datahub.ingestion.source.sqlalchemy_profiler.sqlalchemy_profiler.SQLAlchemyProfiler",
                _SqlServerProfiler,
            ),
        ):
            pipeline = Pipeline.create(
                {
                    "source": {
                        "type": "fabric-onelake",
                        "config": {
                            "credential": {
                                "authentication_method": "service_principal",
                                "client_id": "test-client",
                                "client_secret": "test-secret",
                                "tenant_id": "test-tenant",
                            },
                            "extract_views": False,
                            "usage": {"include_usage_statistics": False},
                            "profiling": {"enabled": True},
                        },
                    },
                    "sink": {
                        "type": "file",
                        "config": {"filename": output_file},
                    },
                }
            )

            pipeline.run()
            pipeline.raise_from_status()

            golden_path = (
                Path(__file__).parent
                / "golden"
                / "test_fabric_onelake_lakehouse_profiling_golden.json"
            )
            mce_helpers.check_golden_file(
                pytestconfig,
                output_path=output_file,
                golden_path=str(golden_path),
            )

    finally:
        Path(output_file).unlink(missing_ok=True)
