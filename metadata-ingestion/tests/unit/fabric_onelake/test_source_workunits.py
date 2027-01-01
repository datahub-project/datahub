"""FabricOneLakeSource end to end over the fake OneLake tenant: which
containers and tables one ingestion emits, and how a failing Fabric call
degrades to a warning or a failure instead of aborting the run."""

from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple, Union
from unittest.mock import create_autospec, patch

import pytest

from datahub.emitter.mce_builder import make_dataset_urn
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.control_workunit import SourceWorkUnit
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.run.pipeline import Pipeline
from datahub.ingestion.source.fabric.onelake.report import FabricOneLakeSourceReport
from datahub.ingestion.source.fabric.onelake.source import (
    FabricOneLakeSource,
    LakehouseSchemaKey,
    WarehouseSchemaKey,
)
from datahub.metadata.schema_classes import StatusClass
from datahub.sdk.container import Container
from datahub.sdk.dataset import Dataset
from datahub.sdk.entity import Entity
from datahub.sql_parsing.sql_parsing_aggregator import SqlParsingAggregator
from tests.unit.conftest import log_titles
from tests.unit.fabric_onelake.conftest import (
    LH_ID,
    REST_ONLY,
    WH_ID,
    WS,
    FakeOneLakeClient,
    OneLakeSourceFactory,
)

Emitted = Union[SourceWorkUnit, Entity]

# One workspace, one lakehouse, one warehouse: the duplicates the fake serves
# exist for the probe's name-resolution tests.
_ONE_OF_EACH = {
    "workspace_pattern": {"deny": ["^hr-ws$"]},
    "lakehouse_pattern": {"deny": ["^shared_name$"]},
    "warehouse_pattern": {"deny": ["^shared_name$"]},
}


def _ingest(
    make_onelake_source: OneLakeSourceFactory,
    client: FakeOneLakeClient,
    **recipe: Any,
) -> Tuple[FabricOneLakeSource, List[Emitted]]:
    source = make_onelake_source(client, **{**REST_ONLY, **recipe})
    return source, list(source.get_workunits_internal())


def _containers(emitted: List[Emitted]) -> List[Container]:
    return [e for e in emitted if isinstance(e, Container)]


def _datasets(emitted: List[Emitted]) -> List[Dataset]:
    return [e for e in emitted if isinstance(e, Dataset)]


def test_workspace_items_and_tables_are_emitted_under_their_containers(
    make_onelake_source: OneLakeSourceFactory,
) -> None:
    client = FakeOneLakeClient()
    source, emitted = _ingest(make_onelake_source, client, **_ONE_OF_EACH)

    containers = {c.display_name for c in _containers(emitted)}
    # Workspace, lakehouse, warehouse and one schema container per schema;
    # the schemas-disabled lakehouse table files under dbo.
    assert containers == {WS.name, "lh_main", "wh_main", "dbo", "finance", "staging"}
    datasets = {d.display_name: str(d.urn) for d in _datasets(emitted)}
    assert set(datasets) == {"orders", "refunds", "tmp_load", "facts"}
    assert f"{WS.id}.{LH_ID}.dbo.orders" in datasets["orders"]
    assert f"{WS.id}.{WH_ID}.dbo.facts" in datasets["facts"]

    # Each table sits under its schema container, which sits under its item.
    by_urn = {str(c.urn): c for c in _containers(emitted)}
    placement: Dict[Optional[str], Tuple[str, str]] = {}
    for dataset in _datasets(emitted):
        schema = by_urn[str(dataset.parent_container)]
        item = by_urn[str(schema.parent_container)]
        placement[dataset.display_name] = (schema.display_name, item.display_name)
    assert placement == {
        "orders": ("dbo", "lh_main"),
        "refunds": ("finance", "lh_main"),
        "tmp_load": ("staging", "lh_main"),
        "facts": ("dbo", "wh_main"),
    }

    assert list(source.report.filtered_workspaces) == ["hr-ws"]
    assert list(source.report.filtered_lakehouses) == ["shared_name"]
    assert list(source.report.filtered_warehouses) == ["shared_name"]
    assert source.report.tables_scanned == 4
    assert not source.report.warnings
    assert "lakehouse_tables" in client.calls and "warehouse_tables" in client.calls


def test_without_schema_containers_tables_sit_directly_under_their_item(
    make_onelake_source: OneLakeSourceFactory,
) -> None:
    _, emitted = _ingest(
        make_onelake_source,
        FakeOneLakeClient(),
        extract_schemas=False,
        extract_warehouses=False,
        workspace_pattern={"deny": ["^hr-ws$"]},
        lakehouse_pattern={"deny": ["^shared_name$"]},
    )

    assert {c.display_name for c in _containers(emitted)} == {WS.name, "lh_main"}
    lakehouse = next(c for c in _containers(emitted) if c.display_name == "lh_main")
    for dataset in _datasets(emitted):
        assert dataset.parent_container == lakehouse.urn


def test_workspace_listing_failure_is_a_failure(
    make_onelake_source: OneLakeSourceFactory,
) -> None:
    """Without the workspace listing nothing can be ingested, so this is the
    one Fabric read whose failure fails the run rather than warning."""
    client = FakeOneLakeClient()
    client.workspaces_error = RuntimeError("401")
    source, emitted = _ingest(make_onelake_source, client)

    assert _containers(emitted) == [] and _datasets(emitted) == []
    assert "Failed to List Workspaces" in log_titles(source.report.failures)


def test_lakehouse_listing_failure_still_processes_warehouses(
    make_onelake_source: OneLakeSourceFactory,
) -> None:
    client = FakeOneLakeClient()
    client.lakehouses_error = RuntimeError("403")
    source, emitted = _ingest(
        make_onelake_source, client, workspace_pattern={"deny": ["^hr-ws$"]}
    )

    assert {d.display_name for d in _datasets(emitted)} == {"facts"}
    assert "Failed to List Lakehouses" in log_titles(source.report.warnings)
    assert not source.report.failures


def test_warehouse_listing_failure_is_a_warning(
    make_onelake_source: OneLakeSourceFactory,
) -> None:
    client = FakeOneLakeClient()
    with patch.object(client, "list_warehouses", side_effect=RuntimeError("403")):
        source, emitted = _ingest(
            make_onelake_source, client, workspace_pattern={"deny": ["^hr-ws$"]}
        )

    assert "facts" not in {d.display_name for d in _datasets(emitted)}
    assert source.report.lakehouses_scanned == 2
    assert "Failed to List Warehouses" in log_titles(source.report.warnings)
    assert not source.report.failures


def test_table_listing_failure_is_a_warning_for_that_item_only(
    make_onelake_source: OneLakeSourceFactory,
) -> None:
    client = FakeOneLakeClient()
    with patch.object(client, "list_lakehouse_tables", side_effect=RuntimeError("500")):
        source, emitted = _ingest(make_onelake_source, client, **_ONE_OF_EACH)

    assert {d.display_name for d in _datasets(emitted)} == {"facts"}
    assert "Failed to Process Tables" in log_titles(source.report.warnings)
    assert not source.report.failures


def test_aggregator_output_is_emitted_after_the_catalog(
    make_onelake_source: OneLakeSourceFactory,
) -> None:
    """Lineage and usage are generated once every view definition and query
    has been registered, so they have to come last."""
    source = make_onelake_source(FakeOneLakeClient(), **REST_ONLY, **_ONE_OF_EACH)
    aggregator = create_autospec(SqlParsingAggregator, instance=True)
    mcp = MetadataChangeProposalWrapper(
        entityUrn="urn:li:dataset:(urn:li:dataPlatform:fabric-onelake,x,PROD)",
        aspect=StatusClass(removed=False),
    )
    aggregator.gen_metadata.return_value = [mcp]
    source.aggregator = aggregator

    emitted = list(source.get_workunits_internal())

    assert {d.display_name for d in _datasets(emitted[:-1])} == {
        "orders",
        "refunds",
        "tmp_load",
        "facts",
    }
    assert isinstance(emitted[-1], MetadataWorkUnit)
    assert emitted[-1].metadata is mcp
    assert not source.report.failures


def test_aggregator_failure_is_a_failure_not_a_crash(
    make_onelake_source: OneLakeSourceFactory,
) -> None:
    source = make_onelake_source(
        FakeOneLakeClient(),
        **REST_ONLY,
        extract_lakehouses=False,
        extract_warehouses=False,
    )
    aggregator = create_autospec(SqlParsingAggregator, instance=True)
    aggregator.gen_metadata.side_effect = RuntimeError("parse state corrupt")
    source.aggregator = aggregator

    list(source.get_workunits_internal())

    assert "Failed to Generate Lineage / Usage" in log_titles(source.report.failures)


def _schema_urn(item_id: str, schema_name: str) -> str:
    item: Dict[str, Any] = {
        "platform": "fabric-onelake",
        "env": "PROD",
        "workspace_id": WS.id,
        "schema_name": schema_name,
    }
    if item_id == LH_ID:
        return LakehouseSchemaKey(lakehouse_id=item_id, **item).as_urn()
    return WarehouseSchemaKey(warehouse_id=item_id, **item).as_urn()


def _table_urn(item_id: str, name: str) -> str:
    return make_dataset_urn("fabric-onelake", f"{WS.id}.{item_id}.{name}", "PROD")


@pytest.mark.parametrize(
    ("unlistable", "emptied", "emptied_item", "emptied_tables"),
    [
        ("list_lakehouse_tables", "list_warehouse_tables", WH_ID, ["dbo.facts"]),
        (
            "list_warehouse_tables",
            "list_lakehouse_tables",
            LH_ID,
            ["dbo.orders", "finance.refunds", "staging.tmp_load"],
        ),
    ],
)
def test_an_item_whose_tables_cannot_be_listed_survives_stale_removal(
    tmp_path: Path,
    unlistable: str,
    emptied: str,
    emptied_item: str,
    emptied_tables: List[str],
) -> None:
    client = FakeOneLakeClient()

    def run() -> FabricOneLakeSourceReport:
        with patch(
            "datahub.ingestion.source.fabric.onelake.source.OneLakeClient",
            return_value=client,
        ):
            pipeline = Pipeline.create(
                {
                    "pipeline_name": "fabric-onelake-test",
                    "source": {
                        "type": "fabric-onelake",
                        "config": {
                            **REST_ONLY,
                            **_ONE_OF_EACH,
                            "stateful_ingestion": {
                                "enabled": True,
                                "fail_safe_threshold": 100,
                                "state_provider": {
                                    "type": "file",
                                    "config": {"filename": str(tmp_path / "state")},
                                },
                            },
                        },
                    },
                    "sink": {
                        "type": "file",
                        "config": {"filename": str(tmp_path / "out.json")},
                    },
                }
            )
        pipeline.run()
        pipeline.raise_from_status()
        report = pipeline.source.get_report()
        assert isinstance(report, FabricOneLakeSourceReport)
        return report

    run()
    with (
        patch.object(client, unlistable, side_effect=RuntimeError("500")),
        patch.object(client, emptied, return_value=iter([])),
    ):
        report = run()

    assert "Failed to Process Tables" in log_titles(report.warnings)
    # The emptied item loses its tables and schemas; the other loses nothing.
    assert set(report.soft_deleted_stale_entities) == {
        *(_table_urn(emptied_item, table) for table in emptied_tables),
        *(_schema_urn(emptied_item, table.split(".")[0]) for table in emptied_tables),
    }
