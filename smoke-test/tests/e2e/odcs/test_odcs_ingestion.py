"""Ingest an ODCS v3.2 contract into a live GMS and read the result back.

The connector's integration tests use a file sink; this checks what only a
live GMS can: that the aspects are accepted, that the physical table is linked
to its logical model, that the contract's context is the logical dataset's AI
context, and that a re-run merges into AI context a user edited and clears the
context the contract drops.
"""

import logging
import pathlib
from typing import Any, Dict, List, Optional

import pytest

from datahub.emitter.mce_builder import make_dataset_urn, make_schema_field_urn
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.graph.client import DataHubGraph
from datahub.ingestion.run.pipeline import Pipeline
from datahub.ingestion.source.odcs.odcs_mapper import odcs_data_contract_urn
from datahub.ingestion.source.odcs.odcs_source import ODCSSourceReport
from datahub.metadata.schema_classes import (
    AiContextClass,
    DataContractPropertiesClass,
    DatasetPropertiesClass,
    DeprecationClass,
    LogicalParentClass,
    OtherSchemaClass,
    SchemaFieldClass,
    SchemaFieldDataTypeClass,
    SchemaMetadataClass,
    StatusClass,
    StringTypeClass,
)
from tests.e2e.utils import delete_urn, execute_graphql, unique_suffix, with_test_retry
from utilities.consistency_utils import wait_for_writes_to_sync
from utilities.domains import Domain

pytestmark = pytest.mark.domain(Domain.INGESTION)

logger = logging.getLogger(__name__)

_CONTRACT = """\
apiVersion: v3.2.0
kind: DataContract
id: {contract_id}
name: Smoke orders
version: 1.0.0
status: active
context: Use for order status reporting.
servers:
  - server: prod
    type: postgres
    host: pg.example.internal
    port: 5432
    database: {database}
    schema: public
schema:
  - name: orders
    physicalName: orders
    description: One row per order.
    properties:
      - name: order_id
        logicalType: string
        primaryKey: true
        required: true
        quality:
          - type: library
            metric: nullValues
            mustBe: 0
      - name: status
        logicalType: string
        enum:
          - value: open
          - value: shipped
        synonyms: {status_synonyms}
      - name: legacy_channel
        logicalType: string
        deprecated: true
      - name: avg_amount
        logicalType: number
        semanticType: measure
        transformLogic: AVG(amount)
"""

_ASSETS_QUERY = """
query odcsAssets($urn: String!) {
  dataset(urn: $urn) {
    contract { urn }
    assertions(start: 0, count: 20) { total assertions { urn } }
  }
}
"""


def _run_odcs(
    auth_session: Any,
    contract_file: pathlib.Path,
    extra_config: Optional[Dict[str, Any]] = None,
    pipeline_name: Optional[str] = None,
) -> ODCSSourceReport:
    pipeline = Pipeline.create(
        {
            **({"pipeline_name": pipeline_name} if pipeline_name else {}),
            "source": {
                "type": "odcs",
                "config": {"path": str(contract_file), **(extra_config or {})},
            },
            "sink": {
                "type": "datahub-rest",
                "config": {
                    "server": auth_session.gms_url(),
                    "token": auth_session.gms_token(),
                },
            },
        }
    )
    pipeline.run()
    pipeline.raise_from_status()
    wait_for_writes_to_sync()
    report = pipeline.source.get_report()
    assert isinstance(report, ODCSSourceReport)
    return report


def _seed_physical_table(graph_client: DataHubGraph, urn: str) -> None:
    fields = [
        SchemaFieldClass(
            fieldPath=name,
            type=SchemaFieldDataTypeClass(type=StringTypeClass()),
            nativeDataType="varchar",
        )
        for name in ("order_id", "status", "legacy_channel")
    ]
    for aspect in (
        DatasetPropertiesClass(name="orders"),
        SchemaMetadataClass(
            schemaName="orders",
            platform="urn:li:dataPlatform:postgres",
            version=0,
            hash="",
            platformSchema=OtherSchemaClass(rawSchema=""),
            fields=fields,
        ),
    ):
        graph_client.emit(MetadataChangeProposalWrapper(entityUrn=urn, aspect=aspect))
    wait_for_writes_to_sync()


@with_test_retry()
def _assets(auth_session: Any, logical_urn: str) -> Dict[str, Any]:
    dataset = execute_graphql(auth_session, _ASSETS_QUERY, {"urn": logical_urn})[
        "data"
    ]["dataset"]
    # nullValues rule + the schema-compliance assertion.
    assert dataset["assertions"]["total"] >= 2
    assert dataset["contract"] is not None
    return dataset


def test_odcs_v32_contract_end_to_end(
    auth_session: Any, graph_client: DataHubGraph, tmp_path: pathlib.Path
) -> None:
    suffix = unique_suffix()
    contract_id = f"smoke-odcs-{suffix}"
    database = f"smoke_db_{suffix}"
    physical_urn = make_dataset_urn("postgres", f"{database}.public.orders")
    logical_urn = make_dataset_urn("odcs", f"{contract_id}.orders")
    status_field = make_schema_field_urn(logical_urn, "status")
    contract_file = tmp_path / "orders.odcs.yaml"
    cleanup: List[str] = [physical_urn, logical_urn]
    try:
        _seed_physical_table(graph_client, physical_urn)
        contract_file.write_text(
            _CONTRACT.format(
                contract_id=contract_id,
                database=database,
                status_synonyms="[order state, lifecycle]",
            ),
            encoding="utf-8",
        )
        _run_odcs(auth_session, contract_file)

        properties = graph_client.get_aspect(logical_urn, DatasetPropertiesClass)
        assert properties is not None
        assert properties.customProperties["odcs.apiVersion"] == "v3.2.0"
        # The context is the logical dataset's AI context, stated by the
        # contract, not part of its description.
        assert "Guidance for AI and analysts" not in (properties.description or "")
        dataset_ai = graph_client.get_aspect(logical_urn, AiContextClass)
        assert dataset_ai is not None
        assert dataset_ai.instructions == "Use for order status reporting."
        assert dataset_ai.attribution is not None
        assert dataset_ai.attribution.source == odcs_data_contract_urn(logical_urn)
        schema = graph_client.get_aspect(logical_urn, SchemaMetadataClass)
        assert schema is not None
        # The measure stays in the logical schema, its derivation in the description.
        avg_amount = next(f for f in schema.fields if f.fieldPath == "avg_amount")
        assert "AVG(amount)" in (avg_amount.description or "")
        status = next(f for f in schema.fields if f.fieldPath == "status")
        assert "`shipped`" in (status.description or "")

        deprecation = graph_client.get_aspect(
            make_schema_field_urn(logical_urn, "legacy_channel"), DeprecationClass
        )
        assert deprecation is not None and deprecation.deprecated
        ai_context = graph_client.get_aspect(status_field, AiContextClass)
        assert ai_context is not None
        assert ai_context.synonyms == ["order state", "lifecycle"]

        parent = graph_client.get_aspect(physical_urn, LogicalParentClass)
        assert parent is not None and parent.parent is not None
        assert parent.parent.destinationUrn == logical_urn

        assets = _assets(auth_session, logical_urn)
        cleanup.append(assets["contract"]["urn"])
        cleanup.extend(a["urn"] for a in assets["assertions"]["assertions"])

        # A user adds instructions in DataHub; the contract then drops every
        # synonym and its context. The re-run clears the synonyms and keeps the
        # instructions, and clears the dataset's AI context without run state.
        ai_context.instructions = "Use for order status reporting."
        graph_client.emit(
            MetadataChangeProposalWrapper(entityUrn=status_field, aspect=ai_context)
        )
        wait_for_writes_to_sync()
        contract_file.write_text(
            _CONTRACT.format(
                contract_id=contract_id, database=database, status_synonyms="[]"
            ).replace("context: Use for order status reporting.\n", ""),
            encoding="utf-8",
        )
        _run_odcs(auth_session, contract_file)

        cleared = graph_client.get_aspect(logical_urn, AiContextClass)
        assert cleared is None or not cleared.instructions
        rerun = graph_client.get_aspect(status_field, AiContextClass)
        assert rerun is not None
        assert rerun.synonyms == []
        assert rerun.instructions == "Use for order status reporting."
    finally:
        _delete_quietly(graph_client, cleanup)


def _delete_quietly(graph_client: DataHubGraph, urns: List[str]) -> None:
    # Cleanup must not hide the test's own failure.
    for urn in urns:
        try:
            delete_urn(graph_client, urn)
        except Exception:
            logger.warning("cleanup failed for %s", urn, exc_info=True)


_ID_KEYED_CONTRACT = """\
apiVersion: v3.1.0
kind: DataContract
id: {contract_id}
version: 1.0.0
status: active
servers:
  - server: prod
    type: postgres
    host: pg.example.internal
    port: 5432
    database: {database}
    schema: public
schema:
  - name: orders
{entry_id}    physicalName: orders
    properties:
      - name: order_id
        logicalType: string
        quality:
          - id: order_id_no_nulls
            type: library
            metric: nullValues
            mustBe: 0
"""

_CONTRACT_QUERY = """
query tableContract($urn: String!) {
  dataset(urn: $urn) {
    contract { urn }
    assertions(start: 0, count: 20) { assertions { urn } }
  }
}
"""


@with_test_retry()
def _table_with_contract(
    auth_session: Any, physical_urn: str, contract_urn: str
) -> Dict[str, Any]:
    # The ContractFor index can lag the write.
    table = execute_graphql(auth_session, _CONTRACT_QUERY, {"urn": physical_urn})[
        "data"
    ]["dataset"]
    assert table["contract"] == {"urn": contract_urn}
    return table


def _removed(graph_client: DataHubGraph, urn: str) -> bool:
    status = graph_client.get_aspect(urn, StatusClass)
    return bool(status and status.removed)


def test_odcs_id_keyed_contract_on_the_physical_table(
    auth_session: Any, graph_client: DataHubGraph, tmp_path: pathlib.Path
) -> None:
    """With data_contract_urn: id and bind_to_physical_dataset, the contract
    goes on the physical table; when its schema entry gains an id and no other
    live contract is on the table, the new contract replaces the old-key one,
    which is soft-deleted in the same run; a hand-written contract on the table keeps ODCS from
    writing a second one without deleting its own. Checked against a live GMS,
    whose relationship index and checkpoints a file sink can't show."""
    suffix = unique_suffix()
    contract_id = f"smoke-odcs-id-{suffix}"
    database = f"smoke_id_db_{suffix}"
    physical_urn = make_dataset_urn("postgres", f"{database}.public.orders")
    name_keyed = f"urn:li:dataContract:{contract_id}/orders"
    id_keyed = f"urn:li:dataContract:{contract_id}/ord"
    hand_written = f"urn:li:dataContract:smoke-hand-written-{suffix}"
    contract_file = tmp_path / "orders.odcs.yaml"
    config = {
        "data_contract_urn": "id",
        "bind_to_physical_dataset": True,
        "stateful_ingestion": {
            "enabled": True,
            "remove_stale_metadata": True,
            "fail_safe_threshold": 100.0,
        },
    }
    logical_urn = make_dataset_urn("odcs", f"{contract_id}.orders")
    cleanup: List[str] = [
        physical_urn,
        logical_urn,
        name_keyed,
        id_keyed,
        hand_written,
    ]

    def run(entry_id: str = "") -> ODCSSourceReport:
        contract_file.write_text(
            _ID_KEYED_CONTRACT.format(
                contract_id=contract_id,
                database=database,
                entry_id=f"    id: {entry_id}\n" if entry_id else "",
            ),
            encoding="utf-8",
        )
        return _run_odcs(
            auth_session, contract_file, config, pipeline_name=f"odcs-smoke-{suffix}"
        )

    try:
        _seed_physical_table(graph_client, physical_urn)

        # Run 1: the contract and its assertions go on the physical table.
        run()
        properties = graph_client.get_aspect(name_keyed, DataContractPropertiesClass)
        assert properties is not None and properties.entity == physical_urn
        table = _table_with_contract(auth_session, physical_urn, name_keyed)
        cleanup.extend(a["urn"] for a in table["assertions"]["assertions"])

        # Run 2: the entry gains an id; with no other live contract on the
        # table, the new contract replaces the old-key one, which ODCS
        # soft-deletes in the same run.
        report = run("ord")
        assert report.data_contracts_skipped_existing_contract == 0
        properties = graph_client.get_aspect(id_keyed, DataContractPropertiesClass)
        assert properties is not None and properties.entity == physical_urn
        assert _removed(graph_client, name_keyed)
        _table_with_contract(auth_session, physical_urn, id_keyed)

        # Run 3: a hand-written contract appears on the table. ODCS writes no
        # second one and keeps its own.
        graph_client.emit(
            MetadataChangeProposalWrapper(
                entityUrn=hand_written,
                aspect=DataContractPropertiesClass(entity=physical_urn),
            )
        )
        wait_for_writes_to_sync()
        report = run("ord")
        assert report.data_contracts_skipped_existing_contract == 1
        assert not _removed(graph_client, id_keyed)
        assert not _removed(graph_client, hand_written)
    finally:
        _delete_quietly(graph_client, cleanup)
