"""Hard-deleting a dataset deletes its schemaField entities. Needs
DATAHUB_HARD_DELETE_DELETE_COLUMNS_ENABLED on (smoke-test/env/gms.env sets it; off by default)."""

import logging
from typing import List

import pytest

import datahub.metadata.schema_classes as models
from datahub.emitter.mce_builder import make_schema_field_urn
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from tests.e2e.utils import (
    delete_urn,
    unique_dataset_urn,
    wait_for_writes_to_sync,
    with_test_retry,
)
from utilities.domains import Domain

logger = logging.getLogger(__name__)

pytestmark = pytest.mark.domain(Domain.CATALOG)

FIELD_PATHS = ["col_a", "col_b"]


def _schema_metadata() -> models.SchemaMetadataClass:
    return models.SchemaMetadataClass(
        schemaName="my_schema",
        platformSchema=models.OtherSchemaClass(rawSchema=""),
        platform="urn:li:dataPlatform:kafka",
        version=0,
        hash="",
        fields=[
            models.SchemaFieldClass(
                fieldPath=path,
                nativeDataType="STRING",
                type=models.SchemaFieldDataTypeClass(type=models.StringTypeClass()),
            )
            for path in FIELD_PATHS
        ],
    )


def _ingest_dataset_with_schema_field_entities(
    graph_client, dataset_urn: str
) -> List[str]:
    """Creates a dataset with schemaMetadata plus a schemaField entity per column.

    The schemaField entities are written explicitly because the side effect that
    would create them from schemaMetadata is disabled by default.
    """
    field_urns = [make_schema_field_urn(dataset_urn, path) for path in FIELD_PATHS]
    graph_client.emit_mcps(
        [
            MetadataChangeProposalWrapper(
                entityUrn=dataset_urn, aspect=_schema_metadata()
            )
        ]
        + [
            MetadataChangeProposalWrapper(
                entityUrn=field_urn, aspect=models.StatusClass(removed=False)
            )
            for field_urn in field_urns
        ]
    )
    wait_for_writes_to_sync()
    return field_urns


@with_test_retry()
def _assert_all_exist(graph_client, urns: List[str]) -> None:
    assert all(graph_client.exists(urn) for urn in urns)


def test_hard_delete_dataset_removes_schema_field_entities(graph_client):
    dataset_urn = unique_dataset_urn("schema-field-hard-delete")
    other_dataset_urn = unique_dataset_urn("schema-field-hard-delete-other")
    field_urns: List[str] = []
    other_field_urns: List[str] = []
    try:
        field_urns = _ingest_dataset_with_schema_field_entities(
            graph_client, dataset_urn
        )
        other_field_urns = _ingest_dataset_with_schema_field_entities(
            graph_client, other_dataset_urn
        )
        _assert_all_exist(graph_client, field_urns)

        graph_client.hard_delete_entity(dataset_urn)
        wait_for_writes_to_sync()

        assert not graph_client.exists(dataset_urn)
        assert not any(graph_client.exists(urn) for urn in field_urns)
        assert all(graph_client.exists(urn) for urn in other_field_urns)
    finally:
        for urn in [dataset_urn, other_dataset_urn, *field_urns, *other_field_urns]:
            try:
                delete_urn(graph_client, urn)
            except Exception:
                logger.warning("cleanup failed for %s", urn, exc_info=True)
