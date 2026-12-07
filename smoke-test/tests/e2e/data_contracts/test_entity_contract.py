"""The contract a dataset is shown with, read through GraphQL against a live GMS,
whose relationship index keeps a soft-deleted contract's ContractFor edge."""

from typing import Any, List

import pytest

from datahub.emitter.mce_builder import make_dataset_urn
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.graph.client import DataHubGraph
from datahub.metadata.schema_classes import (
    DataContractPropertiesClass,
    DataContractStateClass,
    DataContractStatusClass,
    StatusClass,
)
from tests.e2e.utils import delete_urn, execute_graphql, unique_suffix, with_test_retry
from utilities.consistency_utils import wait_for_writes_to_sync
from utilities.domains import Domain

pytestmark = pytest.mark.domain(Domain.OBSERVE)

_CONTRACT_QUERY = """
query datasetContract($urn: String!) {
  dataset(urn: $urn) {
    contract {
      urn
    }
  }
}
"""


def _emit_contract(graph_client: DataHubGraph, urn: str, dataset_urn: str) -> None:
    graph_client.emit(
        MetadataChangeProposalWrapper(
            entityUrn=urn, aspect=DataContractPropertiesClass(entity=dataset_urn)
        )
    )
    graph_client.emit(
        MetadataChangeProposalWrapper(
            entityUrn=urn,
            aspect=DataContractStatusClass(state=DataContractStateClass.ACTIVE),
        )
    )


@with_test_retry()
def _assert_shown_contract(auth_session: Any, dataset_urn: str, expected: str) -> None:
    dataset = execute_graphql(auth_session, _CONTRACT_QUERY, {"urn": dataset_urn})[
        "data"
    ]["dataset"]
    assert dataset["contract"] == {"urn": expected}


def test_soft_deleted_contract_does_not_hide_its_replacement(
    auth_session: Any, graph_client: DataHubGraph
) -> None:
    suffix = unique_suffix()
    dataset_urn = make_dataset_urn("postgres", f"contract_db_{suffix}.public.orders")
    old = f"urn:li:dataContract:smoke-old-{suffix}"
    new = f"urn:li:dataContract:smoke-new-{suffix}"
    cleanup: List[str] = [old, new, dataset_urn]
    try:
        graph_client.emit(
            MetadataChangeProposalWrapper(
                entityUrn=dataset_urn, aspect=StatusClass(removed=False)
            )
        )
        _emit_contract(graph_client, old, dataset_urn)
        wait_for_writes_to_sync()
        _assert_shown_contract(auth_session, dataset_urn, old)

        # The old contract is replaced: soft-deleted, its ContractFor edge kept.
        graph_client.emit(
            MetadataChangeProposalWrapper(
                entityUrn=old, aspect=StatusClass(removed=True)
            )
        )
        _emit_contract(graph_client, new, dataset_urn)
        wait_for_writes_to_sync()
        _assert_shown_contract(auth_session, dataset_urn, new)

        # With only soft-deleted contracts, the dataset shows none.
        graph_client.emit(
            MetadataChangeProposalWrapper(
                entityUrn=new, aspect=StatusClass(removed=True)
            )
        )
        wait_for_writes_to_sync()
        dataset = execute_graphql(auth_session, _CONTRACT_QUERY, {"urn": dataset_urn})[
            "data"
        ]["dataset"]
        assert dataset["contract"] is None
    finally:
        for urn in cleanup:
            delete_urn(graph_client, urn)
