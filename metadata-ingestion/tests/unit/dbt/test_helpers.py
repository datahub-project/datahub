from datetime import datetime, timezone
from typing import Iterable, List, Optional, Set, Tuple
from unittest import mock

from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.dbt.dbt_tests import (
    DBTFreshnessCriteria,
    DBTFreshnessInfo,
)
from datahub.ingestion.source.state.checkpoint import Checkpoint
from datahub.ingestion.source.state.entity_removal_state import GenericCheckpointState
from datahub.ingestion.source.state.stale_entity_removal_handler import (
    StaleEntityRemovalHandler,
)
from datahub.ingestion.source.state.stateful_ingestion_base import (
    StatefulIngestionSourceBase,
)
from datahub.metadata.schema_classes import StatusClass


def run_stateful_dbt_source(
    source: StatefulIngestionSourceBase,
    previous: Optional[Checkpoint[GenericCheckpointState]],
) -> Tuple[List[MetadataWorkUnit], Checkpoint[GenericCheckpointState]]:
    with mock.patch.object(
        source.state_provider, "get_last_checkpoint", return_value=previous
    ):
        workunits = list(source.get_workunits())
    checkpoint = source.state_provider.get_current_checkpoint(
        StaleEntityRemovalHandler.compute_job_id("dbt")
    )
    assert checkpoint is not None
    assert isinstance(checkpoint.state, GenericCheckpointState)
    return workunits, checkpoint


def soft_deleted_urns(workunits: Iterable[MetadataWorkUnit]) -> Set[str]:
    return {
        wu.get_urn()
        for wu in workunits
        if isinstance(wu.metadata, MetadataChangeProposalWrapper)
        and isinstance(wu.metadata.aspect, StatusClass)
        and wu.metadata.aspect.removed
    }


def create_mock_dbt_node(table_name: str) -> mock.Mock:
    """Helper to create a mock DBTNode with a name attribute."""
    node = mock.Mock()
    node.name = table_name
    return node


def make_freshness_info() -> DBTFreshnessInfo:
    return DBTFreshnessInfo(
        invocation_id="test-123",
        status="pass",
        max_loaded_at=datetime(2026, 1, 13, 10, 0, 0, tzinfo=timezone.utc),
        snapshotted_at=datetime(2026, 1, 13, 12, 0, 0, tzinfo=timezone.utc),
        max_loaded_at_time_ago_in_s=7200.0,
        warn_after=DBTFreshnessCriteria(count=12, period="hour"),
        error_after=None,
    )
