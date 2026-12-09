from typing import FrozenSet, Optional

from datahub.ingestion.source.state.entity_removal_state import GenericCheckpointState
from datahub.ingestion.source.state.stale_entity_removal_handler import (
    StaleEntityRemovalHandler,
)
from datahub.ingestion.source.state.stateful_ingestion_base import (
    StateProviderWrapper,
)

_DATASET = "dataset"


class CatalogedFileKeeper:
    """Keeps files an earlier run cataloged in this run's stale-removal state when
    sampling leaves them out, so a file still in storage is never soft-deleted
    because a folder holds more than max_objects files."""

    def __init__(self, state_provider: Optional[StateProviderWrapper], platform: str):
        self.handler: Optional[StaleEntityRemovalHandler] = None
        if state_provider is not None:
            handler = state_provider.get_usecase_handler(
                StaleEntityRemovalHandler.compute_job_id(platform)
            )
            if isinstance(handler, StaleEntityRemovalHandler):
                self.handler = handler
        self._previous: Optional[FrozenSet[str]] = None

    def previously_cataloged(self) -> FrozenSet[str]:
        if self._previous is None:
            self._previous = frozenset()
            if self.handler is not None and self.handler.is_checkpointing_enabled():
                checkpoint = self.handler.state_provider.get_last_checkpoint(
                    self.handler.job_id, GenericCheckpointState
                )
                if checkpoint is not None:
                    self._previous = frozenset(checkpoint.state.urns)
        return self._previous

    def keep(self, urn: str) -> None:
        if self.handler is not None:
            self.handler.add_entity_to_state(_DATASET, urn)
