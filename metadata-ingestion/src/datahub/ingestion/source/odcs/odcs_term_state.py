from typing import Iterable, List, Literal, Optional, Set

from pydantic import BaseModel, Field

from datahub.ingestion.api.ingestion_job_checkpointing_provider_base import JobId
from datahub.ingestion.source.state.checkpoint import Checkpoint, CheckpointStateBase
from datahub.ingestion.source.state.stateful_ingestion_base import (
    StateProviderWrapper,
)
from datahub.ingestion.source.state.use_case_handler import (
    StatefulIngestionUsecaseHandlerBase,
)


class TermTarget(BaseModel, frozen=True):
    """An entity ODCS wrote a contract's aspect onto (glossary terms, the
    contract description, or the contract's AI context), under one
    attribution source."""

    entity_urn: str
    attribution: str
    # Checkpoints written before descriptions were tracked hold only terms.
    aspect: Literal["glossaryTerms", "documentation", "aiContext"] = "glossaryTerms"


class ODCSTermCheckpointState(CheckpointStateBase):
    targets: List[TermTarget] = Field(default_factory=list)


class ODCSTermStateHandler(
    StatefulIngestionUsecaseHandlerBase[ODCSTermCheckpointState]
):
    """Remembers where ODCS patched glossary terms, so a later run can remove
    the terms of a target it no longer writes: the patches leave other
    sources' terms alone, so stale entity removal cannot clean them up."""

    def __init__(
        self,
        state_provider: StateProviderWrapper,
        pipeline_name: Optional[str],
        run_id: str,
    ) -> None:
        self.state_provider = state_provider
        self.pipeline_name = pipeline_name
        self.run_id = run_id
        self._job_id = JobId("odcs_glossary_term_targets")
        self._previous: Optional[List[TermTarget]] = None
        # Set when the previous run's targets could not be read.
        self.read_error: Optional[Exception] = None
        # What this run recorded, when a caller keeps the state (`use_caller_state`).
        self._caller_recorded: Optional[List[TermTarget]] = None
        self._caller_previous_unknown = False
        self.state_provider.register_stateful_ingestion_usecase_handler(self)

    @property
    def job_id(self) -> JobId:
        return self._job_id

    def is_checkpointing_enabled(self) -> bool:
        return self.state_provider.is_stateful_ingestion_configured()

    def create_checkpoint(self) -> Optional[Checkpoint[ODCSTermCheckpointState]]:
        stateful = self.state_provider.stateful_ingestion_config
        if not self.is_checkpointing_enabled() or (
            stateful is not None and stateful.ignore_new_state
        ):
            return None
        assert self.pipeline_name is not None
        return Checkpoint(
            job_name=self.job_id,
            pipeline_name=self.pipeline_name,
            run_id=self.run_id,
            state=ODCSTermCheckpointState(),
        )

    def use_caller_state(self, previous: Optional[Iterable[TermTarget]]) -> None:
        """Tracks targets for a caller that keeps them in its own checkpoint.
        `previous` is None when the caller couldn't read them."""
        self._caller_recorded = []
        self._caller_previous_unknown = previous is None
        self._previous = list(previous or [])

    def tracks_targets(self) -> bool:
        """Whether an earlier run's targets are remembered, here or by a caller."""
        return self._caller_recorded is not None or self.is_checkpointing_enabled()

    def previous_unknown(self) -> bool:
        """Whether the earlier targets couldn't be read, here or by a caller."""
        self.previous_targets()  # Sets read_error when it fails.
        return self._caller_previous_unknown or self.read_error is not None

    def record(self, target: TermTarget) -> None:
        current = self._current()
        if current is not None and target not in current:
            current.append(target)

    def previous_targets(self) -> List[TermTarget]:
        """The targets the previous run recorded. Empty when they can't be read
        (see `previous_unknown`), so nothing is carried over or removed."""
        if not self.tracks_targets():
            return []
        if self._previous is None:
            try:
                last = self.state_provider.get_last_checkpoint(
                    self.job_id, ODCSTermCheckpointState
                )
                self._previous = list(last.state.targets) if last is not None else []
            except Exception as e:
                self.read_error = e
                self._previous = []
        return self._previous

    def keep_previous(self, attribution_prefix: str, entity_urn_prefix: str) -> None:
        """Carries over the earlier targets whose attribution starts with
        `attribution_prefix` and whose entity urn starts with `entity_urn_prefix`,
        for targets this run could not check."""
        for target in self.previous_targets():
            if target.attribution.startswith(
                attribution_prefix
            ) and target.entity_urn.startswith(entity_urn_prefix):
                self.record(target)

    def forget(self, target: TermTarget) -> None:
        """Drops a target this run recorded, so its state doesn't keep it."""
        current = self._current()
        if current is not None and target in current:
            current.remove(target)

    def discard_current(self) -> None:
        """Commits no state this run: with the previous targets unknown, this
        run's alone would replace them, and theirs would never be removed."""
        self.state_provider.cur_checkpoints[self.job_id] = None

    def saves_state(self) -> bool:
        return self._current() is not None

    def recorded_targets(self) -> Set[TermTarget]:
        return set(self._current() or [])

    def caller_targets(self) -> Optional[List[TermTarget]]:
        """What this run recorded for a caller; None without one, or when the
        earlier targets are unknown: this run's alone would replace them."""
        if self._caller_recorded is None or self._caller_previous_unknown:
            return None
        return list(self._caller_recorded)

    def _current(self) -> Optional[List[TermTarget]]:
        if self._caller_recorded is not None:
            return self._caller_recorded
        if not self.is_checkpointing_enabled():
            return None
        checkpoint = self.state_provider.get_current_checkpoint(self.job_id)
        return checkpoint.state.targets if checkpoint is not None else None
