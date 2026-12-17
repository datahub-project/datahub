import logging
from dataclasses import dataclass
from typing import Dict, Iterable, List, Optional, Set

from pydantic import BaseModel, Field

from datahub.ingestion.api.ingestion_job_checkpointing_provider_base import JobId
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.state.checkpoint import Checkpoint, CheckpointStateBase
from datahub.ingestion.source.state.entity_removal_state import (
    STATEFUL_INGESTION_IGNORED_ENTITY_TYPES,
    GenericCheckpointState,
)
from datahub.ingestion.source.state.stateful_ingestion_base import (
    StateProviderWrapper,
)
from datahub.ingestion.source.state.use_case_handler import (
    StatefulIngestionUsecaseHandlerBase,
)
from datahub.utilities.urns.urn import guess_entity_type

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class ChildListingParent:
    """A parent whose child listing can fail on its own: a workspace, a
    workbook, a page or a Data Model."""

    key: str
    # Names the parent in the report and in the stale-removal keep scope.
    label: str

    @classmethod
    def workspace(cls, workspace_id: str) -> "ChildListingParent":
        return cls(
            key=f"workspace:{workspace_id}",
            label=f"contents of workspace {workspace_id}",
        )

    @classmethod
    def workbook(cls, workbook_id: str, name: str) -> "ChildListingParent":
        return cls(key=f"workbook:{workbook_id}", label=f"pages of workbook '{name}'")

    @classmethod
    def page(cls, page_id: str, name: str, workbook_name: str) -> "ChildListingParent":
        return cls(
            key=f"page:{page_id}",
            label=f"elements of page '{name}' of workbook '{workbook_name}'",
        )

    @classmethod
    def data_model(cls, data_model_id: str) -> "ChildListingParent":
        return cls(
            key=f"data_model:{data_model_id}",
            label=f"elements of data model {data_model_id}",
        )


class ParentRecord(BaseModel):
    # Entities emitted beneath the parent, not counting those of nested
    # parents, which have their own record.
    urns: List[str] = []
    # Keys of the parents nested beneath this one.
    children: List[str] = []
    # Consecutive runs whose listing of this parent failed and that kept what
    # an earlier run had emitted beneath it.
    kept_runs: int = 0


class SigmaChildListingCheckpointState(CheckpointStateBase):
    parents: Dict[str, ParentRecord] = Field(default_factory=dict)


@dataclass(frozen=True)
class _LastParents:
    # None when the last run's records cannot be used, and `reason` says why.
    parents: Optional[Dict[str, ParentRecord]]
    reason: str = ""


@dataclass(frozen=True)
class ChildListingKeep:
    """What a failed child listing kept from stale entity removal."""

    # None when nothing was kept, and `reason` says why.
    kept_urns: Optional[int]
    reason: str = ""


class SigmaChildListingStateHandler(
    StatefulIngestionUsecaseHandlerBase[SigmaChildListingCheckpointState]
):
    """Remembers which entities each parent produced, so a run whose listing of
    one parent fails can keep that parent's entities instead of soft-deleting
    them. Sigma URNs do not encode their parent, so this cannot be read back
    from the stale-removal checkpoint."""

    def __init__(
        self,
        state_provider: StateProviderWrapper,
        pipeline_name: Optional[str],
        run_id: str,
        stale_job_id: Optional[JobId],
        max_runs_kept: int,
    ) -> None:
        self.state_provider = state_provider
        self.pipeline_name = pipeline_name
        self.run_id = run_id
        # A run that commits the stale-removal state but not this one (for
        # example one whose state is too large) would leave a record that
        # misses entities created since. Records are only trusted when they
        # come from the same run as the last stale-removal state.
        self.stale_job_id = stale_job_id
        self.max_runs_kept = max_runs_kept
        self._job_id = JobId("sigma_child_listings")
        self._stack: List[str] = []
        self._attributed: Set[str] = set()
        self._urn_sets: Dict[str, Set[str]] = {}
        self._child_sets: Dict[str, Set[str]] = {}
        self.state_provider.register_stateful_ingestion_usecase_handler(self)

    @property
    def job_id(self) -> JobId:
        return self._job_id

    def is_checkpointing_enabled(self) -> bool:
        return (
            self.stale_job_id is not None
            and self.state_provider.is_stateful_ingestion_configured()
        )

    def create_checkpoint(
        self,
    ) -> Optional[Checkpoint[SigmaChildListingCheckpointState]]:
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
            state=SigmaChildListingCheckpointState(),
        )

    def scoped(
        self,
        parent_key: str,
        own_urns: Set[str],
        workunits: Iterable[MetadataWorkUnit],
    ) -> Iterable[MetadataWorkUnit]:
        """Records the entities of `workunits` beneath `parent_key`.

        Scopes nest: an entity is recorded beneath the innermost one, and a
        parent's own entities (`own_urns`) beneath the scope around it.
        """
        if not self.is_checkpointing_enabled():
            yield from workunits
            return
        if self._stack:
            self._add(self._stack[-1], children=[parent_key])
        else:
            self._add(parent_key)
        self._stack.append(parent_key)
        try:
            for wu in workunits:
                urn = wu.get_urn()
                # A URN is recorded under the first scope that emits it.
                # Datasets and Data Models, which workbook elements read, are
                # emitted before workbooks, so their entities land under their
                # own parent rather than a workbook that only refers to them.
                if (
                    wu.is_primary_source
                    and urn not in own_urns
                    and urn not in self._attributed
                    # Stale removal never tracks these, so never keeps them.
                    and guess_entity_type(urn)
                    not in STATEFUL_INGESTION_IGNORED_ENTITY_TYPES
                ):
                    self._attributed.add(urn)
                    self._add(parent_key, urns=[urn])
                yield wu
        finally:
            self._stack.pop()

    def keep(self, parent: ChildListingParent) -> ChildListingKeep:
        """Keeps from stale entity removal what the last run emitted beneath a
        parent whose child listing failed this run."""
        if not self.is_checkpointing_enabled():
            return ChildListingKeep(
                kept_urns=None, reason="stale metadata removal is off"
            )
        last = self._trusted_last_parents()
        if last.parents is None:
            return ChildListingKeep(kept_urns=None, reason=last.reason)
        record = last.parents.get(parent.key)
        if record is None:
            return ChildListingKeep(
                kept_urns=None,
                reason="the last run recorded nothing beneath this parent",
            )
        if record.kept_runs >= self.max_runs_kept:
            return ChildListingKeep(
                kept_urns=None,
                reason=f"already kept for {record.kept_runs} consecutive runs "
                "(max_failed_child_listing_runs_kept)",
            )
        urns: Set[str] = set()
        self._collect(parent.key, last.parents, urns, set())
        if not urns:
            return ChildListingKeep(
                kept_urns=None,
                reason="the last run emitted nothing beneath this parent",
            )
        self.state_provider.keep_from_stale_removal(parent.label, urns=sorted(urns))
        self._carry(parent.key, last.parents, set(), record.kept_runs + 1)
        return ChildListingKeep(kept_urns=len(urns))

    def is_too_large(self) -> bool:
        """Whether this run's checkpoint is over the state size limit, in which
        case it is not saved and the next run cannot keep anything."""
        stateful = self.state_provider.stateful_ingestion_config
        current = self._current() if self.is_checkpointing_enabled() else None
        if current is None or stateful is None:
            return False
        try:
            current.state.to_bytes(
                max_allowed_state_size=stateful.max_checkpoint_state_size
            )
        except ValueError:
            return True
        return False

    def _collect(
        self,
        key: str,
        parents: Dict[str, ParentRecord],
        urns: Set[str],
        seen: Set[str],
    ) -> None:
        if key in seen or key not in parents:
            return
        seen.add(key)
        record = parents[key]
        urns.update(record.urns)
        for child in record.children:
            self._collect(child, parents, urns, seen)

    def _carry(
        self,
        key: str,
        parents: Dict[str, ParentRecord],
        seen: Set[str],
        kept_runs: int,
    ) -> None:
        """Copies a kept parent's records into this run's checkpoint, so a
        failure that persists keeps them again next run.

        Nested records get at least the kept parent's count, so a nested
        parent failing later cannot keep them past the limit."""
        if key in seen or key not in parents:
            return
        seen.add(key)
        record = parents[key]
        self._add(key, urns=record.urns, children=record.children)
        current = self._current()
        if current is not None:
            current_record = current.state.parents[key]
            current_record.kept_runs = max(
                current_record.kept_runs, record.kept_runs, kept_runs
            )
        for child in record.children:
            self._carry(child, parents, seen, kept_runs)

    def _current(self) -> Optional[Checkpoint[SigmaChildListingCheckpointState]]:
        return self.state_provider.get_current_checkpoint(self.job_id)

    def _add(
        self,
        key: str,
        urns: Iterable[str] = (),
        children: Iterable[str] = (),
    ) -> None:
        current = self._current()
        if current is None:
            return
        record = current.state.parents.get(key)
        if record is None:
            record = current.state.parents[key] = ParentRecord()
            self._urn_sets[key] = set()
            self._child_sets[key] = set()
        known_urns = self._urn_sets[key]
        for urn in urns:
            if urn not in known_urns:
                known_urns.add(urn)
                record.urns.append(urn)
        known_children = self._child_sets[key]
        for child in children:
            if child not in known_children:
                known_children.add(child)
                record.children.append(child)
                self._add(child)

    def _trusted_last_parents(self) -> _LastParents:
        last = self.state_provider.get_last_checkpoint(
            self.job_id, SigmaChildListingCheckpointState
        )
        if last is None:
            return _LastParents(
                parents=None,
                reason="no record from the last run of what it emitted beneath "
                "each parent: the first run with this connector version, or "
                "the old state is ignored",
            )
        stale = (
            self.state_provider.get_last_checkpoint(
                self.stale_job_id, GenericCheckpointState
            )
            if self.stale_job_id is not None
            else None
        )
        if stale is None or stale.run_id != last.run_id:
            return _LastParents(
                parents=None,
                reason=f"the record of what each parent emitted is from run "
                f"{last.run_id}, not from the run of the last stale-removal state "
                f"({stale.run_id if stale else 'none'}), so it may miss entities. "
                "A record over stateful_ingestion.max_checkpoint_state_size is "
                "not saved",
            )
        return _LastParents(parents=last.state.parents)
