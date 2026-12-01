from typing import Callable, Dict, List, Optional, TypeVar, Union

from pydantic import BaseModel, ConfigDict, Field

from datahub.ingestion.api.ingestion_job_checkpointing_provider_base import JobId
from datahub.ingestion.source.microstrategy.config import MicroStrategyConfig
from datahub.ingestion.source.microstrategy.constants import (
    MSTR_STATE_SIZE_PROBE_MARGIN_BYTES,
    MSTR_UNCHANGED_OBJECTS_JOB_ID,
    MicroStrategyReadOutcome,
    UsageTargetKind,
)
from datahub.ingestion.source.microstrategy.models import object_cache_key
from datahub.ingestion.source.microstrategy.report import MicroStrategyReport
from datahub.ingestion.source.state.checkpoint import Checkpoint, CheckpointStateBase
from datahub.ingestion.source.state.entity_removal_state import GenericCheckpointState
from datahub.ingestion.source.state.stateful_ingestion_base import (
    StateProviderWrapper,
)
from datahub.ingestion.source.state.use_case_handler import (
    StatefulIngestionUsecaseHandlerBase,
)


class RecordedUsageTarget(BaseModel):
    model_config = ConfigDict(frozen=True)

    object_id: str
    kind: UsageTargetKind
    urn: str


# Mutable: filled in while the object's workunits are generated.
class ObjectCheckpoint(BaseModel):
    # None makes the next run read the object again.
    fingerprint: Optional[str] = None
    urns: List[str] = Field(default_factory=list)
    # Reports and cubes the object reads, re-checked for changes on every run.
    dependency_ids: List[str] = Field(default_factory=list)
    # Report ids a dashboard adds to the dashboard-linked report scope.
    linked_report_ids: List[str] = Field(default_factory=list)
    usage_targets: List[RecordedUsageTarget] = Field(default_factory=list)
    # Set during this run's read and never saved.
    outcome: MicroStrategyReadOutcome = Field(
        default=MicroStrategyReadOutcome.COMPLETE, exclude=True
    )


class ReportDatasetCheckpoint(BaseModel):
    fingerprint: Optional[str] = None
    # The dataset whose properties carry the fingerprint.
    stamped_urn: Optional[str] = None
    urns: List[str] = Field(default_factory=list)
    usage_targets: List[RecordedUsageTarget] = Field(default_factory=list)
    # Normalized ids of the dashboards whose definitions built the dataset.
    dashboard_ids: List[str] = Field(default_factory=list)
    from_report_pass: bool = False
    # Source cube and metrics the dataset reads, re-checked for changes.
    dependency_ids: List[str] = Field(default_factory=list)


OptionalCheckpoint = Union[ObjectCheckpoint, ReportDatasetCheckpoint, None]


class MicroStrategyCheckpointState(CheckpointStateBase):
    # Keyed by object_cache_key(project_id, object_id).
    dashboards: Dict[str, ObjectCheckpoint] = Field(default_factory=dict)
    reports: Dict[str, ObjectCheckpoint] = Field(default_factory=dict)
    report_datasets: Dict[str, ReportDatasetCheckpoint] = Field(default_factory=dict)


_Entry = TypeVar("_Entry", ObjectCheckpoint, ReportDatasetCheckpoint)
_Section = Callable[[MicroStrategyCheckpointState], Dict[str, _Entry]]


def _dashboards(state: MicroStrategyCheckpointState) -> Dict[str, ObjectCheckpoint]:
    return state.dashboards


def _reports(state: MicroStrategyCheckpointState) -> Dict[str, ObjectCheckpoint]:
    return state.reports


def _report_datasets(
    state: MicroStrategyCheckpointState,
) -> Dict[str, ReportDatasetCheckpoint]:
    return state.report_datasets


def _in_project(entries: Dict[str, _Entry], project_id: str) -> Dict[str, _Entry]:
    prefix = object_cache_key(project_id, "")
    return {
        key[len(prefix) :]: entry
        for key, entry in entries.items()
        if key.startswith(prefix)
    }


class MicroStrategyStateHandler(
    StatefulIngestionUsecaseHandlerBase[MicroStrategyCheckpointState]
):
    def __init__(
        self,
        state_provider: StateProviderWrapper,
        config: MicroStrategyConfig,
        report: MicroStrategyReport,
        pipeline_name: Optional[str],
        run_id: str,
        stale_job_id: Optional[JobId],
    ) -> None:
        self.state_provider = state_provider
        # Only trusted from the run that wrote the last stale-entity state, or
        # it may miss entities a run without skip_unchanged_objects created.
        self.stale_job_id = stale_job_id
        self.config = config
        self.report = report
        self.pipeline_name = pipeline_name
        self.run_id = run_id
        self._job_id = JobId(MSTR_UNCHANGED_OBJECTS_JOB_ID)
        self._last_unreadable = False
        self.state_provider.register_stateful_ingestion_usecase_handler(self)

    @property
    def job_id(self) -> JobId:
        return self._job_id

    def is_checkpointing_enabled(self) -> bool:
        return (
            self.config.skip_unchanged_objects
            and self.state_provider.is_stateful_ingestion_configured()
        )

    def is_too_large(self) -> bool:
        stateful = self.state_provider.stateful_ingestion_config
        current = self._current()
        if current is None or stateful is None:
            return False
        # bz2 never grows JSON by more than a little and base85 adds a quarter,
        # so a state well under the cap skips the level-9 compression probe.
        # Measured on to_bytes' own encoding, whose json.dumps escapes non-ASCII.
        json_size = len(CheckpointStateBase._to_bytes_utf8(current.state))
        if json_size * 5 // 4 + MSTR_STATE_SIZE_PROBE_MARGIN_BYTES < (
            stateful.max_checkpoint_state_size
        ):
            return False
        try:
            current.state.to_bytes(
                max_allowed_state_size=stateful.max_checkpoint_state_size
            )
        except ValueError:
            return True
        return False

    def create_checkpoint(self) -> Optional[Checkpoint[MicroStrategyCheckpointState]]:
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
            state=MicroStrategyCheckpointState(),
        )

    def previous_dashboard(
        self, project_id: str, dashboard_id: str
    ) -> Optional[ObjectCheckpoint]:
        return self._previous(_dashboards, project_id, dashboard_id)

    def previous_report(
        self, project_id: str, report_id: str
    ) -> Optional[ObjectCheckpoint]:
        return self._previous(_reports, project_id, report_id)

    def previous_report_dataset(
        self, project_id: str, report_id: str
    ) -> Optional[ReportDatasetCheckpoint]:
        return self._previous(_report_datasets, project_id, report_id)

    def previous_dashboards(self, project_id: str) -> Dict[str, ObjectCheckpoint]:
        return self._previous_in_project(_dashboards, project_id)

    def previous_report_datasets(
        self, project_id: str
    ) -> Dict[str, ReportDatasetCheckpoint]:
        return self._previous_in_project(_report_datasets, project_id)

    def record_dashboard(
        self, project_id: str, dashboard_id: str, checkpoint: ObjectCheckpoint
    ) -> None:
        self._record(_dashboards, project_id, dashboard_id, checkpoint)

    def record_report(
        self, project_id: str, report_id: str, checkpoint: ObjectCheckpoint
    ) -> None:
        self._record(_reports, project_id, report_id, checkpoint)

    def record_report_dataset(
        self, project_id: str, report_id: str, checkpoint: ReportDatasetCheckpoint
    ) -> None:
        self._record(_report_datasets, project_id, report_id, checkpoint)

    def keep_unrecorded(self) -> None:
        # A failed run may not reach every object; keep their last read.
        current = self._current()
        last = self._trusted_last()
        if current is None or last is None:
            return
        for key, entry in last.dashboards.items():
            current.state.dashboards.setdefault(key, entry)
        for key, entry in last.reports.items():
            current.state.reports.setdefault(key, entry)
        for key, dataset in last.report_datasets.items():
            current.state.report_datasets.setdefault(key, dataset)

    def _previous(
        self, section: _Section[_Entry], project_id: str, object_id: str
    ) -> Optional[_Entry]:
        last = self._trusted_last()
        if last is None:
            return None
        return section(last).get(object_cache_key(project_id, object_id))

    def _previous_in_project(
        self, section: _Section[_Entry], project_id: str
    ) -> Dict[str, _Entry]:
        last = self._trusted_last()
        return _in_project(section(last), project_id) if last is not None else {}

    def _record(
        self,
        section: _Section[_Entry],
        project_id: str,
        object_id: str,
        checkpoint: _Entry,
    ) -> None:
        current = self._current()
        if current is not None:
            section(current.state)[object_cache_key(project_id, object_id)] = checkpoint

    def _current(self) -> Optional[Checkpoint[MicroStrategyCheckpointState]]:
        if not self.is_checkpointing_enabled():
            return None
        return self.state_provider.get_current_checkpoint(self.job_id)

    def _trusted_last(self) -> Optional[MicroStrategyCheckpointState]:
        if not self.is_checkpointing_enabled() or self._last_unreadable:
            return None
        try:
            last = self.state_provider.get_last_checkpoint(
                self.job_id, MicroStrategyCheckpointState
            )
            stale = (
                self.state_provider.get_last_checkpoint(
                    self.stale_job_id, GenericCheckpointState
                )
                if self.stale_job_id
                else None
            )
        except Exception as error:
            # Saved by another connector version, or no longer valid. Failing
            # here would fail every later run too, since nothing is committed.
            self._last_unreadable = True
            self.report.warning(
                title="Unchanged-object checkpoint unreadable",
                message=(
                    "The saved checkpoint could not be read, so every object "
                    "is read as if there were no previous run."
                ),
                exc=error,
            )
            return None
        return self._trusted(last, stale)

    def _trusted(
        self,
        last: Optional[Checkpoint[MicroStrategyCheckpointState]],
        stale: Optional[Checkpoint[GenericCheckpointState]],
    ) -> Optional[MicroStrategyCheckpointState]:
        if last is None:
            return None
        if self.stale_job_id and (stale is None or stale.run_id != last.run_id):
            return None
        return last.state
