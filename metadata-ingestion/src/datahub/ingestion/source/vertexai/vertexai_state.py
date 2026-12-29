import json
import logging
import threading
from dataclasses import dataclass
from datetime import timedelta
from enum import Enum, auto
from functools import lru_cache
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

import requests
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from datahub.configuration.common import OperationalError
from datahub.emitter.mce_builder import get_sys_time
from datahub.ingestion.api.ingestion_job_checkpointing_provider_base import JobId
from datahub.ingestion.source.state.checkpoint import Checkpoint, CheckpointStateBase
from datahub.ingestion.source.state.stale_entity_removal_handler import (
    StatefulStaleMetadataRemovalConfig,
)
from datahub.ingestion.source.state.use_case_handler import (
    StatefulIngestionUsecaseHandlerBase,
)
from datahub.ingestion.source.vertexai.vertexai_constants import (
    DEFAULT_LOOKBACK_DAYS,
    LAST_WINDOW_READ_AGAIN,
    LAST_WINDOW_READ_AGAIN_TITLE,
    READ_AGAIN_LIMIT,
    RECORDS_GIVEN_UP,
    RECORDS_GIVEN_UP_TITLE,
    SETTINGS_CHANGED,
    SETTINGS_CHANGED_TITLE,
    STATE_UNPARSEABLE,
    STATE_UNPARSEABLE_TITLE,
    WINDOW_OVERLAP,
)
from datahub.ingestion.source.vertexai.vertexai_scope import (
    CarryForward,
    CheckpointReadError,
)
from datahub.metadata.schema_classes import ExecutionRequestResultClass
from datahub.metadata.urns import DataHubExecutionRequestUrn
from datahub.utilities.time import ts_millis_to_datetime

logger = logging.getLogger(__name__)

_OVERLAP_MILLIS = int(WINDOW_OVERLAP.total_seconds() * 1000)


def pair_key(project_id: str, region: str) -> str:
    return f"{project_id}/{region}"


class LastRecords(Enum):
    """What DataHub did with the records of the last ingestion."""

    ARRIVED = auto()
    REFUSED = auto()
    # No result of that ingestion could be read.
    UNKNOWN = auto()


class SavedWindow(BaseModel):
    """From where the last ingestion read, to go back to when its records did not all
    arrive. `_go_back` turns it into the window of this ingestion."""

    # From here its records, and those still owed, have to be read again.
    start_millis: int
    # Where the saved time alone would have started it.
    own_start_millis: int
    # It read everything, so a refused record can be from before the start as well.
    read_all: bool = False
    # When a refusal was last seen. None: it covers no refused records, or a later
    # result has shown that they arrived.
    refused_millis: Optional[int] = None
    # Of a first ingestion of the project and region.
    first: bool = False


class VertexAIPairState(BaseModel):
    """What the last run saved for one project and region."""

    pipeline_time_millis: Optional[int] = None
    # Where the first window started; used until a pipeline time is saved. 0: every run
    # has to be read.
    first_window_start_millis: Optional[int] = None
    # Run resource name to billing id.
    runs_in_flight: Dict[str, str] = Field(default_factory=dict)
    # Flow URN to the names of runs that together show its steps, newest first. None
    # until every run was listed once; from then on it names each pipeline that has a run.
    saved_runs: Optional[Dict[str, List[str]]] = None
    # Model version URN to the ids of the runs to read again, because a step of each may
    # have made the version. An empty list: only an ingestion that reads every run can
    # tell. None: saved by a version that kept no list.
    rechecks: Optional[Dict[str, List[str]]] = None
    # 0: every job has to be read.
    job_window_start_millis: Optional[int] = None
    newest_job_create_millis: Optional[int] = None
    # None: not known, so there is no start to go back to.
    pipeline_window: Optional[SavedWindow] = None
    job_window: Optional[SavedWindow] = None
    # Entries that left `rechecks`, in case what settled them did not reach DataHub.
    settled_rechecks: Optional[Dict[str, List[str]]] = None

    @property
    def owes_every_run(self) -> bool:
        return self.pipeline_time_millis is None and self.first_window_start_millis == 0

    def settle_rechecks(self, rechecks: Dict[str, List[str]]) -> None:
        """Replaces the list. An entry that came back is not kept a second time,
        or the list would grow while DataHub refuses something every day."""
        came_back = self.settled_rechecks or {}
        self.settled_rechecks = {
            urn: ids
            for urn, ids in (self.rechecks or {}).items()
            if urn not in rechecks and urn not in came_back
        }
        self.rechecks = rechecks


def advance_saved_time(
    prior: int,
    listed_max: Optional[int],
    requested: int,
    hold_min: Optional[int],
) -> int:
    """The time up to which every change is read; the next window starts below it."""
    if listed_max is None:
        return prior
    # A run that starts after the list was requested is not in it.
    saved = min(listed_max, requested)
    if hold_min is None:
        return saved
    return min(saved, hold_min - 1)


def job_window_start(
    holding_create_millis: Iterable[int], run_started_millis: int
) -> int:
    """The create time from which the next ingestion lists jobs. The overlap covers
    a job listed late and a host clock ahead of Vertex AI."""
    return min([run_started_millis - _OVERLAP_MILLIS, *holding_create_millis])


@dataclass(frozen=True)
class AgainStart:
    window: SavedWindow
    # From when (0: from the start) to when refused records are no longer tried again.
    given_up: Optional[Tuple[int, int]] = None


def start_again(
    own_start_millis: int,
    first_start_millis: int,
    saved: SavedWindow,
    last: LastRecords,
    now_millis: int,
) -> AgainStart:
    """The window that would start at `own_start_millis`, or at `first_start_millis` in
    a first ingestion, after an ingestion whose records did not all arrive."""
    limit_millis = int(READ_AGAIN_LIMIT.total_seconds() * 1000)
    refused = last is LastRecords.REFUSED
    refused_millis = now_millis if refused else saved.refused_millis
    # A first ingestion lists every run, so it ends with the limit as well.
    first = (
        saved.first
        and refused_millis is not None
        and first_start_millis - limit_millis <= saved.start_millis
    )
    own = first_start_millis if first else own_start_millis
    one_window_back = min(own, saved.own_start_millis)
    if refused_millis is None:
        # No further: a recipe may never store a result.
        return AgainStart(
            SavedWindow(start_millis=one_window_back, own_start_millis=own)
        )
    newest = own
    if own <= saved.own_start_millis:
        # No new run moves `own` on, and the limit still has to pass.
        newest = max(own, saved.refused_millis or 0)
    # The last window is always read again in full, however long it was.
    oldest = min(own, newest - limit_millis, saved.own_start_millis)
    in_limit = saved.start_millis >= oldest
    older_refused = saved.read_all and refused
    start = min(own, saved.start_millis)
    if refused and not first and (older_refused or not in_limit):
        start = oldest
        if not saved.start_millis:
            # The rest of a first full read: go on like after a first ingestion.
            first = True
    elif not in_limit and now_millis - refused_millis >= limit_millis:
        start, refused_millis = one_window_back, None
    # A first ingestion also reads the newest run of each older pipeline.
    first_ends = saved.first and not first
    lost_from = 0 if older_refused or first_ends else saved.start_millis
    return AgainStart(
        SavedWindow(
            start_millis=start,
            own_start_millis=own,
            refused_millis=refused_millis,
            first=first,
        ),
        given_up=(lost_from, start) if lost_from < start else None,
    )


def window_to_save(
    went_back: Optional[SavedWindow], start_millis: int, first: bool, reads_all: bool
) -> SavedWindow:
    window = went_back or SavedWindow(
        start_millis=start_millis, own_start_millis=start_millis, first=first
    )
    return window.model_copy(update={"read_all": reads_all})


def _go_back_for_runs(
    pair: VertexAIPairState, last: LastRecords, lookback_start: int, now_millis: int
) -> Optional[Tuple[int, int]]:
    """Returns the time that is given up; so does `_go_back_for_jobs`."""
    if pair.owes_every_run:
        pair.pipeline_window = None
    if pair.pipeline_window is None:
        return None
    time = pair.pipeline_time_millis
    if time is None:
        own = first_start = lookback_start
        if pair.first_window_start_millis is not None:
            own = first_start = min(lookback_start, pair.first_window_start_millis)
    else:
        own, first_start = time - _OVERLAP_MILLIS, lookback_start
    again = start_again(
        own_start_millis=own,
        first_start_millis=first_start,
        saved=pair.pipeline_window,
        last=last,
        now_millis=now_millis,
    )
    window = again.window
    if time is None or window.first:
        window.first = True
        pair.pipeline_time_millis = None
        pair.first_window_start_millis = window.start_millis
    else:
        pair.pipeline_time_millis = window.start_millis + _OVERLAP_MILLIS
    pair.pipeline_window = window
    return again.given_up


def _go_back_for_jobs(
    pair: VertexAIPairState, last: LastRecords, lookback_start: int, now_millis: int
) -> Optional[Tuple[int, int]]:
    if pair.job_window_start_millis == 0:
        pair.job_window = None
    if pair.job_window is None or pair.job_window_start_millis is None:
        return None
    first_start = lookback_start
    if pair.job_window_start_millis <= pair.job_window.start_millis:
        # A job from before that window was not read.
        first_start = min(lookback_start, pair.job_window_start_millis)
    again = start_again(
        own_start_millis=pair.job_window_start_millis,
        first_start_millis=first_start,
        saved=pair.job_window,
        last=last,
        now_millis=now_millis,
    )
    pair.job_window_start_millis = again.window.start_millis
    pair.job_window = again.window
    return again.given_up


def _given_up_context(what: str, given_up: Tuple[int, int]) -> str:
    start, end = (f"{ts_millis_to_datetime(ms):%Y-%m-%d %H:%M}" for ms in given_up)
    return f"{what} from {start} to {end}" if given_up[0] else f"{what} up to {end}"


def _start_pair_again(
    pair: VertexAIPairState, lookback_start: int, reads_runs: bool
) -> None:
    """Moves the starts back to those of a first ingestion, but not later than they
    were. A kind that was never read has none to move."""
    job_start = lookback_start
    if pair.pipeline_time_millis is not None:
        pair.first_window_start_millis = pair.pipeline_time_millis - _OVERLAP_MILLIS
        pair.pipeline_time_millis = None
    if pair.first_window_start_millis is not None:
        start = min(lookback_start, pair.first_window_start_millis)
        pair.first_window_start_millis = start
        _start_window_again(pair.pipeline_window, start)
        # Runs that are read again need their jobs. A job that is followed for long does
        # not need the runs since its start.
        if reads_runs:
            job_start = start
    if pair.job_window_start_millis is not None:
        job_start = min(job_start, pair.job_window_start_millis)
        pair.job_window_start_millis = job_start
        _start_window_again(pair.job_window, job_start)


def _start_window_again(window: Optional[SavedWindow], start_millis: int) -> None:
    if window is not None:
        window.start_millis = window.own_start_millis = start_millis
        window.first = True


class VertexAICheckpointState(CheckpointStateBase):
    """
    Checkpoint state for Vertex AI source, per project and region.
    """

    # A state saved by a later version still loads, without the fields it added.
    model_config = ConfigDict(extra="ignore")

    pairs: Dict[str, VertexAIPairState] = Field(default_factory=dict)
    # Whether the report has said that older runs are skipped. False: an ingestion
    # read every run, and none has said it yet. None: not known.
    older_runs_note_shown: Optional[bool] = None
    # Those of the last ingestion, by name. A name that is missing: not known.
    setting_hashes: Dict[str, str] = Field(default_factory=dict)


class VertexAIStateHandler(
    StatefulIngestionUsecaseHandlerBase[VertexAICheckpointState]
):
    """
    State handler for Vertex AI incremental ingestion.
    Saves, per project and region, up to when its runs and jobs were read.
    """

    # Until the links of model versions are safe with it on, `skip_unchanged_runs` has
    # no effect and no progress is saved.
    AVAILABLE = False

    @property
    def job_id(self) -> JobId:
        # Not "vertexai-checkpoint-state": older versions read that job and fail on a
        # field they do not know.
        return JobId("vertexai-incremental-state")

    def __init__(
        self,
        source: Any,
        stateful_ingestion_config: Optional[StatefulStaleMetadataRemovalConfig],
        skip_unchanged_runs: bool = False,
        lookback: timedelta = timedelta(days=DEFAULT_LOOKBACK_DAYS),
    ):
        self.source = source
        self._skip_unchanged_runs = skip_unchanged_runs
        self._lookback = lookback
        self.state_provider = source.state_provider
        self.stateful_ingestion_config: Optional[StatefulStaleMetadataRemovalConfig] = (
            stateful_ingestion_config
        )
        self.run_id = source.ctx.run_id
        self.pipeline_name = source.ctx.pipeline_name

        if self.is_checkpointing_enabled():
            self.state_provider.register_stateful_ingestion_usecase_handler(self)
        self._prior_state: Optional[VertexAICheckpointState] = None
        self._prior_error: Optional[Exception] = None
        # An empty committed state and no checkpoint read back alike.
        self._prior_committed = False
        self._prior_run_id = ""
        self._running_state: Optional[VertexAICheckpointState] = None
        # Phase-1 worker threads can make the first read or update together.
        self._lock = threading.RLock()

    @lru_cache(maxsize=1)
    def is_checkpointing_enabled(self) -> bool:
        return self.AVAILABLE and self.state_provider.is_stateful_ingestion_configured()

    def skips_unchanged(self) -> bool:
        """Whether `skip_unchanged_runs` is in effect. Nothing else decides it."""
        return (
            self._skip_unchanged_runs
            and self.is_checkpointing_enabled()
            # Without a connection a model is written with only the links of the runs
            # read today.
            and self.source.ctx.graph is not None
        )

    def saves_progress(self) -> bool:
        if not self.is_checkpointing_enabled():
            return False
        # With the switch on, a failed read has already failed the project. With it off,
        # nothing read depends on the saved state, so the failure costs only the save.
        try:
            self._prior()
        except Exception:
            return False
        return True

    def get_last_checkpoint_state(self) -> VertexAICheckpointState:
        if self.is_checkpointing_enabled() and not getattr(
            self.stateful_ingestion_config, "ignore_old_state", False
        ):
            try:
                last_checkpoint = self.state_provider.get_last_checkpoint(
                    self.job_id, VertexAICheckpointState
                )
            # Only the framework's parse of the saved payload raises this; a lost read
            # or a payload that is not JSON keeps its own path.
            except ValidationError as e:
                if self.skips_unchanged():
                    self.source.report.warning(
                        title=STATE_UNPARSEABLE_TITLE,
                        message=STATE_UNPARSEABLE,
                        context=str(self.job_id),
                        exc=e,
                    )
                else:
                    logger.info("Saved Vertex AI state could not be parsed: %s", e)
                return VertexAICheckpointState()
            self._prior_committed = last_checkpoint is not None
            if last_checkpoint and last_checkpoint.state:
                self._prior_run_id = last_checkpoint.run_id
                return last_checkpoint.state

        return VertexAICheckpointState()

    def _prior(self) -> VertexAICheckpointState:
        with self._lock:
            # One failed read is about 28 s of client retries, or minutes on
            # timeouts, so the run does not read again.
            if self._prior_state is None and self._prior_error is None:
                try:
                    state = self.get_last_checkpoint_state()
                    self._go_back(state)
                    self._start_again_if_settings_changed(state)
                    self._prior_state = state
                except Exception as e:
                    self._prior_error = e
            error = self._prior_error
            # What the DataHub client raises: HTTP statuses arrive wrapped in
            # OperationalError, a lost connection as the requests error.
            if isinstance(
                error, (requests.exceptions.RequestException, OperationalError)
            ):
                raise CheckpointReadError(f"{type(error).__name__}: {error}") from error
            if error is not None:
                raise error
            assert self._prior_state is not None
            return self._prior_state

    def last_records(self) -> LastRecords:
        if self.source.ctx.graph is None:
            return LastRecords.UNKNOWN
        run_id = self._prior_run_id
        prefix = f"urn:li:{DataHubExecutionRequestUrn.ENTITY_TYPE}:"
        # The executor of DataHub gives its ingestions the URN as their run id.
        urn = run_id if run_id.startswith(prefix) else prefix + run_id
        try:
            result = self.source.ctx.graph.get_aspect(urn, ExecutionRequestResultClass)
            if result is None or result.structuredReport is None:
                return LastRecords.UNKNOWN
            report = json.loads(result.structuredReport.serializedValue)
            refused = report["sink"]["report"]["failures"]
        # Whatever the reason, the last window is read again.
        except Exception as e:
            logger.info("The result of ingestion %s could not be read: %s", run_id, e)
            return LastRecords.UNKNOWN
        return LastRecords.REFUSED if refused else LastRecords.ARRIVED

    def _go_back(self, state: VertexAICheckpointState) -> None:
        """Moves the saved starts back when the last records did not all arrive. This
        changes the saved state, so a region that is not read today stays owed."""
        pairs = {
            key: pair
            for key, pair in state.pairs.items()
            if pair.pipeline_window is not None or pair.job_window is not None
        }
        if not pairs:
            return
        last = self.last_records()
        if last is LastRecords.ARRIVED:
            for pair in pairs.values():
                pair.pipeline_window = pair.job_window = None
            return
        now = get_sys_time()
        first_start = self._lookback_start(now)
        for key, pair in pairs.items():
            given_up = {
                "pipeline runs": _go_back_for_runs(pair, last, first_start, now),
                "custom training jobs": _go_back_for_jobs(pair, last, first_start, now),
            }
            if pair.settled_rechecks:
                pair.rechecks = {**pair.settled_rechecks, **(pair.rechecks or {})}
            times = [_given_up_context(w, t) for w, t in given_up.items() if t]
            if times and self.skips_unchanged():
                self.source.report.warning(
                    title=RECORDS_GIVEN_UP_TITLE,
                    message=RECORDS_GIVEN_UP,
                    context=f"{key}, {', '.join(times)} (UTC)",
                )
        config = self.source.config
        if self.skips_unchanged() and (
            config.include_pipelines or config.include_training_jobs
        ):
            self.source.report.info(
                title=LAST_WINDOW_READ_AGAIN_TITLE,
                message=LAST_WINDOW_READ_AGAIN,
                context=f"{self._prior_run_id}, "
                + ("records refused" if last is LastRecords.REFUSED else "no result"),
            )

    def _start_again_if_settings_changed(self, state: VertexAICheckpointState) -> None:
        """With the switch off as well: a region that is lost today still has to start
        again when it goes on."""
        config = self.source.config
        today = config.setting_hashes()
        changed = [
            name
            for name, saved in state.setting_hashes.items()
            if today.get(name, saved) != saved
        ]
        state.setting_hashes = today
        if not changed:
            return
        lookback_start = self._lookback_start(get_sys_time())
        for pair in state.pairs.values():
            _start_pair_again(pair, lookback_start, config.include_pipelines)
        # Older ones are not skipped where every one has to be read.
        skips = (config.include_pipelines or config.include_training_jobs) and any(
            not pair.owes_every_run
            if config.include_pipelines
            else pair.job_window_start_millis != 0
            for pair in state.pairs.values()
        )
        if skips and self.skips_unchanged():
            self.source.report.info(
                title=SETTINGS_CHANGED_TITLE,
                message=SETTINGS_CHANGED,
                context=", ".join(sorted(changed)),
            )
            # It says what that entry says.
            state.older_runs_note_shown = True

    def _lookback_start(self, now_millis: int) -> int:
        lookback = (
            self._lookback
            if self.skips_unchanged()
            else timedelta(days=DEFAULT_LOOKBACK_DAYS)
        )
        return now_millis - int(lookback.total_seconds() * 1000)

    def _running(self) -> VertexAICheckpointState:
        with self._lock:
            if self._running_state is None:
                self._running_state = self._prior().model_copy(deep=True)
                if not self.skips_unchanged():
                    # A lost list of regions can leave some of these out.
                    for pair in self._running_state.pairs.values():
                        self._start_full_read(pair)
            return self._running_state

    def pair_prior(self, project_id: str, region: str) -> Optional[VertexAIPairState]:
        return self._prior().pairs.get(pair_key(project_id, region))

    def pair_running(self, project_id: str, region: str) -> VertexAIPairState:
        with self._lock:
            return self._running().pairs.setdefault(
                pair_key(project_id, region), VertexAIPairState()
            )

    def start_full_read(self, project_id: str, regions: Sequence[str]) -> None:
        if self.skips_unchanged() or not self.saves_progress():
            return
        for region in regions:
            self._start_full_read(self.pair_running(project_id, region))

    def _start_full_read(self, pair: VertexAIPairState) -> None:
        """A region that this ingestion does not finish is read from the beginning by the
        next one, with the switch on as well."""
        if self.source.config.include_pipelines:
            pair.pipeline_time_millis = None
            pair.first_window_start_millis = 0
        if self.source.config.include_training_jobs:
            pair.job_window_start_millis = 0

    def recheck_count(self, project_id: str, region: str) -> int:
        pair = self._running().pairs.get(pair_key(project_id, region))
        return len(pair.rechecks or {}) if pair else 0

    def first_window_start(
        self, project_id: str, region: str, requested_millis: int
    ) -> int:
        """Where a window starts that has no saved start of its own."""
        start = self._lookback_start(requested_millis)
        prior = self.pair_prior(project_id, region)
        if (
            prior is not None
            and self.source.config.include_pipelines
            and prior.pipeline_time_millis is None
            and prior.first_window_start_millis is not None
        ):
            # The runs since then are read again, so their jobs are needed too.
            start = min(start, prior.first_window_start_millis)
        return start

    def saved_runs_prior(
        self, project_id: str, region: str
    ) -> Optional[Dict[str, List[str]]]:
        prior = self.pair_prior(project_id, region)
        return prior.saved_runs if prior else None

    def drop_pairs_out_of_scope(
        self, regions: Mapping[str, Sequence[str]]
    ) -> List[Tuple[str, str]]:
        """`regions`: those of each project in scope, or none when they are unknown.
        Returns the project and region of each entry that is left."""
        try:
            running = self._running()
        except Exception:
            # As in create_checkpoint: no new state is saved.
            return []
        in_scope: List[Tuple[str, str]] = []
        for key in list(running.pairs):
            project_id, region = key.rsplit("/", 1)
            if project_id in regions and (
                not regions[project_id] or region in regions[project_id]
            ):
                in_scope.append((project_id, region))
            else:
                del running.pairs[key]
        return in_scope

    def has_saved_state(self) -> bool:
        """Whether an earlier ingestion saved one."""
        self._prior()
        return self._prior_committed

    def has_earlier_state(
        self, project_id: str, region: str, carry: CarryForward
    ) -> bool:
        if getattr(self.stateful_ingestion_config, "ignore_old_state", False):
            return False
        prior = self.pair_prior(project_id, region)
        # An ingestion without pipelines saves only the times of its jobs.
        if prior is not None and prior.pipeline_time_millis is not None:
            return True
        # An upgrade has no checkpoint yet, but its stale-removal state knows the project.
        return not self._prior_committed and carry.project_ingested_before(project_id)

    def note_full_read(self) -> None:
        state = self._running()
        if state.older_runs_note_shown is None:
            state.older_runs_note_shown = False

    def takes_older_runs_note(self) -> bool:
        """Whether this ingestion is the first to skip runs that an earlier one read.
        True once per recipe."""
        state = self._running()
        if state.older_runs_note_shown is not False:
            return False
        state.older_runs_note_shown = True
        return True

    def request_commit(self) -> None:
        # The framework commits only the jobs whose current checkpoint was asked for.
        if self.is_checkpointing_enabled():
            self.state_provider.get_current_checkpoint(self.job_id)

    def create_checkpoint(self) -> Optional[Checkpoint[VertexAICheckpointState]]:
        if not self.is_checkpointing_enabled() or getattr(
            self.stateful_ingestion_config, "ignore_new_state", False
        ):
            return None

        if self.pipeline_name is None:
            raise ValueError(
                "Pipeline name must be set to use stateful Vertex AI ingestion"
            )

        try:
            state = self._running()
        # Any failed read of the saved state: a commit now would replace it with an empty one.
        except Exception as e:
            logger.info(
                "Saved Vertex AI state could not be read, so no new state is saved: %s",
                e,
            )
            return None

        return Checkpoint(
            job_name=self.job_id,
            pipeline_name=self.pipeline_name,
            run_id=self.run_id,
            state=state,
        )
