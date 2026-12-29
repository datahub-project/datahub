import logging
import threading
from datetime import timedelta
from functools import lru_cache
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

import requests
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from datahub.configuration.common import OperationalError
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
    STATE_UNPARSEABLE,
    STATE_UNPARSEABLE_TITLE,
    WINDOW_OVERLAP,
)
from datahub.ingestion.source.vertexai.vertexai_scope import (
    CarryForward,
    CheckpointReadError,
)

logger = logging.getLogger(__name__)


def pair_key(project_id: str, region: str) -> str:
    return f"{project_id}/{region}"


class VertexAIPairState(BaseModel):
    """What the last run saved for one project and region."""

    pipeline_time_millis: Optional[int] = None
    # Where the first window started; used until a pipeline time is saved.
    first_window_start_millis: Optional[int] = None
    # Run resource name to billing id.
    runs_in_flight: Dict[str, str] = Field(default_factory=dict)
    # Flow URN to the names of runs that together show its steps, newest first. None
    # until every run was listed once; from then on it names each pipeline that has a run.
    saved_runs: Optional[Dict[str, List[str]]] = None
    job_window_start_millis: Optional[int] = None
    newest_job_create_millis: Optional[int] = None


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
    overlap_millis = int(WINDOW_OVERLAP.total_seconds() * 1000)
    return min([run_started_millis - overlap_millis, *holding_create_millis])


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
                return last_checkpoint.state

        return VertexAICheckpointState()

    def _prior(self) -> VertexAICheckpointState:
        with self._lock:
            # One failed read is about 28 s of client retries, or minutes on
            # timeouts, so the run does not read again.
            if self._prior_state is None and self._prior_error is None:
                try:
                    self._prior_state = self.get_last_checkpoint_state()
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

    def _running(self) -> VertexAICheckpointState:
        with self._lock:
            if self._running_state is None:
                self._running_state = self._prior().model_copy(deep=True)
            return self._running_state

    def pair_prior(self, project_id: str, region: str) -> Optional[VertexAIPairState]:
        return self._prior().pairs.get(pair_key(project_id, region))

    def pair_running(self, project_id: str, region: str) -> VertexAIPairState:
        with self._lock:
            return self._running().pairs.setdefault(
                pair_key(project_id, region), VertexAIPairState()
            )

    def first_window_start(
        self, project_id: str, region: str, requested_millis: int
    ) -> int:
        """Where a window starts that has no saved start of its own."""
        lookback = (
            self._lookback
            if self.skips_unchanged()
            else timedelta(days=DEFAULT_LOOKBACK_DAYS)
        )
        start = requested_millis - int(lookback.total_seconds() * 1000)
        prior = self.pair_prior(project_id, region)
        if (
            prior is not None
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

    def read_saved_state(self) -> None:
        self._prior()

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

    def takes_older_runs_note(self, project_id: str, carry: CarryForward) -> bool:
        """Whether this ingestion is the first to skip runs that an earlier one read.
        True once per recipe."""
        state = self._running()
        shown = state.older_runs_note_shown
        read_before = shown is False or (
            # An older version saves only its stale-removal state.
            shown is None
            and not self._prior_committed
            and carry.project_ingested_before(project_id)
        )
        if read_before:
            state.older_runs_note_shown = True
        return read_before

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
