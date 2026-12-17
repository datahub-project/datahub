import logging
from dataclasses import dataclass
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Dict,
    FrozenSet,
    Generic,
    Iterable,
    List,
    Optional,
    Type,
    TypeVar,
    overload,
)

import pydantic
from pydantic import model_validator
from pydantic.fields import Field

from datahub.configuration.common import (
    ConfigModel,
    ConfigurationError,
    DynamicTypedConfig,
    HiddenFromDocs,
)
from datahub.configuration.time_window_config import BaseTimeWindowConfig
from datahub.configuration.validate_field_rename import pydantic_renamed_field
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.decorators import capability
from datahub.ingestion.api.ingestion_job_checkpointing_provider_base import (
    IngestionCheckpointingProviderBase,
    JobId,
)
from datahub.ingestion.api.source import Source, SourceCapability, SourceReport
from datahub.ingestion.source.state.checkpoint import Checkpoint, StateType
from datahub.ingestion.source.state.stale_removal_keeps import StaleRemovalKeeps
from datahub.ingestion.source.state.use_case_handler import (
    StatefulIngestionUsecaseHandlerBase,
)
from datahub.ingestion.source.state_provider.state_provider_registry import (
    ingestion_checkpoint_provider_registry,
)
from datahub.metadata.schema_classes import DatahubIngestionCheckpointClass

if TYPE_CHECKING:
    from datahub.ingestion.source.state.stale_entity_removal_handler import (
        StaleEntityRemovalHandler,
    )

logger: logging.Logger = logging.getLogger(__name__)


class DynamicTypedStateProviderConfig(DynamicTypedConfig):
    # Respecifying the base-class just to override field level docs

    type: str = Field(
        description="The type of the state provider to use. For DataHub use `datahub`",
    )
    config: Dict[str, Any] = Field(
        default={},
        description="The configuration required for initializing the state provider. Default: The datahub_api config if set at pipeline level. Otherwise, the default DatahubClientConfig. See the defaults (https://github.com/datahub-project/datahub/blob/master/metadata-ingestion/src/datahub/ingestion/graph/client.py#L19).",
    )


class StatefulIngestionConfig(ConfigModel):
    """
    Basic Stateful Ingestion Specific Configuration for any source.
    """

    enabled: bool = Field(
        default=False,
        description="Whether or not to enable stateful ingest. "
        "Default: True if a pipeline_name is set and either a datahub-rest sink or `datahub_api` is specified, otherwise False",
    )
    max_checkpoint_state_size: HiddenFromDocs[pydantic.PositiveInt] = Field(
        default=2**24,  # 16 MB
        description="The maximum size of the checkpoint state in bytes. Default is 16MB",
    )
    state_provider: HiddenFromDocs[Optional[DynamicTypedStateProviderConfig]] = Field(
        default=None,
        description="The ingestion state provider configuration.",
    )
    ignore_old_state: HiddenFromDocs[bool] = Field(
        default=False,
        description="If set to True, ignores the previous checkpoint state.",
    )
    ignore_new_state: HiddenFromDocs[bool] = Field(
        default=False,
        description="If set to True, ignores the current checkpoint state.",
    )

    @model_validator(mode="after")
    def validate_config(self) -> "StatefulIngestionConfig":
        if self.enabled:
            if self.state_provider is None:
                self.state_provider = DynamicTypedStateProviderConfig(
                    type="datahub", config={}
                )
        return self


CustomConfig = TypeVar("CustomConfig", bound=StatefulIngestionConfig)


class StatefulIngestionConfigBase(ConfigModel, Generic[CustomConfig]):
    """
    Base configuration class for stateful ingestion for source configs to inherit from.
    """

    stateful_ingestion: Optional[CustomConfig] = Field(
        default=None, description="Stateful Ingestion Config"
    )


class StatefulLineageConfigMixin(ConfigModel):
    enable_stateful_lineage_ingestion: bool = Field(
        default=True,
        description="Enable stateful lineage ingestion."
        " This will store lineage window timestamps after successful lineage ingestion. "
        "and will not run lineage ingestion for same timestamps in subsequent run. "
        "NOTE: This only works with use_queries_v2=False (legacy extraction path). "
        "For queries v2, use enable_stateful_time_window instead.",
    )

    _store_last_lineage_extraction_timestamp = pydantic_renamed_field(
        "store_last_lineage_extraction_timestamp", "enable_stateful_lineage_ingestion"
    )

    @model_validator(mode="after")
    def lineage_stateful_option_validator(self) -> "StatefulLineageConfigMixin":
        try:
            sti = getattr(self, "stateful_ingestion", None)
            if not sti or not getattr(sti, "enabled", False):
                if getattr(self, "enable_stateful_lineage_ingestion", False):
                    logger.warning(
                        "Stateful ingestion is disabled, disabling enable_stateful_lineage_ingestion config option as well"
                    )
                    self.enable_stateful_lineage_ingestion = False
        except (AttributeError, RecursionError) as e:
            logger.debug(f"Skipping stateful lineage validation due to: {e}")
        return self


class StatefulProfilingConfigMixin(ConfigModel):
    enable_stateful_profiling: bool = Field(
        default=True,
        description="Enable stateful profiling."
        " This will store profiling timestamps per dataset after successful profiling. "
        "and will not run profiling again in subsequent run if table has not been updated. ",
    )

    _store_last_profiling_timestamps = pydantic_renamed_field(
        "store_last_profiling_timestamps", "enable_stateful_profiling"
    )

    @model_validator(mode="after")
    def profiling_stateful_option_validator(self) -> "StatefulProfilingConfigMixin":
        try:
            sti = getattr(self, "stateful_ingestion", None)
            if not sti or not getattr(sti, "enabled", False):
                if getattr(self, "enable_stateful_profiling", False):
                    logger.warning(
                        "Stateful ingestion is disabled, disabling enable_stateful_profiling config option as well"
                    )
                    self.enable_stateful_profiling = False
        except (AttributeError, RecursionError) as e:
            logger.debug(f"Skipping stateful profiling validation due to: {e}")
        return self


class StatefulUsageConfigMixin(BaseTimeWindowConfig):
    enable_stateful_usage_ingestion: bool = Field(
        default=True,
        description="Enable stateful lineage ingestion."
        " This will store usage window timestamps after successful usage ingestion. "
        "and will not run usage ingestion for same timestamps in subsequent run. "
        "NOTE: This only works with use_queries_v2=False (legacy extraction path). "
        "For queries v2, use enable_stateful_time_window instead.",
    )

    _store_last_usage_extraction_timestamp = pydantic_renamed_field(
        "store_last_usage_extraction_timestamp", "enable_stateful_usage_ingestion"
    )

    @model_validator(mode="after")
    def last_usage_extraction_stateful_option_validator(
        self,
    ) -> "StatefulUsageConfigMixin":
        try:
            sti = getattr(self, "stateful_ingestion", None)
            if not sti or not getattr(sti, "enabled", False):
                if getattr(self, "enable_stateful_usage_ingestion", False):
                    logger.warning(
                        "Stateful ingestion is disabled, disabling enable_stateful_usage_ingestion config option as well"
                    )
                    self.enable_stateful_usage_ingestion = False
        except (AttributeError, RecursionError) as e:
            logger.debug(f"Skipping stateful usage validation due to: {e}")
        return self


class StatefulTimeWindowConfigMixin(BaseTimeWindowConfig):
    enable_stateful_time_window: bool = Field(
        default=False,
        description="Enable stateful time window tracking."
        " This will store the time window after successful extraction "
        "and adjust the time window in subsequent runs to avoid reprocessing. "
        "NOTE: This is ONLY applicable when using queries v2 (use_queries_v2=True). "
        "This replaces enable_stateful_lineage_ingestion and enable_stateful_usage_ingestion "
        "for the queries v2 extraction path, since queries v2 extracts lineage, usage, operations, "
        "and queries together from a single audit log and uses a unified time window.",
    )

    @model_validator(mode="after")
    def time_window_stateful_option_validator(self) -> "StatefulTimeWindowConfigMixin":
        sti = getattr(self, "stateful_ingestion", None)
        if not sti or not getattr(sti, "enabled", False):
            if getattr(self, "enable_stateful_time_window", False):
                logger.warning(
                    "Stateful ingestion is disabled, disabling enable_stateful_time_window config option as well"
                )
                self.enable_stateful_time_window = False
        return self


@dataclass
class StatefulIngestionReport(SourceReport):
    pass


@capability(
    SourceCapability.DELETION_DETECTION,
    "Enabled by default via stateful ingestion",
    supported=True,
)
class StatefulIngestionSourceBase(Source):
    """
    Defines the base class for all stateful sources.
    """

    def __init__(
        self,
        config: StatefulIngestionConfigBase[StatefulIngestionConfig],
        ctx: PipelineContext,
    ) -> None:
        super().__init__(ctx)
        self.report: StatefulIngestionReport = StatefulIngestionReport()
        self.state_provider = StateProviderWrapper(config.stateful_ingestion, ctx)

    def warn(self, log: logging.Logger, key: str, reason: str) -> None:
        # TODO: Remove this method.
        self.report.warning(message=reason, context=key)

    def error(self, log: logging.Logger, key: str, reason: str) -> None:
        # TODO: Remove this method.
        self.report.failure(message=reason, context=key)

    def close(self) -> None:
        self.state_provider.prepare_for_commit()
        super().close()


class StateProviderWrapper:
    def __init__(
        self,
        config: Optional[StatefulIngestionConfig],
        ctx: PipelineContext,
    ) -> None:
        self.ctx = ctx
        self.stateful_ingestion_config = config

        self.last_checkpoints: Dict[JobId, Optional[Checkpoint]] = {}
        self.cur_checkpoints: Dict[JobId, Optional[Checkpoint]] = {}
        self.report: StatefulIngestionReport = StatefulIngestionReport()
        self._initialize_checkpointing_state_provider()
        self._usecase_handlers: Dict[JobId, StatefulIngestionUsecaseHandlerBase] = {}
        self.stale_removal_keeps = StaleRemovalKeeps()
        self._stale_removal_handlers: List["StaleEntityRemovalHandler"] = []
        self._previous_stale_urns: Dict[JobId, FrozenSet[str]] = {}

    def register_stale_removal_handler(
        self, handler: "StaleEntityRemovalHandler"
    ) -> None:
        """Called by `StaleEntityRemovalHandler` itself, so the source can read
        the checkpoint stale removal uses without rebuilding its job id."""
        self._stale_removal_handlers.append(handler)

    def _active_stale_removal_handler(
        self,
    ) -> Optional["StaleEntityRemovalHandler"]:
        handlers = self._stale_removal_handlers
        if not handlers:
            if not self.is_stateful_ingestion_configured():
                return None
            raise ValueError(
                "No stale entity removal handler yet: read stale-removal state "
                "while the source emits work units"
            )
        if len(handlers) > 1:
            raise ValueError(
                f"Expected one stale entity removal handler, found {len(handlers)}"
            )
        # The handler's own check includes whether stateful ingestion is on.
        handler = handlers[0]
        return handler if handler.is_checkpointing_enabled() else None

    def stale_removal_job_id(self) -> Optional[JobId]:
        """The job id of the stale-removal checkpoint this run reads and writes,
        or None when stale removal is off. For a source that keeps its own
        checkpoint and trusts it only when it comes from the same run as the
        stale-removal one.

        Call it while the source emits work units, as `previous_stale_urns`.
        """
        handler = self._active_stale_removal_handler()
        return handler.job_id if handler is not None else None

    def previous_stale_urns(self) -> Optional[FrozenSet[str]]:
        """The URNs in the previous run's stale-removal checkpoint: what this run
        can soft-delete.

        None when stale removal is off for this run, so nothing can be
        soft-deleted. Empty on a first run, or with `ignore_old_state`.

        It reads the checkpoint of the handler's current job id, so a source that
        calls `set_job_id` per workspace reads that workspace's. The result is
        cached per job id. An error reading state is raised: the caller decides
        what an unknown previous state means for it.

        Call it while the source emits work units: for most sources the handler
        is made when the stream starts, and calling earlier raises.
        """
        handler = self._active_stale_removal_handler()
        if handler is None:
            return None
        job_id = handler.job_id
        if job_id not in self._previous_stale_urns:
            last = self.get_last_checkpoint(job_id, handler.state_type_class)
            self._previous_stale_urns[job_id] = (
                frozenset(last.state.urns) if last else frozenset()
            )
        return self._previous_stale_urns[job_id]

    def mark_present(self, urns: Iterable[str]) -> None:
        """Mark `urns` present in this run's stale-removal checkpoint, as if the run had
        emitted them.

        For entities the source confirmed exist without emitting them, such as
        unchanged objects an incremental run skips. Unlike a keep, a URN the last
        run did not have is tracked too, and these count as present in the
        `fail_safe_threshold` check. For what the source could not read, use
        `keep_from_stale_removal`. Without stale removal it does nothing.
        """
        handler = self._active_stale_removal_handler()
        if handler is None:
            return
        for urn in urns:
            handler.add_entity_to_state("", urn)

    @overload
    def keep_from_stale_removal(
        self, scope: str, matches: Callable[[str], bool]
    ) -> None: ...

    @overload
    def keep_from_stale_removal(self, scope: str, *, urns: Iterable[str]) -> None: ...

    def keep_from_stale_removal(
        self,
        scope: str,
        matches: Optional[Callable[[str], bool]] = None,
        *,
        urns: Optional[Iterable[str]] = None,
    ) -> None:
        """Keep a scope this run skipped from stale entity removal.

        Call it when the source skipped part of what it reads (for example a folder
        whose listing failed) and reported that with a warning rather than a failure.
        The rest of the run still gets stale removal.

        `matches` is called only for URNs that were in the previous run's checkpoint
        and that this run did not emit; a match keeps the URN in the new checkpoint.
        If `matches` raises, the run reports a failure and nothing is soft-deleted.

        Kept URNs are left out of the `fail_safe_threshold` check, so a large drop in
        the part of the source that was read still trips it.

        Register a keep before the source's work units run out: stale removal reads
        the keeps once the stream ends. A keep added after stale removal ran for the
        current job id, such as in `close()`, reports a failure.

        Pass `urns` instead of `matches` when the kept URNs are known, such as
        ones taken from `previous_stale_urns()`: they are looked up, not matched.
        Only URNs in the previous run's checkpoint are kept either way.

        The same matcher passed for several scopes, as `SkippedPaths` is for each
        skipped listing, is asked once per URN; every scope is still reported.

        The matcher sees only the URN string, because that is all a checkpoint
        stores. URNs that hash their key, such as containers, cannot be read back;
        a matcher can rebuild them from the previous run's other URNs, as
        `SkippedPaths` does from dataset names, or keep them all.

        Keeps apply to every stale-removal run of this source, such as each
        per-workspace checkpoint. Without stateful ingestion they do nothing.
        """
        if (matches is None) == (urns is None):
            raise ValueError("Pass exactly one of matches and urns")
        if urns is not None:
            self.stale_removal_keeps.add_urns(scope, urns)
        else:
            assert matches is not None
            self.stale_removal_keeps.add(scope, matches)
        for handler in self._stale_removal_handlers:
            handler.report_keep_after_removal(scope)

    #
    # Checkpointing specific support.
    #

    def _initialize_checkpointing_state_provider(self) -> None:
        self.ingestion_checkpointing_state_provider: Optional[
            IngestionCheckpointingProviderBase
        ] = None

        if (
            self.stateful_ingestion_config is None
            and self.ctx.graph
            and self.ctx.pipeline_name
        ):
            logger.info(
                "Stateful ingestion will be automatically enabled, as datahub-rest sink is used or `datahub_api` is specified"
            )
            self.stateful_ingestion_config = StatefulIngestionConfig(
                enabled=True,
                state_provider=DynamicTypedStateProviderConfig(type="datahub"),
            )

        if (
            self.stateful_ingestion_config is not None
            and self.stateful_ingestion_config.state_provider is not None
            and self.stateful_ingestion_config.enabled
        ):
            if self.ctx.pipeline_name is None:
                raise ConfigurationError(
                    "pipeline_name must be set when stateful ingestion is enabled. "
                    "Ingestion state is stored against it, so give it a value unique to "
                    "this source configuration and keep it stable across runs — two "
                    "recipes sharing one name corrupt each other's state."
                )
            checkpointing_state_provider_class = (
                ingestion_checkpoint_provider_registry.get(
                    self.stateful_ingestion_config.state_provider.type
                )
            )
            if checkpointing_state_provider_class is None:
                raise ConfigurationError(
                    f"Cannot find checkpoint provider class of type={self.stateful_ingestion_config.state_provider.type} "
                    " in the registry! Please check the type of the checkpointing provider in your config."
                )
            self.ingestion_checkpointing_state_provider = (
                checkpointing_state_provider_class.create(
                    config_dict=self.stateful_ingestion_config.state_provider.config,
                    ctx=self.ctx,
                )
            )
            assert self.ingestion_checkpointing_state_provider
            if self.stateful_ingestion_config.ignore_old_state:
                logger.warning(
                    "The 'ignore_old_state' config is True. The old checkpoint state will not be provided."
                )
            if self.stateful_ingestion_config.ignore_new_state:
                logger.warning(
                    "The 'ignore_new_state' config is True. The new checkpoint state will not be created."
                )
            # Add the checkpoint state provide to the platform context.
            self.ctx.register_checkpointer(self.ingestion_checkpointing_state_provider)

            logger.debug(
                f"Successfully created {self.stateful_ingestion_config.state_provider.type} state provider."
            )

    def register_stateful_ingestion_usecase_handler(
        self, usecase_handler: StatefulIngestionUsecaseHandlerBase
    ) -> None:
        """
        Registers a use-case handler with the common-base class.

        NOTE: The use-case handlers must invoke this method from their constructor(__init__) on the source.
        Also, the subclasses should not override this method.
        """
        assert usecase_handler.job_id not in self._usecase_handlers
        self._usecase_handlers[usecase_handler.job_id] = usecase_handler

    def is_stateful_ingestion_configured(self) -> bool:
        if (
            self.stateful_ingestion_config is not None
            and self.stateful_ingestion_config.enabled
            and self.ingestion_checkpointing_state_provider is not None
        ):
            return True
        return False

    def create_checkpoint(self, job_id: JobId) -> Optional[Checkpoint]:
        """
        Template base-class method that delegates the initial checkpoint state creation to
        the appropriate use-case handler registered for the job_id.
        """
        if job_id not in self._usecase_handlers:
            raise ValueError(f"No use-case handler for job_id{job_id}")
        return self._usecase_handlers[job_id].create_checkpoint()

    def is_checkpointing_enabled(self, job_id: JobId) -> bool:
        """
        Template base-class method that delegates the check if checkpointing is enabled for the job
        to the appropriate use-case handler registered for the job_id.
        """
        if job_id not in self._usecase_handlers:
            raise ValueError(f"No use-case handler for job_id{job_id}")
        return self._usecase_handlers[job_id].is_checkpointing_enabled()

    def _get_last_checkpoint(
        self, job_id: JobId, checkpoint_state_class: Type[StateType]
    ) -> Optional[Checkpoint]:
        """
        This is a template method implementation for querying the last checkpoint state.
        """
        last_checkpoint: Optional[Checkpoint] = None
        if self.is_stateful_ingestion_configured():
            # Obtain the latest checkpoint from GMS for this job.
            assert self.ctx.pipeline_name
            assert self.ingestion_checkpointing_state_provider
            last_checkpoint_aspect = (
                self.ingestion_checkpointing_state_provider.get_latest_checkpoint(
                    pipeline_name=self.ctx.pipeline_name,
                    job_name=job_id,
                )
            )

            # Convert it to a first-class Checkpoint object.
            last_checkpoint = Checkpoint[StateType].create_from_checkpoint_aspect(
                job_name=job_id,
                checkpoint_aspect=last_checkpoint_aspect,
                state_class=checkpoint_state_class,
            )
        return last_checkpoint

    # Base-class implementations for common state management tasks.
    def get_last_checkpoint(
        self, job_id: JobId, checkpoint_state_class: Type[StateType]
    ) -> Optional[Checkpoint[StateType]]:
        if not self.is_stateful_ingestion_configured() or (
            self.stateful_ingestion_config
            and self.stateful_ingestion_config.ignore_old_state
        ):
            return None

        if job_id not in self.last_checkpoints:
            self.last_checkpoints[job_id] = self._get_last_checkpoint(
                job_id, checkpoint_state_class
            )
        return self.last_checkpoints[job_id]

    def get_current_checkpoint(self, job_id: JobId) -> Optional[Checkpoint]:
        if not self.is_stateful_ingestion_configured():
            return None

        if job_id not in self.cur_checkpoints:
            self.cur_checkpoints[job_id] = (
                self.create_checkpoint(job_id)
                if self.is_checkpointing_enabled(job_id)
                else None
            )
        return self.cur_checkpoints[job_id]

    def _prepare_checkpoint_states_for_commit(self) -> None:
        # Perform validations
        if not self.is_stateful_ingestion_configured():
            return None
        assert self.stateful_ingestion_config

        if (
            self.stateful_ingestion_config
            and self.stateful_ingestion_config.ignore_new_state
        ):
            logger.info(
                "The `ignore_new_state` config is True. Not committing current checkpoint."
            )
            return None
        if self.ctx.dry_run_mode or self.ctx.preview_mode:
            logger.warning(
                f"Will not be committing checkpoints in dry_run_mode(={self.ctx.dry_run_mode})"
                f" or preview_mode(={self.ctx.preview_mode})."
            )
            return None

        # Prepare the state the checkpointing provider should commit.
        job_checkpoint_aspects: Dict[JobId, DatahubIngestionCheckpointClass] = {}
        for job_name, job_checkpoint in self.cur_checkpoints.items():
            if job_checkpoint is None:
                continue
            job_checkpoint.prepare_for_commit()
            try:
                checkpoint_aspect = job_checkpoint.to_checkpoint_aspect(
                    self.stateful_ingestion_config.max_checkpoint_state_size
                )
            except Exception as e:
                logger.error(
                    f"Failed to convert checkpoint to aspect for job {job_name}. It will not be committed.",
                    e,
                )
            else:
                if checkpoint_aspect is not None:
                    job_checkpoint_aspects[job_name] = checkpoint_aspect

        # Set the state to commit in the provider.
        assert self.ingestion_checkpointing_state_provider
        self.ingestion_checkpointing_state_provider.state_to_commit.update(
            job_checkpoint_aspects
        )

    def prepare_for_commit(self) -> None:
        """NOTE: Sources should call this method from their close method."""
        self._prepare_checkpoint_states_for_commit()
