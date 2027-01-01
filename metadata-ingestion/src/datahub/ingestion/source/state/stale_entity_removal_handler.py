import logging
from collections import Counter
from dataclasses import dataclass, field
from typing import Dict, Iterable, List, Optional, Sequence, Set, Type, cast

import pydantic

from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.mcp_builder import entity_supports_aspect
from datahub.ingestion.api.control_workunit import (
    SourceWorkUnit,
    StaleRemovalControl,
    StaleRemovalForceKeep,
    StaleRemovalKeepPrevious,
    consumes_control,
)
from datahub.ingestion.api.ingestion_job_checkpointing_provider_base import JobId
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.state.checkpoint import Checkpoint
from datahub.ingestion.source.state.entity_removal_state import (
    STATEFUL_INGESTION_IGNORED_ENTITY_TYPES,
    GenericCheckpointState,
)
from datahub.ingestion.source.state.stateful_ingestion_base import (
    StatefulIngestionConfig,
    StatefulIngestionConfigBase,
    StatefulIngestionReport,
    StateProviderWrapper,
)
from datahub.ingestion.source.state.use_case_handler import (
    StatefulIngestionUsecaseHandlerBase,
)
from datahub.metadata.schema_classes import StatusClass
from datahub.utilities.lossy_collections import LossyList
from datahub.utilities.urns.urn import guess_entity_type

logger: logging.Logger = logging.getLogger(__name__)


class StatefulStaleMetadataRemovalConfig(StatefulIngestionConfig):
    """
    Base specialized config for Stateful Ingestion with stale metadata removal capability.
    """

    remove_stale_metadata: bool = pydantic.Field(
        default=True,
        description="Soft-deletes the entities present in the last successful run but missing in the current run with stateful_ingestion enabled.",
    )
    fail_safe_threshold: float = pydantic.Field(
        default=75.0,
        description="Prevents large amount of soft deletes & the state from committing from accidental changes to the source configuration if the relative change percent in entities compared to the previous state is above the 'fail_safe_threshold'.",
        le=100.0,
        ge=0.0,
    )


@dataclass
class EntityTypeDeletionSummary:
    previous_checkpoint_count: int = 0
    current_checkpoint_count: int = 0
    soft_deleted_count: int = 0


# TODO: Move StaleEntityRemovalSourceReport fields (soft_deleted_stale_entities,
# last_state_non_deletable_entities, entity_type_deletion_summary) into a
# WorkunitProcessorReport subclass on StaleEntityRemovalProcessor and register
# it via source_report.workunit_processor_reports["stale_entity_removal"], so
# stale-removal metrics are captured alongside other workunit processor metrics.
@dataclass
class StaleEntityRemovalSourceReport(StatefulIngestionReport):
    soft_deleted_stale_entities: LossyList[str] = field(default_factory=LossyList)
    last_state_non_deletable_entities: LossyList[str] = field(default_factory=LossyList)
    entity_type_deletion_summary: Dict[str, EntityTypeDeletionSummary] = field(
        default_factory=dict
    )
    # Entities the run did not emit but declared present, by kind of keep.
    stale_removal_kept_entities: int = 0
    stale_removal_force_kept: int = 0
    # Why, so a run that skips removals because a source asked to doesn't look
    # like one that had nothing to remove.
    stale_removal_keep_reasons: Dict[str, int] = field(default_factory=dict)

    def report_stale_removal_keep(self, reason: str, count: int) -> None:
        self.stale_removal_keep_reasons[reason] = (
            self.stale_removal_keep_reasons.get(reason, 0) + count
        )

    def report_stale_entity_soft_deleted(self, urn: str) -> None:
        self.soft_deleted_stale_entities.append(urn)

    def report_last_state_non_deletable_entities(self, urn: str) -> None:
        self.last_state_non_deletable_entities.append(urn)


@consumes_control(StaleRemovalControl)
def auto_stale_entity_removal(
    stale_entity_removal_handler: "StaleEntityRemovalHandler",
    stream: Iterable[SourceWorkUnit],
) -> Iterable[MetadataWorkUnit]:
    """
    Record all entities that are found, and emit removals for any that disappeared in this run.

    Keeps yielded in the stream apply to this stream only, so a source that runs one
    stage per workspace never keeps another workspace's entities.
    """
    keep_previous: List[StaleRemovalKeepPrevious] = []

    for wu in stream:
        if isinstance(wu, StaleRemovalKeepPrevious):
            keep_previous.append(wu)
            continue
        if isinstance(wu, StaleRemovalForceKeep):
            stale_entity_removal_handler.force_keep(wu)
            continue
        if not isinstance(wu, MetadataWorkUnit):
            raise TypeError(f"Unknown stale-removal control: {type(wu).__name__}")

        urn = wu.get_urn()

        if wu.is_primary_source:
            entity_type = guess_entity_type(urn)
            if (
                entity_type is not None
                and entity_type not in STATEFUL_INGESTION_IGNORED_ENTITY_TYPES
            ):
                stale_entity_removal_handler.add_entity_to_state(entity_type, urn)
        else:
            stale_entity_removal_handler.add_urn_to_skip(urn)

        yield wu

    # Clean up stale entities.
    if keep_previous:
        yield from stale_entity_removal_handler.gen_removed_entity_workunits(
            keep_previous=keep_previous
        )
    else:
        # A handler outside this repo may override the method without the argument.
        yield from stale_entity_removal_handler.gen_removed_entity_workunits()


class StaleEntityRemovalHandler(
    StatefulIngestionUsecaseHandlerBase["GenericCheckpointState"]
):
    """
    The stateful ingestion helper class that handles stale entity removal.
    This contains the generic logic for all sources that need to support stale entity removal for all the states
    derived from GenericCheckpointState.
    """

    def __init__(
        self,
        state_provider: StateProviderWrapper,
        report: "StaleEntityRemovalSourceReport",
        config: StatefulIngestionConfigBase[StatefulStaleMetadataRemovalConfig],
        state_type_class: Type["GenericCheckpointState"],
        pipeline_name: Optional[str],
        run_id: str,
        platform: Optional[str] = None,
    ):
        self.state_provider = state_provider
        self.report = report
        self.platform = platform
        self.state_type_class = state_type_class
        self.pipeline_name = pipeline_name
        self.run_id = run_id
        self.stateful_ingestion_config: Optional[StatefulStaleMetadataRemovalConfig] = (
            config.stateful_ingestion
        )
        self.checkpointing_enabled: bool = bool(
            self.state_provider.is_stateful_ingestion_configured()
            and self.stateful_ingestion_config
            and self.stateful_ingestion_config.remove_stale_metadata
        )
        self._job_id = self._init_job_id()
        self._urns_to_skip: Set[str] = set()
        self.state_provider.register_stateful_ingestion_usecase_handler(self)

    @classmethod
    def compute_job_id(
        cls, platform: Optional[str], unique_id: Optional[str] = None
    ) -> JobId:
        # Handle backward-compatibility for existing sources.
        backward_comp_platform_to_job_name: Dict[str, str] = {
            "bigquery": "ingest_from_bigquery_source",
            "dbt": "dbt_stateful_ingestion",
            "glue": "glue_stateful_ingestion",
            "kafka": "ingest_from_kafka_source",
            "pulsar": "ingest_from_pulsar_source",
            "snowflake": "common_ingest_from_sql_source",
        }
        if platform in backward_comp_platform_to_job_name:
            return JobId(backward_comp_platform_to_job_name[platform])

        # Default name for everything else
        job_name_suffix = "stale_entity_removal"
        # Used with set_job_id when creating multiple checkpoints in one recipe source
        # Because job_id is used as dictionary key when committing checkpoint, we have to set a new job_id
        # Refer to https://github.com/datahub-project/datahub/blob/master/metadata-ingestion/src/datahub/ingestion/source/state/stateful_ingestion_base.py#L390
        unique_suffix = f"_{unique_id}" if unique_id else ""
        return JobId(
            f"{platform}_{job_name_suffix}{unique_suffix}"
            if platform
            else job_name_suffix
        )

    def _init_job_id(self, unique_id: Optional[str] = None) -> JobId:
        platform: Optional[str] = self.platform or "default"
        return self.compute_job_id(platform, unique_id)

    def _ignore_old_state(self) -> bool:
        if (
            self.stateful_ingestion_config is not None
            and self.stateful_ingestion_config.ignore_old_state
        ):
            return True
        return False

    def _ignore_new_state(self) -> bool:
        if (
            self.stateful_ingestion_config is not None
            and self.stateful_ingestion_config.ignore_new_state
        ):
            return True
        return False

    @property
    def job_id(self) -> JobId:
        return self._job_id

    def set_job_id(self, unique_id):
        self._job_id = self._init_job_id(unique_id)

    def is_checkpointing_enabled(self) -> bool:
        return self.checkpointing_enabled

    def _get_state_obj(self):
        return self.state_type_class()

    def create_checkpoint(self) -> Optional[Checkpoint]:
        if self.is_checkpointing_enabled() and not self._ignore_new_state():
            assert self.stateful_ingestion_config is not None
            assert self.pipeline_name is not None
            return Checkpoint(
                job_name=self.job_id,
                pipeline_name=self.pipeline_name,
                run_id=self.run_id,
                state=self._get_state_obj(),
            )
        return None

    def _create_soft_delete_workunit(self, urn: str) -> MetadataWorkUnit:
        logger.info(f"Soft-deleting stale entity - {urn}")
        mcp = MetadataChangeProposalWrapper(
            entityUrn=urn,
            aspect=StatusClass(removed=True),
        )
        wu = MetadataWorkUnit(id=f"soft-delete-{urn}", mcp=mcp)
        self.report.report_workunit(wu)
        self.report.report_stale_entity_soft_deleted(urn)
        return wu

    def add_urn_to_skip(self, urn: str) -> None:
        # We previously had bugs where sources (e.g. dbt) would add non-primary entity urns
        # to the state object. While we've (hopefully) fixed those bugs, we still have
        # old urns lingering in the previous state objects. To avoid accidentally removing
        # those, the source should call this method to track any urns that it previously was
        # erroneously adding to the state object, so that we can skip them when issuing
        # soft-deletions.
        #
        # Note that this isn't foolproof: if someone were to update acryl-datahub at the
        # same time as a non-primary entity disappeared from their ingestion, we'd
        # still issue a soft-delete for that entity. However, this shouldn't be a frequent
        # occurrence and can be fixed by re-running the primary ingestion.

        self._urns_to_skip.add(urn)

    @staticmethod
    def _build_checkpoint_comparison(
        last_checkpoint_state: GenericCheckpointState,
        cur_checkpoint_state: GenericCheckpointState,
    ) -> Dict[str, "EntityTypeDeletionSummary"]:
        previous_counts = Counter(
            guess_entity_type(urn) for urn in last_checkpoint_state.urns
        )
        current_counts = Counter(
            guess_entity_type(urn) for urn in cur_checkpoint_state.urns
        )

        return {
            entity_type: EntityTypeDeletionSummary(
                previous_checkpoint_count=previous_counts[entity_type],
                current_checkpoint_count=current_counts[entity_type],
            )
            for entity_type in sorted(
                set(previous_counts.keys()) | set(current_counts.keys())
            )
        }

    def force_keep(self, keep: StaleRemovalForceKeep) -> None:
        if not self.is_checkpointing_enabled():
            return
        for urn in keep.urns:
            self.add_entity_to_state("", urn)
        self.report.stale_removal_force_kept += len(keep.urns)
        self.report.report_stale_removal_keep(
            keep.reason or "force-kept", len(keep.urns)
        )
        logger.info(
            f"Kept {len(keep.urns)} entities: {keep.reason or 'known to exist'}"
        )

    def _keep_previous(
        self,
        keeps: Sequence[StaleRemovalKeepPrevious],
        last_state: GenericCheckpointState,
        cur_state: GenericCheckpointState,
    ) -> bool:
        """Records the last run's URNs that any keep selects. Returns whether any
        was selected, which shows that the source was read."""
        selected_any = False
        kept_by_reason: Dict[str, int] = Counter()
        selected: List[str] = []
        present = set(cur_state.urns)
        try:
            for urn in last_state.urns:
                # In a run without metadata, what is present was force-kept. Asking
                # about it tells whether the source found it unchanged.
                is_present = urn in present
                if is_present and (selected_any or self.report.events_produced):
                    continue
                keep = next((k for k in keeps if k.where(urn)), None)
                if keep is None:
                    continue
                selected_any = True
                if not is_present:
                    selected.append(urn)
                    kept_by_reason[keep.reason or "unchanged"] += 1
        except Exception as e:
            self.report.failure(
                title="Could not decide what to keep from stale entity removal",
                message="The source's keep function raised, so no entity is soft-deleted.",
                context=f"job_id={self.job_id}",
                exc=e,
            )
            return False
        for urn in selected:
            self.add_entity_to_state("", urn)
        self.report.stale_removal_kept_entities += len(selected)
        for reason, count in kept_by_reason.items():
            self.report.report_stale_removal_keep(reason, count)
            logger.info(f"Kept {count} entities of the last run: {reason}")
        return selected_any

    def gen_removed_entity_workunits(
        self,
        keep_previous: Sequence[StaleRemovalKeepPrevious] = (),
    ) -> Iterable[MetadataWorkUnit]:
        if not self.is_checkpointing_enabled() or self._ignore_old_state():
            return
        logger.debug("Checking for stale entity removal.")
        last_checkpoint = self.state_provider.get_last_checkpoint(
            self.job_id, self.state_type_class
        )
        if not last_checkpoint:
            if keep_previous:
                self.report.info(
                    title="No last run to keep entities from",
                    message="Anything the source skipped as unchanged is not tracked, "
                    "so it is not removed once it is gone. Run a full ingestion if "
                    "this is not the first run.",
                    context=f"job_id={self.job_id}",
                )
            return
        cur_checkpoint = self.state_provider.get_current_checkpoint(self.job_id)
        assert cur_checkpoint is not None
        # Get the underlying states
        last_checkpoint_state: GenericCheckpointState = last_checkpoint.state
        cur_checkpoint_state = cast(GenericCheckpointState, cur_checkpoint.state)

        assert self.stateful_ingestion_config

        found_unchanged = False
        # A failed run copies the whole previous state below, so keeps add nothing.
        if keep_previous and not self.report.failures:
            found_unchanged = self._keep_previous(
                keep_previous, last_checkpoint_state, cur_checkpoint_state
            )

        # Compute per-entity-type summary before any early-exit checks
        # so the summary is always available in the report.
        self.report.entity_type_deletion_summary = self._build_checkpoint_comparison(
            last_checkpoint_state, cur_checkpoint_state
        )
        copy_previous_state_and_exit = False

        # If the source already had a failure, skip soft-deletion.
        # TODO: Eventually, switch this to check if anything in the pipeline had a failure so far, not just the source.
        if self.report.failures:
            self.report.warning(
                title="Skipping stateful ingestion / stale entity removal",
                message="The soft-deletion of stale entities will be skipped because the source reported a failure.",
                log=False,
            )
            copy_previous_state_and_exit = True

        # A run that kept last run's entities looked at the source and found them
        # unchanged. A StaleRemovalForceKeep only says that something exists.
        if (
            not copy_previous_state_and_exit
            and self.report.events_produced == 0
            and not found_unchanged
        ):
            self.report.failure(
                title="Skipping stateful ingestion / stale entity removal",
                message="The source did not produce any metadata. Despite stateful ingestion being enabled, we will not delete any metadata. "
                "This is a fail-safe mechanism to prevent the accidental deletion of all entities.",
            )
            copy_previous_state_and_exit = True

        # Check if the entity delta is below the fail-safe threshold.
        entity_difference_percent = cur_checkpoint_state.get_percent_entities_changed(
            last_checkpoint_state
        )
        if not copy_previous_state_and_exit and (
            entity_difference_percent
            > self.stateful_ingestion_config.fail_safe_threshold
            # Adding this check to protect against cases where get_percent_entities_changed returns over 100%.
            # This previously happened due to a bug in the implementation, which caused this condition to be
            # triggered too frequently.
            and self.stateful_ingestion_config.fail_safe_threshold < 100.0
        ):
            # Log the failure. This would prevent the current state from getting committed.
            self.report.failure(
                title="Skipping stateful ingestion / stale entity removal",
                message="Entity difference exceeds fail_safe_threshold; skipping stale entity removal. "
                "To update, set stateful_ingestion.fail_safe_threshold in your recipe.",
                context=f"previous_run={last_checkpoint_state.urn_count()} entities, "
                f"current_run={cur_checkpoint_state.urn_count()} entities, "
                f"change={entity_difference_percent:.1f}%, "
                f"threshold={self.stateful_ingestion_config.fail_safe_threshold}",
            )
            copy_previous_state_and_exit = True

        if copy_previous_state_and_exit:
            logger.info(
                f"Copying urns from last state (size {len(last_checkpoint_state.urns)}) to current state (size {len(cur_checkpoint_state.urns)}) "
                "to ensure stale entities from previous runs are deleted on the next successful run."
            )
            for urn in last_checkpoint_state.urns:
                self.add_entity_to_state("", urn)
            return

        # Everything looks good, emit the soft-deletion workunits
        for urn in last_checkpoint_state.get_urns_not_in(
            type="*", other_checkpoint_state=cur_checkpoint_state
        ):
            entity_type = guess_entity_type(urn)
            if (
                entity_type in STATEFUL_INGESTION_IGNORED_ENTITY_TYPES
                or not entity_supports_aspect(entity_type, StatusClass)
            ):
                # If any entity does not support aspect 'status' then skip that entity urn
                self.report.report_last_state_non_deletable_entities(urn)
                continue
            if urn in self._urns_to_skip:
                self.report.report_last_state_non_deletable_entities(urn)
                logger.debug(
                    f"Not soft-deleting entity {urn} since it is in urns_to_skip"
                )
                continue
            self.report.entity_type_deletion_summary[
                entity_type
            ].soft_deleted_count += 1
            yield self._create_soft_delete_workunit(urn)

    def add_entity_to_state(self, type: str, urn: str) -> None:
        if not self.is_checkpointing_enabled() or self._ignore_new_state():
            return
        cur_checkpoint = self.state_provider.get_current_checkpoint(self.job_id)
        assert cur_checkpoint is not None
        cur_state = cast(GenericCheckpointState, cur_checkpoint.state)
        cur_state.add_checkpoint_urn(type=type, urn=urn)
