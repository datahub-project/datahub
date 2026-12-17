import logging
from collections import Counter
from dataclasses import dataclass, field
from typing import Callable, Dict, Iterable, List, Optional, Sequence, Set, Type, cast

from pydantic import Field

from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.mcp_builder import entity_supports_aspect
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

    remove_stale_metadata: bool = Field(
        default=True,
        description="Soft-deletes the entities present in the last successful run but missing in the current run with stateful_ingestion enabled.",
    )
    fail_safe_threshold: float = Field(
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


@dataclass(frozen=True)
class KeptFromStaleRemoval:
    scope: str
    matches: Callable[[str], bool]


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
    # A part of the source a run skipped (e.g. a folder whose listing failed) keeps
    # its entities from the previous run, so stale removal can still run for the
    # rest instead of being turned off by a failure.
    stale_removal_kept_scopes: LossyList[str] = field(default_factory=LossyList)
    stale_removal_kept_entities: int = 0
    # Underscored so the report summary leaves the matchers out.
    _stale_removal_keeps: List[KeptFromStaleRemoval] = field(
        default_factory=list, init=False, repr=False, compare=False
    )
    _broken_keeps: Set[int] = field(
        default_factory=set, init=False, repr=False, compare=False
    )

    def keep_from_stale_removal(
        self, scope: str, matches: Callable[[str], bool]
    ) -> None:
        """Keep a scope this run skipped from stale entity removal.

        Call it when the source skipped part of what it reads (for example a folder whose
        listing failed) and reported that with a warning rather than a failure. The rest of
        the run still gets stale removal.

        `matches` is called only for URNs that were in the previous run's checkpoint and
        that this run did not emit; a match keeps the URN in the new checkpoint. If
        `matches` raises, every URN not yet checked is kept for this run, with one warning.

        The matcher sees only the URN string, because that is all a checkpoint stores.
        URNs that hash their key, such as containers, cannot be placed in a scope, so a
        matcher has to keep all of them or none.

        Keeps live on the report, the one object a source shares with the stale-removal
        processor it does not hold. They therefore apply to every stale-removal run that
        uses this report, such as each per-workspace checkpoint of one source.
        """
        self.stale_removal_kept_scopes.append(scope)
        self._stale_removal_keeps.append(
            KeptFromStaleRemoval(scope=scope, matches=matches)
        )

    @property
    def stale_removal_keeps(self) -> Sequence[KeptFromStaleRemoval]:
        return tuple(self._stale_removal_keeps)

    def is_kept_from_stale_removal(self, urn: str) -> bool:
        for index, keep in enumerate(self._stale_removal_keeps):
            if index in self._broken_keeps:
                return True
            try:
                if keep.matches(urn):
                    return True
            except Exception as e:
                # A broken matcher must not fail stale removal for the whole source,
                # so from here on it keeps everything, which is the safe side.
                self._broken_keeps.add(index)
                self.warning(
                    title="Could not check entities against a skipped scope",
                    message="Entities from the previous run not yet checked were kept "
                    "from stale entity removal for this run.",
                    context=keep.scope,
                    exc=e,
                )
                return True
        return False

    def report_stale_entity_soft_deleted(self, urn: str) -> None:
        self.soft_deleted_stale_entities.append(urn)

    def report_last_state_non_deletable_entities(self, urn: str) -> None:
        self.last_state_non_deletable_entities.append(urn)


def auto_stale_entity_removal(
    stale_entity_removal_handler: "StaleEntityRemovalHandler",
    stream: Iterable[MetadataWorkUnit],
) -> Iterable[MetadataWorkUnit]:
    """
    Record all entities that are found, and emit removals for any that disappeared in this run.
    """

    for wu in stream:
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

    def gen_removed_entity_workunits(self) -> Iterable[MetadataWorkUnit]:
        if not self.is_checkpointing_enabled() or self._ignore_old_state():
            return
        logger.debug("Checking for stale entity removal.")
        last_checkpoint = self.state_provider.get_last_checkpoint(
            self.job_id, self.state_type_class
        )
        if not last_checkpoint:
            return
        cur_checkpoint = self.state_provider.get_current_checkpoint(self.job_id)
        assert cur_checkpoint is not None
        # Get the underlying states
        last_checkpoint_state: GenericCheckpointState = last_checkpoint.state
        cur_checkpoint_state = cast(GenericCheckpointState, cur_checkpoint.state)

        assert self.stateful_ingestion_config

        # On a failure the whole previous state is copied forward below, which
        # already covers every kept scope.
        if self.report.stale_removal_keeps and not self.report.failures:
            self._keep_skipped_entities(last_checkpoint_state, cur_checkpoint_state)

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

        if not copy_previous_state_and_exit and self.report.events_produced == 0:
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

    def _keep_skipped_entities(
        self,
        last_checkpoint_state: GenericCheckpointState,
        cur_checkpoint_state: GenericCheckpointState,
    ) -> None:
        # Materialized first: adding kept URNs to the current state below would
        # otherwise change the difference while it is being read.
        not_emitted = list(
            last_checkpoint_state.get_urns_not_in(
                type="*", other_checkpoint_state=cur_checkpoint_state
            )
        )
        # Counted per run, not read back from the report: one report can serve
        # several stale-removal runs (e.g. one checkpoint per workspace).
        kept = 0
        for urn in not_emitted:
            if self.report.is_kept_from_stale_removal(urn):
                self.add_entity_to_state(guess_entity_type(urn), urn)
                kept += 1
        if not kept:
            return
        self.report.stale_removal_kept_entities += kept
        self.report.warning(
            title="Kept entities the source skipped from stale entity removal",
            message="Entities from the previous run under parts of the source "
            "this run skipped were kept instead of being soft-deleted.",
            context=f"{kept} entities kept; skipped: {self._kept_scopes_summary()}",
            log=False,
        )

    def _kept_scopes_summary(self) -> str:
        scopes = self.report.stale_removal_kept_scopes
        # A LossyList holds a sample; len() is the total number of scopes added.
        sampled = list(scopes)
        summary = ", ".join(sampled)
        if len(scopes) > len(sampled):
            summary += f" and {len(scopes) - len(sampled)} more"
        return summary

    def add_entity_to_state(self, type: str, urn: str) -> None:
        if not self.is_checkpointing_enabled() or self._ignore_new_state():
            return
        cur_checkpoint = self.state_provider.get_current_checkpoint(self.job_id)
        assert cur_checkpoint is not None
        cur_state = cast(GenericCheckpointState, cur_checkpoint.state)
        cur_state.add_checkpoint_urn(type=type, urn=urn)
