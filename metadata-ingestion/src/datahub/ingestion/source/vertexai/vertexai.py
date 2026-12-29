import itertools
import logging
from contextlib import nullcontext
from dataclasses import replace
from datetime import timedelta
from typing import Dict, Generator, Iterable, List, Literal, Optional, Set, Tuple

from google.api_core.exceptions import GoogleAPICallError
from google.cloud import aiplatform, aiplatform_v1
from google.cloud.aiplatform.base import VertexAiResourceNoun
from google.cloud.aiplatform.models import Model
from google.cloud.aiplatform_v1 import MetadataServiceClient
from google.cloud.resourcemanager_v3 import ProjectsClient
from google.oauth2 import service_account
from typing_extensions import LiteralString

from datahub.configuration.env_vars import get_vertexai_disable_parallelism
from datahub.emitter.mce_builder import make_dataplatform_instance_urn
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.mcp_builder import ProjectIdKey, gen_containers
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.decorators import (
    SupportStatus,
    capability,
    config_class,
    platform_name,
    support_status,
)
from datahub.ingestion.api.source import SourceCapability
from datahub.ingestion.api.source_helpers import auto_workunit
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.common.gcp_project_filter import (
    GcpProjectFilterConfig,
    resolve_gcp_projects,
)
from datahub.ingestion.source.common.subtypes import MLAssetSubTypes
from datahub.ingestion.source.state.stateful_ingestion_base import (
    StatefulIngestionSourceBase,
)
from datahub.ingestion.source.vertexai.vertexai_builder import (
    VertexAIExternalURLBuilder,
    VertexAINameFormatter,
    VertexAIURIParser,
    VertexAIUrnBuilder,
)
from datahub.ingestion.source.vertexai.vertexai_config import VertexAIConfig
from datahub.ingestion.source.vertexai.vertexai_constants import (
    BACKING_JOBS_NOT_LINKED,
    BACKING_JOBS_NOT_LINKED_TITLE,
    BACKING_JOBS_SKIPPED,
    BACKING_JOBS_SKIPPED_TITLE,
    GLOBAL_LOCATION,
    INCREMENTAL_LINEAGE_IGNORED,
    INCREMENTAL_LINEAGE_IGNORED_TITLE,
    INCREMENTAL_READS_NO_CONNECTION,
    INCREMENTAL_READS_NO_CONNECTION_TITLE,
    LINKS_NOT_ADDED_LATER,
    LINKS_NOT_ADDED_LATER_TITLE,
    LOCATIONS_SKIPPED,
    LOCATIONS_SKIPPED_TITLE,
    MODEL_LINKS_NOT_WRITTEN,
    MODEL_LINKS_NOT_WRITTEN_TITLE,
    OLDER_RUNS_NOT_READ,
    OLDER_RUNS_NOT_READ_TITLE,
    PIPELINES_NOT_CHECKED,
    PIPELINES_NOT_CHECKED_TITLE,
    PLATFORM,
    QUOTA_WAITS_RATE_LIMIT_OFF,
    QUOTA_WAITS_RATE_LIMIT_ON,
    QUOTA_WAITS_TITLE,
    REGION_DISCOVERY_FAILED,
    REGION_UNCHECKED,
    REGION_UNCHECKED_AFTER_DISCOVERY,
    REGION_UNCHECKED_AFTER_DISCOVERY_NONE_READ,
    REGION_UNCHECKED_TITLE,
    REGION_UNKNOWN,
    REGION_UNKNOWN_TITLE,
    RUN_NOT_READ_AGAIN,
    RUN_NOT_READ_AGAIN_TITLE,
    SKIP_UNCHANGED_NOT_AVAILABLE,
    SKIP_UNCHANGED_NOT_AVAILABLE_TITLE,
    SKIPPED_MULTI_REGIONS,
    SKIPPED_NEWER_REGIONS,
    SKIPPED_UNSUPPORTED,
    TEMPORARY_RETRIES_MESSAGE,
    TEMPORARY_RETRIES_TITLE,
    UNMATCHED_SAMPLE_SIZE,
    WINDOW_SWITCH_IGNORED,
    WINDOW_SWITCH_IGNORED_TITLE,
    DetailCalls,
    ExternalURLs,
    MLMetadataDefaults,
    ResourceCategory,
    ResourceCategoryType,
    ResourceKinds,
    ResourceReads,
)
from datahub.ingestion.source.vertexai.vertexai_experiment_extractor import (
    VertexAIExperimentExtractor,
)
from datahub.ingestion.source.vertexai.vertexai_ml_metadata_helper import (
    MLMetadataHelper,
)
from datahub.ingestion.source.vertexai.vertexai_model_extractor import (
    VertexAIModelExtractor,
)
from datahub.ingestion.source.vertexai.vertexai_models import (
    FlowRun,
    LineageMetadata,
    MLMetadataConfig,
    ModelMetadata,
    ModelUsageTracker,
    ScopeLinks,
    VertexAIResourceCategoryKey,
)
from datahub.ingestion.source.vertexai.vertexai_pipeline_extractor import (
    SeenPipelines,
    VertexAIPipelineExtractor,
)
from datahub.ingestion.source.vertexai.vertexai_read_ledger import ReadLedger
from datahub.ingestion.source.vertexai.vertexai_report import VertexAISourceReport
from datahub.ingestion.source.vertexai.vertexai_scope import (
    CarryForward,
    CheckpointReadError,
    DetailResult,
    ErrorKind,
    Scope,
    StoppedScopes,
    classify_error,
    error_message,
    error_title,
    scope_context,
    urn_entity_name,
)
from datahub.ingestion.source.vertexai.vertexai_state import (
    VertexAIStateHandler,
    advance_saved_time,
    job_window_start,
    window_to_save,
)
from datahub.ingestion.source.vertexai.vertexai_training_extractor import (
    VertexAITrainingExtractor,
)
from datahub.ingestion.source.vertexai.vertexai_utils import (
    QuotaKey,
    QuotaRetryBudget,
    VertexCaller,
    call_vertex,
    get_project_container,
    get_resource_category_container,
)
from datahub.metadata.schema_classes import (
    ContainerClass,
    DataPlatformInstanceClass,
    SubTypesClass,
)
from datahub.metadata.urns import DataPlatformUrn, VersionSetUrn
from datahub.utilities.guarded_collections import GuardedSet
from datahub.utilities.ratelimiter import RateLimiter
from datahub.utilities.threaded_iterator_executor import ThreadedIteratorExecutor

logger = logging.getLogger(__name__)

_MODEL_STEP_KINDS = [
    ResourceKinds.MODEL,
    ResourceKinds.MODEL_GROUP,
    ResourceKinds.ENDPOINT,
    ResourceKinds.MODEL_EVALUATION,
]


def _quota_context(key: QuotaKey) -> str:
    return Scope(project=key.project_id, region=key.region, kind=key.kind).context()


def _sdk_reads(region: str) -> bool:
    # The check `aiplatform.init` runs: the installed SDK's own region list.
    try:
        return aiplatform.utils.validate_region(region)
    except ValueError:
        return False


# Title and message of the warning for a discovered project, by error kind.
_DISCOVERED_PROJECT_WARNINGS: Dict[ErrorKind, Tuple[str, str]] = {
    ErrorKind.PROJECT_WIDE: (
        "Project skipped: API not enabled or project invalid",
        "The Vertex AI API is disabled for this project, or the project is invalid; skipping it. Its earlier entities are kept, except experiment folders when an 'Experiment folders not kept while unreadable' warning names the project.",
    ),
    ErrorKind.REFUSED: (
        "Project skipped: no Vertex AI access",
        "The service account has no Vertex AI role on this project; skipping it. Its earlier entities are kept, except experiment folders when an 'Experiment folders not kept while unreadable' warning names the project. Grant a Vertex AI role or exclude the project with project_id_pattern.",
    ),
    ErrorKind.TRANSIENT: (
        "Project skipped: could not be read",
        "This discovered project could not be read because of a temporary error, so it is skipped for this run and read again on the next. Its earlier entities are kept.",
    ),
    ErrorKind.ITEM_LASTING: (
        "Project skipped: could not be read",
        "This discovered project could not be read, and the error repeats on every run. Its earlier entities are kept, except experiment folders when an 'Experiment folders not kept while unreadable' warning names the project. Exclude the project with project_id_pattern if it should not be ingested.",
    ),
}


@platform_name("Vertex AI", id=PLATFORM)
@config_class(VertexAIConfig)
@support_status(SupportStatus.BETA)
@capability(
    SourceCapability.DESCRIPTIONS,
    "Extract descriptions for Vertex AI Registered Models and Model Versions",
)
@capability(
    SourceCapability.LINEAGE_COARSE,
    "Enabled by default: training job → model, dataset → training job, and cross-platform lineage to GCS, BigQuery, S3, Snowflake, and Azure Blob Storage",
)
@capability(
    SourceCapability.CONTAINERS,
    "Enabled by default: Experiments are modeled as Container entities; model groups and pipeline templates create folder containers",
)
@capability(
    SourceCapability.DELETION_DETECTION,
    "Enabled by default via stateful ingestion",
)
@capability(
    SourceCapability.PLATFORM_INSTANCE,
    "Optionally set via the `platform_instance` config field to namespace resources when ingesting from multiple Vertex AI setups",
)
class VertexAISource(StatefulIngestionSourceBase):
    platform: Literal["vertexai"] = PLATFORM

    def __init__(self, ctx: PipelineContext, config: VertexAIConfig):
        super().__init__(config, ctx)
        self.config = config
        self.report: VertexAISourceReport = VertexAISourceReport()
        if "incremental_lineage" in config.model_fields_set:
            self.report.info(
                title=INCREMENTAL_LINEAGE_IGNORED_TITLE,
                message=INCREMENTAL_LINEAGE_IGNORED,
            )
        self.model_usage_tracker = ModelUsageTracker()

        # Initialize state handler for incremental ingestion
        self.state_handler = VertexAIStateHandler(
            source=self,
            stateful_ingestion_config=config.stateful_ingestion,
            skip_unchanged_runs=config.skip_unchanged_runs,
            lookback=timedelta(days=config.initial_lookback_days),
        )
        if config.skip_unchanged_runs and not self.state_handler.skips_unchanged():
            if not self.state_handler.AVAILABLE:
                self.report.info(
                    title=SKIP_UNCHANGED_NOT_AVAILABLE_TITLE,
                    message=SKIP_UNCHANGED_NOT_AVAILABLE,
                )
            elif self.state_handler.is_checkpointing_enabled():
                self.report.info(
                    title=INCREMENTAL_READS_NO_CONNECTION_TITLE,
                    message=INCREMENTAL_READS_NO_CONNECTION,
                )
            else:
                settings = {"skip_unchanged_runs", "initial_lookback_days"}
                self.report.info(
                    title=WINDOW_SWITCH_IGNORED_TITLE,
                    message=WINDOW_SWITCH_IGNORED,
                    context=", ".join(sorted(settings & config.model_fields_set)),
                )

        self._credentials = self._setup_credentials()
        self._stopped = StoppedScopes(rate_limit_enabled=config.rate_limit)
        self._carry = CarryForward(
            state_provider=self.state_provider,
            platform=self.platform,
            platform_instance=config.platform_instance,
            env=config.env,
            discovered=not config.project_ids,
            report=self.report,
        )
        self._ledger = ReadLedger(report=self.report, stopped=self._stopped)
        self._projects = self._resolve_target_projects()
        # Resolved when the run starts: the stale-removal checkpoint that
        # carry-forward writes to does not exist yet during __init__.
        self._project_to_regions: Dict[str, List[str]] = {}

        # By project and region, for those whose runs were listed.
        self._seen_pipelines: Dict[Tuple[str, str], SeenPipelines] = {}

        self._current_project_id: Optional[str] = None
        self._current_region: Optional[str] = None

        self.client = aiplatform
        self._metadata_client: Optional[MetadataServiceClient] = None
        self._ml_metadata_helper: Optional[MLMetadataHelper] = None

        self._quota_budget = QuotaRetryBudget()
        self._retried_kinds: GuardedSet[str] = GuardedSet()
        self._caller = VertexCaller(
            rate_limiter=RateLimiter(max_calls=config.requests_per_min, period=60)
            if config.rate_limit
            else nullcontext(),
            budget=self._quota_budget,
            quota_key=lambda kind: self._current_scope().quota_key(kind),
            on_retry=self._count_temporary_error_retries,
        )

        self._initialize_builders_and_extractors()

    def _setup_credentials(self) -> Optional[service_account.Credentials]:
        """Setup GCP service account credentials from config."""
        creds = self.config.get_credentials()
        return (
            service_account.Credentials.from_service_account_info(creds)
            if creds
            else None
        )

    def _resolve_target_projects(self) -> List[str]:
        """Resolve target GCP projects from config (single project or multi-project mode).

        After config validation, project_id is always migrated to project_ids, so
        project_id will be None in normal usage. Multi-project mode is always active.
        """
        filter_cfg = GcpProjectFilterConfig(
            project_ids=self.config.project_ids,
            project_labels=self.config.project_labels,
            project_id_pattern=self.config.project_id_pattern,
        )
        resolved_projects = resolve_gcp_projects(
            filter_cfg,
            self.report,
            projects_client=(
                ProjectsClient(credentials=self._credentials)
                if not self.config.project_ids
                else None
            ),
        )
        return [p.id for p in resolved_projects]

    def _resolve_project_regions(self) -> Dict[str, List[str]]:
        """Resolve regions for each project (either discover via API or use config)."""
        if not self.config.discover_regions:
            configured = self.config.get_listed_regions()
            if not self._configured_regions_listed(configured):
                return {}
            return {p: self._readable_regions(p, configured) for p in self._projects}
        return {
            p: self._readable_regions(p, self._discover_regions_for_project(p))
            for p in self._projects
        }

    def _configured_regions_listed(self, regions: List[str]) -> bool:
        """Fails every project, before any is read, if a configured region the SDK refuses is not a Vertex AI location or cannot be checked."""
        refused = [region for region in regions if not _sdk_reads(region)]
        if not refused or not self._projects:
            return True
        # Skipping a typo (us-eas1) would let stale removal soft-delete every
        # entity of the region meant (us-east1): names carry no region. The
        # regions are the recipe's, so the first project that answers checks
        # them for every project.
        locations: List[str] = []
        for checked_in in self._projects:
            error: Optional[Exception] = None
            try:
                locations = self._list_locations(checked_in)
            except Exception as e:
                error = e
                # A refusal or an API that is off belongs to this project. A
                # temporary error is the service's or the quota's, so the next
                # project would most likely fail the same way.
                if classify_error(e) in (ErrorKind.REFUSED, ErrorKind.PROJECT_WIDE):
                    continue
            break
        # An empty list cannot tell a newer region from a typo either.
        if not locations:
            self._fail_configured_regions(
                project_ids=self._projects,
                regions=refused,
                title=REGION_UNCHECKED_TITLE,
                message=REGION_UNCHECKED,
                exc=error,
                fail_run=True,
                checked_in=checked_in,
            )
            return False
        unknown = [region for region in refused if region.lower() not in locations]
        if unknown:
            self._fail_configured_regions(
                project_ids=self._projects,
                regions=unknown,
                title=REGION_UNKNOWN_TITLE,
                message=REGION_UNKNOWN,
                exc=None,
                fail_run=True,
                checked_in=checked_in,
            )
        return not unknown

    def _readable_regions(self, project_id: str, regions: List[str]) -> List[str]:
        """Skips, with one warning, the locations the connector cannot read."""
        refused = [region for region in regions if not _sdk_reads(region)]
        skipped = {
            # Region ids are hyphenated (us-central1); multi-region codes (us, eu) never.
            SKIPPED_NEWER_REGIONS: [region for region in refused if "-" in region],
            SKIPPED_MULTI_REGIONS: [region for region in refused if "-" not in region],
            # The SDK accepts `global`, but its regional-style endpoint answers
            # 501 for models and jobs.
            SKIPPED_UNSUPPORTED: [
                region for region in regions if region.lower() == GLOBAL_LOCATION
            ],
        }
        if not any(skipped.values()):
            return regions
        context = Scope(project=project_id).context() + "".join(
            f", {group}={names}" for group, names in skipped.items() if names
        )
        self.report.warning(
            title=LOCATIONS_SKIPPED_TITLE, message=LOCATIONS_SKIPPED, context=context
        )
        unread = {region for names in skipped.values() for region in names}
        return [region for region in regions if region not in unread]

    def _fail_configured_regions(
        self,
        project_ids: List[str],
        regions: List[str],
        title: LiteralString,
        message: LiteralString,
        exc: Optional[Exception],
        fail_run: bool,
        checked_in: Optional[str],
        keep_entities: bool = True,
    ) -> None:
        emit = self.report.failure if fail_run else self.report.warning
        checked = f", checked_in={checked_in}" if checked_in else ""
        temporary = exc is not None and classify_error(exc) is ErrorKind.TRANSIENT
        for project_id in project_ids:
            context = f"{scope_context(Scope(project=project_id), exc)}, regions={regions}{checked}"
            self.report.report_lost_read(project_id, context, temporary=temporary)
            emit(title=title, message=message, context=context, exc=exc)
            if keep_entities:
                self._keep_project_entities(Scope(project=project_id), cause=exc)

    def _initialize_builders_and_extractors(self) -> None:
        """Initialize URN builders and resource extractors."""
        self.urn_builder = VertexAIUrnBuilder(
            platform=self.platform,
            env=self.config.env,
            get_project_id_fn=self._get_project_id,
            platform_instance=self.config.platform_instance,
        )
        self.name_formatter = VertexAINameFormatter(
            get_project_id_fn=self._get_project_id
        )
        self.url_builder = VertexAIExternalURLBuilder(
            base_url=self.config.vertexai_url or ExternalURLs.BASE_URL,
            get_project_id_fn=self._get_project_id,
            get_region_fn=self._get_region,
        )
        self.uri_parser = VertexAIURIParser(
            env=self.config.env,
            platform=self.platform,
            platform_instance=self.config.platform_instance,
            platform_instance_map=self.config.platform_instance_map,
        )

        self.pipeline_extractor = VertexAIPipelineExtractor(
            config=self.config,
            client=self.client,
            urn_builder=self.urn_builder,
            name_formatter=self.name_formatter,
            url_builder=self.url_builder,
            uri_parser=self.uri_parser,
            get_project_id_fn=self._get_project_id,
            yield_common_aspects_fn=self._yield_common_aspects,
            model_usage_tracker=self.model_usage_tracker,
            platform=self.platform,
            report=self.report,
            get_scope_fn=self._current_scope,
            stopped_scopes=self._stopped,
            carry_forward=self._carry,
            caller=self._caller,
            state_handler=self.state_handler,
        )
        self.experiment_extractor = VertexAIExperimentExtractor(
            config=self.config,
            urn_builder=self.urn_builder,
            name_formatter=self.name_formatter,
            url_builder=self.url_builder,
            uri_parser=self.uri_parser,
            get_project_id_fn=self._get_project_id,
            yield_common_aspects_fn=self._yield_common_aspects,
            model_usage_tracker=self.model_usage_tracker,
            platform=self.platform,
            report=self.report,
            get_scope_fn=self._current_scope,
            stopped_scopes=self._stopped,
            carry_forward=self._carry,
            caller=self._caller,
        )
        self.training_extractor = VertexAITrainingExtractor(
            config=self.config,
            client=self.client,
            urn_builder=self.urn_builder,
            name_formatter=self.name_formatter,
            url_builder=self.url_builder,
            uri_parser=self.uri_parser,
            get_project_id_fn=self._get_project_id,
            yield_common_aspects_fn=self._yield_common_aspects,
            get_job_lineage_from_ml_metadata_fn=self._get_job_lineage_from_ml_metadata,
            get_scope_fn=self._current_scope,
            platform=self.platform,
            report=self.report,
            state_handler=self.state_handler,
            model_usage_tracker=self.model_usage_tracker,
            stopped_scopes=self._stopped,
            carry_forward=self._carry,
            caller=self._caller,
        )
        self.model_extractor = VertexAIModelExtractor(
            config=self.config,
            client=self.client,
            urn_builder=self.urn_builder,
            name_formatter=self.name_formatter,
            url_builder=self.url_builder,
            get_project_id_fn=self._get_project_id,
            yield_common_aspects_fn=self._yield_common_aspects,
            model_usage_tracker=self.model_usage_tracker,
            platform=self.platform,
            report=self.report,
            get_scope_fn=self._current_scope,
            stopped_scopes=self._stopped,
            carry_forward=self._carry,
            caller=self._caller,
            graph=self.ctx.graph,
            sink_type=self._sink_type(),
        )

    def _sink_type(self) -> Optional[str]:
        config = self.ctx.pipeline_config
        return config.sink.type if config is not None and config.sink else None

    def get_report(self) -> VertexAISourceReport:
        return self.report

    def _yield_common_aspects(
        self,
        entity_urn: str,
        subtype: str,
        include_container: bool = True,
        include_platform: bool = True,
        resource_category: Optional[ResourceCategoryType] = None,
        include_subtypes: bool = True,
    ) -> Iterable[MetadataWorkUnit]:
        if include_container:
            if resource_category:
                container_urn = self._get_resource_category_container(
                    resource_category
                ).as_urn()
            else:
                container_urn = self._get_project_container().as_urn()

            yield MetadataChangeProposalWrapper(
                entityUrn=entity_urn,
                aspect=ContainerClass(container=container_urn),
            ).as_workunit()

        if include_subtypes:
            yield MetadataChangeProposalWrapper(
                entityUrn=entity_urn,
                aspect=SubTypesClass(typeNames=[subtype]),
            ).as_workunit()

        if include_platform:
            yield MetadataChangeProposalWrapper(
                entityUrn=entity_urn,
                aspect=DataPlatformInstanceClass(
                    platform=DataPlatformUrn(self.platform).urn(),
                    instance=make_dataplatform_instance_urn(
                        self.platform, self.config.platform_instance
                    )
                    if self.config.platform_instance
                    else None,
                ),
            ).as_workunit()

    def _current_scope(self) -> Scope:
        return Scope(project=self._get_project_id(), region=self._get_region())

    def _keep_project_entities(
        self, lost: Scope, cause: Optional[BaseException]
    ) -> None:
        self._carry.keep_project(lost.project)
        # Only these kinds name checkpointed entities: process instances never are.
        self._carry.keep_kind(lost.project, [*_MODEL_STEP_KINDS, ResourceKinds.DATASET])
        self._keep_unscoped_entities(
            lost,
            cause=cause,
            flows=True,
            experiments=self.config.include_experiments,
        )

    def _keep_unscoped_entities(
        self,
        lost: Scope,
        cause: Optional[BaseException],
        flows: bool,
        experiments: bool,
    ) -> None:
        self._carry.keep_all_containers(lost, cause=cause, experiments=experiments)
        if flows:
            self._carry.keep_all_flows(lost, cause=cause)

    def _handle_project_error(
        self,
        project_id: str,
        exc: Exception,
        keep_cause: Optional[Exception] = None,
        task_runs_not_written: int = 0,
    ) -> None:
        # Discovery returns every project the account can see, with no check
        # that the API is on or that a Vertex AI role is held, so nobody chose
        # to ingest a discovered project: no error of it fails the run.
        kind = classify_error(exc)
        listed = bool(self.config.project_ids)
        context = scope_context(Scope(project=project_id), exc)
        if task_runs_not_written:
            context += f", task_runs_not_written={task_runs_not_written}"
        self.report.report_lost_read(
            project_id, context, temporary=kind is ErrorKind.TRANSIENT
        )
        if listed:
            self.report.failure(
                title=error_title(exc, "Project could not be read"),
                message=error_message(
                    exc,
                    "Nothing could be read from this project. Its earlier entities are kept and not soft-deleted.",
                ),
                context=context,
                exc=exc,
            )
        else:
            title, message = _DISCOVERED_PROJECT_WARNINGS.get(
                kind, _DISCOVERED_PROJECT_WARNINGS[ErrorKind.ITEM_LASTING]
            )
            self.report.warning(
                title=error_title(exc, title),
                message=error_message(exc, message),
                context=context,
                exc=exc,
            )
        self._keep_project_entities(Scope(project=project_id), cause=keep_cause or exc)

    def _keep_phase1_kind(self, lost: Scope, cause: Optional[BaseException]) -> None:
        if lost.kind == ResourceReads.TRAINING_JOBS:
            self._carry.keep_kind(lost.project, [ResourceKinds.DATASET])
        elif lost.kind == ResourceReads.EXPERIMENTS:
            self._keep_unscoped_entities(
                lost, cause=cause, flows=False, experiments=True
            )
        elif lost.kind == ResourceReads.PIPELINES:
            self._keep_unscoped_entities(
                lost, cause=cause, flows=True, experiments=False
            )
        else:
            raise ValueError(f"Unknown phase 1 read: {lost.kind}")

    def _keep_lost_phase1(self, project_id: str, region: str) -> None:
        for resource_type, error in self._ledger.lost_phase1_kinds(
            project_id, region
        ).items():
            self._keep_phase1_kind(
                Scope(project=project_id, region=region, kind=resource_type),
                cause=error,
            )

    def _hold_back_pending_lineage(self, project_id: str) -> None:
        """Links tracked for a held-back model stay in the tracker, but no
        lineage-only write may replace the model's stored properties."""
        prefix = f"{project_id}."
        self.model_usage_tracker.skip_pending_lineage(
            [
                urn
                for urn in self.model_usage_tracker.get_pending_lineage_urns()
                if (urn_entity_name(urn) or "").startswith(prefix)
            ]
        )

    def _keep_model_step(self, lost: Scope, cause: Optional[BaseException]) -> None:
        self._carry.keep_kind(lost.project, _MODEL_STEP_KINDS)
        self._keep_unscoped_entities(lost, cause=cause, flows=False, experiments=False)

    def get_workunits_internal(self) -> Iterable[MetadataWorkUnit]:
        read_projects: List[str] = []
        # Waits and losses are reported even when the run raises or is closed early.
        try:
            self._project_to_regions = self._resolve_project_regions()
            read_projects = [
                p for p in self._projects if self._project_to_regions.get(p)
            ]
            for project_id in read_projects:
                self._current_project_id = project_id
                try:
                    yield from self._gen_workunits_for_project(project_id)
                except Exception as e:
                    dropped = self.model_usage_tracker.unjoined_runs()
                    self.model_usage_tracker.end_scope()
                    self.report.report_model_links_task_runs_dropped(dropped)
                    self._handle_project_error(
                        project_id, e, task_runs_not_written=dropped
                    )
            saved_pairs: List[Tuple[str, str]] = []
            # An ingestion that found no project writes nothing, so stale removal
            # removes nothing, and the next ingestion starts from the same state.
            if self._projects:
                saved_pairs = self.state_handler.drop_pairs_out_of_scope(
                    {
                        project_id: self._project_to_regions.get(project_id, [])
                        if self._regions_known(project_id)
                        else []
                        for project_id in self._projects
                    }
                )
            self._save_run_names(
                self._check_unread_pipelines(saved_pairs)
                if self.state_handler.skips_unchanged() and self._removes_pipelines()
                else set()
            )
            # Flushing runs on this thread and a pass costs every earlier URN, so it
            # runs once, before the stale-removal diff that follows the stream.
            self._carry.flush()
            self.state_handler.request_commit()
        finally:
            for project_id in read_projects:
                self._ledger.record_lost_reads(project_id)
            self._report_quota_waits()
            self._report_temporary_error_retries()
            self.pipeline_extractor.report_model_outputs_without_version()

    def _report_quota_waits(self) -> None:
        waited = sorted(self._quota_budget)
        if not waited:
            return
        self.report.quota_retry_waits = [_quota_context(key) for key in waited]
        self.report.info(
            title=QUOTA_WAITS_TITLE,
            message=QUOTA_WAITS_RATE_LIMIT_ON
            if self.config.rate_limit
            else QUOTA_WAITS_RATE_LIMIT_OFF,
            context=f"call kinds: {', '.join(sorted({key.kind for key in waited}))}",
        )

    def _count_temporary_error_retries(self, quota: QuotaKey, count: int) -> None:
        self._retried_kinds.add(quota.kind)
        self.report.report_temporary_error_retries(_quota_context(quota), count)

    def _report_temporary_error_retries(self) -> None:
        if not self._retried_kinds:
            return
        self.report.info(
            title=TEMPORARY_RETRIES_TITLE,
            message=TEMPORARY_RETRIES_MESSAGE,
            context=f"call kinds: {', '.join(sorted(self._retried_kinds))}",
        )

    def _gen_workunits_for_project(self, project_id: str) -> Iterable[MetadataWorkUnit]:
        """Emit all workunits for a single project across its configured regions.

        The first resource is fetched before any container is emitted, so a project
        whose every read failed emits no orphan containers.
        """
        if self.state_handler.skips_unchanged():
            # A lost state read must fail the project as one read, naming DataHub,
            # not surface later in whichever phase-1 read meets it first.
            has_saved_state = self.state_handler.has_saved_state()
            if self._removes_pipelines():
                self._carry.last_urns()
            # An older version saves only its stale-removal state.
            if (
                not has_saved_state
                and (self.config.include_pipelines or self.config.include_training_jobs)
                and self._carry.project_ingested_before(project_id)
            ):
                self.state_handler.note_full_read()
        resources = iter(self._gen_project_resource_workunits(project_id))
        first = next(resources, None)
        # With nothing yielded, the reads are already all done.
        if first is not None or not self._ledger.every_read_failed(project_id):
            yield from self._gen_project_workunits()
        if first is not None:
            yield first
            yield from resources
        if self._ledger.every_read_failed(project_id):
            self._handle_project_error(
                project_id,
                self._ledger.representative_error(project_id),
                keep_cause=self._ledger.keep_cause(project_id),
            )
        else:
            self._ledger.report_lost_reads(
                project_id,
                listed=bool(self.config.project_ids),
                job_records=self.config.links_pipeline_backed_jobs,
            )

    def _gen_project_resource_workunits(
        self, project_id: str
    ) -> Iterable[MetadataWorkUnit]:
        """Fetch resource workunits for a project across its configured regions."""
        regions = self._project_to_regions.get(project_id, [self._get_region()])
        self.state_handler.start_full_read(project_id, regions)
        first_region = True
        for region in regions:
            logger.info(
                f"Initializing Vertex AI client for project={project_id} region={region}"
            )
            self._start_region(project_id, region)

            # Vertex resources are regional; reset before this region's fetch.
            self.training_extractor.reset_regional_caches()
            self.model_extractor.reset_regional_caches()

            if (
                self.config.use_ml_metadata_for_lineage
                or self.config.extract_execution_metrics
            ):
                try:
                    self._metadata_client = MetadataServiceClient(
                        client_options={
                            "api_endpoint": f"{region}-aiplatform.googleapis.com"
                        },
                        credentials=self._credentials,
                    )

                    ml_metadata_config = MLMetadataConfig(
                        project_id=project_id,
                        region=region,
                        metadata_store=MLMetadataDefaults.DEFAULT_METADATA_STORE,
                        enable_lineage_extraction=self.config.use_ml_metadata_for_lineage,
                        enable_metrics_extraction=self.config.extract_execution_metrics,
                        max_execution_search_limit=self.config.ml_metadata_max_execution_search_limit,
                    )

                    self._ml_metadata_helper = MLMetadataHelper(
                        metadata_client=self._metadata_client,
                        config=ml_metadata_config,
                        uri_parser=self.uri_parser,
                        report=self.report,
                        stopped_scopes=self._stopped,
                        scope=self._current_scope,
                        caller=self._caller,
                    )
                except (GoogleAPICallError, ValueError) as e:
                    ml_scope = Scope(
                        project=project_id, region=region, kind=DetailCalls.ML_METADATA
                    )
                    self.report.warning(
                        title="ML Metadata client could not be created",
                        message="The ML Metadata client could not be created, so training jobs in this region are written without hyperparameters, metrics or ML Metadata lineage.",
                        context=scope_context(ml_scope, e),
                        exc=e,
                    )
                    self._stopped.lost(ml_scope, classify_error(e), e)
                    self._metadata_client = None
                    self._ml_metadata_helper = None

            self.model_usage_tracker.start_scope(project_id, region)

            # Phase 1: Fetch training jobs, pipelines, and experiments first.
            # These write to model_usage_tracker; models read from it in Phase 2.
            phase1_resources = []
            if self.config.include_training_jobs:
                phase1_resources.append((ResourceReads.TRAINING_JOBS,))
            # Experiments are project-scoped, so only the first region reads them.
            if first_region and self.config.include_experiments:
                phase1_resources.append((ResourceReads.EXPERIMENTS,))
            if self.config.include_pipelines:
                phase1_resources.append((ResourceReads.PIPELINES,))

            phase1_args = [
                (resource_type, project_id, region)
                for (resource_type,) in phase1_resources
            ]
            if not get_vertexai_disable_parallelism() and len(phase1_resources) > 1:
                max_workers = len(phase1_resources)
                logger.info(
                    "Fetching resources for project=%s region=%s with %d threads",
                    project_id,
                    region,
                    max_workers,
                )
                yield from ThreadedIteratorExecutor.process(
                    worker_func=self._read_phase1_resource,
                    args_list=phase1_args,
                    max_workers=max_workers,
                )
            else:
                for args in phase1_args:
                    yield from self._read_phase1_resource(*args)
            if self.config.links_pipeline_backed_jobs:
                # Before the model step, which reads the edges the job records track.
                yield from self._join_backing_jobs(project_id, region)
            # The map must not outlive its project and region, joined or not.
            self.pipeline_extractor.clear_backing_job_parents()
            self._keep_lost_phase1(project_id, region)
            self._note_pipelines(project_id, region)

            # Phase 2: Models must come AFTER Phase 1 (reads model_usage_tracker).
            if self.config.include_models or self.config.include_evaluations:
                held_back_by = self._ledger.hold_back_error(project_id, region)
                if held_back_by is not None:
                    self._lose_model_step(
                        project_id, region, held_back_by, held_back=True
                    )
                else:
                    yield from self._gen_model_step_workunits(project_id, region)
                self._count_rechecks(project_id, region)
            links = self.model_usage_tracker.scope
            links_written = yield from self._join_model_links(project_id, region)
            self._save_pipeline_window(project_id, region, links, links_written)
            self._save_job_window(project_id, region)

            project_wide = self._ledger.project_wide_error(project_id)
            if project_wide is not None:
                # No region can get past this, so the rest are not read at all.
                if region != regions[-1]:
                    self._keep_unread_regions(
                        project_id, first_region=first_region, cause=project_wide
                    )
                break

            first_region = False

    def _start_region(self, project_id: str, region: str) -> None:
        aiplatform.init(
            project=project_id, location=region, credentials=self._credentials
        )
        self._current_project_id = project_id
        self._current_region = region

    def _regions_known(self, project_id: str) -> bool:
        return not any(
            scope.kind == DetailCalls.REGION_DISCOVERY
            for scope, _, _ in self._stopped.lost_in(project_id)
        )

    def _note_pipelines(self, project_id: str, region: str) -> None:
        window = self.pipeline_extractor.window
        # No window when the list itself was lost.
        if window is None:
            return
        if window.start_millis is not None:
            self._seen_pipelines[(project_id, region)] = (
                self.pipeline_extractor.seen_pipelines(
                    window.full_list, read=window.flow_runs
                )
            )
        # The runs are large, and the model step does not need them.
        window.listed, window.full_list = [], None

    def _removes_pipelines(self) -> bool:
        stateful = self.config.stateful_ingestion
        return (
            self.config.include_pipelines
            and stateful is not None
            and stateful.remove_stale_metadata
        )

    def _check_unread_pipelines(self, saved_pairs: List[Tuple[str, str]]) -> Set[str]:
        """Keeps the pipelines and steps that this ingestion did not read and a run in
        Vertex AI still shows. Stale removal takes the rest, so each project and
        region that may hold a run of them has to answer first: its saved runs by
        name, then a list of every run. Returns the pipelines of which something
        is still not shown."""
        try:
            for pair in saved_pairs:
                if pair not in self._seen_pipelines:
                    self._keep_saved_pipelines(pair)
            stored = self._carry.stored_pipelines()
        except CheckpointReadError:
            # No region was read: each project needs this state first.
            return set()
        shown: Set[str] = set()
        for seen in self._seen_pipelines.values():
            shown |= seen.urns

        def not_shown() -> Set[str]:
            return {flow_urn for flow_urn, urns in stored.items() if not urns <= shown}

        answered = {
            pair for pair, seen in self._seen_pipelines.items() if seen.every_run_listed
        }
        for read in (self._find_saved_runs, self._list_every_run):
            for pair, seen in self._seen_pipelines.items():
                # Then nothing leaves in this ingestion.
                if self.report.failures or self._carry.keeps_every_flow():
                    break
                unread = {
                    flow_urn: stored[flow_urn] - shown
                    for flow_urn in not_shown()
                    if not self._carry.keeps_flow(flow_urn)
                }
                if not unread or pair in answered:
                    continue
                self._start_region(*pair)
                try:
                    read(pair, seen, unread)
                except Exception as e:
                    self._lose_pipeline_check(pair, e)
                shown |= self._seen_pipelines[pair].urns
        self._carry.keep_shown_pipelines(shown, self._projects)
        return not_shown()

    def _find_saved_runs(
        self, pair: Tuple[str, str], seen: SeenPipelines, unread: Dict[str, Set[str]]
    ) -> None:
        saved = self.state_handler.saved_runs_prior(*pair) or {}
        read_today = set(itertools.chain(*seen.run_names.values()))
        found: List[FlowRun] = []
        for flow_urn, names in saved.items():
            if flow_urn not in unread:
                continue
            self.report.report_pipeline_checked_by_name()
            wanted = set(unread[flow_urn])
            for name in names:
                if name in read_today:
                    continue
                run = self.pipeline_extractor.find_run(name)
                if run is not None:
                    found.append(run)
                    wanted -= {run.flow_urn, *run.step_urns}
                if not wanted:
                    break
        seen.add(found)

    def _list_every_run(
        self, pair: Tuple[str, str], seen: SeenPipelines, unread: Dict[str, Set[str]]
    ) -> None:
        saved = self.state_handler.saved_runs_prior(*pair)
        if saved is not None and not unread.keys() & saved.keys():
            return
        # A first ingestion has listed every run already.
        if not seen.no_run_named:
            self.report.report_pipeline_list_after_missing_run()
            seen = self.pipeline_extractor.list_pipelines()
        if seen.no_run_named:
            self._lose_pipeline_check(pair, None)
            return
        self._seen_pipelines[pair] = seen

    def _lose_pipeline_check(
        self, pair: Tuple[str, str], cause: Optional[Exception]
    ) -> None:
        project_id, region = pair
        lost = Scope(project=project_id, region=region, kind=ResourceReads.PIPELINES)
        context = scope_context(lost, cause)
        self.report.report_lost_read(
            project_id,
            context,
            temporary=cause is not None
            and classify_error(cause) is ErrorKind.TRANSIENT,
        )
        title, message = PIPELINES_NOT_CHECKED_TITLE, PIPELINES_NOT_CHECKED
        self.report.warning(
            title=error_title(cause, title) if cause else title,
            message=error_message(cause, message) if cause else message,
            context=context,
            exc=cause,
        )
        self._keep_phase1_kind(lost, cause=cause)
        self._keep_saved_pipelines(pair)

    def _keep_saved_pipelines(self, pair: Tuple[str, str]) -> None:
        """For a region that did not answer: each pipeline it saved may have a run."""
        # As for every keep of a lost read: names of an earlier recipe are not kept.
        if self._carry.project_ingested_before(pair[0]):
            for flow_urn in self.state_handler.saved_runs_prior(*pair) or {}:
                self._carry.keep_flow(flow_urn)

    def _save_run_names(self, not_shown: Set[str]) -> None:
        for pair, seen in self._seen_pipelines.items():
            state = self.state_handler.pair_running(*pair)
            if seen.every_run_listed:
                state.saved_runs = seen.run_names
            elif state.saved_runs is not None:
                # The earlier names may lead to what is still not shown.
                kept = not_shown & state.saved_runs.keys()
                state.saved_runs.update(
                    {f: names for f, names in seen.run_names.items() if f not in kept}
                )

    def _save_pipeline_window(
        self, project_id: str, region: str, links: ScopeLinks, links_written: bool
    ) -> None:
        """Runs last in the region: the model step and the join know of links that
        only another read of the pipeline runs can add."""
        window = self.pipeline_extractor.window
        # No window when the list itself was lost.
        if window is None or window.start_millis is None:
            return
        self._note_older_runs(window.reads_all or not window.start_millis)
        requested_millis = window.requested_millis
        jobs = self.training_extractor.window
        if jobs is not None:
            window.hold_runs_of(jobs.kept_billing_ids)
            # Without parallel reads the jobs come first, so a run that starts
            # after their list was requested is read without its jobs.
            requested_millis = min(requested_millis, jobs.requested_millis)
        stopped_partway = ResourceReads.PIPELINES in self._ledger.lost_phase1_kinds(
            project_id, region
        )
        held = (
            stopped_partway
            or self._ledger.holds_pipeline_time(project_id, region)
            or bool(links.kept_dataset_ids)
            # A time from before the lookback would make the next ingestion read
            # every run since then.
            or (window.hold_min_millis or window.start_millis) < window.start_millis
        )
        prior_time = window.prior.pipeline_time_millis if window.prior else None
        pair = self.state_handler.pair_running(project_id, region)
        if not stopped_partway:
            pair.runs_in_flight = window.in_flight
        pair.pipeline_window = window_to_save(
            pair.pipeline_window,
            window.start_millis,
            first=prior_time is None,
            reads_all=window.reads_all,
        )
        if held:
            if prior_time is None and not window.reads_all:
                pair.first_window_start_millis = window.start_millis
            return
        saved = advance_saved_time(
            # An empty first list leaves nothing unread up to its start, and an empty
            # list of everything nothing at all.
            prior=prior_time or window.start_millis or requested_millis,
            listed_max=window.listed_max_millis,
            requested=requested_millis,
            hold_min=window.hold_min_millis,
        )
        pair.pipeline_time_millis = saved
        pair.first_window_start_millis = None
        if window.reads_all:
            return
        for run in window.passed_by(saved, window.lost_for_good):
            self.report.warning(
                title=RUN_NOT_READ_AGAIN_TITLE,
                message=RUN_NOT_READ_AGAIN,
                context=replace(self._current_scope(), item=run.name).context(),
            )
        # A run in flight is read again by name, whatever its age.
        ended = [
            run for name, run in window.read.items() if name not in window.in_flight
        ]
        if window.passed_by(saved, ended) and (
            not links_written
            or links.kept_model_ids
            or self._ledger.links_lost_for_good(project_id, region)
        ):
            self.report.warning(
                title=LINKS_NOT_ADDED_LATER_TITLE,
                message=LINKS_NOT_ADDED_LATER,
                context=self._current_scope().context(),
            )

    def _note_older_runs(self, reads_older: bool) -> None:
        if reads_older:
            self.state_handler.note_full_read()
        elif self.state_handler.takes_older_runs_note():
            self.report.info(
                title=OLDER_RUNS_NOT_READ_TITLE, message=OLDER_RUNS_NOT_READ
            )

    def _save_job_window(self, project_id: str, region: str) -> None:
        window = self.training_extractor.window
        if (
            window is None
            or window.start_millis is None
            or ResourceReads.TRAINING_JOBS
            in self._ledger.lost_phase1_kinds(project_id, region)
        ):
            return
        self._note_older_runs(window.reads_all or not window.start_millis)
        prior = self.state_handler.pair_prior(project_id, region)
        pair = self.state_handler.pair_running(project_id, region)
        pair.job_window = window_to_save(
            pair.job_window,
            window.start_millis,
            first=not (prior and prior.job_window_start_millis),
            reads_all=window.reads_all,
        )
        pair.job_window_start_millis = job_window_start(
            window.holding_millis, window.requested_millis
        )
        pair.newest_job_create_millis = window.newest_listed_millis

    def _keep_unread_regions(
        self, project_id: str, first_region: bool, cause: Exception
    ) -> None:
        if self.config.include_training_jobs:
            self._keep_phase1_kind(
                Scope(project=project_id, kind=ResourceReads.TRAINING_JOBS),
                cause=cause,
            )
        if first_region and self.config.include_experiments:
            self._keep_phase1_kind(
                Scope(project=project_id, kind=ResourceReads.EXPERIMENTS),
                cause=cause,
            )
        if self.config.include_pipelines:
            self._keep_phase1_kind(
                Scope(project=project_id, kind=ResourceReads.PIPELINES),
                cause=cause,
            )
        if self.config.include_models or self.config.include_evaluations:
            self._keep_model_step(
                Scope(project=project_id, kind=ResourceReads.MODELS), cause=cause
            )

    def _lose_model_step(
        self, project_id: str, region: str, exc: Exception, held_back: bool = False
    ) -> None:
        self._ledger.record_read(
            project_id, region, ResourceReads.MODELS, error=exc, held_back=held_back
        )
        self._hold_back_pending_lineage(project_id)
        self._keep_model_step(
            Scope(project=project_id, region=region, kind=ResourceReads.MODELS),
            cause=exc,
        )

    def _gen_model_step_workunits(
        self, project_id: str, region: str
    ) -> Iterable[MetadataWorkUnit]:
        # Runs on the main thread, so a failure here costs only this region's
        # model step. Item and detail failures are decided inside the extractor.
        window = self.pipeline_extractor.window
        pair = None
        if window is not None and window.start_millis is not None:
            pair = self.state_handler.pair_running(project_id, region)
            self.model_extractor.start_rechecks(window, pair.rechecks)
        try:
            if self.config.include_models:
                yield from self._record_model_output(
                    project_id,
                    region,
                    auto_workunit(self.model_extractor.get_model_workunits()),
                )
                if pair is not None:
                    pair.settle_rechecks(self.model_extractor.rechecks())

                # Emit lineage updates for models that have tracked lineage but
                # weren't re-processed (e.g., in incremental mode when a new pipeline
                # references an existing model that hasn't changed)
                yield from self._record_model_output(
                    project_id,
                    region,
                    auto_workunit(self.model_extractor.emit_pending_lineage_updates()),
                )

            if self.config.include_evaluations:
                yield from self._record_model_output(
                    project_id,
                    region,
                    auto_workunit(self.model_extractor.get_evaluation_workunits()),
                )
        except Exception as e:
            self._lose_model_step(project_id, region, e)
        else:
            self._ledger.record_read(project_id, region, ResourceReads.MODELS)

    def _count_rechecks(self, project_id: str, region: str) -> None:
        if (
            self.config.include_models
            and self.config.include_pipelines
            and self.state_handler.saves_progress()
        ):
            self.report.report_model_producer_may_be_wrong(
                self.state_handler.recheck_count(project_id, region)
            )

    def _join_model_links(
        self, project_id: str, region: str
    ) -> Generator[MetadataWorkUnit, None, bool]:
        """Writes the held task runs' aspects once the model step has written its
        versions, and releases the scope's held records on every path. Returns
        whether it wrote them all."""
        tracker = self.model_usage_tracker
        try:
            yield from auto_workunit(
                self.pipeline_extractor.gen_held_task_run_aspects(
                    tracker.scope,
                    write=not self._ledger.model_step_lost_for_now(project_id, region),
                    datasets_lost_for_now=self._ledger.datasets_lost_for_now(
                        project_id, region
                    ),
                )
            )
        except Exception as e:
            dropped = tracker.unjoined_runs()
            self.report.report_model_links_task_runs_dropped(dropped)
            self.report.warning(
                title=MODEL_LINKS_NOT_WRITTEN_TITLE,
                message=MODEL_LINKS_NOT_WRITTEN,
                context=f"{scope_context(Scope(project=project_id, region=region))}, task_runs_not_written={dropped}",
                exc=e,
            )
            return False
        finally:
            tracker.end_scope()
        return True

    def _record_model_output(
        self, project_id: str, region: str, workunits: Iterable[MetadataWorkUnit]
    ) -> Iterable[MetadataWorkUnit]:
        for workunit in workunits:
            self._ledger.record_wrote_output(project_id, region, ResourceReads.MODELS)
            yield workunit

    def _read_phase1_resource(
        self, resource_type: str, project_id: str, region: str
    ) -> Iterable[MetadataWorkUnit]:
        # Runs in a worker thread: it must never let an exception escape, or the
        # executor drops the sibling workers' output.
        try:
            for workunit in self._fetch_phase1_resource(resource_type):
                self._ledger.record_wrote_output(project_id, region, resource_type)
                yield workunit
        except Exception as e:
            self._ledger.record_read(project_id, region, resource_type, error=e)
        else:
            self._ledger.record_read(project_id, region, resource_type)

    def _join_backing_jobs(
        self, project_id: str, region: str
    ) -> Iterable[MetadataWorkUnit]:
        # No exception may escape, as in _read_phase1_resource. A success records no
        # read: it would clear an error the training job read itself recorded.
        run_not_read: List[str] = []
        task_not_found: List[str] = []
        runs = self.pipeline_extractor.window
        try:
            for workunit in auto_workunit(
                self.training_extractor.gen_backing_job_records(
                    self.pipeline_extractor.backing_job_parents,
                    read_again=runs.billing_ids_read_again() if runs else set(),
                    pipelines_lost=ResourceReads.PIPELINES
                    in self._ledger.lost_phase1_kinds(project_id, region),
                    run_not_read=run_not_read,
                    task_not_found=task_not_found,
                )
            ):
                self._ledger.record_wrote_output(
                    project_id, region, ResourceReads.TRAINING_JOBS
                )
                yield workunit
        except Exception as e:
            # Never replace the error the listing recorded: it may be the
            # project-wide one that stops the other regions.
            if ResourceReads.TRAINING_JOBS not in self._ledger.lost_phase1_kinds(
                project_id, region
            ):
                self._ledger.record_read(
                    project_id, region, ResourceReads.TRAINING_JOBS, error=e
                )
            else:
                self.report.warning(
                    title=BACKING_JOBS_NOT_LINKED_TITLE,
                    message=BACKING_JOBS_NOT_LINKED,
                    context=f"project={project_id}, region={region}",
                    exc=e,
                )
        else:
            # Unless the whole project failed, a lost pipeline list is reported with a
            # note that jobs of unread runs get no record, so those are left out here.
            if ResourceReads.PIPELINES in self._ledger.lost_phase1_kinds(
                project_id, region
            ):
                counts = f"task_not_found={len(task_not_found)}"
                skipped = task_not_found
            else:
                counts = (
                    f"run_not_read={len(run_not_read)}, "
                    f"task_not_found={len(task_not_found)}"
                )
                skipped = task_not_found + run_not_read
            if skipped:
                self.report.warning(
                    title=BACKING_JOBS_SKIPPED_TITLE,
                    message=BACKING_JOBS_SKIPPED,
                    context=(
                        f"project={project_id}, region={region}, {counts}, "
                        f"sample={skipped[:UNMATCHED_SAMPLE_SIZE]}"
                    ),
                )

    def _fetch_phase1_resource(self, resource_type: str) -> Iterable[MetadataWorkUnit]:
        """Fetch a single Phase 1 resource type (training jobs, experiments, or pipelines).

        Experiments and experiment runs are combined into one call because
        get_experiment_workunits() sets state that get_experiment_run_workunits() reads,
        so they must run sequentially in the same thread.
        """
        if resource_type == ResourceReads.TRAINING_JOBS:
            yield from auto_workunit(self.training_extractor.get_workunits())
        elif resource_type == ResourceReads.EXPERIMENTS:
            yield from self.experiment_extractor.get_experiment_workunits()
            yield from auto_workunit(
                self.experiment_extractor.get_experiment_run_workunits()
            )
        elif resource_type == ResourceReads.PIPELINES:
            yield from auto_workunit(self.pipeline_extractor.get_workunits())

    def _gen_project_workunits(self) -> Iterable[MetadataWorkUnit]:
        yield from gen_containers(
            container_key=self._get_project_container(),
            name=self._get_project_id(),
            sub_types=[MLAssetSubTypes.VERTEX_PROJECT],
        )
        yield from self._generate_resource_category_containers()

    def _gen_ml_model_mcps(
        self, model_metadata: ModelMetadata
    ) -> Iterable[MetadataWorkUnit]:
        return self.model_extractor._gen_ml_model_mcps(model_metadata)

    def _get_version_set_urn(self, model: Model) -> VersionSetUrn:
        return self.model_extractor._get_version_set_urn(model)

    def _get_project_container(self) -> ProjectIdKey:
        return get_project_container(
            self._get_project_id(),
            self.platform,
            self.config.platform_instance,
            self.config.env,
        )

    def _get_resource_category_container(
        self, category: ResourceCategoryType
    ) -> VertexAIResourceCategoryKey:
        return get_resource_category_container(
            self._get_project_id(),
            self.platform,
            self.config.platform_instance,
            self.config.env,
            category,
        )

    def _generate_resource_category_containers(self) -> Iterable[MetadataWorkUnit]:
        for category in ResourceCategory.all():
            category_key = self._get_resource_category_container(category)
            yield from gen_containers(
                parent_container_key=self._get_project_container(),
                container_key=category_key,
                name=category,
                sub_types=[MLAssetSubTypes.FOLDER],
            )

    def _get_project_id(self) -> str:
        if self._current_project_id:
            return self._current_project_id
        if self.config.project_ids:
            return self.config.project_ids[0]
        raise RuntimeError("No project ID configured")

    def _get_region(self) -> str:
        return self._current_region or self.config.region or ""

    def _list_locations(self, project_id: str) -> List[str]:
        client = aiplatform_v1.PipelineServiceClient(
            client_options={"api_endpoint": "aiplatform.googleapis.com"},
            credentials=self._credentials,
        )
        response = call_vertex(
            client.list_locations,
            self._caller,
            kind=DetailCalls.REGION_DISCOVERY,
            quota=QuotaKey(DetailCalls.REGION_DISCOVERY, project_id, ""),
            request={"name": f"projects/{project_id}"},
        )
        locations: List[str] = []
        for loc in response.locations:
            # loc.name like projects/{project}/locations/{region}
            try:
                parts = loc.name.split("/")
                region = parts[parts.index("locations") + 1]
                if region and region not in locations:
                    locations.append(region)
            except (ValueError, IndexError, AttributeError) as e:
                logger.debug(
                    f"Failed to parse region from location name '{loc.name}' for project {project_id} | cause={type(e).__name__}: {e}"
                )
                continue
        return locations

    def _discover_regions_for_project(self, project_id: str) -> List[str]:
        """Discover available Vertex AI regions for a project using Locations API."""
        try:
            discovered = self._list_locations(project_id)
            if not discovered:
                raise ValueError("The location list holds no usable region")
            return discovered
        except Exception as e:
            if classify_error(e) is ErrorKind.PROJECT_WIDE:
                # The API is off or the project is invalid, so no region can be read.
                self._handle_project_error(project_id, e)
                return []
            listed = self.config.get_listed_regions()
            readable = [
                r for r in listed if _sdk_reads(r) and r.lower() != GLOBAL_LOCATION
            ]
            unreadable = [r for r in listed if not _sdk_reads(r)]
            if readable:
                self.report.warning(
                    title="Region discovery failed",
                    message=REGION_DISCOVERY_FAILED,
                    context=scope_context(Scope(project=project_id), e),
                    exc=e,
                )
                self._stopped.lost(
                    Scope(project=project_id, kind=DetailCalls.REGION_DISCOVERY),
                    classify_error(e),
                    e,
                )
                # Entity names carry no region, so the listed regions' earlier
                # entities cannot be told from the unread regions'.
                self._keep_project_entities(
                    Scope(project=project_id, kind=DetailCalls.REGION_DISCOVERY),
                    cause=e,
                )
            if unreadable:
                # Discovery just failed, so no list can tell these regions from a typo.
                self._fail_configured_regions(
                    project_ids=[project_id],
                    regions=unreadable,
                    title=REGION_UNCHECKED_TITLE,
                    message=(
                        REGION_UNCHECKED_AFTER_DISCOVERY
                        if readable
                        else REGION_UNCHECKED_AFTER_DISCOVERY_NONE_READ
                    ),
                    exc=e,
                    fail_run=bool(self.config.project_ids),
                    checked_in=None,
                    # A readable listed region already kept the project above.
                    keep_entities=not readable,
                )
            elif not readable:
                # No region to read: none listed, or only `global`.
                self._handle_project_error(project_id, e)
            # `global` goes on to `_readable_regions`, which warns it out.
            return [r for r in listed if _sdk_reads(r)] if readable else []

    def _get_job_lineage_from_ml_metadata(
        self, job: VertexAiResourceNoun
    ) -> Optional[DetailResult[Optional[LineageMetadata]]]:
        if not self._ml_metadata_helper:
            return None
        return self._ml_metadata_helper.get_job_lineage_metadata(job)

    def close(self) -> None:
        # A run stopped part-way, such as a preview, never reaches the end of its region.
        self.model_usage_tracker.end_scope()
        super().close()
