import contextlib
import copy
import logging
import threading
from collections import Counter
from dataclasses import replace
from functools import partial
from typing import (
    Callable,
    Dict,
    FrozenSet,
    Generator,
    Iterable,
    Iterator,
    List,
    Mapping,
    Optional,
    Sequence,
    Set,
    Tuple,
    Type,
    TypeVar,
    Union,
)

import requests
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from datahub.configuration.common import AllowDenyPattern, ConfigurationError
from datahub.emitter.emit_mode import EmitMode
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.closeable import Closeable
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.decorators import (
    SourceCapability,
    SupportStatus,
    capability,
    config_class,
    platform_name,
    support_status,
)
from datahub.ingestion.api.source import (
    CapabilityReport,
    MetadataWorkUnitProcessor,
    SourceReport,
    TestableSource,
    TestConnectionReport,
)
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.api.workunit_processor import WorkunitProcessor
from datahub.ingestion.graph.client import DataHubGraph
from datahub.ingestion.source.microstrategy.checkpoint_state import (
    CheckpointDraft,
    CheckpointRecord,
    MicroStrategyStateHandler,
    ObjectCheckpoint,
    RecordedUsageTarget,
    ReportDatasetCheckpoint,
)
from datahub.ingestion.source.microstrategy.client import (
    MicroStrategyAPIError,
    MicroStrategyAuthError,
    MicroStrategyClient,
)
from datahub.ingestion.source.microstrategy.config import (
    ConnectionPlatformConfig,
    MicroStrategyConfig,
)
from datahub.ingestion.source.microstrategy.constants import (
    MICROSTRATEGY_PLATFORM,
    MSTR_CACHE_MEMORY_ENTRIES,
    MSTR_CUBE_SUBTYPES,
    MSTR_DATASOURCE_MAPPING_HINT,
    MSTR_DEFINITION_ENDPOINT_METRIC_MODEL,
    MSTR_DEFINITION_ENDPOINT_MODEL,
    MSTR_DEFINITION_ENDPOINT_V2,
    MSTR_FOLDER_TYPE_PROFILE_OBJECTS,
    MSTR_FOLDER_TYPE_PROFILE_REPORTS,
    MSTR_INTELLIGENT_CUBE_SUBTYPE,
    MSTR_MODEL_TABLE_FIELDS,
    MSTR_MODEL_TABLE_FIELDS_WITH_DATASOURCE,
    MSTR_OBJECT_SUBTYPE_DOCUMENT,
    MSTR_OBJECT_SUBTYPE_REPORT_GRID,
    MSTR_OBJECT_TYPE_FOLDER,
    MSTR_OBJECT_TYPE_REPORT,
    MSTR_PAYLOAD_CACHE_MEMORY_ENTRIES,
    MSTR_PERSONAL_FOLDER_NAMES,
    MSTR_PERSONAL_FOLDER_TYPES,
    MSTR_PREDEFINED_FOLDER_LABELS,
    MSTR_PREDEFINED_HIDDEN_FOLDER_TYPES,
    MSTR_PROGRESS_LOG_INTERVAL_DASHBOARDS,
    MSTR_UNKNOWN_DATASOURCE_TYPE,
    MSTR_UNREADABLE_DOSSIER_MODEL_SIGNATURE,
    MSTR_UNRESOLVED_FOLDER_LABEL,
    SHARED_REFERENCE_ENTITY_TYPES,
    ExecutionOutcome,
    MicroStrategyLineageLookup,
    MicroStrategyReadOutcome,
    ReportObjectLookupKind,
    UsageTargetKind,
)
from datahub.ingestion.source.microstrategy.incremental import (
    MicroStrategyChangeDetector,
    ProjectFingerprinter,
    ReportDatasetPlan,
    StampedAspect,
    StampedUrnBuilder,
)
from datahub.ingestion.source.microstrategy.lineage import (
    ModelLineageIndex,
    ProjectWarehouseContexts,
    SqlViewLineage,
    TableContextResolver,
    WarehouseLineageContext,
    bind_visualizations_by_derived_objects,
    datasource_for_model_table,
    matching_datasource,
    metric_fact_ids_from_model,
    metric_metric_ids_from_model,
    model_table_read_by_sql,
    object_id,
    project_warehouse_contexts,
    qualifies_bare_table_names,
    sql_source_tables,
    sql_statement_from_sql_view_entry,
    sql_view_dataset_key,
    sql_view_dataset_name,
    unique_derived_object_owners,
    warehouse_context_from_datasource,
    warehouse_context_from_mapping,
    warehouse_context_with_connection,
)
from datahub.ingestion.source.microstrategy.mapper import (
    MicroStrategyMapper,
    is_cube_object,
)
from datahub.ingestion.source.microstrategy.microstrategy_semantic_model import (
    MicroStrategySemanticModelMapper,
)
from datahub.ingestion.source.microstrategy.models import (
    DashboardDefinition,
    DatasetObject,
    Datasource,
    DatasourceConnection,
    DatasourceReference,
    MetricEnrichment,
    MicroStrategyDict,
    MicroStrategyObject,
    PersonalFolderResolution,
    PredefinedFolderResolution,
    Project,
    ProjectKey,
    PromptElement,
    ReportDefinition,
    ReportDerivedMetric,
    ReportPrompt,
    SqlView,
    Visualization,
    extract_document_derived_metric_definitions,
    extract_embedded_metric_definitions,
    extract_folder_parts,
    is_document_object,
    is_personal_folder_object,
    metric_enrichment_from_expression,
    normalize_object_id,
    object_cache_key,
)
from datahub.ingestion.source.microstrategy.parallel import (
    TaskFailure,
    TaskOutcome,
    ordered_parallel_map,
)
from datahub.ingestion.source.microstrategy.report import MicroStrategyReport
from datahub.ingestion.source.microstrategy.spill_cache import (
    SpillCache,
    SpillConnection,
)
from datahub.ingestion.source.microstrategy.sqlglot_warnings import (
    suppress_sqlglot_warnings,
)
from datahub.ingestion.source.microstrategy.usage import (
    MicroStrategyUsageExtractor,
    UsageBucket,
    UsageTarget,
)
from datahub.ingestion.source.state.entity_removal_state import (
    STATEFUL_INGESTION_IGNORED_ENTITY_TYPES,
    GenericCheckpointState,
)
from datahub.ingestion.source.state.stale_entity_removal_handler import (
    StaleEntityRemovalHandler,
    auto_stale_entity_removal,
)
from datahub.ingestion.source.state.stateful_ingestion_base import (
    StatefulIngestionSourceBase,
)
from datahub.ingestion.source_report.ingestion_stage import METADATA_EXTRACTION
from datahub.ingestion.workunit_processors.auto_stale_entity_removal import (
    AutoStaleEntityRemovalProcessor,
)
from datahub.metadata.schema_classes import (
    ChartInfoClass,
    DashboardInfoClass,
    EdgeClass,
    FieldUpstreamMetricsClass,
    UpstreamMetricsClass,
)
from datahub.metadata.urns import DatasetUrn, MetricUrn, SchemaFieldUrn
from datahub.utilities.sentinels import Unset, unset
from datahub.utilities.str_enum import StrEnum
from datahub.utilities.urns.urn import guess_entity_type
from datahub.utilities.urns.urn_iter import list_urns

logger = logging.getLogger(__name__)

_T = TypeVar("_T")
_Record = TypeVar("_Record", ObjectCheckpoint, ReportDatasetCheckpoint)


def _without_fingerprint(previous: _Record) -> _Record:
    # A failed read may have written the object's stamp and entities before
    # failing, so the old fingerprint would let the next run skip it.
    return previous.model_copy(update={"fingerprint": None})


_ERROR_SUMMARY_MAX_CHARS = 300


# Modeling document answers that mean the whole project lacks access. 404 is
# left out: the endpoint can answer it for a single unmodelled document.
_MODEL_DOCUMENT_PROJECT_WIDE_STATUSES = frozenset({403, 501})
# Strategy answers a report's SQL view, and a dashboard's visualizations, with
# 406 Not Acceptable while the instance's prompts are unanswered.
_PROMPTED_SQL_VIEW_STATUS = 406


class _PromptAnswerOutcome(StrEnum):
    ANSWERED = "answered"
    # Not attempted, or a required prompt had no answer: the next run ends the
    # same way, so the dashboard still counts as read.
    UNANSWERED = "unanswered"
    # An API failure or unreadable response, which the next run retries.
    FAILED = "failed"


class _VisualizationFetch(BaseModel):
    model_config = ConfigDict(arbitrary_types_allowed=True)

    detail: Optional[Dict[str, object]] = None
    error: Optional[MicroStrategyAPIError] = None
    prompt_outcome: Optional[_PromptAnswerOutcome] = None


# Model tables answers that a second request will not change.
_MODEL_TABLES_NON_RETRYABLE_STATUSES = frozenset({403, 501})

# Enrichment failures a later read can recover from. Other 4xx and 500 repeat
# on every read (the Modeling service answers 500 for a metric in another
# project), so they must not keep an unchanged object from being skipped.
_TRANSIENT_FAILURE_STATUSES = frozenset({429, 502, 503, 504})

# Client errors that a later request may not get again.
_RETRYABLE_CLIENT_STATUSES = frozenset({408, 429})


class _PredefinedFoldersUnavailable(Exception):
    """Predefined folders could not be resolved, so the project's dashboards
    and reports are skipped rather than filed under raw folder names."""


class _ModelDocumentSlot(threading.local):
    # The Modeling document read last on this thread: a worker reads one
    # dashboard at a time, and the consumer seeds its own slot from the worker's.
    key: Optional[str] = None
    value: Optional[Dict[str, object]] = None


class _PrefetchExecutions(BaseModel):
    model_config = ConfigDict(extra="forbid")

    # Every dashboard execution in order: instance creation, then each read
    # after answering prompts, so each timeout counts towards the limit.
    dashboard_executions: List[ExecutionOutcome] = Field(default_factory=list)
    consecutive_timeouts: int = 0

    def record(
        self,
        outcome: Optional[ExecutionOutcome],
        *,
        is_dashboard: bool = False,
    ) -> None:
        if is_dashboard and outcome is not None:
            self.dashboard_executions.append(outcome)
        if outcome == ExecutionOutcome.SUCCEEDED:
            self.consecutive_timeouts = 0
        elif outcome == ExecutionOutcome.TIMED_OUT:
            self.consecutive_timeouts += 1

    def limit_reached(self, limit: int) -> bool:
        return bool(limit and self.consecutive_timeouts >= limit)


class _PrefetchExecutionSlot(threading.local):
    # Active while _prefetch_dashboard runs, so worker instance outcomes are
    # replayed on the consumer thread in input order instead of completion
    # order; None on the consumer thread so direct calls record immediately.
    active: Optional[_PrefetchExecutions] = None


def _execution_outcome(
    error: Optional[MicroStrategyAPIError],
) -> Optional[ExecutionOutcome]:
    if error is None:
        return ExecutionOutcome.SUCCEEDED
    if isinstance(error.__cause__, requests.Timeout):
        return ExecutionOutcome.TIMED_OUT
    return None


class _PrefetchedDashboard(BaseModel):
    model_config = ConfigDict(arbitrary_types_allowed=True, frozen=True)

    dashboard_object: MicroStrategyObject
    dashboard: Optional[DashboardDefinition] = None
    model_document: Union[Dict[str, object], None, Unset] = unset
    # Frozen only against reassignment: the consumer binds and enriches the
    # dashboard and its rows in place, which the worker no longer touches.
    dossier_sql_rows: Optional[List[Dict[str, object]]] = None
    sql_view_attempted: bool = False
    skipped_report_sql_keys: FrozenSet[str] = frozenset()
    dashboard_executions: List[ExecutionOutcome] = Field(default_factory=list)
    incomplete: bool = False


class _PrefetchedReport(BaseModel):
    model_config = ConfigDict(arbitrary_types_allowed=True, frozen=True)

    report_object: MicroStrategyObject
    unchanged: bool = False
    report_definition: Optional[ReportDefinition] = None
    source_dataset: Optional[DatasetObject] = None
    dataset_object: Optional[MicroStrategyObject] = None
    sql_fetch_skipped: bool = False


@platform_name("MicroStrategy")
@config_class(MicroStrategyConfig)
@support_status(SupportStatus.ALPHA)
@capability(SourceCapability.PLATFORM_INSTANCE, "Enabled by default")
@capability(SourceCapability.CONTAINERS, "Projects and folders emit as containers")
@capability(SourceCapability.DESCRIPTIONS, "Enabled by default")
@capability(SourceCapability.SCHEMA_METADATA, "Enabled by default")
@capability(
    SourceCapability.TAGS,
    "Metric, attribute, temporal, and derived-metric field tags",
)
@capability(SourceCapability.OWNERSHIP, "Enabled by default via `ingest_owner`")
@capability(
    SourceCapability.LINEAGE_COARSE,
    "Visualization and report inputs when resolvable",
)
@capability(
    SourceCapability.LINEAGE_FINE,
    "Modeling API field lineage from MicroStrategy metrics and attributes "
    "to source warehouse fields",
)
@capability(SourceCapability.DELETION_DETECTION, "Enabled via stateful ingestion")
@capability(SourceCapability.TEST_CONNECTION, "Enabled by default")
@capability(
    SourceCapability.USAGE_STATS,
    "Dashboard and report usage from the Platform Analytics cube when "
    "`extract_usage_statistics` is enabled",
)
class MicroStrategySource(StatefulIngestionSourceBase, TestableSource):
    config: MicroStrategyConfig
    report: MicroStrategyReport
    platform: str = MICROSTRATEGY_PLATFORM

    def __init__(self, config: MicroStrategyConfig, ctx: PipelineContext):
        super().__init__(config, ctx)
        self.config = config
        self.report = MicroStrategyReport()
        self.client = MicroStrategyClient(config, self.report)
        self._spill_connection = SpillConnection()
        self._metric_links_checked = False
        self.mapper = MicroStrategyMapper(config, self.report, self._spill_connection)
        self.lineage = self.mapper.lineage
        self._cache_lock = threading.RLock()
        self._execution_lock = threading.RLock()
        self._report_sql_lock = threading.RLock()
        # Held across a folder lookup, so concurrent first readers of a
        # project fetch it once. Reentrant: the personal lookup reads the
        # predefined one.
        self._folder_lock = threading.RLock()
        # A failed fetch is cached as None and reused, except by the semantic model.
        self._metric_models: SpillCache[Optional[Dict[str, object]]] = SpillCache(
            self._spill_connection,
            "metric_models",
            MSTR_PAYLOAD_CACHE_MEMORY_ENTRIES,
            compress=True,
        )
        self._model_document_unavailable_projects: Set[str] = set()
        self._existing_report_dataset_ids: Set[str] = set()
        # The project being read, for lineage resolved after its passes.
        self._project_lineage: Optional["_LazyProjectLineage"] = None
        self._cube_sql_statements: Dict[str, Optional[str]] = {}
        self._metric_model_lock = threading.Lock()
        # Upper-cased id to the id as fetched, for metric models that 404'd.
        self._metric_models_not_found: Dict[str, str] = {}
        self._embedded_metric_ids: Set[str] = set()
        self._model_tables_non_retryable_projects: Set[str] = set()
        self._model_document_slot = _ModelDocumentSlot()
        self._prefetch_execution_slot = _PrefetchExecutionSlot()
        # object_cache_key of enrichment reads that failed transiently.
        self._transient_failure_keys: Set[str] = set()
        self._project_datasources: List[Datasource] = []
        self._predefined_folder_cache: Dict[str, PredefinedFolderResolution] = {}
        self._personal_folder_cache: Dict[str, PersonalFolderResolution] = {}
        # Object info of type-3 objects (reports and cubes), shared by dataset
        # and linked-report lookups.
        self._type3_objects: SpillCache[_ReportObjectLookup] = SpillCache(
            self._spill_connection, "type3_objects", MSTR_CACHE_MEMORY_ENTRIES
        )
        # Fingerprints read the object endpoint only: search results seeded into
        # _type3_objects carry date_modified one second earlier.
        self._fingerprint_objects: SpillCache[_ReportObjectLookup] = SpillCache(
            self._spill_connection, "fingerprint_objects", MSTR_CACHE_MEMORY_ENTRIES
        )
        # Linked-report lookups refused for good (e.g. a 403 on another user's
        # personal report), which fail the same way every run.
        self._refused_linked_report_keys: Set[str] = set()
        # A failed read is cached, so a shared report is not executed again.
        self._report_sql_statements: SpillCache[_ReportSqlOutcome] = SpillCache(
            self._spill_connection,
            "report_sql_statements",
            MSTR_CACHE_MEMORY_ENTRIES,
            compress=True,
        )
        self._report_v2_payloads: SpillCache[Dict[str, object]] = SpillCache(
            self._spill_connection,
            "report_v2_payloads",
            MSTR_PAYLOAD_CACHE_MEMORY_ENTRIES,
            compress=True,
        )
        self._report_sql_consumed: Set[str] = set()
        # Derived metric definitions per report, or None once every definition
        # endpoint failed for it.
        self._report_derived_metrics: SpillCache[
            Optional[List[ReportDerivedMetric]]
        ] = SpillCache(
            self._spill_connection,
            "report_derived_metrics",
            MSTR_CACHE_MEMORY_ENTRIES,
            compress=True,
        )
        # Projects already warned about the Modeling report definition
        # endpoint failing (one structured warning per project, not per
        # report), and projects whose v2 payload shape was already logged.
        self._model_definition_warned_projects: Set[str] = set()
        # Dashboard id -> its one instance (an execution), shared by the
        # visualization-detail and SQL-view consumers, or the error that
        # creating it raised so a timed-out execution is never repeated.
        self._dashboard_instances: Dict[str, Union[str, MicroStrategyAPIError]] = {}
        # Project id -> consecutive instance-creation timeouts, and projects
        # where max_consecutive_execution_timeouts tripped.
        self._consecutive_execution_timeouts: Dict[str, int] = {}
        self._execution_limited_projects: Set[str] = set()
        self._report_datasets: Dict[_ReportDatasetKey, _ReportDatasetEntry] = {}
        if self.config.extract_derived_metrics and not (
            self.config.extract_lineage and self.config.extract_visualization_details
        ):
            # Not an error: the flag defaults on and its inputs are simply
            # absent. Make the no-op observable so operators aren't left
            # wondering why no derived fields appeared.
            self.report.info(
                title="Derived metric extraction has no input",
                message=(
                    "extract_derived_metrics is enabled but extract_lineage "
                    "and/or extract_visualization_details are disabled, so no "
                    "runtime grids are fetched and no derived metrics can be "
                    "extracted."
                ),
            )
        # Object GUID (upper) -> usage target for entities ingested this run;
        # usage buckets only attach to these.
        self._usage_targets: Dict[str, UsageTarget] = {}
        # Catalog ids the current project's datasets use, for
        # semantic_model_metric_scope=referenced.
        self._referenced_object_ids: Set[str] = set()
        self._metric_references_unknown = False
        # (project id, normalized connection id) -> connection, or None once a
        # fetch failed. Keyed by project because the request is sent under one
        # project and a later project must report its own failure.
        self._datasource_connections: Dict[
            Tuple[str, str], Optional[DatasourceConnection]
        ] = {}
        self._connection_lock = threading.Lock()
        self._metric_search_lock = threading.Lock()
        self._connection_fetches: Dict[Tuple[str, str], threading.Event] = {}
        self._failed_connection_keys: Set[Tuple[str, str]] = set()
        self._skipped_datasource_keys: Set[Tuple[str, str]] = set()
        self._owner_thread = threading.current_thread()
        self._worker_graphs_lock = threading.Lock()
        self._idle_worker_graphs: List[DataHubGraph] = []
        self._worker_graphs_closed = False
        self._dashboards_processed = 0
        # Owned here so entities of objects skipped as unchanged stay in state.
        self.stale_entity_removal_handler = StaleEntityRemovalHandler(
            state_provider=self.state_provider,
            report=self.report,
            config=self.config,
            state_type_class=GenericCheckpointState,
            pipeline_name=ctx.pipeline_name,
            run_id=ctx.run_id,
            platform=self.platform,
        )
        self._object_state = MicroStrategyStateHandler(
            state_provider=self.state_provider,
            config=self.config,
            report=self.report,
            pipeline_name=ctx.pipeline_name,
            run_id=ctx.run_id,
            stale_job_id=self.stale_entity_removal_handler.job_id
            if self.stale_entity_removal_handler.is_checkpointing_enabled()
            else None,
        )
        self._change_detector = MicroStrategyChangeDetector(self.config, self.report)
        self._changes = _ProjectChangeState()
        if self.config.skip_unchanged_objects and not self._skips_unchanged():
            self.report.warning(
                title="skip_unchanged_objects is ignored",
                message=(
                    "Skipping unchanged objects needs stateful ingestion and a "
                    "DataHub graph connection, so every object is read."
                ),
            )

    @classmethod
    def create(
        cls,
        config_dict: Dict[str, object],
        ctx: PipelineContext,
    ) -> "MicroStrategySource":
        config = MicroStrategyConfig.model_validate(config_dict)
        return cls(config, ctx)

    def get_excluded_workunit_processors(
        self,
    ) -> List[Union[str, Type[WorkunitProcessor]]]:
        return [AutoStaleEntityRemovalProcessor]

    def get_workunit_processors(self) -> List[Optional[MetadataWorkUnitProcessor]]:
        processors = super().get_workunit_processors()
        processors.append(
            partial(auto_stale_entity_removal, self.stale_entity_removal_handler)
        )
        return processors

    def _skips_unchanged(self) -> bool:
        return (
            self.config.skip_unchanged_objects
            and self._object_state.is_checkpointing_enabled()
            and self.ctx.graph is not None
        )

    @staticmethod
    def test_connection(config_dict: Dict[str, object]) -> TestConnectionReport:
        test_report = TestConnectionReport()
        client: Optional[MicroStrategyClient] = None
        try:
            config = MicroStrategyConfig.parse_obj_allow_extras(config_dict)
            client = MicroStrategyClient(config, MicroStrategyReport())
            client.login()
            client.list_projects()
            test_report.basic_connectivity = CapabilityReport(capable=True)
        except Exception as error:
            test_report.basic_connectivity = CapabilityReport(
                capable=False,
                failure_reason=str(error),
            )
        finally:
            if client is not None:
                client.close()
        return test_report

    def get_workunits_internal(self) -> Iterable[MetadataWorkUnit]:
        self._owner_thread = threading.current_thread()
        with self._worker_graphs_lock:
            self._worker_graphs_closed = False
        self.client.login()
        try:
            with suppress_sqlglot_warnings(self.report):
                yield from self._process_projects()
        finally:
            self._cleanup()

    def _process_projects(self) -> Iterable[MetadataWorkUnit]:
        auth_lost = False
        if self.config.emit_chapter_page_structured_properties:
            yield from self._emit_chapter_page_structured_property_definitions()
        projects = self.client.list_projects()
        for index, project in enumerate(projects, start=1):
            if not self.config.project_pattern.allowed(project.name):
                self.report.report_filtered_project(project.name)
                continue
            # A project can take minutes (paginated searches plus per-object
            # execution), so show which project is in flight and how far along.
            logger.info(
                "Processing project %r (%s) [%d/%d]",
                project.name,
                project.id,
                index,
                len(projects),
            )
            try:
                with self.report.new_stage(f"{project.name}: {METADATA_EXTRACTION}"):
                    yield from self._process_project(project)
            except MicroStrategyAuthError as error:
                # Auth is dead: every remaining call fails identically, so stop
                # with one clear failure instead of a per-project cascade.
                self.report.failure(
                    title="MicroStrategy Authentication Lost",
                    message=(
                        "The session was invalidated mid-run and could not "
                        "be re-established; aborting the remaining projects."
                    ),
                    context=f"project_id={project.id}, project_name={project.name}",
                    exc=error,
                )
                auth_lost = True
                break
            except ConfigurationError:
                # Environmental (e.g. a missing parser dependency): every
                # remaining project would fail identically, so surface it
                # as a run failure instead of per-project noise.
                raise
            except Exception as error:
                self.report.failure(
                    title="Failed to Process Project",
                    message=(
                        "Skipping the rest of this project after an unexpected "
                        "error; other projects will still be processed."
                    ),
                    context=f"project_id={project.id}, project_name={project.name}",
                    exc=error,
                )
            finally:
                self._report_missing_metric_models(project.id)
                try:
                    self._reset_project_caches()
                except Exception as error:
                    # Releasing one project's caches must not stop the others.
                    self.report.warning(
                        title="Failed to Release MicroStrategy Project Caches",
                        message="Memory or temporary disk may grow until the run ends.",
                        context=f"project_id={project.id}",
                        exc=error,
                    )
        if self.config.extract_usage_statistics and not auth_lost:
            yield from self._process_usage_statistics(projects)

    def close(self) -> None:
        self._close_worker_graphs()
        super().close()

    def _cleanup(self) -> None:
        # Callbacks run last-registered first, each even if an earlier one raises.
        with contextlib.ExitStack() as cleanup:
            cleanup.callback(self._close_worker_graphs)
            cleanup.callback(self.client.close)
            for cache in self._spill_caches():
                cleanup.callback(cache.close)
            cleanup.callback(self.lineage.close)
            cleanup.callback(self._warn_if_every_sql_view_failed)
            cleanup.callback(self._finish_checkpoint)

    def _new_worker_graph(self, graph: DataHubGraph) -> DataHubGraph:
        worker_graph = copy.copy(graph)
        worker_graph._session = graph.create_session()
        worker_graph._graphql_input_fields_cache = dict(
            graph._graphql_input_fields_cache
        )
        return worker_graph

    @contextlib.contextmanager
    def _borrow_graph(self) -> Iterator[Optional[DataHubGraph]]:
        graph = self.ctx.graph
        if (
            graph is None
            or threading.current_thread() is self._owner_thread
            or type(graph) is not DataHubGraph
            or not hasattr(graph, "_session_config")
        ):
            yield graph
            return
        # Give each concurrent worker its own requests.Session rather than sharing ctx.graph._session.
        with self._worker_graphs_lock:
            worker_graph = (
                self._idle_worker_graphs.pop()
                if self._idle_worker_graphs
                else self._new_worker_graph(graph)
            )
        try:
            yield worker_graph
        finally:
            close_now = False
            with self._worker_graphs_lock:
                if self._worker_graphs_closed:
                    close_now = True
                else:
                    self._idle_worker_graphs.append(worker_graph)
            if close_now:
                worker_graph.session.close()

    def _close_worker_graphs(self) -> None:
        with self._worker_graphs_lock:
            self._worker_graphs_closed = True
            worker_graphs = list(self._idle_worker_graphs)
            self._idle_worker_graphs.clear()
        with contextlib.ExitStack() as stack:
            for worker_graph in worker_graphs:
                stack.callback(worker_graph.session.close)

    def _spill_caches(self) -> List[Closeable]:
        return [
            self._metric_models,
            self._type3_objects,
            self._fingerprint_objects,
            self._report_sql_statements,
            self._report_v2_payloads,
            self._report_derived_metrics,
            self._spill_connection,
        ]

    def _release_report_caches(self) -> None:
        # The semantic model does not read these, so its per-metric work does not
        # stack on them. Each reset runs even if an earlier one raises.
        with contextlib.ExitStack() as resets:
            resets.callback(self.lineage.reset_project_caches)
            resets.callback(self._clear_project_bookkeeping)
            for cache in (
                self._report_sql_statements,
                self._type3_objects,
                self._fingerprint_objects,
                self._report_derived_metrics,
                self._report_v2_payloads,
            ):
                resets.callback(cache.reset)

    def _clear_project_bookkeeping(self) -> None:
        with self._report_sql_lock:
            self._report_sql_consumed.clear()
        with self._cache_lock:
            self._report_datasets.clear()
        self._refused_linked_report_keys.clear()
        self._model_document_slot.key = None
        self._model_document_slot.value = None

    def _reset_project_caches(self) -> None:
        # Memory and temporary disk track the largest project, not the whole run.
        with contextlib.ExitStack() as resets:
            resets.callback(self._count_project_reset)
            resets.callback(self._spill_connection.close)
            resets.callback(self._metric_models.reset)
            resets.callback(self._release_report_caches)
            resets.callback(self._cube_sql_statements.clear)

    def _count_project_reset(self) -> None:
        self.report.report_cache_project_reset()

    def _emit_chapter_page_structured_property_definitions(
        self,
    ) -> Iterable[MetadataWorkUnit]:
        """The three chart structured property definitions, once per run and
        ahead of every chart that carries a value. GMS validates a
        structuredProperties assignment against the definition already in
        its database, and the REST sink's default async batching could
        deliver a chart's values before the definition that makes them valid,
        so with a graph at hand the definitions are written synchronously
        first (as the Glue source does for its column parameter properties).
        Without a graph (file sink, tests) they are ordinary work units
        emitted before any other."""
        for definition in self.mapper.chapter_page_structured_property_definitions():
            if self.ctx.graph is not None:
                self.ctx.graph.emit_mcp(definition, emit_mode=EmitMode.SYNC_PRIMARY)
            else:
                yield definition.as_workunit()
            self.report.report_chapter_page_structured_property_definition_emitted()

    def _warn_if_every_sql_view_failed(self) -> None:
        # Cache hits count as parsed; a failure counts once, plus its reuses.
        # Logical views share the failure counters, so they count here too.
        parsed = self.report.sql_views_parsed + self.report.logical_views_parsed
        failed = (
            self.report.sql_parse_failure_count
            + self.report.sql_parse_failure_cache_hits
        )
        if parsed == 0 or failed < parsed:
            return
        first_failure = next(iter(self.report.sql_parse_failures), "")
        self.report.warning(
            title="Every MicroStrategy SQL view failed to parse",
            message=(
                f"All {parsed} SQL views submitted for warehouse lineage failed to "
                "parse, so no dataset-to-warehouse lineage was emitted this run. "
                "This usually indicates an environment problem rather than bad "
                "SQL; see the first failure for the cause."
            ),
            context=f"first_failure={first_failure}",
        )

    def _process_usage_statistics(
        self,
        projects: List[Project],
    ) -> Iterable[MetadataWorkUnit]:
        # The Platform Analytics project is matched against the full project
        # list, not the pattern-filtered one: telemetry lives in its own
        # project that recipes typically do not allow-list for ingestion.
        extractor = MicroStrategyUsageExtractor(self.client, self.config, self.report)
        pa_project = extractor.find_platform_analytics_project(projects)
        if pa_project is None:
            self.report.warning(
                title="Platform Analytics Project Not Found",
                message=(
                    "Skipping usage statistics because the Platform Analytics "
                    "project was not found or is not visible to the principal."
                ),
                context=(
                    "platform_analytics_project_name="
                    f"{self.config.platform_analytics_project_name!r}"
                ),
            )
            return
        try:
            buckets = extractor.fetch_usage_buckets(pa_project.id)
        except Exception as error:
            # Usage is supplementary: a warning (not a failure) so a broken
            # telemetry cube never blocks stale-entity cleanup of the
            # successfully ingested entities.
            self.report.warning(
                title="Failed to Extract Usage Statistics",
                message="Skipping usage statistics after an unexpected error.",
                context=f"project_id={pa_project.id}",
                exc=error,
            )
            return
        yield from self._usage_bucket_workunits(buckets)

    def _usage_bucket_workunits(
        self,
        buckets: List[UsageBucket],
    ) -> Iterable[MetadataWorkUnit]:
        for bucket in buckets:
            target = self._usage_targets.get(bucket.object_guid)
            if target is None:
                # Telemetry covers every object in the environment; rows for
                # objects outside this run's scope are expected.
                self.report.report_usage_object_unmatched()
                continue
            yield from self.mapper.gen_usage_workunits(
                target.kind,
                target.urn,
                bucket,
            )

    def _register_usage_target(
        self,
        object_id: str,
        entity_kind: UsageTargetKind,
        entity_urn: str,
    ) -> None:
        if self.config.extract_usage_statistics:
            self._usage_targets[object_id.strip().upper()] = UsageTarget(
                kind=entity_kind, urn=entity_urn
            )

    def _finish_checkpoint(self) -> None:
        if self.report.failures:
            # Objects a failed run never reached keep their last read.
            self._object_state.keep_unrecorded()
        if self._object_state.is_too_large():
            self.report.warning(
                title="Unchanged-object checkpoint too large",
                message=(
                    "The checkpoint of dashboards and reports is over "
                    "stateful_ingestion.max_checkpoint_state_size, so it is not "
                    "saved and the next run reads every object."
                    if self._skips_unchanged()
                    else "The checkpoint of dashboards and reports is over "
                    "stateful_ingestion.max_checkpoint_state_size, so it is not "
                    "saved and the next run cannot keep the entities of an "
                    "object that fails to read."
                ),
            )

    def _folder_path_of(
        self, project: Project, mstr_object: MicroStrategyObject
    ) -> Optional[str]:
        return self.mapper.folder_path(
            project.name, mstr_object, self._predefined_folders(project.id)
        )

    def _object_fingerprint(
        self,
        project: Project,
        mstr_object: MicroStrategyObject,
        dependency_ids: Sequence[str],
        checkpoint: CheckpointDraft,
    ) -> Optional[str]:
        # Stamped only for skipping, and never on a read that missed something.
        fingerprinter = self._changes.fingerprinter
        if (
            not self._skips_unchanged()
            or fingerprinter is None
            or checkpoint.outcome != MicroStrategyReadOutcome.COMPLETE
            or not self._metric_dependencies_known(project.id)
        ):
            return None
        return fingerprinter.object_fingerprint(
            mstr_object,
            self._folder_path_of(project, mstr_object),
            dependency_ids,
            self._fingerprint_object_info,
        )

    def _evaluate_object(
        self,
        project: Project,
        mstr_object: MicroStrategyObject,
        previous: Optional[ObjectCheckpoint],
        stamped_urn: StampedUrnBuilder,
        stamped_aspect: StampedAspect,
    ) -> bool:
        fingerprinter = self._changes.fingerprinter
        if fingerprinter is None:
            return False
        with self._borrow_graph() as graph:
            return self._change_detector.evaluate_object(
                fingerprinter,
                mstr_object,
                self._folder_path_of(project, mstr_object),
                previous,
                self._fingerprint_object_info,
                graph,
                stamped_urn,
                stamped_aspect,
            )

    def _new_draft(self) -> Optional[CheckpointDraft]:
        # Referenced metric scope tracks every read even without object state,
        # so a failed read still stops stale removal from dropping its metrics.
        if not (
            self._object_state.is_checkpointing_enabled()
            or self.config.scopes_semantic_model_metrics
        ):
            return None
        return CheckpointDraft(
            referenced_object_ids=[]
            if self.config.scopes_semantic_model_metrics
            else None
        )

    @staticmethod
    def _tracked_urns(urns: Iterable[str]) -> List[str]:
        return sorted(
            {
                urn
                for urn in urns
                if guess_entity_type(urn) not in STATEFUL_INGESTION_IGNORED_ENTITY_TYPES
            }
        )

    def _keep_entities(
        self, previous: CheckpointRecord, keep_references: bool = True
    ) -> None:
        # With the semantic model turned off its metrics are soft-deleted, so a
        # kept chart or dataset (skipped, or its read failed) drops its links too.
        clears_links = (
            self.mapper.tracks_metric_consumers
            and not self.config.emit_semantic_model_entities
        )
        for urn in previous.urns:
            entity_type = guess_entity_type(urn)
            self.stale_entity_removal_handler.add_entity_to_state(entity_type, urn)
            if clears_links and entity_type in ("chart", "dataset"):
                self.mapper.record_metric_consumer(urn, [])
        for target in previous.usage_targets:
            self._register_usage_target(target.object_id, target.kind, target.urn)
        if not self.config.scopes_semantic_model_metrics or not keep_references:
            return
        if previous.referenced_object_ids is not None:
            self._referenced_object_ids.update(previous.referenced_object_ids)
            return
        self._report_unknown_metric_references(
            previous.urns[0] if previous.urns else "unknown object"
        )

    def _report_unknown_metric_references(self, object_ref: str) -> None:
        # The project's metrics from the last run are all kept for this run
        # (see _keep_previous_metrics), so stale removal cannot drop one the
        # unread object still uses, and still runs for everything else.
        self._metric_references_unknown = True
        self.report.warning(
            title="Kept Object Without Metric References",
            message=(
                "An object that was not read in full has no earlier record of "
                "the metrics it uses, because it was never read or was last read "
                "before semantic_model_metric_scope was referenced. Every metric "
                "the last run emitted for its project is kept this run."
            ),
            context=object_ref,
        )

    def _keep_previous_metrics(self, project_id: str) -> None:
        handler = self.stale_entity_removal_handler
        if not handler.is_checkpointing_enabled():
            return
        last = handler.state_provider.get_last_checkpoint(
            handler.job_id, GenericCheckpointState
        )
        if last is None:
            return
        project = normalize_object_id(project_id)
        kept = 0
        for urn in last.state.urns:
            if guess_entity_type(urn) != MetricUrn.ENTITY_TYPE:
                continue
            if normalize_object_id(MetricUrn.from_string(urn).path) != project:
                continue
            handler.add_entity_to_state(MetricUrn.ENTITY_TYPE, urn)
            kept += 1
        self.report.report_metrics_kept_for_unknown_references(kept)

    def _note_dataset_references(
        self, dataset: DatasetObject, checkpoint: Optional[CheckpointDraft]
    ) -> None:
        if not self.config.scopes_semantic_model_metrics:
            return
        object_ids = dataset.normalized_object_ids()
        self._referenced_object_ids.update(object_ids)
        if checkpoint is not None and checkpoint.referenced_object_ids is not None:
            checkpoint.referenced_object_ids.extend(object_ids)

    def _keep_dashboard(
        self,
        project_id: str,
        dashboard_id: str,
        previous: ObjectCheckpoint,
        linked_report_ids: Optional[Set[str]],
        unchanged: bool,
    ) -> None:
        # A read that failed keeps the last good record but is not unchanged: its
        # fingerprint must not let a dataset built from it be skipped.
        if linked_report_ids is not None:
            linked_report_ids.update(previous.linked_report_ids)
        if unchanged and previous.fingerprint is not None:
            self._changes.dashboard_fingerprints[normalize_object_id(dashboard_id)] = (
                previous.fingerprint
            )
        self._keep_entities(previous)
        self._object_state.record_dashboard(project_id, dashboard_id, previous)

    def _keep_report(
        self, project_id: str, report_id: str, previous: ObjectCheckpoint
    ) -> None:
        self._keep_entities(previous)
        self._object_state.record_report(project_id, report_id, previous)

    def _keep_report_dataset(
        self, project_id: str, report_id: str, previous: ReportDatasetCheckpoint
    ) -> None:
        self._keep_entities(previous)
        self._object_state.record_report_dataset(project_id, report_id, previous)

    def _keep_previous_urns(
        self, checkpoint: CheckpointDraft, previous: Optional[CheckpointRecord]
    ) -> None:
        # The partial read may have missed entities; keep them and read it again.
        checkpoint.fingerprint = None
        if previous is not None:
            checkpoint.urns.extend(previous.urns)
            if previous.referenced_object_ids is None:
                if (
                    not checkpoint.references_unknown
                    and checkpoint.referenced_object_ids is not None
                ):
                    # Only lineage was missed, so this read saw every metric the
                    # object uses; its list replaces the untracked one, or the
                    # object would keep every metric on every run.
                    self._keep_entities(previous, keep_references=False)
                    return
                checkpoint.referenced_object_ids = None
            elif checkpoint.referenced_object_ids is not None:
                checkpoint.referenced_object_ids.extend(previous.referenced_object_ids)
            self._keep_entities(previous)

    def _finish_read(
        self,
        checkpoint: CheckpointDraft,
        previous: Optional[_Record],
        keep: Callable[[_Record], None],
        record: Callable[[CheckpointDraft], None],
    ) -> bool:
        """A failed read keeps the object's last record, a partial one keeps
        its last entities too. False when nothing new was recorded."""
        if (
            previous is None
            and self.config.scopes_semantic_model_metrics
            and (
                checkpoint.outcome == MicroStrategyReadOutcome.FAILED
                or checkpoint.references_unknown
            )
        ):
            # Not recorded: a partial reference list saved as the last read would
            # let a later partial read keep only those references. With no record
            # the object is read again, and fails the same way until it is.
            self._report_unknown_metric_references(
                checkpoint.urns[0] if checkpoint.urns else "unknown object"
            )
            return False
        if checkpoint.outcome == MicroStrategyReadOutcome.FAILED:
            if previous is not None:
                keep(_without_fingerprint(previous))
            return False
        if checkpoint.outcome == MicroStrategyReadOutcome.INCOMPLETE:
            self._keep_previous_urns(checkpoint, previous)
        checkpoint.urns = self._tracked_urns(checkpoint.urns)
        record(checkpoint)
        return True

    def _folder_containers(
        self,
        project_id: str,
        mstr_object: MicroStrategyObject,
        predefined_folders: Optional[PredefinedFolderResolution],
        checkpoint: Optional[CheckpointDraft],
    ) -> Iterable[MetadataWorkUnit]:
        # A skipped object must keep its folders even if already emitted.
        if checkpoint is not None:
            checkpoint.urns.extend(
                self.mapper.folder_container_urns(
                    project_id, mstr_object, predefined_folders
                )
            )
        yield from self.mapper.gen_folder_containers(
            project_id, mstr_object, predefined_folders
        )

    def _start_report_plan(
        self,
        project_id: str,
        fingerprinter: ProjectFingerprinter,
        candidates: List[str],
        unchanged: Set[str],
    ) -> ReportDatasetPlan:
        plan = ReportDatasetPlan(
            previous_dashboards=self._object_state.previous_dashboards(project_id),
            previous_reports=self._object_state.previous_report_datasets(project_id),
            candidates=candidates,
            unchanged=unchanged,
        )
        plan.mark_reports_of_changed_dashboards()
        pending = [
            report_id
            for report_id in plan.previous_reports
            if report_id not in plan.dirty
        ]
        with ordered_parallel_map(
            lambda report_id: self._report_dataset_unchanged(
                plan, fingerprinter, report_id
            ),
            pending,
            max_workers=self.config.max_workers,
        ) as outcomes:
            for outcome in outcomes:
                if not outcome.unwrap():
                    plan.dirty.add(outcome.item)
        plan.mark_readers_of_changed_cubes()
        return plan

    def _report_dataset_unchanged(
        self,
        plan: ReportDatasetPlan,
        fingerprinter: ProjectFingerprinter,
        report_id: str,
    ) -> bool:
        previous = plan.previous_reports[report_id]
        dashboard_fingerprints: Dict[str, Optional[str]] = {}
        for dashboard_id in previous.dashboard_ids:
            dashboard = plan.previous_dashboards.get(dashboard_id)
            dashboard_fingerprints[dashboard_id] = (
                dashboard.fingerprint if dashboard is not None else None
            )
        with self._borrow_graph() as graph:
            return self._change_detector.evaluate_report_dataset(
                fingerprinter,
                report_id,
                previous,
                dashboard_fingerprints,
                self._fingerprint_object_info,
                graph,
            )

    def _mark_bound_reports_changed(self, project_id: str) -> None:
        # Re-emit report datasets a changed dashboard built or the last run missed.
        plan = self._changes.report_plan
        if plan is None:
            return
        for key, entry in self._report_datasets.items():
            if key.project_id != project_id or not self._emits_report_dataset(entry):
                continue
            report_id = key.report_id
            if report_id not in plan.previous_reports or any(
                normalize_object_id(dashboard_id) not in plan.unchanged
                for dashboard_id in entry.dashboard_ids
            ):
                plan.dirty.add(report_id)

    def _read_dashboards_of_changed_reports(
        self,
        project: Project,
        lineage_context: "_LazyProjectLineage",
        linked_report_ids: Optional[Set[str]],
    ) -> Iterable[MetadataWorkUnit]:
        # A re-emitted report dataset is rebuilt from every embedding dashboard.
        plan = self._changes.report_plan
        if plan is None:
            return
        while True:
            self._mark_bound_reports_changed(project.id)
            to_read = plan.dashboards_to_read() - self._changes.read_dashboards
            pending = [
                self._changes.candidates[dashboard_id]
                for dashboard_id in plan.candidates
                if dashboard_id in to_read
            ]
            if not pending:
                return
            yield from self._run_dashboards_parallel(
                project,
                pending,
                lineage_context,
                linked_report_ids,
            )

    def _order_by_search(self, entry: "_ReportDatasetEntry") -> None:
        # Restore search order so the fallback dashboard matches a full run.
        candidates = self._changes.candidates
        order = self._changes.search_order
        entry.dashboard_ids.sort(
            key=lambda dashboard_id: order.get(
                normalize_object_id(dashboard_id), len(order)
            )
        )
        first = (
            candidates.get(normalize_object_id(entry.dashboard_ids[0]))
            if entry.dashboard_ids
            else None
        )
        entry.first_dashboard_object = first or entry.first_dashboard_object

    def _process_project(self, project: Project) -> Iterable[MetadataWorkUnit]:
        self._changes = _ProjectChangeState()
        if self._metric_links_checked is False:
            self._metric_links_checked = True
            self.mapper.tracks_metric_consumers = (
                self.config.emit_semantic_model_entities or self._datahub_has_metrics()
            )
        # A project that failed before its semantic model leaves its consumers.
        self.mapper.take_metric_consumers()
        source_warehouses = self._get_project_source_warehouses(project.id)
        self._project_datasources = source_warehouses
        # Warehouse/model-table lookups are deferred until an allowed dashboard/report
        # needs them, so fully-filtered projects don't pay for those API calls.
        lineage_context = _LazyProjectLineage(self, project.id, source_warehouses)
        yield from self.mapper.gen_project_container(
            project,
            source_warehouses=source_warehouses,
        )
        try:
            yield from self._process_project_content(project, lineage_context)
        finally:
            self._release_report_caches()
        if self.config.emit_semantic_model_entities:
            yield from self._process_project_semantic_model(project, lineage_context)
        elif self.mapper.tracks_metric_consumers:
            # Semantic model turned off: its metrics are soft-deleted, so the
            # datasets and charts this run read drop their links to them.
            yield from self._gen_metric_consumer_workunits(
                self.mapper.take_metric_consumers(), {}
            )

    def _start_change_tracking(
        self,
        project_id: str,
        source_warehouses: List[Datasource],
        lineage_context: "_LazyProjectLineage",
    ) -> None:
        if not self._skips_unchanged():
            return
        model_lineage = (
            self.config.extract_lineage and self.config.extract_model_lineage
        )
        fingerprinter = self._change_detector.init_project(
            project_id,
            source_warehouses,
            self._predefined_folders(project_id),
            # Model lineage of every object comes from these project-wide rows,
            # read when the first fingerprint is computed.
            lambda: lineage_context.model_tables if model_lineage else None,
            lambda: sorted(
                repr(context) for context in lineage_context.contexts.supported
            ),
        )
        self._changes.fingerprinter = fingerprinter
        if self.config.per_report and not self.config.extract_dashboards:
            self._changes.report_plan = self._start_report_plan(
                project_id, fingerprinter, [], set()
            )

    def _process_project_content(
        self,
        project: Project,
        lineage_context: "_LazyProjectLineage",
    ) -> Iterable[MetadataWorkUnit]:
        # Each project's semantic model is scoped to that project's objects.
        self._referenced_object_ids = set()
        self._project_lineage = lineage_context
        self._metric_references_unknown = False
        if not (self.config.extract_dashboards or self.config.extract_reports):
            return
        if not self._resolve_project_folders(project):
            return
        self._start_change_tracking(
            project.id, lineage_context.source_warehouses, lineage_context
        )
        # Report ids referenced by allowed dashboards, collected during the
        # dashboard pass so the report pass can scope to them.
        linked_report_ids: Set[str] = set()
        try:
            if self.config.extract_dashboards:
                yield from self._process_project_dashboards(
                    project,
                    lineage_context,
                    linked_report_ids,
                )
            if self.config.extract_reports:
                yield from self._process_project_reports(
                    project,
                    lineage_context,
                    linked_report_ids,
                )
            if self._changes.report_plan is not None:
                self._changes.report_plan.mark_reports_left_report_pass()
                self._changes.report_plan.note_failed_readers(self._failed_reader_ids())
                self._changes.report_plan.mark_cubes_without_readers(
                    {
                        normalize_object_id(key.report_id)
                        for key in self._report_datasets
                        if key.project_id == project.id
                    }
                )
                yield from self._read_dashboards_of_changed_reports(
                    project, lineage_context, linked_report_ids
                )
            self.report.report_dashboards_skipped_unchanged(
                len(self._changes.candidates.keys() - self._changes.read_dashboards)
            )
        except Exception:
            # Charts and dashboards already emitted point at these datasets. Not
            # a finally: yielding while the generator closes raises RuntimeError.
            if self.config.per_report:
                yield from self._gen_report_datasets_after_error(project.id)
            raise
        if self.config.per_report:
            yield from self._gen_report_dataset_workunits(project.id)

    def _process_project_semantic_model(
        self,
        project: Project,
        lineage_context: "_LazyProjectLineage",
    ) -> Iterable[MetadataWorkUnit]:
        # The metric model cache is kept so the semantic model reuses what the dashboards fetched.
        self._release_report_caches()
        metric_consumers = self.mapper.take_metric_consumers()
        if self._metric_references_unknown:
            self._keep_previous_metrics(project.id)
        model_tables = lineage_context.model_tables_retrying_failure()
        if model_tables is None:
            # [] would let stale removal soft-delete the semantic model.
            self.report.failure(
                title="MicroStrategy Semantic Model Unavailable",
                message=(
                    "Skipping semantic-model emission for this project because "
                    "the model tables API could not be read. Stale-entity "
                    "removal is skipped for this run."
                ),
                context=f"project_id={project.id}",
            )
            return
        if not model_tables:
            self.report.warning(
                title="MicroStrategy Semantic Model Unavailable",
                message=(
                    "Skipping semantic-model emission for this project because no "
                    "logical tables were returned by the model tables API."
                ),
                context=f"project_id={project.id}",
            )
            # The project has no metrics now, so links to earlier ones are
            # cleared, unless earlier metrics are kept for unknown references.
            if not self._metric_references_unknown:
                yield from self._gen_metric_consumer_workunits(metric_consumers, {})
            return
        semantic_model_mapper = MicroStrategySemanticModelMapper(
            config=self.config,
            report=self.report,
            client=self.client,
            lineage=self.lineage,
            cached_metric_model=self._cached_metric_model,
            graph=self.ctx.graph,
            search_metrics=self._semantic_model_metrics,
        )
        yield from semantic_model_mapper.emit(
            project_id=project.id,
            project_name=project.name,
            model_tables=model_tables,
            table_context_resolver=lineage_context.table_context_resolver,
            project_container_key=self.mapper.project_key(project.id),
            referenced_object_ids=(
                self._referenced_object_ids
                if self.config.scopes_semantic_model_metrics
                else None
            ),
        )
        # Metrics kept for unknown references are not in metric_urns, so a full
        # write would drop links to them.
        if (
            semantic_model_mapper.metrics_complete
            and not self._metric_references_unknown
        ):
            yield from self._gen_metric_consumer_workunits(
                metric_consumers, semantic_model_mapper.metric_urns
            )

    def _datahub_has_metrics(self) -> bool:
        # Links a run with the semantic model on wrote point at this instance's
        # metrics; once none are left there is nothing to clear.
        graph = self.ctx.graph
        if graph is None:
            return False
        try:
            return (
                next(
                    iter(
                        graph.get_urns_by_filter(
                            entity_types=[MetricUrn.ENTITY_TYPE],
                            platform=MICROSTRATEGY_PLATFORM,
                            platform_instance=self.config.platform_instance,
                            batch_size=1,
                        )
                    ),
                    None,
                )
                is not None
            )
        except Exception as error:
            title = "Could not check DataHub for MicroStrategy metrics"
            if self._last_run_recorded_metrics():
                # A failure, so stale removal is skipped and does not soft-delete
                # metrics whose links this run cannot clear.
                self.report.failure(
                    title=title,
                    message=(
                        "Links from datasets and charts to metrics a previous "
                        "run emitted are not cleared this run, and stale-entity "
                        "removal is skipped."
                    ),
                    exc=error,
                )
            else:
                self.report.warning(
                    title=title,
                    message=(
                        "Links from datasets and charts to metrics a previous "
                        "run emitted are not cleared this run."
                    ),
                    exc=error,
                )
            return False

    def _last_run_recorded_metrics(self) -> bool:
        # Stale removal can only soft-delete metrics the last checkpoint holds.
        handler = self.stale_entity_removal_handler
        if not handler.is_checkpointing_enabled():
            return False
        try:
            last = handler.state_provider.get_last_checkpoint(
                handler.job_id, GenericCheckpointState
            )
        except Exception:
            # Unknown, so treated as holding metrics: the run then skips stale
            # removal rather than risk soft-deleting metrics still linked.
            return True
        return last is not None and any(
            guess_entity_type(urn) == MetricUrn.ENTITY_TYPE for urn in last.state.urns
        )

    def _gen_metric_consumer_workunits(
        self, consumers: Dict[str, Set[str]], metric_urns: Dict[str, str]
    ) -> Iterable[MetadataWorkUnit]:
        # The full set on every read, so an empty list clears a metric the
        # dataset or chart no longer uses. Only metrics DataHub has are linked.
        field_consumers: Dict[str, Dict[str, Set[str]]] = {}
        for consumer_urn, object_ids in consumers.items():
            if guess_entity_type(consumer_urn) == SchemaFieldUrn.ENTITY_TYPE:
                parent = SchemaFieldUrn.from_string(consumer_urn).parent
                field_consumers.setdefault(parent, {})[consumer_urn] = object_ids
        for consumer_urn, object_ids in consumers.items():
            entity_type = guess_entity_type(consumer_urn)
            if entity_type == SchemaFieldUrn.ENTITY_TYPE:
                continue
            linked = sorted(
                metric_urns[object_id]
                for object_id in object_ids
                if object_id in metric_urns
            )
            field_metrics: Optional[List[FieldUpstreamMetricsClass]] = None
            if entity_type == DatasetUrn.ENTITY_TYPE:
                # A field's metric must also be a dataset-level link.
                field_metrics = []
                for field_urn, field_ids in sorted(
                    field_consumers.get(consumer_urn, {}).items()
                ):
                    field_linked = sorted(
                        {
                            metric_urns[object_id]
                            for object_id in field_ids
                            if object_id in metric_urns
                        }
                        & set(linked)
                    )
                    if field_linked:
                        field_metrics.append(
                            FieldUpstreamMetricsClass(
                                field=field_urn,
                                metrics=[
                                    EdgeClass(destinationUrn=urn)
                                    for urn in field_linked
                                ],
                            )
                        )
                self.report.report_metric_consumer_field_edges(
                    sum(len(entry.metrics) for entry in field_metrics)
                )
            yield MetadataChangeProposalWrapper(
                entityUrn=consumer_urn,
                aspect=UpstreamMetricsClass(
                    metrics=[EdgeClass(destinationUrn=urn) for urn in linked],
                    fieldMetrics=field_metrics,
                ),
            ).as_workunit()
            self.report.report_metric_consumer_edges(len(linked))

    def _get_project_source_warehouses(self, project_id: str) -> List[Datasource]:
        if not self.config.extract_source_warehouses:
            return []
        try:
            source_warehouses = self.client.list_project_datasources(project_id)
        except MicroStrategyAPIError as error:
            try:
                source_warehouses = self.client.list_datasources(project_id)
            except MicroStrategyAPIError as fallback_error:
                self.report.report_source_warehouse_api_failure()
                self.report.warning(
                    title="Failed to Fetch Source Warehouses",
                    message=(
                        "Skipping project datasource inventory. Dashboard extraction "
                        "will continue without source warehouse summary properties."
                    ),
                    context=f"project_id={project_id}",
                    exc=fallback_error,
                )
                return []
            self.report.warning(
                title="Failed to Fetch Project Source Warehouses",
                message=(
                    "Falling back to the broader datasource inventory endpoint. "
                    "Warehouse lineage context may be less precise."
                ),
                context=f"project_id={project_id}",
                exc=error,
            )

        self.report.report_source_warehouses_scanned(len(source_warehouses))
        return source_warehouses

    def warehouse_lineage_enabled(self) -> bool:
        return self.config.extract_lineage and (
            self.config.extract_warehouse_lineage
            or self.config.extract_model_lineage
            or self.config.extract_report_sql_lineage
        )

    def warn_unresolved_project_warehouse(
        self,
        project_id: str,
        source_warehouses: List[Datasource],
        contexts: ProjectWarehouseContexts,
    ) -> None:
        if not source_warehouses:
            if self.config.extract_model_lineage:
                self.report.warning(
                    title="MicroStrategy Model Lineage Unavailable",
                    message=(
                        "Skipping logical table lineage because no source "
                        "warehouse was listed for this project. It needs "
                        "extract_source_warehouses and access to the project's "
                        "datasources."
                    ),
                    context=f"project_id={project_id}",
                )
            return
        context = (
            f"project_id={project_id}, "
            f"{_source_platform_summary(source_warehouses)}, "
            f"{MSTR_DATASOURCE_MAPPING_HINT}"
        )
        if contexts.has_several:
            self.report.warning(
                title="MicroStrategy Project Has Several Source Warehouses",
                message=(
                    "No single project-level warehouse can be chosen, so "
                    "warehouse lineage only covers datasets and logical tables "
                    "whose own datasource maps to a platform."
                ),
                context=context,
            )
            return
        self.report.warning(
            title="MicroStrategy Project Has No Supported Source Warehouse",
            message=(
                "None of the project's datasources maps to a supported "
                "platform, so warehouse lineage is skipped."
            ),
            context=context,
        )

    def datasource_warehouse_context(
        self,
        project_id: str,
        datasource: DatasourceReference,
    ) -> Optional[WarehouseLineageContext]:
        # Shared by SQL-view and model-table lineage: both must build the same
        # table URNs or model field edges are filtered out of SQL upstreams.
        context = warehouse_context_from_datasource(
            datasource,
            self.config.env,
            self.config.datasource_platform_mapping,
        )
        if context is None:
            return None
        return self._context_with_connection(project_id, context, datasource)

    def _context_with_connection(
        self,
        project_id: str,
        context: WarehouseLineageContext,
        datasource: DatasourceReference,
    ) -> Optional[WarehouseLineageContext]:
        if not datasource.connection_id:
            return context
        connection = self._datasource_connection(project_id, datasource.connection_id)
        if connection is None:
            # Without the connection's database the datasource is skipped,
            # unless its defaults already give a bare table name every part
            # its platform's names need (e.g. schema.table platforms).
            if context.database or qualifies_bare_table_names(context):
                with self._connection_lock:
                    failed = (
                        project_id,
                        normalize_object_id(datasource.connection_id),
                    ) in self._failed_connection_keys
                return (
                    replace(context, connection_unavailable=True) if failed else context
                )
            # Without a database the table URNs would be guesses. Every table and
            # SQL view on the datasource lands here; count the datasource once.
            skipped = (
                project_id,
                normalize_object_id(datasource.id or datasource.name or ""),
            )
            with self._connection_lock:
                first = skipped not in self._skipped_datasource_keys
                self._skipped_datasource_keys.add(skipped)
            if first:
                self.report.report_datasource_skipped_without_database()
            return None
        return warehouse_context_with_connection(
            context,
            connection,
            datasource,
            self.config.datasource_platform_mapping,
        )

    def connection_lookup_failed(self, project_id: str) -> bool:
        with self._connection_lock:
            return any(
                failed_project == project_id
                for failed_project, _ in self._failed_connection_keys
            )

    def _datasource_connection(
        self, project_id: str, connection_id: str
    ) -> Optional[DatasourceConnection]:
        key = (project_id, normalize_object_id(connection_id))
        # Concurrent workers wait for one fetch and one warning per key; other
        # keys and cache hits never wait on the request.
        while True:
            with self._connection_lock:
                if key in self._datasource_connections:
                    return self._datasource_connections[key]
                pending = self._connection_fetches.get(key)
                if pending is None:
                    pending = threading.Event()
                    self._connection_fetches[key] = pending
                    break
            pending.wait()
        try:
            connection = self._fetch_datasource_connection(
                key, project_id, connection_id
            )
            with self._connection_lock:
                self._datasource_connections[key] = connection
            return connection
        finally:
            with self._connection_lock:
                del self._connection_fetches[key]
            pending.set()

    def _fetch_datasource_connection(
        self, key: Tuple[str, str], project_id: str, connection_id: str
    ) -> Optional[DatasourceConnection]:
        try:
            return self.client.get_datasource_connection(
                connection_id,
                project_id=project_id,
            )
        except MicroStrategyAPIError as error:
            with self._connection_lock:
                self._failed_connection_keys.add(key)
            self.report.report_warehouse_lineage_api_failure()
            self.report.warning(
                title="Failed to Fetch Datasource Connection",
                message=(
                    "Continuing without connection-level database/schema "
                    "context; warehouse lineage may be less precise."
                ),
                context=f"project_id={project_id}, connection_id={connection_id}",
                exc=error,
            )
            return None

    def _allowed_candidates(
        self,
        project: Project,
        candidates: Iterable[MicroStrategyObject],
        *,
        name_pattern: AllowDenyPattern,
        on_pattern_skip: Callable[[str], None],
        on_folder_skip: Callable[[str], None],
    ) -> Iterator[MicroStrategyObject]:
        for mstr_object in candidates:
            if not name_pattern.allowed(mstr_object.name):
                on_pattern_skip(mstr_object.name)
                continue
            if self._skip_by_folder_path(project, mstr_object, on_folder_skip):
                continue
            if self._skip_personal_object(project.id, mstr_object):
                continue
            yield mstr_object

    def _record_unresolved_folder_path(
        self, project_id: str, mstr_object: MicroStrategyObject
    ) -> None:
        self.report.report_folder_path_unresolved()
        self.report.warning(
            title="Folder path unresolved",
            message=(
                "The search result carried no folder ancestry, so "
                "folder_path_pattern could not be matched against the "
                "object; it is ingested under the default pattern and "
                "skipped once a pattern is configured."
            ),
            context=(
                f"project_id={project_id}, object_id={mstr_object.id}, "
                f"object_name={mstr_object.name}"
            ),
            log=False,
        )

    def _process_project_dashboards(
        self,
        project: Project,
        lineage_context: "_LazyProjectLineage",
        linked_report_ids: Optional[Set[str]] = None,
    ) -> Iterable[MetadataWorkUnit]:
        candidates = self._allowed_dashboards(project)
        if not self._skips_unchanged():
            yield from self._run_dashboards_parallel(
                project, candidates, lineage_context, linked_report_ids
            )
            return
        # Decide every change first so a per_report dataset's dashboards read together.
        self._changes.candidates = {
            normalize_object_id(dashboard_object.id): dashboard_object
            for dashboard_object in candidates
        }
        self._changes.search_order = {
            dashboard_id: index
            for index, dashboard_id in enumerate(self._changes.candidates)
        }
        previous_checkpoints = {
            dashboard_id: self._object_state.previous_dashboard(
                project.id, dashboard_object.id
            )
            for dashboard_id, dashboard_object in self._changes.candidates.items()
        }
        unchanged: Set[str] = set()
        with ordered_parallel_map(
            lambda item: self._evaluate_object(
                project,
                item,
                previous_checkpoints[normalize_object_id(item.id)],
                self.mapper.dashboard_urn,
                DashboardInfoClass,
            ),
            list(self._changes.candidates.values()),
            max_workers=self.config.max_workers,
        ) as check_outcomes:
            for checked, check_outcome in enumerate(check_outcomes, start=1):
                if check_outcome.unwrap():
                    unchanged.add(normalize_object_id(check_outcome.item.id))
                if checked % MSTR_PROGRESS_LOG_INTERVAL_DASHBOARDS == 0:
                    logger.info(
                        "MicroStrategy change checks: %d/%d dashboards in project %s",
                        checked,
                        len(self._changes.candidates),
                        project.id,
                    )
        to_read = set(self._changes.candidates) - unchanged
        fingerprinter = self._changes.fingerprinter
        if self.config.per_report and fingerprinter is not None:
            plan = self._start_report_plan(
                project.id, fingerprinter, list(self._changes.candidates), unchanged
            )
            self._changes.report_plan = plan
            to_read |= plan.dashboards_to_read()
        dashboards_to_read = [
            dashboard_object
            for dashboard_id, dashboard_object in self._changes.candidates.items()
            if dashboard_id in to_read or previous_checkpoints[dashboard_id] is None
        ]
        with ordered_parallel_map(
            lambda item: self._prefetch_dashboard(project, item, lineage_context),
            dashboards_to_read,
            max_workers=self.config.max_workers,
        ) as outcomes:
            outcome_iter = iter(outcomes)
            for dashboard_id, dashboard_object in self._changes.candidates.items():
                previous = previous_checkpoints[dashboard_id]
                if dashboard_id in to_read or previous is None:
                    yield from self._consume_dashboard_with_boundary(
                        project,
                        next(outcome_iter),
                        lineage_context,
                        linked_report_ids,
                    )
                    continue
                self._keep_dashboard(
                    project.id,
                    dashboard_object.id,
                    previous,
                    linked_report_ids,
                    unchanged=True,
                )
        yield from self._read_dashboards_of_changed_reports(
            project, lineage_context, linked_report_ids
        )

    def _allowed_dashboards(self, project: Project) -> Iterable[MicroStrategyObject]:
        return self._allowed_candidates(
            project,
            self.client.search_dashboards(project.id),
            name_pattern=self.config.dashboard_pattern,
            on_pattern_skip=self.report.report_filtered_dashboard,
            on_folder_skip=self.report.report_dashboard_filtered_by_folder_path,
        )

    def _run_dashboards_parallel(
        self,
        project: Project,
        dashboards: Iterable[MicroStrategyObject],
        lineage_context: "_LazyProjectLineage",
        linked_report_ids: Optional[Set[str]],
    ) -> Iterable[MetadataWorkUnit]:
        with ordered_parallel_map(
            lambda item: self._prefetch_dashboard(project, item, lineage_context),
            dashboards,
            max_workers=self.config.max_workers,
        ) as outcomes:
            for outcome in outcomes:
                yield from self._consume_dashboard_with_boundary(
                    project,
                    outcome,
                    lineage_context,
                    linked_report_ids,
                )

    def _consume_dashboard_with_boundary(
        self,
        project: Project,
        outcome: "TaskOutcome[MicroStrategyObject, _PrefetchedDashboard]",
        lineage_context: "_LazyProjectLineage",
        linked_report_ids: Optional[Set[str]],
    ) -> Iterable[MetadataWorkUnit]:
        project_id = project.id
        dashboard_object = outcome.item
        self._changes.read_dashboards.add(normalize_object_id(dashboard_object.id))
        # Logged as each dashboard is emitted, so the log never goes silent.
        logger.info(
            "Processing dashboard %r (%s) in project %s",
            dashboard_object.name,
            dashboard_object.id,
            project_id,
        )
        checkpoint = self._new_draft()
        try:
            yield from _recording_urns(
                self._consume_prefetched_dashboard(
                    project,
                    outcome,
                    lineage_context,
                    linked_report_ids,
                    checkpoint,
                ),
                checkpoint,
            )
        except (MicroStrategyAuthError, ConfigurationError):
            raise
        except Exception as error:
            self.report.warning(
                title="Failed to Process Dashboard",
                message=(
                    "Skipping dashboard after an unexpected error; other "
                    "dashboards will still be processed."
                ),
                context=(
                    f"project_id={project_id}, "
                    f"dashboard_id={dashboard_object.id}, "
                    f"dashboard_name={dashboard_object.name}"
                ),
                exc=error,
            )
            if checkpoint is not None:
                checkpoint.outcome = MicroStrategyReadOutcome.FAILED
        finally:
            self._log_dashboard_progress()
        if checkpoint is None:
            return
        dashboard_id = normalize_object_id(dashboard_object.id)
        if checkpoint.outcome == MicroStrategyReadOutcome.FAILED:
            self._changes.failed_dashboards.add(dashboard_id)
        recorded = self._finish_read(
            checkpoint,
            self._object_state.previous_dashboard(project_id, dashboard_object.id),
            lambda previous: self._keep_dashboard(
                project_id,
                dashboard_object.id,
                previous,
                linked_report_ids,
                unchanged=False,
            ),
            lambda draft: self._object_state.record_dashboard(
                project_id, dashboard_object.id, draft.to_object_checkpoint()
            ),
        )
        if recorded and checkpoint.fingerprint is not None:
            self._changes.dashboard_fingerprints[dashboard_id] = checkpoint.fingerprint

    def _log_dashboard_progress(self) -> None:
        self._dashboards_processed += 1
        if self._dashboards_processed % MSTR_PROGRESS_LOG_INTERVAL_DASHBOARDS == 0:
            logger.info(
                "MicroStrategy progress: %d dashboards processed, %d datasets scanned",
                self._dashboards_processed,
                self.report.datasets_scanned,
            )

    def _resolve_project_folders(self, project: Project) -> bool:
        try:
            self._predefined_folders(project.id)
        except _PredefinedFoldersUnavailable as error:
            # A failure (rather than a warning) also stops stale-entity removal
            # from soft-deleting the containers earlier runs emitted.
            self.report.failure(
                title="Predefined folder lookup failed",
                message=(
                    "Could not resolve MicroStrategy's predefined folders, so "
                    "this project's dashboards and reports were skipped rather "
                    "than filed under different folder containers. Set "
                    "use_predefined_folder_names: false if the server does not "
                    "support GET /api/folders/preDefined."
                ),
                context=f"project_id={project.id}, project_name={project.name}",
                exc=error.__cause__ or error,
            )
            return False
        return True

    def _predefined_folders(self, project_id: str) -> PredefinedFolderResolution:
        """Predefined-folder resolution for a project: MicroStrategy-assigned
        labels (e.g. 'Shared Reports') plus the system containers Strategy Web
        never shows (project root folder, 'Public Objects'), cached per project
        since folder containers are (re)built once per dashboard/report."""
        if not self.config.use_predefined_folder_names:
            return PredefinedFolderResolution.empty()

        def fetch() -> PredefinedFolderResolution:
            labels: Dict[str, str] = {}
            hidden_ids: Set[str] = set()
            try:
                folders = self.client.get_predefined_folders(
                    project_id,
                    sorted(
                        set(MSTR_PREDEFINED_FOLDER_LABELS)
                        | MSTR_PREDEFINED_HIDDEN_FOLDER_TYPES
                    ),
                )
            except MicroStrategyAuthError:
                raise
            except Exception as error:
                # Falling back to raw folder names would mint a different set of
                # folder container URNs and re-parent every object under them, and
                # folder_path_pattern would match against the wrong paths. The
                # caller skips the project's dashboards and reports instead.
                raise _PredefinedFoldersUnavailable(project_id) from error

            if not any(
                folder.folder_type in MSTR_PREDEFINED_FOLDER_LABELS
                or folder.folder_type in MSTR_PREDEFINED_HIDDEN_FOLDER_TYPES
                for folder in folders
            ):
                # Every project has these folders, so an answer without any of them
                # is unrecognized, not empty; using raw names would change URNs.
                raise _PredefinedFoldersUnavailable(project_id)
            for folder in folders:
                if folder.folder_type is None:
                    continue
                if folder.folder_type in MSTR_PREDEFINED_HIDDEN_FOLDER_TYPES:
                    hidden_ids.add(normalize_object_id(folder.id))
                    continue
                label = MSTR_PREDEFINED_FOLDER_LABELS.get(folder.folder_type)
                if label:
                    labels[normalize_object_id(folder.id)] = label
            self.report.report_predefined_folder_labels_resolved(
                len(labels) + len(hidden_ids)
            )
            return PredefinedFolderResolution(labels=labels, hidden_ids=hidden_ids)

        with self._folder_lock:
            cached = self._predefined_folder_cache.get(project_id)
            if cached is None:
                cached = fetch()
                self._predefined_folder_cache[project_id] = cached
            return cached

    def _personal_folders(self, project_id: str) -> PersonalFolderResolution:
        """How to recognise personal (per-user profile) content in a project,
        resolved once per project. By id when possible: the predefined-folder
        call names the logged-in principal's own profile folder (type 19) and
        My Reports (type 20); the profile folder's immediate parent is the
        project's Profiles system folder, under which every user's profile
        folder lives. Any failure falls back to matching ancestor folder
        names, which is exact but breaks on localized or renamed folders."""

        def fetch() -> PersonalFolderResolution:
            root_ids: Set[str] = set()
            names: Set[str] = set(MSTR_PERSONAL_FOLDER_NAMES)
            profiles_root_ids: Set[str] = set()
            lookup_failed = False
            try:
                folders = self.client.get_predefined_folders(
                    project_id, list(MSTR_PERSONAL_FOLDER_TYPES)
                )
                for folder in folders:
                    if folder.folder_type not in MSTR_PERSONAL_FOLDER_TYPES:
                        continue
                    root_ids.add(normalize_object_id(folder.id))
                    if folder.folder_type == MSTR_FOLDER_TYPE_PROFILE_REPORTS:
                        names.add(folder.name.strip().lower())
                    if folder.folder_type == MSTR_FOLDER_TYPE_PROFILE_OBJECTS:
                        profiles_root_ids = self._profiles_root_ids(
                            project_id, folder.id
                        )
                        root_ids.update(profiles_root_ids)
            except MicroStrategyAuthError:
                raise
            except Exception as error:
                root_ids.clear()
                profiles_root_ids.clear()
                lookup_failed = True
                self.report.warning(
                    title="Personal folder root not resolved",
                    message=(
                        "Could not resolve the project's Profiles folder by id; "
                        "personal folders are recognised by ancestor folder name "
                        "('Profiles' / 'My Reports', case-insensitive) instead, so "
                        "personal content in localized or renamed folders may be "
                        "ingested."
                    ),
                    context=f"project_id={project_id}",
                    exc=error,
                )
            if profiles_root_ids:
                self.report.report_personal_folder_root_resolved()
            elif not lookup_failed:
                self.report.info(
                    title="Personal folder root not resolved",
                    message=(
                        "The project's Profiles folder could not be identified "
                        "(no profile folder for this principal, or its parent is "
                        "a hidden system folder); personal folders are recognised "
                        "by ancestor folder name instead."
                    ),
                    context=f"project_id={project_id}",
                )
            return PersonalFolderResolution(
                root_ids=root_ids,
                names=names,
                profiles_root_resolved=bool(profiles_root_ids),
            )

        with self._folder_lock:
            cached = self._personal_folder_cache.get(project_id)
            if cached is None:
                cached = fetch()
                self._personal_folder_cache[project_id] = cached
            return cached

    def _profiles_root_ids(self, project_id: str, profile_folder_id: str) -> Set[str]:
        """The Profiles system folder: the immediate parent of the principal's
        own profile folder, read from that folder's ancestors. System
        containers hidden from the browse hierarchy (project root, Public
        Objects) are never it, so a profile folder parented directly under
        one of those yields nothing rather than a wrong root."""
        profile_folder = self.client.get_object_info(
            project_id, profile_folder_id, MSTR_OBJECT_TYPE_FOLDER
        )
        if profile_folder is None:
            return set()
        hidden_ids = self._predefined_folders(project_id).hidden_ids
        parents = [
            normalize_object_id(part.id)
            for part in extract_folder_parts(profile_folder.model_dump())
            if part.id
        ]
        if not parents or parents[-1] in hidden_ids:
            return set()
        return {parents[-1]}

    def _is_personal_object(
        self, project_id: str, mstr_object: MicroStrategyObject
    ) -> bool:
        if self.config.include_personal_folders:
            return False
        return is_personal_folder_object(
            mstr_object.model_dump(), self._personal_folders(project_id)
        )

    def _skip_personal_object(
        self, project_id: str, mstr_object: MicroStrategyObject
    ) -> bool:
        """Decide before any definition is fetched, so a skipped personal
        object costs no further API calls. Stateful ingestion soft-deletes
        previously ingested personal content on its own."""
        if not self._is_personal_object(project_id, mstr_object):
            return False
        self.report.report_personal_folder_object_skipped(mstr_object.name)
        logger.debug(
            "Skipping %r (%s) in project %s: filed under a personal folder",
            mstr_object.name,
            mstr_object.id,
            project_id,
        )
        return True

    def _skip_by_folder_path(
        self,
        project: Project,
        mstr_object: MicroStrategyObject,
        on_skip: Callable[[str], None],
    ) -> bool:
        """Apply folder_path_pattern before any definition is fetched, so a
        denied dashboard or report costs no further API calls and nothing
        under it (visualizations, datasets) is emitted. The path comes from
        the same ancestry and relabelling as the browse path, so the two
        always agree. An object whose ancestry is unknown cannot be matched:
        under the default allow-all pattern it is let through with a warning,
        since dropping it would silently shrink the catalog; under a
        configured pattern it is skipped and counted, since letting it
        through would silently widen the scope."""
        pattern = self.config.folder_path_pattern
        folder_path = self.mapper.folder_path(
            project.name, mstr_object, self._predefined_folders(project.id)
        )
        if folder_path is None:
            self._record_unresolved_folder_path(project.id, mstr_object)
            if _is_default_pattern(pattern):
                return False
        elif pattern.allowed(folder_path):
            return False
        on_skip(f"{mstr_object.name} ({folder_path or MSTR_UNRESOLVED_FOLDER_LABEL})")
        logger.debug(
            "Skipping %r (%s) in project %s: folder path %r not allowed",
            mstr_object.name,
            mstr_object.id,
            project.id,
            folder_path,
        )
        return True

    def _report_dataset_entry(
        self, project_id: str, dataset_id: str
    ) -> Optional["_ReportDatasetEntry"]:
        if not self.config.per_report:
            return None
        with self._cache_lock:
            return self._report_datasets.get(
                _report_dataset_key(project_id, dataset_id)
            )

    def _shared_report_dataset(
        self,
        project_id: str,
        dashboard_object: MicroStrategyObject,
        dataset: DatasetObject,
    ) -> DatasetObject:
        # Later dashboards share the first one's instance, so enrichment accumulates once.
        cache_key = _report_dataset_key(project_id, dataset.id)
        with self._cache_lock:
            entry = self._report_datasets.get(cache_key)
            if entry is None:
                entry = _ReportDatasetEntry(dataset=dataset)
                self._report_datasets[cache_key] = entry
            else:
                if entry.dataset.source_warehouse is None:
                    entry.dataset.source_warehouse = dataset.source_warehouse
                # A report whose definition failed left no object ids; the
                # dashboard read them, so its metric links are written.
                if dataset.object_ids:
                    entry.dataset.object_ids = sorted(
                        {*entry.dataset.object_ids, *dataset.object_ids}
                    )
            # Set before the dashboard's charts are emitted, so a dashboard that fails
            # part-way cannot leave charts pointing at a dataset that is never emitted.
            entry.referenced_by_dashboard = True
            entry.bound_dashboard_ids.add(normalize_object_id(dashboard_object.id))
            return entry.dataset

    def _record_report_dataset_dashboard(
        self,
        project_id: str,
        dashboard_object: MicroStrategyObject,
        dashboard: DashboardDefinition,
    ) -> None:
        # Only once the dashboard is emitted, so a failed one is never listed in the
        # dataset's dashboard ids. Its warehouse lineage, derived metrics and
        # first-sighting schema stay on the shared dataset.
        for dataset in dashboard.datasets:
            entry = self._report_dataset_entry(project_id, dataset.id)
            if entry is None:
                self.report.warning(
                    title="Report Dataset Not Registered",
                    message=(
                        "A dashboard's dataset has no shared report dataset, so "
                        "the dashboard is not listed on it."
                    ),
                    context=(
                        f"project_id={project_id}, "
                        f"dashboard_id={dashboard_object.id}, dataset_id={dataset.id}"
                    ),
                )
                continue
            if entry.add_dashboard(dashboard_object):
                self.report.report_report_deduplicated()

    def _register_report_dataset(
        self,
        project_id: str,
        report_object: MicroStrategyObject,
        report_definition: Optional[ReportDefinition],
    ) -> "_ReportDatasetEntry":
        cache_key = _report_dataset_key(project_id, report_object.id)
        available_objects = (
            report_definition.available_objects if report_definition else {}
        )
        description = (
            report_definition.description if report_definition else None
        ) or report_object.description
        fresh = DatasetObject.from_available_objects(
            report_object.id, report_object.name, description, available_objects
        )
        fresh.definition_unread = report_definition is None
        with self._cache_lock:
            entry = self._report_datasets.get(cache_key)
            if entry is None:
                entry = _ReportDatasetEntry(dataset=fresh)
                self._report_datasets[cache_key] = entry
            else:
                if available_objects:
                    # Merged, not replaced: charts already emitted reference the dossier's fields.
                    entry.dataset.available_objects = self.mapper.merge_dataset_fields(
                        fresh, entry.dataset
                    )
                    entry.dataset.object_ids = sorted(
                        {*fresh.object_ids, *entry.dataset.object_ids}
                    )
                    if self._drop_stale_field_lineage(entry.dataset):
                        entry.lineage_resolved = False
                if description:
                    entry.dataset.description = description
                entry.dataset.definition_unread = (
                    entry.dataset.definition_unread or fresh.definition_unread
                )
            entry.report_object = report_object
            entry.report_definition = report_definition
            return entry

    def _drop_stale_field_lineage(self, dataset: DatasetObject) -> bool:
        field_paths = set(self.mapper.dataset_field_paths(dataset))
        stale_paths = [
            path
            for path in dataset.field_warehouse_upstreams
            if path not in field_paths
        ]
        for path in stale_paths:
            del dataset.field_warehouse_upstreams[path]
        return bool(stale_paths)

    def _emits_report_dataset(self, entry: "_ReportDatasetEntry") -> bool:
        return entry.from_report_pass or (
            (entry.referenced_by_dashboard or entry.referenced_by_report)
            and self.config.extract_cubes
        )

    def _gen_report_datasets_after_error(
        self, project_id: str
    ) -> Iterable[MetadataWorkUnit]:
        # The original error is re-raised by the caller, so a failure here is
        # reported rather than raised, or it would replace the original cause.
        try:
            yield from self._gen_report_dataset_workunits(project_id, cached_only=True)
        except Exception as emit_error:
            self.report.failure(
                title="Failed to Emit Report Datasets After Error",
                message=(
                    "Report datasets could not be emitted after the project failed; "
                    "stale-entity removal is skipped for this run."
                ),
                context=f"project_id={project_id}",
                exc=emit_error,
            )

    def _gen_report_dataset_workunits(
        self, project_id: str, cached_only: bool = False
    ) -> Iterable[MetadataWorkUnit]:
        # Once, after both passes, so the entity has everything the run learned.
        predefined_folders = self._predefined_folders(project_id)
        plan = self._changes.report_plan
        settled: Set[str] = set()
        with self._cache_lock:
            project_keys = [
                key for key in self._report_datasets if key.project_id == project_id
            ]
            missing_dataset_ids = [
                self._report_datasets[key].dataset.id
                for key in project_keys
                if self._emits_report_dataset(self._report_datasets[key])
                and (plan is None or plan.emits(key.report_id))
                and self._report_datasets[key].report_object is None
            ]
        # Without a session, lookups would only fail again.
        if (
            not cached_only
            and len(missing_dataset_ids) > 1
            and self.config.max_workers > 1
        ):
            with ordered_parallel_map(
                lambda dataset_id: self._dataset_object_info(project_id, dataset_id),
                missing_dataset_ids,
                max_workers=self.config.max_workers,
            ) as outcomes:
                for outcome in outcomes:
                    # Only warms the cache: each dataset is read again below
                    # inside its own error boundary.
                    if isinstance(outcome, TaskFailure) and isinstance(
                        outcome.error, (MicroStrategyAuthError, ConfigurationError)
                    ):
                        outcome.unwrap()
        # Datasets emitted or kept so far this run, starting with the ones kept
        # after the loop. Cubes go first, so a view report links only to a cube
        # whose dataset is already there.
        self._existing_report_dataset_ids = self._report_datasets_kept_after_loop(
            project_id, plan, project_keys
        )
        with self._cache_lock:
            entries = {key: self._report_datasets[key] for key in project_keys}
        cube_keys = {
            key
            for key, entry in entries.items()
            if self._is_cube_entry(project_id, entry, cached_only)
        }
        project_keys.sort(key=lambda key: key not in cube_keys)
        for cache_key in project_keys:
            with self._cache_lock:
                entry = self._report_datasets.pop(cache_key)
            settled.add(normalize_object_id(cache_key.report_id))
            if not self._emits_report_dataset(entry):
                continue
            if plan is not None and not plan.emits(cache_key.report_id):
                # Unchanged, so the dataset from the last run is kept.
                self._existing_report_dataset_ids.add(
                    normalize_object_id(entry.dataset.id)
                )
                plan.note_registered_readers(
                    cache_key.report_id, entry.reader_report_ids
                )
                continue
            settled.add(cache_key.report_id)
            if plan is not None:
                self._order_by_search(entry)
            checkpoint = self._new_draft()
            if checkpoint is not None:
                checkpoint.dashboard_ids = [
                    normalize_object_id(dashboard_id)
                    for dashboard_id in entry.dashboard_ids
                ]
                checkpoint.from_report_pass = entry.from_report_pass
                checkpoint.reader_report_ids = sorted(
                    entry.reader_report_ids
                    | self._carried_previous_readers(
                        project_id, cache_key.report_id, plan
                    )
                )
            workunits = self._build_report_dataset_workunits(
                project_id, entry, predefined_folders, checkpoint, cached_only
            )
            if workunits is None:
                previous = self._object_state.previous_report_dataset(
                    project_id, entry.dataset.id
                )
                if checkpoint is not None and previous is not None:
                    self._keep_report_dataset(
                        project_id, entry.dataset.id, _without_fingerprint(previous)
                    )
                    self._existing_report_dataset_ids.add(
                        normalize_object_id(entry.dataset.id)
                    )
                continue
            self._existing_report_dataset_ids.add(normalize_object_id(entry.dataset.id))
            self.report.report_report_dataset_emitted()
            usage_target = RecordedUsageTarget(
                object_id=entry.dataset.id,
                kind=UsageTargetKind.DATASET,
                urn=self.lineage.report_dataset_urn(project_id, entry.dataset),
            )
            self._register_usage_target(
                usage_target.object_id, usage_target.kind, usage_target.urn
            )
            yield from workunits
            if checkpoint is not None:
                checkpoint.usage_targets = [usage_target]
                self._finish_report_dataset_read(
                    project_id, entry.dataset.id, checkpoint
                )
        self._keep_unemitted_report_datasets(project_id, plan, settled)

    def _finish_report_dataset_read(
        self, project_id: str, dataset_id: str, checkpoint: CheckpointDraft
    ) -> None:
        self._finish_read(
            checkpoint,
            self._object_state.previous_report_dataset(project_id, dataset_id),
            lambda previous: self._keep_report_dataset(
                project_id, dataset_id, previous
            ),
            lambda draft: self._object_state.record_report_dataset(
                project_id, dataset_id, draft.to_report_dataset_checkpoint()
            ),
        )

    def _report_datasets_kept_after_loop(
        self,
        project_id: str,
        plan: Optional[ReportDatasetPlan],
        project_keys: Sequence["_ReportDatasetKey"],
    ) -> Set[str]:
        # The datasets _keep_unemitted_report_datasets keeps once the loop ends.
        if plan is not None:
            plan.note_failed_readers(self._failed_reader_ids())
        unchanged = set(plan.kept_reports()) if plan is not None else set()
        in_loop = {normalize_object_id(key.report_id) for key in project_keys}
        kept = {normalize_object_id(report_id) for report_id in unchanged}
        for report_id, previous in self._object_state.previous_report_datasets(
            project_id
        ).items():
            if (
                normalize_object_id(report_id) not in in_loop
                and report_id not in unchanged
                and self._failed_reader(report_id, previous)
            ):
                kept.add(normalize_object_id(report_id))
        return kept

    def _failed_reader(self, report_id: str, previous: ReportDatasetCheckpoint) -> bool:
        # A dashboard or view report that failed to read may have been the
        # dataset's only embedder or reader, and a linked report whose lookup
        # failed was not read.
        return bool(
            report_id in self._changes.unread_linked_reports
            or self._changes.failed_dashboards.intersection(previous.dashboard_ids)
            or self._failed_reader_ids().intersection(previous.reader_report_ids)
        )

    def _keep_unread_linked_report(self, project_id: str, report_id: str) -> None:
        normalized = normalize_object_id(report_id)
        self._changes.unread_linked_reports.add(normalized)
        if self._changes.report_plan is not None:
            self._changes.report_plan.keep_unread(normalized)
        checkpointing = self._object_state.is_checkpointing_enabled()
        if self.config.per_report:
            # The dataset's last record is kept with the other unemitted
            # datasets; only whether one exists matters here.
            known = checkpointing and (
                self._object_state.previous_report_dataset(project_id, report_id)
                is not None
            )
        else:
            previous = (
                self._object_state.previous_report(project_id, report_id)
                if checkpointing
                else None
            )
            if previous is not None:
                self._keep_report(project_id, report_id, _without_fingerprint(previous))
            known = previous is not None
        if not known and self.config.scopes_semantic_model_metrics:
            self._report_unknown_metric_references(
                f"project_id={project_id}, report_id={report_id}"
            )

    def _keep_unemitted_report_datasets(
        self, project_id: str, plan: Optional[ReportDatasetPlan], settled: Set[str]
    ) -> None:
        if plan is not None:
            plan.note_failed_readers(self._failed_reader_ids())
        unchanged = plan.kept_reports() if plan is not None else {}
        for report_id, previous in unchanged.items():
            self._keep_report_dataset(project_id, report_id, previous)
            self.report.report_report_dataset_skipped_unchanged()
        for report_id, previous in self._object_state.previous_report_datasets(
            project_id
        ).items():
            if (
                report_id not in settled
                and report_id not in unchanged
                and self._failed_reader(report_id, previous)
            ):
                self._keep_report_dataset(
                    project_id, report_id, _without_fingerprint(previous)
                )

    def _build_report_dataset_workunits(
        self,
        project_id: str,
        entry: "_ReportDatasetEntry",
        predefined_folders: PredefinedFolderResolution,
        checkpoint: Optional[CheckpointDraft],
        cached_only: bool,
    ) -> Optional[List[MetadataWorkUnit]]:
        # Built whole so a failure part-way emits nothing for this report.
        try:
            return list(
                self._report_dataset_entry_workunits(
                    project_id, entry, predefined_folders, checkpoint, cached_only
                )
            )
        except (MicroStrategyAuthError, ConfigurationError):
            # Swallowing these would let stale removal delete datasets charts use.
            raise
        except Exception as error:
            # A failure, not a warning, so stale removal skips this run instead of
            # soft-deleting a dataset that charts still point at.
            self.report.failure(
                title="Failed to Emit Report Dataset",
                message=(
                    "Skipping this report dataset after an unexpected error; "
                    "dashboards and charts that use it will show a missing "
                    "upstream, and stale-entity removal is skipped for this run. "
                    "Other report datasets will still be emitted."
                ),
                context=(
                    f"project_id={project_id}, report_id={entry.dataset.id}, "
                    f"report_name={entry.dataset.name}"
                ),
                exc=error,
            )
            return None

    def _report_dataset_entry_workunits(
        self,
        project_id: str,
        entry: "_ReportDatasetEntry",
        predefined_folders: PredefinedFolderResolution,
        checkpoint: Optional[CheckpointDraft],
        cached_only: bool,
    ) -> Iterable[MetadataWorkUnit]:
        dataset = entry.dataset
        dataset_object = entry.report_object
        if dataset_object is None and cached_only:
            # The session is gone, so a lookup would only fail again.
            cached = self._type3_objects.get(object_cache_key(project_id, dataset.id))
            if not isinstance(cached, Unset):
                dataset_object = cached.report_object
        elif dataset_object is None:
            dataset_object = self._dataset_object_info(project_id, dataset.id)
        fallback_key = (
            self.mapper.folder_container_for_dashboard(
                project_id, entry.first_dashboard_object, predefined_folders
            )
            if entry.first_dashboard_object is not None
            else self.mapper.project_key(project_id)
        )
        parent_key = yield from self._dataset_folder_workunits(
            project_id, dataset_object, fallback_key, predefined_folders, checkpoint
        )
        if checkpoint is not None:
            # No fingerprint once the session is gone, so the next run reads it again.
            previous = self._object_state.previous_report_dataset(
                project_id, dataset.id
            )
            fingerprinter = self._changes.fingerprinter
            if (
                cached_only
                or entry.references_unknown
                or normalize_object_id(entry.dataset.id) in self._changes.failed_reports
            ):
                checkpoint.mark_references_unknown()
            elif self._report_dataset_incomplete(entry, previous):
                checkpoint.mark_incomplete()
            elif (
                self._skips_unchanged()
                and fingerprinter is not None
                and self._metric_dependencies_known(project_id)
            ):
                checkpoint.stamped_urn = self.lineage.report_dataset_urn(
                    project_id, dataset
                )
                checkpoint.dependency_ids = _unique_object_ids(
                    (
                        [entry.report_definition.source_id]
                        if entry.report_definition and entry.report_definition.source_id
                        else []
                    )
                    + self._metric_dependency_ids(project_id, [dataset])
                )
                checkpoint.fingerprint = fingerprinter.report_dataset_fingerprint(
                    self._fingerprint_object_info(project_id, dataset.id),
                    {
                        dashboard_id: self._changes.dashboard_fingerprints.get(
                            dashboard_id
                        )
                        for dashboard_id in checkpoint.dashboard_ids
                    },
                    entry.from_report_pass,
                    checkpoint.dependency_ids,
                    self._fingerprint_object_info,
                )
        self._note_dataset_references(dataset, checkpoint)
        if not cached_only:
            self._attach_cube_sql_lineage(
                project_id, dataset, dataset_object, entry, checkpoint
            )
        dataset.source_dataset_urns = (
            self._source_cube_urns(project_id, entry, cached_only)
            if self.config.extract_lineage
            else []
        )
        yield from _recording_urns(
            self.mapper.gen_report_dataset_workunits(
                project_id,
                dataset,
                parent_key,
                dataset_object=dataset_object,
                dashboard_ids=entry.dashboard_ids,
                report_definition=entry.report_definition,
                fingerprint=checkpoint.fingerprint if checkpoint is not None else None,
            ),
            checkpoint,
        )

    def _cube_mapping(
        self, dataset_object: MicroStrategyObject
    ) -> Optional[ConnectionPlatformConfig]:
        mapping = self.config.cube_platform_mapping
        return next(
            (
                detail
                for key, detail in mapping.items()
                if normalize_object_id(key) == normalize_object_id(dataset_object.id)
            ),
            mapping.get(dataset_object.name),
        )

    def _attach_cube_sql_lineage(
        self,
        project_id: str,
        dataset: DatasetObject,
        dataset_object: Optional[MicroStrategyObject],
        entry: Optional["_ReportDatasetEntry"] = None,
        checkpoint: Optional[CheckpointDraft] = None,
    ) -> None:
        subtype = (dataset_object.subtype or "").strip() if dataset_object else ""
        if (
            dataset_object is None
            or subtype not in MSTR_CUBE_SUBTYPES
            or not (
                self.config.extract_lineage and self.config.extract_warehouse_lineage
            )
        ):
            return
        # A mapping wins, even over lineage a dossier's SQL view already settled
        # through the project's warehouse. Otherwise only an intelligent cube is
        # parsed: it is built on the project schema, so the model tables its SQL
        # reads name the connection. A super cube's imported tables are not in
        # the schema.
        detail = self._cube_mapping(dataset_object)
        if detail is None and entry is not None and entry.lineage_resolved:
            return
        project_lineage = self._project_lineage
        if detail is None and (
            subtype != MSTR_INTELLIGENT_CUBE_SUBTYPE or project_lineage is None
        ):
            return
        sql = self._cube_sql(project_id, dataset_object, mapped=detail is not None)
        if sql == "":
            self.report.report_sql_view_without_statement()
            return
        if sql is None:
            # A timeout or 5xx is cached for the project, so the next run must
            # read this dataset again rather than skip it as unchanged.
            if self._failed_transiently(project_id, [dataset_object.id]):
                _mark_incomplete(checkpoint)
            return
        context = (
            warehouse_context_from_mapping(detail, self.config.env)
            if detail is not None
            else project_lineage.context_for_sql_tables(sql)
            if project_lineage is not None
            else None
        )
        if context is None:
            self.report.report_cube_sql_connection_unresolved()
            return
        self.report.report_cube_sql_views_scanned()
        self._attach_sql_view_lineage(
            sql, dataset, context, entry if detail is None else None
        )
        # The SQL replaces earlier model edges; the model is attached again,
        # narrowed to the tables the SQL reads, as on the report SQL path.
        index = project_lineage.model_lineage_index if project_lineage else None
        if index:
            self.mapper.attach_dataset_model_lineage(dataset, index)

    def _cube_sql(
        self, project_id: str, dataset_object: MicroStrategyObject, mapped: bool
    ) -> Optional[str]:
        key = object_cache_key(project_id, dataset_object.id)
        with self._cache_lock:
            if key in self._cube_sql_statements:
                return self._cube_sql_statements[key]
        sql: Optional[str] = None
        try:
            sql = self.client.get_cube_sql_view(project_id, dataset_object.id)
        except MicroStrategyAuthError:
            raise
        except MicroStrategyAPIError as error:
            self._note_failure(project_id, dataset_object.id, error)
            # A live-connect or file-import cube answers 400; only a mapped one
            # is worth a warning, since its mapping can never apply.
            if mapped or error.status_code != 400:
                self.report.warning(
                    title="Cube SQL unavailable",
                    message=(
                        "The cube's published SQL could not be read, so it gets "
                        "no warehouse lineage. Live-connect and file-import cubes "
                        "have none; remove such a cube from cube_platform_mapping."
                        if mapped
                        else "The cube's published SQL could not be read, so it "
                        "gets no warehouse lineage."
                    ),
                    context=(
                        f"project_id={project_id}, cube_id={dataset_object.id}, "
                        f"cube_name={dataset_object.name!r}"
                    ),
                    exc=error,
                )
        with self._cache_lock:
            # Another worker's successful read is kept over a later failure.
            if sql is not None or key not in self._cube_sql_statements:
                self._cube_sql_statements[key] = sql
            return self._cube_sql_statements[key]

    def _register_source_cube(
        self,
        project_id: str,
        report_object: MicroStrategyObject,
        report_definition: ReportDefinition,
    ) -> None:
        # A cube only a view report reads is emitted too, so the report has an
        # upstream and the cube is in the catalog even without lineage of its own.
        source_id = report_definition.source_id
        if not self.config.extract_cubes or not source_id:
            return
        if normalize_object_id(source_id) == normalize_object_id(report_object.id):
            return
        cube_object = self._dataset_object_info(project_id, source_id)
        if cube_object is None or (not is_cube_object(cube_object)):
            return
        cache_key = _report_dataset_key(project_id, source_id)
        reader_id = normalize_object_id(report_object.id)
        with self._cache_lock:
            entry = self._report_datasets.get(cache_key)
            if entry is not None:
                entry.referenced_by_report = True
                entry.reader_report_ids.add(reader_id)
                # A transient failure left the schema out; this reader retries.
                if not entry.cube_definition_retryable:
                    return
        available_objects: MicroStrategyDict = {}
        definition_failed = False
        definition_failed_transiently = False
        try:
            available_objects = ReportDefinition.from_api_response(
                source_id,
                cube_object.name,
                self.client.get_cube_definition(project_id, source_id),
            ).available_objects
        except MicroStrategyAuthError:
            raise
        except MicroStrategyAPIError as error:
            definition_failed = True
            definition_failed_transiently = _is_transient_failure(error)
            self._note_failure(project_id, source_id, error)
            self.report.warning(
                title="Cube definition unavailable",
                message=(
                    "A cube that a report reads is emitted without its schema "
                    "because its definition could not be read."
                ),
                context=(
                    f"project_id={project_id}, cube_id={source_id}, "
                    f"cube_name={cube_object.name!r}"
                ),
                exc=error,
            )
        dataset = DatasetObject.from_available_objects(
            source_id, cube_object.name, cube_object.description, available_objects
        )
        dataset.definition_unread = definition_failed
        with self._cache_lock:
            entry = self._report_datasets.setdefault(
                cache_key, _ReportDatasetEntry(dataset=dataset)
            )
            # Two view reports on one cube can read its definition at once; a
            # failed read that registered first must not hide the schema.
            if entry.dataset.definition_unread and not definition_failed:
                entry.dataset = dataset
                entry.cube_definition_retryable = False
            elif definition_failed_transiently and entry.dataset.definition_unread:
                # The schema-less cube must not be stamped, or it stays empty
                # until the cube changes.
                entry.cube_definition_retryable = True
            elif definition_failed:
                # A refusal repeats for every later reader, so stop retrying.
                entry.cube_definition_retryable = False
            entry.referenced_by_report = True
            entry.reader_report_ids.add(reader_id)

    def _failed_reader_ids(self) -> Set[str]:
        changes = self._changes
        return (
            changes.failed_reports
            | changes.unread_report_definitions
            | changes.unread_linked_reports
        )

    def _carried_previous_readers(
        self, project_id: str, report_id: str, plan: Optional[ReportDatasetPlan]
    ) -> Set[str]:
        # Readers that did not register the cube this run but may still read
        # it: ones skipped as unchanged and ones whose read failed. Keeping them
        # lets a later cube change re-read them, as for a kept cube.
        previous = self._object_state.previous_report_dataset(project_id, report_id)
        if previous is None:
            return set()
        failed = self._failed_reader_ids()
        return {
            reader
            for reader in previous.reader_report_ids
            if reader in failed or (plan is not None and reader not in plan.dirty)
        }

    def _is_cube_entry(
        self, project_id: str, entry: "_ReportDatasetEntry", cached_only: bool = True
    ) -> bool:
        # A search result can lack the subtype, so the object lookup decides then.
        dataset_object = entry.report_object
        if dataset_object is None or not dataset_object.subtype:
            cached = self._type3_objects.get(
                object_cache_key(project_id, entry.dataset.id)
            )
            if not isinstance(cached, Unset):
                dataset_object = cached.report_object
            elif not cached_only:
                dataset_object = self._dataset_object_info(project_id, entry.dataset.id)
        return dataset_object is not None and is_cube_object(dataset_object)

    def _source_cube_urns(
        self, project_id: str, entry: "_ReportDatasetEntry", cached_only: bool
    ) -> List[str]:
        # A view report reads a cube rather than the warehouse. Linked only when
        # the cube's dataset was emitted or kept earlier in this run, so the edge
        # never points at a missing entity.
        source_id = entry.report_definition and entry.report_definition.source_id
        if not source_id or normalize_object_id(source_id) == normalize_object_id(
            entry.dataset.id
        ):
            return []
        if cached_only:
            cached = self._type3_objects.get(object_cache_key(project_id, source_id))
            source_object = None if isinstance(cached, Unset) else cached.report_object
        else:
            source_object = self._dataset_object_info(project_id, source_id)
        if source_object is None or (not is_cube_object(source_object)):
            return []
        if normalize_object_id(source_id) not in self._existing_report_dataset_ids:
            return []
        self.report.report_view_report_cube_edge()
        return [self.lineage.report_dataset_urn_for_id(project_id, source_id)]

    def _report_dataset_incomplete(
        self,
        entry: "_ReportDatasetEntry",
        previous: Optional[ReportDatasetCheckpoint],
    ) -> bool:
        # A dashboard read that missed lineage also missed it for the shared dataset.
        changes = self._changes
        failed_dashboards = changes.failed_dashboards
        embedders = set(entry.bound_dashboard_ids)
        if previous is not None:
            embedders.update(previous.dashboard_ids)
        return (
            entry.incomplete
            or entry.cube_definition_retryable
            or normalize_object_id(entry.dataset.id) in changes.failed_reports
            or bool(failed_dashboards.intersection(embedders))
            or (
                self._skips_unchanged()
                and any(
                    normalize_object_id(dashboard_id)
                    not in changes.dashboard_fingerprints
                    for dashboard_id in entry.dashboard_ids
                )
            )
        )

    def _dataset_folder_workunits(
        self,
        project_id: str,
        dataset_object: Optional[MicroStrategyObject],
        fallback_key: ProjectKey,
        predefined_folders: Optional[PredefinedFolderResolution],
        checkpoint: Optional[CheckpointDraft] = None,
    ) -> Generator[MetadataWorkUnit, None, ProjectKey]:
        folder_object = self._folder_object(project_id, dataset_object)
        if folder_object is not None:
            yield from self._folder_containers(
                project_id, folder_object, predefined_folders, checkpoint
            )
        return self.mapper.dataset_folder_parent_key(
            project_id, folder_object, fallback_key, predefined_folders
        )

    def _folder_object(
        self, project_id: str, dataset_object: Optional[MicroStrategyObject]
    ) -> Optional[MicroStrategyObject]:
        """The object whose folder ancestry a dataset is filed under: its own,
        unless that ancestry is personal -- then None, so no container under
        Profiles is emitted and the dataset falls back to the folder of the
        dossier/report that embeds it (the same degradation as a failed
        object lookup)."""
        if dataset_object is None or not self._is_personal_object(
            project_id, dataset_object
        ):
            return dataset_object
        return None

    def _needs_dashboard_sql_view_context(
        self,
        dashboard: DashboardDefinition,
        lineage_context: "_LazyProjectLineage",
    ) -> bool:
        if not dashboard.datasets:
            return False
        if not (
            self.config.extract_warehouse_lineage
            or lineage_context.model_lineage_index is not None
        ):
            return False
        return bool(lineage_context.warehouse_context) or any(
            dataset.source_warehouse for dataset in dashboard.datasets
        )

    def _prefetch_dashboard(
        self,
        project: Project,
        dashboard_object: MicroStrategyObject,
        lineage_context: "_LazyProjectLineage",
    ) -> _PrefetchedDashboard:
        project_id = project.id
        dossier_sql_rows: Optional[List[Dict[str, object]]] = None
        sql_view_attempted = False
        skipped_report_sql_keys: FrozenSet[str] = frozenset()
        # The checkpoint belongs to the consumer, so the read outcome travels back.
        read = CheckpointDraft()
        executions = _PrefetchExecutions()
        self._prefetch_execution_slot.active = executions
        _ = lineage_context.model_lineage_index
        try:
            dashboard = self._get_dashboard_definition(
                project_id, dashboard_object, read, bind_per_report=False
            )
            if dashboard is not None:
                if self._needs_dashboard_sql_view_context(dashboard, lineage_context):
                    if is_document_object(dashboard_object):
                        # In per_report mode an earlier dossier may settle a shared
                        # report on the consumer thread, so document SQL fetches run there.
                        if (
                            self.config.extract_document_dataset_sql_lineage
                            and not self.config.per_report
                        ):
                            skipped_report_sql_keys = (
                                self._prefetch_document_warehouse_sql(
                                    project_id,
                                    dashboard,
                                    lineage_context.warehouse_context,
                                )
                            )
                    else:
                        sql_view_attempted = True
                        dossier_sql_rows = self._fetch_dossier_sql_view_rows(
                            project_id, dashboard_object, dashboard.id
                        )
                if self.config.extract_derived_metrics:
                    for dataset in dashboard.datasets:
                        dataset_object = self._dataset_object_info(
                            project_id, dataset.id
                        )
                        subtype = (
                            (dataset_object.subtype or "").strip()
                            if dataset_object
                            else ""
                        )
                        if (
                            subtype not in MSTR_CUBE_SUBTYPES
                            and dataset_object is not None
                        ):
                            self._report_derived_metric_definitions(
                                project_id, dataset.id
                            )
                    if (
                        self.config.resolve_report_metrics_via_instance
                        and dashboard.datasets
                    ):
                        self._model_document(project_id, dashboard.id, dashboard.name)
                if (
                    self.config.extract_reports
                    and not self.config.per_report
                    and (
                        not self.config.include_personal_folders
                        or not _is_default_pattern(self.config.folder_path_pattern)
                    )
                ):
                    for dependency in dashboard.dependencies:
                        if _is_report_dependency(
                            dependency
                        ) and self.config.report_pattern.allowed(dependency.name):
                            self._linked_report_object(project_id, dependency.id)
                if self.config.extract_cubes and not self.config.per_report:
                    for dataset in dashboard.datasets:
                        self._dataset_object_info(project_id, dataset.id)
        finally:
            self._prefetch_execution_slot.active = None
            self._release_dashboard_instance(project_id, dashboard_object)
        return _PrefetchedDashboard(
            dashboard_object=dashboard_object,
            dashboard=dashboard,
            model_document=self._read_model_document(project_id, dashboard_object.id),
            dossier_sql_rows=dossier_sql_rows,
            sql_view_attempted=sql_view_attempted,
            skipped_report_sql_keys=skipped_report_sql_keys,
            dashboard_executions=executions.dashboard_executions,
            incomplete=read.outcome != MicroStrategyReadOutcome.COMPLETE,
        )

    def _consume_prefetched_dashboard(
        self,
        project: Project,
        outcome: "TaskOutcome[MicroStrategyObject, _PrefetchedDashboard]",
        lineage_context: "_LazyProjectLineage",
        linked_report_ids: Optional[Set[str]] = None,
        checkpoint: Optional[CheckpointDraft] = None,
    ) -> Iterable[MetadataWorkUnit]:
        project_id = project.id
        dashboard_object = outcome.item
        predefined_folders = self._predefined_folders(project_id)
        yield from self._folder_containers(
            project_id, dashboard_object, predefined_folders, checkpoint
        )
        parent_key = self.mapper.folder_container_for_dashboard(
            project_id, dashboard_object, predefined_folders
        )
        model_lineage_index = lineage_context.model_lineage_index
        prefetched = outcome.unwrap()
        self._record_execution_outcomes(project_id, prefetched.dashboard_executions)
        if not isinstance(prefetched.model_document, Unset):
            self._model_document_slot.key = object_cache_key(
                project_id, dashboard_object.id
            )
            self._model_document_slot.value = prefetched.model_document
        dashboard = prefetched.dashboard
        if dashboard is None:
            if checkpoint is not None:
                checkpoint.outcome = MicroStrategyReadOutcome.FAILED
            return
        if prefetched.incomplete:
            _mark_incomplete(checkpoint)
        if self.config.per_report:
            bound_datasets: List[DatasetObject] = []
            for dataset in dashboard.datasets:
                # Before the swap: the shared instance keeps the first dashboard's fields.
                self._note_dataset_references(dataset, checkpoint)
                bound = self._shared_report_dataset(
                    project_id, dashboard_object, dataset
                )
                if bound is not dataset and dataset.metric_enrichments:
                    bound.metric_enrichments.update(dataset.metric_enrichments)
                bound_datasets.append(bound)
            dashboard.datasets = bound_datasets

        if self._needs_dashboard_sql_view_context(dashboard, lineage_context):
            complete = True
            if is_document_object(dashboard_object):
                if self.config.extract_document_dataset_sql_lineage:
                    complete = self._enrich_document_warehouse_lineage(
                        project_id,
                        dashboard,
                        lineage_context.warehouse_context,
                        skipped_keys=prefetched.skipped_report_sql_keys,
                    )
            elif not prefetched.sql_view_attempted:
                # The prefetch saw the datasets before binding; a shared
                # per_report dataset can bring an earlier dossier's source
                # warehouse, so the SQL view is only known to be needed here.
                try:
                    complete = self._enrich_warehouse_lineage(
                        project_id,
                        dashboard_object,
                        dashboard,
                        lineage_context.warehouse_context,
                    )
                finally:
                    self._release_dashboard_instance(project_id, dashboard_object)
            elif prefetched.dossier_sql_rows is not None:
                entries = {
                    normalize_object_id(dataset.id): self._report_dataset_entry(
                        project_id, dataset.id
                    )
                    for dataset in dashboard.datasets
                }
                complete = self._attach_dataset_warehouse_upstreams(
                    prefetched.dossier_sql_rows,
                    dashboard,
                    lineage_context.warehouse_context,
                    entries,
                    project_id,
                )
            else:
                complete = False
            if not complete:
                _mark_incomplete(checkpoint)

        if model_lineage_index:
            self.mapper.attach_model_lineage(dashboard, model_lineage_index)
        if self.config.extract_derived_metrics:
            self.mapper.attach_derived_metrics(dashboard)
            self._enrich_report_derived_metrics(project_id, dashboard)
            self._enrich_document_derived_metrics(
                project_id, dashboard_object, dashboard
            )
        if lineage_context.lineage_degraded or self._dashboard_failed_transiently(
            project_id, dashboard
        ):
            _mark_incomplete(checkpoint)
        report_dependency_ids = [
            dependency.id
            for dependency in dashboard.dependencies
            if _is_report_dependency(dependency)
        ]
        if linked_report_ids is not None:
            linked_report_ids.update(
                report_id.upper() for report_id in report_dependency_ids
            )
        extra_chart_urns = self._dashboard_report_chart_urns(
            project, dashboard, checkpoint
        )
        usage_target = RecordedUsageTarget(
            object_id=dashboard_object.id,
            kind=UsageTargetKind.DASHBOARD,
            urn=self.mapper.dashboard_urn(project_id, dashboard_object.id),
        )
        self._register_usage_target(
            usage_target.object_id, usage_target.kind, usage_target.urn
        )
        if checkpoint is not None:
            dependency_ids = _unique_object_ids(
                [dataset.id for dataset in dashboard.datasets]
                + report_dependency_ids
                + self._metric_dependency_ids(project_id, dashboard.datasets)
            )
            checkpoint.dependency_ids = dependency_ids
            checkpoint.linked_report_ids = sorted(
                {report_id.upper() for report_id in report_dependency_ids}
            )
            checkpoint.usage_targets = [usage_target]
            checkpoint.fingerprint = self._object_fingerprint(
                project, dashboard_object, dependency_ids, checkpoint
            )
        yield from self._process_dashboard(
            project_id,
            dashboard_object,
            dashboard,
            parent_key,
            extra_chart_urns=extra_chart_urns,
            predefined_folders=predefined_folders,
            checkpoint=checkpoint,
        )
        if self.config.per_report:
            self._record_report_dataset_dashboard(
                project_id, dashboard_object, dashboard
            )

    def _dataset_object_info(
        self,
        project_id: str,
        dataset_id: str,
    ) -> Optional[MicroStrategyObject]:
        """Object info (subtype + folder ancestors) for a dataset backing a
        dossier or report, fetched once per distinct dataset per project.
        Reports and cubes share object type 3, so one lookup covers both. Any
        failure degrades to the pre-lookup behaviour (dataset parented under
        the dossier's folder, linking to the dossier) and is counted."""
        return self._report_object(
            project_id,
            dataset_id,
            ReportObjectLookupKind.DATASET,
            lambda: self._fetch_dataset_object(project_id, dataset_id),
        )

    def _project_metrics(self, project_id: str) -> Dict[str, MicroStrategyObject]:
        # Editing a metric bumps neither the dossier's nor the report's
        # version, so the metrics an object uses are checked as dependencies.
        # One search serves the whole project.
        with self._metric_search_lock:
            if self._changes.metrics is None:
                self._changes.metrics = self._search_project_metrics(project_id)
            return self._changes.metrics

    def _search_project_metrics(
        self, project_id: str
    ) -> Dict[str, MicroStrategyObject]:
        try:
            return {
                normalize_object_id(metric.id): metric
                for metric in self.client.search_metrics(project_id)
            }
        except MicroStrategyAPIError as error:
            # Recorded metric dependencies then look changed, so their
            # dashboards and reports are read again rather than skipped.
            self._changes.metric_search_failed = True
            self.report.warning(
                title="Metric search failed for change detection",
                message=(
                    "Dashboards and reports that use metrics are read again this run."
                ),
                context=f"project_id={project_id}",
                exc=error,
            )
            return {}

    def _semantic_model_metrics(self, project_id: str) -> List[MicroStrategyObject]:
        # Change detection may have listed the project's metrics already. A
        # failed or missing listing is searched again and raises on failure,
        # which the semantic model reports as a failure rather than a warning.
        with self._metric_search_lock:
            metrics = self._changes.metrics
            if metrics is not None and not self._changes.metric_search_failed:
                return list(metrics.values())
        return list(self.client.search_metrics(project_id))

    def _metric_dependencies_known(self, project_id: str) -> bool:
        # Without the metric list a fingerprint would leave out the metrics
        # its object uses, so a later metric edit would never be seen.
        self._project_metrics(project_id)
        return not self._changes.metric_search_failed

    def _metric_dependency_ids(
        self, project_id: str, datasets: Sequence[DatasetObject]
    ) -> List[str]:
        if not self._skips_unchanged():
            return []
        metrics = self._project_metrics(project_id)
        return [
            object_id
            for dataset in datasets
            for object_id in dataset.object_ids
            if normalize_object_id(object_id) in metrics
        ]

    def _fingerprint_object_info(
        self, project_id: str, object_id: str
    ) -> Optional[MicroStrategyObject]:
        metric = self._project_metrics(project_id).get(normalize_object_id(object_id))
        if metric is not None:
            return metric
        if self._changes.metric_search_failed:
            # The id may be a metric, which a dataset lookup would read with the
            # wrong type and warn on. Objects with metric dependencies are read
            # again this run anyway, so the dependency counts as changed.
            return None
        return self._fingerprint_objects.get_or_load(
            object_cache_key(project_id, object_id),
            lambda: _ReportObjectLookup.from_fetch(
                ReportObjectLookupKind.DATASET,
                self._fetch_dataset_object(project_id, object_id),
            ),
        ).report_object

    def _fetch_dataset_object(
        self, project_id: str, dataset_id: str
    ) -> Optional[MicroStrategyObject]:
        dataset_object: Optional[MicroStrategyObject] = None
        try:
            dataset_object = self.client.get_object_info(
                project_id, dataset_id, MSTR_OBJECT_TYPE_REPORT
            )
        except MicroStrategyAuthError:
            raise
        except Exception as error:
            self.report.report_dataset_object_lookup_failure()
            self.report.warning(
                title="Dataset object info unavailable",
                message=(
                    "Could not fetch a dataset's own object info, so its browse "
                    "path and external URL fall back to the dossier/report that "
                    "embeds it."
                ),
                context=f"project_id={project_id}, dataset_id={dataset_id}",
                exc=error,
                log=False,
            )
        else:
            self.report.report_dataset_object_lookup()
            if dataset_object is None:
                self.report.report_dataset_object_lookup_failure()
        return dataset_object

    def _note_failure(
        self, project_id: str, object_id: str, *errors: Optional[Exception]
    ) -> None:
        if any(_is_transient_failure(error) for error in errors):
            self._transient_failure_keys.add(object_cache_key(project_id, object_id))

    def _failed_transiently(self, project_id: str, object_ids: Iterable[str]) -> bool:
        # Membership checks only: other workers add keys concurrently.
        return any(
            object_cache_key(project_id, object_id) in self._transient_failure_keys
            for object_id in object_ids
        )

    def _dashboard_failed_transiently(
        self, project_id: str, dashboard: DashboardDefinition
    ) -> bool:
        object_ids = [dashboard.id]
        for dataset in dashboard.datasets:
            object_ids.extend(_enrichment_ids(dataset))
        return self._failed_transiently(project_id, object_ids)

    def _enrich_report_derived_metrics(
        self,
        project_id: str,
        dashboard: DashboardDefinition,
    ) -> None:
        """Upgrade grid-derived metrics with their report definitions. A dossier
        dataset that is a report can define report-level derived metrics; the
        grid only shows them as `derived: true` elements, but the report's
        definition carries their object names and formulas. Cubes cannot
        define derived metrics and are skipped; a dataset whose type is
        unknown is only consulted when a grid actually showed derived metrics
        for it, so the extra calls stay proportional to the evidence."""
        for dataset in dashboard.datasets:
            dataset_object = self._dataset_object_info(project_id, dataset.id)
            subtype = (dataset_object.subtype or "").strip() if dataset_object else ""
            if subtype in MSTR_CUBE_SUBTYPES:
                continue
            if dataset_object is None and not dataset.derived_metrics:
                continue
            definitions = self._report_derived_metric_definitions(
                project_id, dataset.id
            )
            if definitions:
                self.mapper.attach_report_derived_metrics(dataset, definitions)

    def _enrich_document_derived_metrics(
        self,
        project_id: str,
        dashboard_object: MicroStrategyObject,
        dashboard: DashboardDefinition,
    ) -> None:
        """Document/dossier-level derived metrics - defined in the dashboard on
        top of a dataset rather than in the dataset's report - live only in the
        Modeling document definition, which the report path never reads. Read
        it and attach each definition to the dataset that defines it. Opt-in
        with resolve_report_metrics_via_instance, alongside the report-level
        instance read: the endpoint is undocumented. It is read statically -
        the Modeling service has no document instance endpoint, and it rejects
        a dashboard execution instance with 400."""
        if not self.config.resolve_report_metrics_via_instance:
            return
        if not dashboard.datasets:
            return
        model_document = self._model_document(project_id, dashboard.id, dashboard.name)
        if model_document is None:
            return

        by_dataset = extract_document_derived_metric_definitions(model_document)
        for dataset_definitions in by_dataset.values():
            self._note_embedded_metrics(dataset_definitions)
        found = sum(len(definitions) for definitions in by_dataset.values())
        with_expression = sum(
            1
            for definitions in by_dataset.values()
            for definition in definitions
            if definition.has_expression
        )
        self.report.report_document_derived_metric_definitions(found, with_expression)
        for dataset in dashboard.datasets:
            definitions = by_dataset.get(normalize_object_id(dataset.id))
            if definitions:
                self.mapper.attach_report_derived_metrics(dataset, definitions)

    def _report_derived_metric_definitions(
        self,
        project_id: str,
        report_id: str,
    ) -> Optional[List[ReportDerivedMetric]]:
        """Derived metric definitions of one report, fetched once per project.
        The Modeling endpoint (GET /api/model/reports/{id}) is preferred because
        it carries expressions; the v2 definition (GET /api/v2/reports/{id})
        is the fallback and may name derived metrics without a formula. None
        means both failed (counted in report_definition_failures)."""
        return self._report_derived_metrics.get_or_load(
            object_cache_key(project_id, report_id),
            lambda: self._fetch_report_derived_metric_definitions(
                project_id, report_id
            ),
        )

    def _fetch_report_derived_metric_definitions(
        self,
        project_id: str,
        report_id: str,
    ) -> Optional[List[ReportDerivedMetric]]:
        definitions: List[ReportDerivedMetric] = []
        model_error: Optional[Exception] = None
        v2_error: Optional[Exception] = None
        instance_id = self._report_model_instance(project_id, report_id)
        # An auth error can propagate after the instance exists; it is still
        # deleted so the server does not keep it.
        try:
            try:
                model_payload = self.client.get_model_report(
                    project_id, report_id, instance_id=instance_id
                )
            except MicroStrategyAuthError:
                raise
            except Exception as error:
                model_error = error
            else:
                definitions = extract_embedded_metric_definitions(
                    model_payload, endpoint=MSTR_DEFINITION_ENDPOINT_MODEL
                )
                if definitions and not any(d.has_expression for d in definitions):
                    self.report.report_report_definition_without_expressions()
                elif not definitions:
                    self.report.report_report_model_definition_empty()
            # An empty Modeling answer can still have derived metrics in v2.
            if not definitions:
                try:
                    v2_payload = self._report_v2_payload(project_id, report_id)
                except MicroStrategyAuthError:
                    raise
                except Exception as error:
                    v2_error = error
                else:
                    definitions = extract_embedded_metric_definitions(
                        v2_payload, endpoint=MSTR_DEFINITION_ENDPOINT_V2
                    )
                    if model_error is not None:
                        self._record_model_definition_failure(
                            project_id, report_id, model_error
                        )
        finally:
            if instance_id:
                self._delete_model_report_instance(project_id, report_id, instance_id)

        if definitions and self.config.extract_metric_expressions:
            self._resolve_embedded_metric_formulas(project_id, definitions)

        result: Optional[List[ReportDerivedMetric]] = definitions
        # v2 may name derived metrics without formulas, so a transient Modeling
        # failure leaves the read incomplete even when v2 answered.
        self._note_failure(project_id, report_id, model_error, v2_error)
        if model_error is not None and v2_error is not None:
            result = None
            self.report.report_report_definition_failure()
            self.report.warning(
                title="Report definition unavailable for derived metrics",
                message=(
                    "Neither the Modeling nor the v2 report definition endpoint "
                    "returned this dataset's report, so its derived metrics keep "
                    "only grid-level provenance (no report object name or "
                    "formula)."
                ),
                context=f"project_id={project_id}, report_id={report_id}",
                exc=v2_error,
                log=False,
            )
        elif definitions:
            self.report.report_report_derived_metrics_extracted(len(definitions))
        return result

    def _report_v2_payload(self, project_id: str, report_id: str) -> Dict[str, object]:
        # Failures are not cached; each caller reports them its own way.
        return self._report_v2_payloads.get_or_load(
            object_cache_key(project_id, report_id),
            lambda: self.client.get_report_definition(project_id, report_id),
        )

    def _resolve_embedded_metric_formulas(
        self,
        project_id: str,
        definitions: List[ReportDerivedMetric],
    ) -> None:
        """The report definition endpoints name a report-level derived metric
        (Modeling marks it isEmbedded, v2 lists it) but carry no formula. The
        metric has a real object id, so ask the metric model endpoint for it,
        exactly as catalog metrics are enriched; the fetch is cached per
        metric and a refusal is aggregated into the existing metric-model
        warning and failed_metric_model_ids, never fatal."""
        self._note_embedded_metrics(definitions)
        for definition in definitions:
            if definition.has_expression:
                continue
            model = self._get_metric_model(project_id, definition.id)
            if not model:
                continue
            enrichment = _metric_expression_summary(model)
            if enrichment is None:
                continue
            definition.expression_text = enrichment.expression_text
            definition.expression_tokens = enrichment.expression_tokens
            definition.endpoint = MSTR_DEFINITION_ENDPOINT_METRIC_MODEL
            self.report.report_report_derived_metric_model_resolved()

    def _report_model_instance(
        self,
        project_id: str,
        report_id: str,
    ) -> Optional[str]:
        """Open a Modeling-service report instance so the Modeling definition
        can be read against it; metric expressions only resolve that way.
        Returns None when the option is off or the instance could not be
        created - the caller then reads the definition statically, which is
        the long-standing behaviour."""
        if not self.config.resolve_report_metrics_via_instance:
            return None
        try:
            instance_id = self.client.create_model_report_instance(
                project_id, report_id
            )
        except MicroStrategyAuthError:
            raise
        except Exception as error:
            self.report.report_report_model_instance_failure(
                f"{report_id}: {_error_summary(error)}"
            )
            return None
        self.report.report_report_model_instance_created()
        return instance_id

    def _record_model_definition_failure(
        self,
        project_id: str,
        report_id: str,
        error: Exception,
    ) -> None:
        """The Modeling report definition failed but the v2 definition
        answered: derived metrics keep their report names but have no
        formula. Counted per report (with the HTTP status when the failure
        was an error response) and warned once per project, since the cause
        (privilege, an older server without the Modeling service) is
        project-wide."""
        self.report.report_report_model_definition_failure(
            f"{report_id}: {_error_summary(error)}"
        )
        with self._cache_lock:
            if project_id in self._model_definition_warned_projects:
                return
            self._model_definition_warned_projects.add(project_id)
        self.report.warning(
            title="Modeling report definition unavailable; derived metric formulas omitted",
            message=(
                "GET /api/model/reports/{id} failed, so report derived metrics "
                "were taken from the v2 report definition, which names them "
                "but does not expose their formulas. Check the principal's "
                "Modeling service access and the MicroStrategy version (the "
                "endpoint needs 2021 Update 7 or later)."
            ),
            context=f"project_id={project_id}, first_report_id={report_id}",
            exc=error,
        )

    def _process_project_reports(
        self,
        project: Project,
        lineage_context: "_LazyProjectLineage",
        linked_report_ids: Optional[Set[str]] = None,
    ) -> Iterable[MetadataWorkUnit]:
        project_id = project.id
        # Scope reports to those referenced by ingested dashboards when linkage exists;
        # otherwise there's nothing to scope by, so all matching reports are ingested.
        scope_to_dashboards = (
            not self.config.extract_independent_reports
            and self.config.extract_dashboards
            and self.config.extract_dashboard_dependencies
            and linked_report_ids is not None
        )
        if scope_to_dashboards:
            assert linked_report_ids is not None
            if not linked_report_ids:
                # Enumerating a project's report library is expensive (thousands of
                # paginated searches); skip it when no dashboard referenced a report.
                self.report.report_reports_skipped_not_dashboard_linked()
                logger.info(
                    "Skipping report enumeration for project %s: no reports are "
                    "referenced by ingested dashboards",
                    project_id,
                )
                return
            yield from self._process_linked_reports(
                project,
                lineage_context,
                linked_report_ids,
            )
            return
        allowed_reports = self._allowed_candidates(
            project,
            self.client.search_reports(project_id),
            name_pattern=self.config.report_pattern,
            on_pattern_skip=self.report.report_filtered_report,
            on_folder_skip=self.report.report_report_filtered_by_folder_path,
        )
        yield from self._process_reports_parallel(
            project, allowed_reports, lineage_context
        )

    def _process_linked_reports(
        self,
        project: Project,
        lineage_context: "_LazyProjectLineage",
        linked_report_ids: Set[str],
    ) -> Iterable[MetadataWorkUnit]:
        project_id = project.id

        # Dashboard-linked reports are fetched directly by id: enumerating the library
        # to find a handful means paginating tens of thousands of objects (minutes per
        # project) and was the largest exposure window to mid-run session loss.
        # Looked up on this thread: most were already cached by the dashboard
        # pass, and a pool here would run alongside the prefetch pool.
        def iter_linked_objects() -> Iterator[MicroStrategyObject]:
            for report_id in sorted(linked_report_ids):
                report_object = self._linked_report_object(project_id, report_id)
                if report_object is None:
                    if not self._linked_report_refused(project_id, report_id):
                        self._keep_unread_linked_report(project_id, report_id)
                else:
                    yield report_object

        allowed_reports = self._allowed_candidates(
            project,
            iter_linked_objects(),
            name_pattern=self.config.report_pattern,
            on_pattern_skip=self.report.report_filtered_report,
            on_folder_skip=self.report.report_report_filtered_by_folder_path,
        )
        yield from self._process_reports_parallel(
            project, allowed_reports, lineage_context
        )

    def _process_reports_parallel(
        self,
        project: Project,
        report_objects: Iterable[MicroStrategyObject],
        lineage_context: "_LazyProjectLineage",
    ) -> Iterable[MetadataWorkUnit]:
        def iter_reports_to_process() -> Iterator[MicroStrategyObject]:
            plan = self._changes.report_plan
            for report_object in report_objects:
                if plan is not None and not plan.read_in_report_pass(
                    normalize_object_id(report_object.id)
                ):
                    continue
                yield report_object

        with ordered_parallel_map(
            lambda report_object: self._prefetch_report(
                project, report_object, lineage_context
            ),
            iter_reports_to_process(),
            max_workers=self.config.max_workers,
        ) as outcomes:
            for outcome in outcomes:
                yield from self._consume_prefetched_report_with_boundary(
                    project, outcome, lineage_context
                )

    def _prefetch_report_dataset_enrichment(
        self,
        project_id: str,
        report_id: str,
        dataset: DatasetObject,
        lineage_context: "_LazyProjectLineage",
    ) -> bool:
        if self.config.extract_metric_expressions:
            self._enrich_dataset_metric_expressions(project_id, dataset)
        shared = self._report_dataset_entry(project_id, report_id)
        warehouse_context = self._dataset_warehouse_context(
            project_id,
            shared.dataset if shared is not None else dataset,
            lineage_context.warehouse_context,
        )
        sql_fetch_skipped = False
        if (
            self.config.extract_report_sql_lineage
            and (
                warehouse_context
                or self._resolves_from_report_sql(
                    shared.dataset if shared is not None else dataset,
                    lineage_context,
                )
            )
            and not (shared is not None and shared.lineage_resolved)
        ):
            sql_fetch_skipped = (
                self._prefetch_report_sql(
                    project_id,
                    report_id,
                    context=f"project_id={project_id}, report_id={report_id}",
                )
                is None
            )
        _ = lineage_context.model_lineage_index
        return sql_fetch_skipped

    def _prefetch_report(
        self,
        project: Project,
        report_object: MicroStrategyObject,
        lineage_context: "_LazyProjectLineage",
    ) -> _PrefetchedReport:
        project_id = project.id
        if not self.config.per_report and self._skips_unchanged():
            previous = self._object_state.previous_report(project_id, report_object.id)
            if previous is not None and self._evaluate_object(
                project, report_object, previous, self.mapper.report_urn, ChartInfoClass
            ):
                return _PrefetchedReport(report_object=report_object, unchanged=True)

        report_definition = self._fetch_report_definition(project_id, report_object)
        if self.config.per_report and report_definition is not None:
            self._register_source_cube(project_id, report_object, report_definition)
        if self.config.per_report:
            preview_dataset = DatasetObject.from_available_objects(
                report_object.id,
                report_object.name,
                None,
                report_definition.available_objects if report_definition else {},
            )
            preview_dataset.definition_unread = report_definition is None
            sql_fetch_skipped = self._prefetch_report_dataset_enrichment(
                project_id, report_object.id, preview_dataset, lineage_context
            )
            if self.config.extract_derived_metrics and not is_cube_object(
                report_object
            ):
                self._report_derived_metric_definitions(project_id, report_object.id)
            return _PrefetchedReport(
                report_object=report_object,
                report_definition=report_definition,
                source_dataset=preview_dataset,
                sql_fetch_skipped=sql_fetch_skipped,
            )

        source_dataset = self._report_source_dataset(
            report_object,
            report_definition or ReportDefinition.from_search_result(report_object),
        )
        if source_dataset is not None:
            source_dataset.definition_unread = report_definition is None
        dataset_object: Optional[MicroStrategyObject] = None
        sql_fetch_skipped = False
        if source_dataset is not None:
            sql_fetch_skipped = self._prefetch_report_dataset_enrichment(
                project_id, report_object.id, source_dataset, lineage_context
            )
            # A report without a source id gets a placeholder dataset id, which
            # names no catalog object to look up.
            if report_definition and report_definition.source_id:
                dataset_object = self._dataset_object_info(
                    project_id, report_definition.source_id
                )
        return _PrefetchedReport(
            report_object=report_object,
            report_definition=report_definition,
            source_dataset=source_dataset,
            dataset_object=dataset_object,
            sql_fetch_skipped=sql_fetch_skipped,
        )

    def _consume_prefetched_report_with_boundary(
        self,
        project: Project,
        outcome: "TaskOutcome[MicroStrategyObject, _PrefetchedReport]",
        lineage_context: "_LazyProjectLineage",
    ) -> Iterable[MetadataWorkUnit]:
        project_id = project.id
        report_object = outcome.item
        logger.info(
            "Processing report %r (%s) in project %s",
            report_object.name,
            report_object.id,
            project_id,
        )
        checkpoint: Optional[CheckpointDraft] = None
        if not self.config.per_report:
            self._register_usage_target(
                report_object.id,
                UsageTargetKind.CHART,
                self.mapper.report_urn(project_id, report_object.id),
            )
            checkpoint = self._new_draft()
        try:
            prefetched = outcome.unwrap()
            previous_report = self._object_state.previous_report(
                project_id, report_object.id
            )
            if prefetched.unchanged and previous_report is not None:
                self._keep_report(project_id, report_object.id, previous_report)
                self.report.report_report_skipped_unchanged()
                return
            yield from _recording_urns(
                self._emit_prefetched_report_object(
                    project,
                    prefetched,
                    lineage_context,
                    checkpoint,
                ),
                checkpoint,
            )
        except (MicroStrategyAuthError, ConfigurationError):
            raise
        except Exception as error:
            entry = self._report_dataset_entry(project_id, report_object.id)
            self.report.warning(
                title="Failed to Process Report",
                message=(
                    "Report dataset will still be emitted, possibly without "
                    "lineage, after an unexpected error; other reports will "
                    "still be processed."
                    if entry is not None and self._emits_report_dataset(entry)
                    else "Skipping report after an unexpected error; other "
                    "reports will still be processed."
                ),
                context=(
                    f"project_id={project_id}, report_id={report_object.id}, "
                    f"report_name={report_object.name}"
                ),
                exc=error,
            )
            if checkpoint is not None:
                checkpoint.outcome = MicroStrategyReadOutcome.FAILED
            elif self.config.per_report:
                self._keep_failed_report_dataset(project_id, report_object.id)
        if checkpoint is None:
            return
        self._finish_read(
            checkpoint,
            self._object_state.previous_report(project_id, report_object.id),
            lambda previous: self._keep_report(project_id, report_object.id, previous),
            lambda draft: self._object_state.record_report(
                project_id, report_object.id, draft.to_object_checkpoint()
            ),
        )

    def _keep_failed_report_dataset(self, project_id: str, report_id: str) -> None:
        # A per_report report read records nothing itself: its dataset is built
        # once at the end of the project from the shared entry.
        self._changes.failed_reports.add(normalize_object_id(report_id))
        entry = self._report_dataset_entry(project_id, report_id)
        if entry is not None:
            with self._cache_lock:
                entry.incomplete = True
            return
        previous = self._object_state.previous_report_dataset(project_id, report_id)
        if previous is not None:
            self._keep_report_dataset(
                project_id, report_id, _without_fingerprint(previous)
            )
        elif self.config.scopes_semantic_model_metrics:
            self._report_unknown_metric_references(
                f"project_id={project_id}, report_id={report_id}"
            )

    def _emit_prefetched_report_object(
        self,
        project: Project,
        prefetched: _PrefetchedReport,
        lineage_context: "_LazyProjectLineage",
        checkpoint: Optional[CheckpointDraft] = None,
    ) -> Iterable[MetadataWorkUnit]:
        project_id = project.id
        report_object = prefetched.report_object
        if self.config.per_report:
            self._process_report_as_dataset(
                project_id, report_object, lineage_context, prefetched
            )
            return

        predefined_folders = self._predefined_folders(project_id)
        yield from self._folder_containers(
            project_id, report_object, predefined_folders, checkpoint
        )
        parent_key = self.mapper.folder_container_for_dashboard(
            project_id,
            report_object,
            predefined_folders,
        )
        report_definition = prefetched.report_definition
        if report_definition is None:
            if self.config.extract_report_definitions and checkpoint is not None:
                checkpoint.mark_references_unknown()
            report_definition = ReportDefinition.from_search_result(report_object)
        source_dataset = prefetched.source_dataset
        if source_dataset is not None:
            if not self._enrich_report_dataset(
                project_id,
                report_object,
                source_dataset,
                lineage_context,
                metric_expressions_done=True,
                sql_fetch_skipped=prefetched.sql_fetch_skipped,
            ):
                _mark_incomplete(checkpoint)
            dataset_object = prefetched.dataset_object
            dataset_parent_key = yield from self._dataset_folder_workunits(
                project_id, dataset_object, parent_key, predefined_folders, checkpoint
            )
            self._note_dataset_references(source_dataset, checkpoint)
            self._attach_cube_sql_lineage(
                project_id, source_dataset, dataset_object, checkpoint=checkpoint
            )
            yield from self.mapper.gen_report_source_dataset_workunits(
                project_id,
                report_object,
                source_dataset,
                dataset_parent_key,
                dataset_object=dataset_object,
            )
        if checkpoint is not None:
            dependency_ids = _unique_object_ids(
                (
                    [report_definition.source_id]
                    if report_definition and report_definition.source_id
                    else []
                )
                + self._metric_dependency_ids(
                    project_id, [source_dataset] if source_dataset else []
                )
            )
            checkpoint.dependency_ids = dependency_ids
            checkpoint.usage_targets = [
                RecordedUsageTarget(
                    object_id=report_object.id,
                    kind=UsageTargetKind.CHART,
                    urn=self.mapper.report_urn(project_id, report_object.id),
                )
            ]
            checkpoint.fingerprint = self._object_fingerprint(
                project, report_object, dependency_ids, checkpoint
            )
        yield from self.mapper.gen_report_workunits(
            project_id,
            report_object,
            report_definition,
            source_dataset,
            parent_key,
            fingerprint=checkpoint.fingerprint if checkpoint is not None else None,
            definition_read=prefetched.report_definition is not None,
        )

    def _process_report_as_dataset(
        self,
        project_id: str,
        report_object: MicroStrategyObject,
        lineage_context: "_LazyProjectLineage",
        prefetched: _PrefetchedReport,
    ) -> None:
        self.report.report_report_scanned()
        # Only a definition the API returned: the search-result fallback carries
        # prompt and filter values that were never read.
        report_definition = prefetched.report_definition
        complete = (
            report_definition is not None or not self.config.extract_report_definitions
        )
        entry = self._register_report_dataset(
            project_id, report_object, report_definition
        )
        if not complete:
            with self._cache_lock:
                entry.references_unknown = True
        if (
            prefetched.source_dataset is not None
            and prefetched.source_dataset.metric_enrichments
        ):
            entry.dataset.metric_enrichments.update(
                prefetched.source_dataset.metric_enrichments
            )
        complete = (
            self._enrich_report_dataset(
                project_id,
                report_object,
                entry.dataset,
                lineage_context,
                entry,
                metric_expressions_done=True,
                sql_fetch_skipped=prefetched.sql_fetch_skipped,
            )
            and complete
        )
        if self.config.extract_derived_metrics and not is_cube_object(report_object):
            definitions = self._report_derived_metric_definitions(
                project_id, report_object.id
            )
            if definitions:
                self.mapper.attach_report_derived_metrics(entry.dataset, definitions)
        if self._failed_transiently(project_id, _enrichment_ids(entry.dataset)):
            complete = False
        if not complete:
            with self._cache_lock:
                entry.incomplete = True

    def _enrich_report_dataset(
        self,
        project_id: str,
        report_object: MicroStrategyObject,
        dataset: DatasetObject,
        lineage_context: "_LazyProjectLineage",
        entry: Optional["_ReportDatasetEntry"] = None,
        *,
        metric_expressions_done: bool = False,
        sql_fetch_skipped: bool = False,
    ) -> bool:
        if self.config.extract_metric_expressions and not metric_expressions_done:
            self._enrich_dataset_metric_expressions(project_id, dataset)
        complete = not sql_fetch_skipped and self._enrich_report_dataset_sql_lineage(
            project_id, report_object, dataset, lineage_context, entry
        )
        model_lineage_index = lineage_context.model_lineage_index
        if model_lineage_index:
            self.mapper.attach_dataset_model_lineage(dataset, model_lineage_index)
        return (
            complete
            and not lineage_context.lineage_degraded
            and not self._failed_transiently(project_id, _enrichment_ids(dataset))
        )

    def _enrich_report_dataset_sql_lineage(
        self,
        project_id: str,
        report_object: MicroStrategyObject,
        dataset: DatasetObject,
        lineage_context: "_LazyProjectLineage",
        entry: Optional["_ReportDatasetEntry"],
    ) -> bool:
        # False when the report's SQL view failed or the execution limit skipped it.
        if not self.config.extract_report_sql_lineage:
            return True
        context = self._dataset_warehouse_context(
            project_id, dataset, lineage_context.warehouse_context
        )
        if context is None and not self._resolves_from_report_sql(
            dataset, lineage_context
        ):
            if (
                dataset.source_warehouse is None
                and lineage_context.contexts.has_several
            ):
                # Without model lineage nothing can name this report's
                # connection, so its SQL lineage is skipped; count it.
                self.report.report_report_sql_connection_unresolved()
            return True
        return self._enrich_report_sql_lineage(
            project_id=project_id,
            report_object=report_object,
            dataset=dataset,
            context=context,
            entry=entry,
            lineage_context=lineage_context,
        )

    def _resolves_from_report_sql(
        self, dataset: DatasetObject, lineage_context: "_LazyProjectLineage"
    ) -> bool:
        # In a project with several warehouses a report naming no datasource is
        # built on the project schema, so the model tables its SQL reads name
        # the connection it runs on. Without model lineage, or when the model
        # tables are empty or failed to read, they cannot, so the report is not
        # executed for SQL that would stay unresolved.
        return (
            self.config.extract_model_lineage
            and dataset.source_warehouse is None
            and lineage_context.contexts.has_several
            and bool(lineage_context.model_tables)
        )

    def _get_dashboard_definition(
        self,
        project_id: str,
        dashboard_object: MicroStrategyObject,
        checkpoint: Optional[CheckpointDraft] = None,
        *,
        bind_per_report: bool = True,
    ) -> Optional[DashboardDefinition]:
        dashboard_id = dashboard_object.id
        # Dossiers and documents share a subtype; viewMedia tells them apart
        # when the search result carries it. Without it, try the dossier
        # endpoint first: the document endpoint also answers for dossiers but
        # without their chapters, pages and visualizations.
        fetches: List[Tuple[str, Callable[[], Dict[str, object]]]] = [
            (
                "dossier",
                lambda: self.client.get_dossier_definition(project_id, dashboard_id),
            ),
            (
                "document",
                lambda: self.client.get_document_definition(project_id, dashboard_id),
            ),
        ]
        if dashboard_object.view_media is not None and is_document_object(
            dashboard_object
        ):
            fetches.reverse()
        errors: List[str] = []
        response: Optional[Dict[str, object]] = None
        for kind, fetch in fetches:
            try:
                response = fetch()
                break
            except MicroStrategyAPIError as error:
                errors.append(f"{kind}: {error}")
        if response is None:
            self.report.warning(
                title="Failed to Fetch Dashboard Definition",
                message="Skipping dashboard because definition APIs failed.",
                context=(
                    f"project_id={project_id}, dashboard_id={dashboard_id}, "
                    f"errors={errors}"
                ),
            )
            return None

        dashboard = DashboardDefinition.from_api_response(
            object_id=dashboard_id,
            object_name=dashboard_object.name,
            description=dashboard_object.description,
            response=response,
            report=self.report,
        )
        if self.config.per_report and bind_per_report:
            # Before enrichment, so every dashboard writes onto the one shared instance.
            dashboard.datasets = [
                self._shared_report_dataset(project_id, dashboard_object, dataset)
                for dataset in dashboard.datasets
            ]
        if is_document_object(dashboard_object) and not dashboard.visualizations:
            self.report.report_document_definition_without_visualizations()
        if (
            self.config.extract_lineage
            and self.config.extract_visualization_details
            and not self._enrich_visualization_details(
                project_id, dashboard_object, dashboard
            )
        ):
            _mark_incomplete(checkpoint)
        if self.config.extract_lineage:
            self._resolve_visualization_bindings(project_id, dashboard)
        if (
            self.config.extract_dashboard_dependencies
            and not self._enrich_dashboard_dependencies(
                project_id=project_id,
                dashboard_object=dashboard_object,
                dashboard=dashboard,
            )
        ):
            _mark_incomplete(checkpoint)
        if self.config.extract_metric_expressions:
            self._enrich_metric_expressions(project_id, dashboard)
        return dashboard

    def _model_document(
        self, project_id: str, dashboard_id: str, dashboard_name: str
    ) -> Optional[Dict[str, object]]:
        """GET /api/model/documents/{id}, read at most once per dashboard. None
        once it has failed in the project: Modeling access is project-scoped,
        so the failure is reported once rather than for every dashboard."""
        key = object_cache_key(project_id, dashboard_id)
        slot = self._model_document_slot
        if slot.key == key:
            return slot.value
        with self._cache_lock:
            if project_id in self._model_document_unavailable_projects:
                return None
        model_document: Optional[Dict[str, object]] = None
        try:
            model_document = self.client.get_model_document(project_id, dashboard_id)
        except MicroStrategyAuthError:
            raise
        except Exception as error:
            self._note_failure(project_id, dashboard_id, error)
            self.report.report_document_model_definition_failure()
            # Missing privilege or an unsupported endpoint applies to the whole
            # project; other failures (the endpoint answers 500 for some
            # documents) only affect this dashboard.
            project_wide = (
                isinstance(error, MicroStrategyAPIError)
                and error.status_code in _MODEL_DOCUMENT_PROJECT_WIDE_STATUSES
            )
            first_in_project = False
            if project_wide:
                with self._cache_lock:
                    first_in_project = (
                        project_id not in self._model_document_unavailable_projects
                    )
                    self._model_document_unavailable_projects.add(project_id)
            context = (
                f"project_id={project_id}, dashboard_id={dashboard_id}, "
                f"dashboard_name={dashboard_name!r}"
            )
            if project_wide and first_in_project:
                self.report.warning(
                    title="Modeling document API unavailable",
                    message=(
                        "GET /api/model/documents/{id} is not available to the "
                        "ingestion user in this project (no Modeling access, or the "
                        "server does not support it). For the rest of the project, "
                        "visualizations are matched to datasets by object and name, "
                        "and document-level derived metrics are not read."
                    ),
                    context=context,
                    exc=error,
                )
            elif (
                isinstance(error, MicroStrategyAPIError)
                and error.status_code == 500
                and MSTR_UNREADABLE_DOSSIER_MODEL_SIGNATURE in str(error)
            ):
                # Repeats for the same dossiers every run, so the report lists
                # them under one title without a log line each.
                self.report.warning(
                    title="MicroStrategy dossier model unreadable",
                    message=(
                        "Strategy's Modeling service returned an error for this "
                        "dossier or document (a 500 'Unknown value -1 for "
                        "EnumDSSBaseFormType', usually from one derived attribute "
                        "form). It is still ingested from its definition, "
                        "but its document-level derived metrics and derived "
                        "attributes are missing, and its visualizations are matched "
                        "to datasets by object and name. The error is on the "
                        "Strategy server and repeats every run until the dossier "
                        "is fixed: raise it with Strategy support, or fix and "
                        "re-save the dossier's derived attributes."
                    ),
                    context=context,
                    exc=error,
                    log=False,
                )
            elif not project_wide:
                # A 404, another 500, an exhausted retry or a timeout: not the
                # known persistent error above, and a transient one is retried
                # next run.
                self.report.warning(
                    title="MicroStrategy dossier model not read",
                    message=(
                        "GET /api/model/documents/{id} failed for this dossier or "
                        "document, so its document-level derived metrics and "
                        "derived attributes are missing this run, and its "
                        "visualizations are matched to datasets by object and name."
                    ),
                    context=context,
                    exc=error,
                )
        slot.key = key
        slot.value = model_document
        return model_document

    def _read_model_document(
        self, project_id: str, dashboard_id: str
    ) -> Union[Dict[str, object], None, Unset]:
        slot = self._model_document_slot
        return (
            slot.value
            if slot.key == object_cache_key(project_id, dashboard_id)
            else unset
        )

    def _resolve_visualization_bindings(
        self,
        project_id: str,
        dashboard: DashboardDefinition,
    ) -> None:
        """Bind visualizations to datasets via dataset-scoped derived objects: the
        definition APIs omit which dataset a visualization reads, but an object defined
        in exactly one dataset pins the visualization to that dataset."""
        unbound = [
            visualization
            for visualization in dashboard.visualizations
            if not visualization.datasets and visualization.object_ids
        ]
        if len(dashboard.datasets) < 2 or not unbound:
            return
        model_document = self._model_document(project_id, dashboard.id, dashboard.name)
        if model_document is None:
            return

        owner_by_derived_id = unique_derived_object_owners(model_document)
        if not owner_by_derived_id:
            return
        bound = bind_visualizations_by_derived_objects(dashboard, owner_by_derived_id)
        if bound:
            self.report.report_visualizations_bound_by_derived_objects(bound)

    def _fetch_report_definition(
        self,
        project_id: str,
        report_object: MicroStrategyObject,
    ) -> Optional[ReportDefinition]:
        """The definition API's answer, None when it is off or failed."""
        if not self.config.extract_report_definitions:
            return None

        try:
            response = self._report_v2_payload(project_id, report_object.id)
        except MicroStrategyAPIError as error:
            if self.config.per_report:
                # The report may still read a cube it registers, so the cube is
                # kept. Only a failure that may pass next run marks the report
                # itself to be read again.
                report_id = normalize_object_id(report_object.id)
                self._changes.unread_report_definitions.add(report_id)
                if _is_transient_failure(error):
                    self._changes.failed_reports.add(report_id)
            self.report.report_report_definition_api_failure()
            self.report.warning(
                title="Failed to Fetch Report Definition",
                message=(
                    "Continuing with report search metadata only. Report source "
                    "dataset fields may be unavailable."
                ),
                context=f"project_id={project_id}, report_id={report_object.id}",
                exc=error,
            )
            return None

        return ReportDefinition.from_api_response(
            object_id=report_object.id,
            object_name=report_object.name,
            description=report_object.description,
            response=response,
        )

    @staticmethod
    def _report_source_dataset(
        report_object: MicroStrategyObject,
        report_definition: Optional[ReportDefinition],
    ) -> Optional[DatasetObject]:
        if report_definition is None:
            return None
        if not report_definition.source_id and not report_definition.available_objects:
            return None
        return DatasetObject.from_available_objects(
            report_definition.source_id or "source",
            report_definition.source_name or f"{report_object.name} Source",
            report_definition.description,
            report_definition.available_objects,
        )

    def fetch_project_model_tables(
        self, project_id: str, include_datasource: bool = False
    ) -> Optional[List[Dict[str, object]]]:
        """Paginate /api/model/tables for a project, also requesting each table's
        primary datasource when include_datasource is set.

        Returns None on API failure (already reported/warned); an empty list is
        a genuine "no model tables" result, distinct from a failed fetch.
        Shared by the classic per-report model-lineage path and the
        project-level semantic-model path, so it is fetched at most once per
        project regardless of how many consumers need it.
        """
        model_tables: List[Dict[str, object]] = []
        offset = 0
        fields = (
            MSTR_MODEL_TABLE_FIELDS_WITH_DATASOURCE
            if include_datasource
            else MSTR_MODEL_TABLE_FIELDS
        )
        while True:
            try:
                response = self.client.list_model_tables(
                    project_id,
                    limit=self.config.page_size,
                    offset=offset,
                    fields=fields,
                )
            except MicroStrategyAPIError as error:
                if error.status_code in _MODEL_TABLES_NON_RETRYABLE_STATUSES:
                    self._model_tables_non_retryable_projects.add(project_id)
                self.report.report_model_lineage_api_failure()
                self.report.warning(
                    title="MicroStrategy Model Lineage Unavailable",
                    message=(
                        "Logical table lineage requires model table access. "
                        "SQL-view physical warehouse lineage may still be emitted "
                        "when dashboard SQL-view APIs are available."
                    ),
                    context=f"project_id={project_id}",
                    exc=error,
                )
                return None

            tables = response.tables
            if tables is None:
                # A second request returns the same payload.
                self._model_tables_non_retryable_projects.add(project_id)
                # [] would let stale removal soft-delete the semantic model.
                self.report.failure(
                    title="Unrecognized model tables response shape",
                    message=(
                        "The model tables API returned a payload without a "
                        "'tables' list; model lineage and the semantic model are "
                        "skipped for this project."
                    ),
                    context=f"project_id={project_id}, offset={offset}",
                )
                return None
            total = response.total
            if not tables:
                if isinstance(total, int) and offset < total:
                    # A partial list would drop the missing tables' lineage
                    # and let stale removal soft-delete their semantic model.
                    self.report.failure(
                        title="MicroStrategy Model Tables Truncated",
                        message=(
                            "The model tables API returned an empty page before "
                            "the reported total; model lineage and the semantic "
                            "model are skipped for this project."
                        ),
                        context=f"project_id={project_id}, offset={offset}, total={total}",
                    )
                    return None
                break
            model_tables.extend(table for table in tables if isinstance(table, dict))
            offset += len(tables)
            # Large projects paginate thousands of model tables; log progress so
            # the lineage-index build does not look hung.
            logger.info(
                "Model tables progress: %d/%s tables (project=%s)",
                offset,
                total if isinstance(total, int) else "?",
                project_id,
            )
            if isinstance(total, int):
                if offset >= total:
                    break
            elif len(tables) < self.config.page_size:
                # Without a total, a short page is the only end-of-results signal.
                break

        self.report.report_model_tables_scanned(len(model_tables))
        return model_tables

    def build_project_model_lineage_index(
        self, lineage_context: "_LazyProjectLineage"
    ) -> Optional[ModelLineageIndex]:
        if not self.config.extract_lineage or not self.config.extract_model_lineage:
            return None
        # The unresolved warehouse was warned about when the contexts resolved;
        # with no platform there is nothing to resolve the tables against.
        if not lineage_context.contexts.supported:
            return None

        # Deferred until here (not called unconditionally by the caller) so the
        # fetch stays skipped when these flags are off, exactly as before.
        model_tables = lineage_context.model_tables
        if not model_tables:
            return None
        with self._borrow_graph() as graph:
            return self.lineage.model_lineage_index_from_tables(
                model_tables,
                lineage_context.table_context_resolver,
                graph=graph,
            )

    def _enrich_dashboard_dependencies(
        self,
        project_id: str,
        dashboard_object: MicroStrategyObject,
        dashboard: DashboardDefinition,
    ) -> bool:
        object_type = dashboard_object.type
        if not object_type:
            return True
        try:
            dependencies = self.client.get_object_dependencies(
                project_id=project_id,
                object_id=dashboard.id,
                object_type=object_type,
            )
        except MicroStrategyAPIError as error:
            self._note_failure(project_id, dashboard.id, error)
            self.report.warning(
                title="Failed to Fetch Dashboard Dependencies",
                message=(
                    "Skipping direct dashboard component metadata from metadata search."
                ),
                context=f"project_id={project_id}, dashboard_id={dashboard.id}",
                exc=error,
            )
            return False
        dashboard.dependencies = dependencies
        self.report.report_dashboard_dependencies_scanned(len(dependencies))
        return True

    def _enrich_metric_expressions(
        self,
        project_id: str,
        dashboard: DashboardDefinition,
    ) -> None:
        for dataset in dashboard.datasets:
            self._enrich_dataset_metric_expressions(project_id, dataset)

    def _enrich_dataset_metric_expressions(
        self,
        project_id: str,
        dataset: DatasetObject,
    ) -> None:
        for metric in _metric_items(dataset.available_objects):
            metric_id = str(metric.get("id") or "")
            if not metric_id:
                continue
            model = self._get_metric_model(project_id, metric_id)
            if not model:
                continue
            enrichment = _metric_expression_summary(model)
            fact_ids = self._metric_model_fact_ids(
                project_id,
                model,
                visited={metric_id.upper()},
            )
            if enrichment is None and not fact_ids:
                continue
            enrichment = enrichment or MetricEnrichment()
            enrichment.fact_ids = fact_ids
            dataset.metric_enrichments[metric_id.strip().upper()] = enrichment

    def _get_metric_model(
        self,
        project_id: str,
        metric_id: str,
    ) -> Dict[str, object]:
        model = self._metric_models.get_or_load(
            object_cache_key(project_id, metric_id),
            lambda: self._fetch_metric_model(project_id, metric_id),
        )
        return model if model is not None else {}

    def _cached_metric_model(
        self, project_id: str, metric_id: str
    ) -> Optional[Dict[str, object]]:
        model = self._metric_models.get(object_cache_key(project_id, metric_id))
        return None if isinstance(model, Unset) else model

    def _fetch_metric_model(
        self, project_id: str, metric_id: str
    ) -> Optional[Dict[str, object]]:
        # None marks a failed fetch. A 404 is reported when the project ends,
        # once it is known whether the id is a report-level derived metric.
        try:
            model = self.client.get_metric_model(project_id, metric_id)
        except MicroStrategyAPIError as error:
            if error.status_code == 404:
                with self._metric_model_lock:
                    self._metric_models_not_found[metric_id.upper()] = metric_id
                return None
            self._report_metric_model_failure(project_id, metric_id, error)
            return None
        self.report.report_metric_expression_scanned()
        return model

    def _note_embedded_metrics(
        self, definitions: Iterable[ReportDerivedMetric]
    ) -> None:
        # Every report or document derived metric, with or without an
        # expression: none has a standalone model, whichever path asks for it.
        with self._metric_model_lock:
            self._embedded_metric_ids.update(
                definition.id.upper() for definition in definitions
            )

    def _report_missing_metric_models(self, project_id: str) -> None:
        # Most report-level derived metrics have no standalone model object,
        # so their 404 is the normal answer, not a failure.
        with self._metric_model_lock:
            not_found = dict(self._metric_models_not_found)
            embedded = set(self._embedded_metric_ids)
            self._metric_models_not_found.clear()
            self._embedded_metric_ids.clear()
        for key, metric_id in not_found.items():
            if key in embedded:
                self.report.report_report_derived_metric_model_absent()
            else:
                self._report_metric_model_failure(project_id, metric_id, None)

    def _report_metric_model_failure(
        self,
        project_id: str,
        metric_id: str,
        error: Optional[MicroStrategyAPIError],
    ) -> None:
        # error is None for a deferred 404.
        status = error.status_code if error is not None else 404
        if error is not None:
            self._note_failure(project_id, metric_id, error)
        self.report.report_metric_expression_api_failure()
        self.report.report_failed_metric_model(f"{metric_id} (HTTP {status})")
        # Aggregated under one title (log=False avoids one line per metric) so
        # operators see that some metric models were skipped -- most often
        # because the metric lives in another project or the principal lacks
        # modeling access to it.
        self.report.warning(
            title="MicroStrategy metric model unavailable",
            message=(
                "Could not fetch a metric model, so expression metadata and "
                "fact-based lineage were skipped for it. The metric may belong "
                "to another project or the ingestion principal may lack "
                "modeling access."
            ),
            context=f"project={project_id}, metric={metric_id}",
            log=False,
        )
        logger.debug(
            "Failed to fetch MicroStrategy metric model %s",
            metric_id,
            exc_info=error,
        )

    def _metric_model_fact_ids(
        self,
        project_id: str,
        model: Dict[str, object],
        visited: Set[str],
    ) -> List[str]:
        fact_ids = set(metric_fact_ids_from_model(model))
        for nested_metric_id in metric_metric_ids_from_model(model):
            if nested_metric_id in visited:
                continue
            visited.add(nested_metric_id)
            nested_model = self._get_metric_model(project_id, nested_metric_id)
            if nested_model:
                fact_ids.update(
                    self._metric_model_fact_ids(
                        project_id,
                        nested_model,
                        visited,
                    )
                )
        return sorted(fact_ids)

    def _enrich_visualization_details(
        self,
        project_id: str,
        dashboard_object: MicroStrategyObject,
        dashboard: DashboardDefinition,
    ) -> bool:
        # False when an API failure or the execution limit left details out.
        if not dashboard.visualizations:
            return True
        if self._execution_limit_reached(project_id):
            _mark_details_unread(dashboard)
            return False
        try:
            instance_id = self._dashboard_instance(project_id, dashboard_object)
        except MicroStrategyAPIError as error:
            self.report.warning(
                title="Failed to Create Dashboard Instance",
                message=(
                    "Skipping runtime visualization detail extraction for dashboard "
                    "lineage."
                ),
                context=f"project_id={project_id}, dashboard_id={dashboard.id}",
                exc=error,
            )
            _mark_details_unread(dashboard)
            return False

        complete = True
        enriched = []
        # Prompts are answered at most once per dashboard instance.
        prompt_outcome: Optional[_PromptAnswerOutcome] = None
        for visualization in dashboard.visualizations:
            if not visualization.chapter_key or not visualization.native_key:
                enriched.append(visualization)
                continue
            fetch = self._fetch_visualization_answering_prompts(
                project_id,
                dashboard.id,
                instance_id,
                visualization.chapter_key,
                visualization.key,
                prompt_outcome,
            )
            prompt_outcome = fetch.prompt_outcome
            detail = fetch.detail
            if detail is None:
                assert fetch.error is not None
                if not self._visualization_prompt_blocked(
                    project_id, dashboard.id, visualization, fetch.error, prompt_outcome
                ):
                    self.report.warning(
                        title="Failed to Fetch Visualization Definition",
                        message=(
                            "Keeping visualization without runtime lineage enrichment."
                        ),
                        context=(
                            f"project_id={project_id}, dashboard_id={dashboard.id}, "
                            f"visualization_key={visualization.key}"
                        ),
                        exc=fetch.error,
                    )
                    complete = False
                enriched.append(_details_unread(visualization))
                continue

            try:
                enriched.append(
                    Visualization.model_validate(
                        {
                            **visualization.raw,
                            "chapterKey": visualization.chapter_key,
                            "pageKey": visualization.page_key,
                            "pageName": visualization.page_name,
                            "runtimeDefinition": detail,
                        }
                    )
                )
            except ValidationError as error:
                self.report.report_malformed_object(
                    f"visualization runtime detail key={visualization.key}"
                )
                self.report.warning(
                    title="Skipped malformed visualization runtime detail",
                    message=(
                        "Keeping the visualization without runtime lineage enrichment."
                    ),
                    context=(
                        f"project_id={project_id}, dashboard_id={dashboard.id}, "
                        f"visualization_key={visualization.key}"
                    ),
                    exc=error,
                )
                enriched.append(_details_unread(visualization))
                complete = False
        dashboard.visualizations = enriched
        return complete

    def _fetch_visualization_answering_prompts(
        self,
        project_id: str,
        dashboard_id: str,
        instance_id: str,
        chapter_key: str,
        visualization_key: str,
        prompt_outcome: Optional[_PromptAnswerOutcome],
    ) -> "_VisualizationFetch":
        """On a prompt refusal, answers the dashboard's prompts unless an
        earlier visualization already tried, then fetches once more. Reads after
        answering run the dashboard, so they are bounded like an execution."""
        answered = prompt_outcome == _PromptAnswerOutcome.ANSWERED
        try:
            return _VisualizationFetch(
                detail=self._fetch_visualization(
                    project_id,
                    dashboard_id,
                    instance_id,
                    chapter_key,
                    visualization_key,
                    executes=answered,
                ),
                prompt_outcome=prompt_outcome,
            )
        except MicroStrategyAPIError as error:
            if (
                error.status_code != _PROMPTED_SQL_VIEW_STATUS
                or prompt_outcome is not None
            ):
                return _VisualizationFetch(error=error, prompt_outcome=prompt_outcome)
            refusal = error
        prompt_outcome = self._answer_dashboard_prompts(
            project_id, dashboard_id, instance_id
        )
        if prompt_outcome != _PromptAnswerOutcome.ANSWERED:
            return _VisualizationFetch(error=refusal, prompt_outcome=prompt_outcome)
        try:
            return _VisualizationFetch(
                detail=self._fetch_visualization(
                    project_id,
                    dashboard_id,
                    instance_id,
                    chapter_key,
                    visualization_key,
                    executes=True,
                ),
                prompt_outcome=prompt_outcome,
            )
        except MicroStrategyAPIError as retry_error:
            return _VisualizationFetch(error=retry_error, prompt_outcome=prompt_outcome)

    def _fetch_visualization(
        self,
        project_id: str,
        dashboard_id: str,
        instance_id: str,
        chapter_key: str,
        visualization_key: str,
        executes: bool = False,
    ) -> Dict[str, object]:
        if not executes:
            return self.client.get_dossier_visualization(
                project_id=project_id,
                dossier_id=dashboard_id,
                instance_id=instance_id,
                chapter_key=chapter_key,
                visualization_key=visualization_key,
            )
        if self._execution_limit_reached(project_id):
            raise MicroStrategyAPIError(
                "Skipped after max_consecutive_execution_timeouts was reached"
            )
        try:
            detail = self.client.get_dossier_visualization(
                project_id=project_id,
                dossier_id=dashboard_id,
                instance_id=instance_id,
                chapter_key=chapter_key,
                visualization_key=visualization_key,
                executes=True,
            )
        except MicroStrategyAPIError as error:
            self._note_dashboard_execution(project_id, error)
            raise
        self._note_dashboard_execution(project_id, None)
        return detail

    def _visualization_prompt_blocked(
        self,
        project_id: str,
        dashboard_id: str,
        visualization: Visualization,
        error: MicroStrategyAPIError,
        prompt_outcome: Optional[_PromptAnswerOutcome],
    ) -> bool:
        """True when unanswered prompts, not a failure, kept the details out.
        Such a read ends the same way on every run, so it still counts as
        complete and an unchanged dashboard can be skipped."""
        if (
            error.status_code != _PROMPTED_SQL_VIEW_STATUS
            or prompt_outcome == _PromptAnswerOutcome.FAILED
        ):
            return False
        self.report.report_visualization_prompt_blocked()
        self.report.warning(
            title="Prompted Dashboard Visualization Not Read",
            message=(
                "The visualization needs its dashboard's prompts answered, so it "
                "is kept without runtime lineage enrichment. Enable "
                "answer_dashboard_prompts, or set dashboard_prompt_answers for "
                "required prompts without a default."
            ),
            context=(
                f"project_id={project_id}, dashboard_id={dashboard_id}, "
                f"visualization_key={visualization.key}"
            ),
            log=False,
        )
        return True

    def _answer_dashboard_prompts(
        self,
        project_id: str,
        dashboard_id: str,
        instance_id: str,
    ) -> _PromptAnswerOutcome:
        if not self.config.answer_dashboard_prompts:
            return _PromptAnswerOutcome.UNANSWERED
        if self._execution_limit_reached(project_id):
            return _PromptAnswerOutcome.FAILED
        context = f"project_id={project_id}, dashboard_id={dashboard_id}"
        try:
            prompts = self.client.get_document_instance_prompts(
                project_id, dashboard_id, instance_id
            )
            if not prompts:
                # The 406 says prompts are waiting, so an empty list is a
                # listing problem, not a dashboard without prompts.
                self.report.warning(
                    title="Failed to List Dashboard Prompts",
                    message=(
                        "The visualizations asked for prompts but none were "
                        "listed, so the dashboard is read again next run."
                    ),
                    context=context,
                )
                return _PromptAnswerOutcome.FAILED
            answers: List[Dict[str, object]] = []
            unanswerable: List[str] = []
            for prompt in prompts:
                answer = self._dashboard_prompt_answer(
                    project_id, dashboard_id, instance_id, prompt
                )
                if answer is not None:
                    answers.append(answer)
                elif prompt.required:
                    unanswerable.append(prompt.label())
                elif prompt.is_element_prompt():
                    answers.append(prompt.elements_answer_payload([]))
            if unanswerable:
                self.report.warning(
                    title="Dashboard Prompts Not Answered",
                    message=(
                        "A required prompt has no configured answer, default or "
                        "listed element, so the dashboard's visualizations are "
                        "not read."
                    ),
                    context=f"{context}, prompts={unanswerable}",
                )
                return _PromptAnswerOutcome.UNANSWERED
            try:
                self.client.answer_document_prompts(
                    project_id, dashboard_id, instance_id, answers
                )
            except MicroStrategyAPIError as error:
                # Answering the last prompt runs the dashboard, so a timeout
                # counts towards max_consecutive_execution_timeouts.
                self._note_dashboard_execution(project_id, error)
                raise
            self._note_dashboard_execution(project_id, None)
        except (MicroStrategyAPIError, ValidationError) as error:
            self.report.warning(
                title="Failed to Answer Dashboard Prompts",
                message="The dashboard's visualizations are read without details.",
                context=context,
                exc=error,
            )
            return _PromptAnswerOutcome.FAILED
        self.report.report_dashboard_prompts_answered()
        return _PromptAnswerOutcome.ANSWERED

    def _dashboard_prompt_answer(
        self,
        project_id: str,
        dashboard_id: str,
        instance_id: str,
        prompt: ReportPrompt,
    ) -> Optional[Dict[str, object]]:
        configured = next(
            (
                names
                for name_or_id, names in self.config.dashboard_prompt_answers.items()
                if prompt.matches(name_or_id)
            ),
            None,
        )
        if configured and prompt.is_element_prompt() and prompt.key:
            elements = self._prompt_elements_named(
                project_id, dashboard_id, instance_id, prompt.key, configured
            )
            if elements is not None:
                return prompt.elements_answer_payload(elements)
            self.report.warning(
                title="Configured Dashboard Prompt Answer Not Found",
                message="Not every configured element name is listed for the prompt.",
                context=(
                    f"project_id={project_id}, dashboard_id={dashboard_id}, "
                    f"prompt={prompt.label()}, answers={configured}"
                ),
            )
            return None
        if prompt.has_default():
            return dict(prompt.default_answer_payload())
        if prompt.required and prompt.is_element_prompt() and prompt.key:
            first = self.client.get_document_prompt_elements(
                project_id, dashboard_id, instance_id, prompt.key, offset=0, limit=1
            )
            if first:
                return prompt.elements_answer_payload(first[:1])
        return None

    def _prompt_elements_named(
        self,
        project_id: str,
        dashboard_id: str,
        instance_id: str,
        prompt_key: str,
        names: List[str],
    ) -> Optional[List[PromptElement]]:
        found: Dict[str, PromptElement] = {}
        seen_ids: Set[str] = set()
        offset = 0
        while len(found) < len(set(names)):
            page = self.client.get_document_prompt_elements(
                project_id,
                dashboard_id,
                instance_id,
                prompt_key,
                offset=offset,
                limit=self.config.page_size,
            )
            new_ids = {element.id for element in page} - seen_ids
            for element in page:
                if element.name in names and element.name not in found:
                    found[element.name] = element
            # A page with nothing new means the server ignored the offset.
            if len(page) < self.config.page_size or not new_ids:
                break
            seen_ids |= new_ids
            offset += len(page)
        if len(found) < len(set(names)):
            return None
        return [found[name] for name in dict.fromkeys(names)]

    def _fetch_dossier_sql_view_rows(
        self,
        project_id: str,
        dashboard_object: MicroStrategyObject,
        dashboard_id: str,
    ) -> Optional[List[Dict[str, object]]]:
        if self._execution_limit_reached(project_id):
            return None
        try:
            instance_id = self._dashboard_instance(project_id, dashboard_object)
        except MicroStrategyAPIError as error:
            self.report.report_warehouse_lineage_api_failure()
            self.report.warning(
                title="Failed to Create Dashboard Instance for Warehouse Lineage",
                message="Skipping SQL-view warehouse lineage for this dashboard.",
                context=f"project_id={project_id}, dashboard_id={dashboard_id}",
                exc=error,
            )
            return None

        try:
            sql_view_rows = self.client.get_dossier_datasets_sql(
                project_id=project_id,
                dossier_id=dashboard_id,
                instance_id=instance_id,
            )
        except MicroStrategyAPIError as error:
            self.report.report_warehouse_lineage_api_failure()
            self.report.warning(
                title="Failed to Fetch Dataset SQL View",
                message="Skipping source warehouse lineage for this dashboard.",
                context=f"project_id={project_id}, dashboard_id={dashboard_id}",
                exc=error,
            )
            return None

        self.report.report_warehouse_lineage_sql_views_scanned(len(sql_view_rows))
        return sql_view_rows

    def _enrich_warehouse_lineage(
        self,
        project_id: str,
        dashboard_object: MicroStrategyObject,
        dashboard: DashboardDefinition,
        context: Optional[WarehouseLineageContext],
    ) -> bool:
        # False when an API failure or the execution limit left lineage out.
        if not dashboard.datasets:
            return True
        if is_document_object(dashboard_object):
            if self.config.extract_document_dataset_sql_lineage:
                return self._enrich_document_warehouse_lineage(
                    project_id, dashboard, context
                )
            return True
        sql_view_rows = self._fetch_dossier_sql_view_rows(
            project_id, dashboard_object, dashboard.id
        )
        if sql_view_rows is None:
            return False
        entries = {
            normalize_object_id(dataset.id): self._report_dataset_entry(
                project_id, dataset.id
            )
            for dataset in dashboard.datasets
        }
        return self._attach_dataset_warehouse_upstreams(
            sql_view_rows, dashboard, context, entries, project_id
        )

    def _prefetch_report_sql(
        self,
        project_id: str,
        report_id: str,
        context: str,
    ) -> Optional["_ReportSqlOutcome"]:
        # None when the execution limit skipped the read; nothing is cached then.
        cache_key = object_cache_key(project_id, report_id)
        cached = self._report_sql_statements.get(cache_key)
        if not isinstance(cached, Unset):
            return cached
        if self._execution_limit_reached(project_id):
            return None
        loaded_live = False

        def load() -> _ReportSqlOutcome:
            nonlocal loaded_live
            loaded_live = True
            return self._report_sql_outcome(project_id, report_id, context=context)

        outcome = self._report_sql_statements.get_or_load(cache_key, load)
        active = self._prefetch_execution_slot.active
        if loaded_live and active is not None:
            active.record(outcome.execution)
        return outcome

    def _consume_report_sql(
        self, project_id: str, cache_key: str, fetched: "_ReportSqlOutcome"
    ) -> bool:
        # Whether an earlier consumer already used this report's SQL: workers
        # fill the cache in any order, so reuse and timeout streaks follow
        # consume order.
        with self._report_sql_lock:
            reused = cache_key in self._report_sql_consumed
            self._report_sql_consumed.add(cache_key)
        if not reused:
            self._record_execution_outcome(project_id, fetched.execution)
        return reused

    def _prefetch_document_warehouse_sql(
        self,
        project_id: str,
        dashboard: DashboardDefinition,
        context: Optional[WarehouseLineageContext],
    ) -> FrozenSet[str]:
        skipped_keys: Set[str] = set()
        for dataset in dashboard.datasets:
            dataset_object = self._dataset_object_info(project_id, dataset.id)
            subtype = (dataset_object.subtype or "").strip() if dataset_object else ""
            if subtype != MSTR_OBJECT_SUBTYPE_REPORT_GRID:
                continue
            if self._dataset_warehouse_context(project_id, dataset, context) is None:
                continue
            entry = self._report_dataset_entry(project_id, dataset.id)
            if entry is not None and entry.lineage_resolved:
                continue
            fetched = self._prefetch_report_sql(
                project_id,
                dataset.id,
                context=(
                    f"project_id={project_id}, document_id={dashboard.id}, "
                    f"dataset_id={dataset.id}"
                ),
            )
            if fetched is None:
                skipped_keys.add(object_cache_key(project_id, dataset.id))
        return frozenset(skipped_keys)

    def _enrich_document_warehouse_lineage(
        self,
        project_id: str,
        dashboard: DashboardDefinition,
        context: Optional[WarehouseLineageContext],
        *,
        skipped_keys: FrozenSet[str] = frozenset(),
    ) -> bool:
        """Warehouse lineage for a Report Services document's datasets. They
        are grid reports, so each one's SQL is read through its own report
        instance (the create / sqlView / delete sequence of
        extract_report_sql_lineage, one execution per distinct report per
        run) and attached to the document-scoped dataset. Cubes and datasets
        of unknown type have no report SQL view and are skipped and counted.
        False when a SQL view failed or the execution limit skipped one."""
        complete = True
        for dataset in dashboard.datasets:
            dataset_object = self._dataset_object_info(project_id, dataset.id)
            subtype = (dataset_object.subtype or "").strip() if dataset_object else ""
            if subtype != MSTR_OBJECT_SUBTYPE_REPORT_GRID:
                self.report.report_document_dataset_skipped_not_grid_report()
                logger.debug(
                    "Document dataset %s (subtype=%r) is not a grid report; "
                    "no report SQL view to read for document %s",
                    dataset.id,
                    subtype,
                    dashboard.id,
                )
                continue
            dataset_context = self._dataset_warehouse_context(
                project_id, dataset, context
            )
            if dataset_context is None:
                self.report.report_sql_view_row_without_context()
                continue
            if dataset_context.connection_unavailable:
                complete = False
            entry = self._report_dataset_entry(project_id, dataset.id)
            # A parsed SQL view means this report is not executed again.
            if entry is not None and entry.lineage_resolved:
                self.report.report_document_dataset_sql_view_reused()
                continue
            cache_key = object_cache_key(project_id, dataset.id)
            if cache_key in skipped_keys:
                complete = False
                continue
            fetched = self._prefetch_report_sql(
                project_id,
                dataset.id,
                context=(
                    f"project_id={project_id}, document_id={dashboard.id}, "
                    f"dataset_id={dataset.id}"
                ),
            )
            if fetched is None:
                complete = False
                continue
            sql_statement = fetched.sql
            if self._consume_report_sql(project_id, cache_key, fetched):
                # Dataset URNs are document-scoped but the report's SQL is
                # not, so a report shared by many documents is read once and
                # its lineage attached to each; a remembered failure is not
                # retried and not counted again.
                self.report.report_document_dataset_sql_view_reused()
            elif sql_statement is None and not fetched.skipped_by_design:
                self.report.report_document_dataset_sql_view_failure()
            if sql_statement is None and not fetched.skipped_by_design:
                complete = False
            if not sql_statement:
                continue
            self.report.report_document_dataset_sql_view_scanned()
            self.report.report_warehouse_lineage_sql_views_scanned(1)
            lineage = self._attach_sql_view_lineage(
                sql_statement, dataset, dataset_context, entry
            )
            if lineage.upstream_urns:
                self.report.report_document_dataset_sql_view_parsed()
        return complete

    def _dataset_warehouse_context(
        self,
        project_id: str,
        dataset: DatasetObject,
        context: Optional[WarehouseLineageContext],
    ) -> Optional[WarehouseLineageContext]:
        """The dataset's own source warehouse when its definition names one,
        else the project-level context. A named warehouse that does not map
        to a platform gives None: the project's warehouse may be a different
        platform and database, and its URNs would not be this dataset's."""
        reference = dataset.source_warehouse
        if reference:
            # The project's entry carries the connection a dataset reference
            # can omit; model tables resolve through it, so must SQL views.
            datasource = matching_datasource(
                reference.id, reference.name, self._project_datasources
            )
            return self.datasource_warehouse_context(
                project_id, datasource or reference
            )
        return context

    def _attach_dataset_warehouse_upstreams(
        self,
        sql_view_rows: List[Dict[str, object]],
        dashboard: DashboardDefinition,
        context: Optional[WarehouseLineageContext],
        entries: Mapping[str, Optional["_ReportDatasetEntry"]],
        project_id: str,
    ) -> bool:
        # False when a connection lookup failed, leaving a context without its schema.
        complete = True
        dataset_by_id = {
            normalize_object_id(dataset.id): dataset for dataset in dashboard.datasets
        }
        dataset_by_name = {
            dataset.name.strip().lower(): dataset for dataset in dashboard.datasets
        }
        for row in sql_view_rows:
            dataset = None
            dataset_key = sql_view_dataset_key(row)
            if dataset_key:
                dataset = dataset_by_id.get(normalize_object_id(dataset_key))
            if dataset is None:
                dataset_name = sql_view_dataset_name(row)
                if dataset_name:
                    dataset = dataset_by_name.get(dataset_name.strip().lower())
            if dataset is None:
                self.report.report_sql_view_row_unmatched()
                logger.debug(
                    "SQL-view row could not be matched to a dashboard dataset: "
                    "key=%s, name=%s",
                    dataset_key,
                    sql_view_dataset_name(row),
                )
                continue

            dataset_context = self._dataset_warehouse_context(
                project_id, dataset, context
            )
            if dataset_context is None:
                self.report.report_sql_view_row_without_context()
                continue
            if dataset_context.connection_unavailable:
                complete = False

            sql_statement = sql_statement_from_sql_view_entry(row)
            if not sql_statement.strip():
                self.report.report_sql_view_without_statement()
                continue

            self._attach_sql_view_lineage(
                sql_statement,
                dataset,
                dataset_context,
                entries.get(normalize_object_id(dataset.id)),
            )
        return complete

    def _attach_sql_view_lineage(
        self,
        sql_statement: str,
        dataset: DatasetObject,
        context: WarehouseLineageContext,
        entry: Optional["_ReportDatasetEntry"],
    ) -> SqlViewLineage:
        # Callers are already gated by extract_report_sql_lineage /
        # extract_warehouse_lineage. A single parse yields both the table-level
        # upstreams and the column-level edges on top of them.
        if entry is not None and entry.lineage_resolved:
            return SqlViewLineage(
                upstream_urns=list(dataset.warehouse_upstream_urns),
                field_upstreams=dict(dataset.field_warehouse_upstreams),
            )
        result = self.lineage.warehouse_lineage_from_sql(
            sql_statement,
            context,
            self.mapper.dataset_field_paths(dataset),
            graph=self.ctx.graph,
            label=f"{dataset.name} ({dataset.id})",
        )
        if result.upstream_urns:
            dataset.warehouse_upstream_urns = result.upstream_urns
            # Replaces model-only edges from an earlier pass that had no SQL; the
            # model is attached again afterwards, narrowed to these tables.
            dataset.field_warehouse_upstreams = result.field_upstreams
            if entry is not None:
                with self._cache_lock:
                    entry.lineage_resolved = True
        return result

    def _enrich_report_sql_lineage(
        self,
        project_id: str,
        report_object: MicroStrategyObject,
        dataset: DatasetObject,
        context: Optional[WarehouseLineageContext],
        entry: Optional["_ReportDatasetEntry"],
        lineage_context: Optional["_LazyProjectLineage"] = None,
    ) -> bool:
        # False when the SQL view failed, the execution limit skipped it, or
        # the connection's details could not be read.
        connection_read = context is None or not context.connection_unavailable
        if entry is not None and entry.lineage_resolved:
            # A dashboard already settled this report's lineage.
            return connection_read
        fetched = self._prefetch_report_sql(
            project_id,
            report_object.id,
            context=f"project_id={project_id}, report_id={report_object.id}",
        )
        if fetched is None:
            return False
        self._consume_report_sql(
            project_id, object_cache_key(project_id, report_object.id), fetched
        )
        if fetched.sql is None:
            return fetched.skipped_by_design
        if not fetched.sql:
            return connection_read
        if context is None and lineage_context is not None:
            context = lineage_context.context_for_sql_tables(fetched.sql)
        if context is None:
            self.report.report_report_sql_connection_unresolved()
            return True

        self.report.report_warehouse_lineage_sql_views_scanned(1)
        self._attach_sql_view_lineage(fetched.sql, dataset, context, entry)
        return not context.connection_unavailable

    def _report_sql_outcome(
        self,
        project_id: str,
        report_id: str,
        context: str,
    ) -> "_ReportSqlOutcome":
        """One report's SQL, read through a report execution instance that is
        deleted again afterwards. sql is None when the instance could not be
        created or its SQL view not read (counted in report_sql_view_api_failures
        and warned with `context`); otherwise the statement, empty (and counted
        in sql_views_without_statement) when the view carried none. The
        instance creation is the call that may execute the report, and its
        outcome counts towards max_consecutive_execution_timeouts when first
        consumed. Callers memoize the result in _report_sql_statements."""
        try:
            instance_id = self.client.create_report_instance(project_id, report_id)
        except MicroStrategyAPIError as error:
            self.report.report_report_sql_view_api_failure()
            self.report.warning(
                title="Failed to Create Report Instance for Warehouse Lineage",
                message="Skipping SQL-view warehouse lineage for this report.",
                context=context,
                exc=error,
            )
            return _ReportSqlOutcome(execution=_execution_outcome(error))

        try:
            sql_view = self._report_sql_view_answering_prompts(
                project_id, report_id, instance_id, context
            )
            if isinstance(sql_view, _ReportSqlOutcome):
                return sql_view
        except (MicroStrategyAPIError, ValidationError) as error:
            # ValidationError: a response body that does not fit SqlView.
            self.report.report_report_sql_view_api_failure()
            self.report.warning(
                title="Failed to Fetch Report SQL View",
                message="Skipping source warehouse lineage for this report.",
                context=context,
                exc=error,
            )
            return _ReportSqlOutcome(execution=ExecutionOutcome.SUCCEEDED)
        finally:
            self._delete_report_instance(project_id, report_id, instance_id)

        sql_statement = sql_view.get_statement()
        self.report.report_sql_view_fetched()
        if not sql_statement:
            self.report.report_sql_view_without_statement()
        return _ReportSqlOutcome(
            sql=sql_statement,
            execution=ExecutionOutcome.SUCCEEDED,
        )

    def _report_sql_view_answering_prompts(
        self,
        project_id: str,
        report_id: str,
        instance_id: str,
        context: str,
    ) -> Union[SqlView, "_ReportSqlOutcome"]:
        """An outcome without SQL when a prompted report is skipped or its
        answers fail (counted and warned here); other failures raise."""
        try:
            return self.client.get_report_sql_view(
                project_id=project_id,
                report_id=report_id,
                instance_id=instance_id,
            )
        except MicroStrategyAPIError as error:
            if error.status_code != _PROMPTED_SQL_VIEW_STATUS:
                raise
            refused = error
        self.report.report_prompted_report_sql_view()
        if not self.config.answer_report_prompts_with_defaults:
            self.report.warning(
                title="Prompted Report Skipped for Warehouse Lineage",
                message=(
                    "The report's SQL view needs its prompts answered; enable "
                    "answer_report_prompts_with_defaults to answer them with "
                    "their defaults."
                ),
                context=context,
                exc=refused,
            )
            return _ReportSqlOutcome(skipped_by_design=True)
        try:
            prompts = self.client.get_report_instance_prompts(
                project_id, report_id, instance_id
            )
        except (MicroStrategyAPIError, ValidationError) as error:
            self.report.report_report_sql_view_api_failure()
            self.report.warning(
                title="Failed to List Report Prompts",
                message="Skipping source warehouse lineage for this report.",
                context=context,
                exc=error,
            )
            # The instance stops at its prompts, so nothing was executed.
            return _ReportSqlOutcome()
        if not prompts:
            # The 406 says prompts are waiting, so an empty list is a listing
            # this connector could not read; the next run tries again.
            self.report.report_report_sql_view_api_failure()
            self.report.warning(
                title="Failed to List Report Prompts",
                message=(
                    "The SQL view asked for prompts but none were listed. "
                    "Skipping source warehouse lineage for this report."
                ),
                context=context,
            )
            return _ReportSqlOutcome()
        unanswerable = [
            prompt.label()
            for prompt in prompts
            if prompt.required and not prompt.has_default()
        ]
        # Only prompts with a default are answered; optional ones without a
        # default are left out of the answer.
        defaulted = [prompt for prompt in prompts if prompt.has_default()]
        if unanswerable:
            return self._prompted_report_without_defaults(
                context, "a required prompt has no default answer", unanswerable
            )
        if not defaulted:
            return self._prompted_report_without_defaults(
                context,
                "none of its prompts has a default answer",
                [prompt.label() for prompt in prompts],
            )
        try:
            self.client.answer_report_prompts_with_defaults(
                project_id, report_id, instance_id, defaulted
            )
        except MicroStrategyAPIError as error:
            self.report.report_report_sql_view_api_failure()
            self.report.warning(
                title="Failed to Answer Report Prompts",
                message="Skipping source warehouse lineage for this report.",
                context=context,
                exc=error,
            )
            # The instance stops at its prompts, so answering them is the
            # call that executes the report.
            return _ReportSqlOutcome(execution=_execution_outcome(error))
        self.report.report_prompted_report_answered()
        try:
            return self.client.get_report_sql_view(
                project_id=project_id,
                report_id=report_id,
                instance_id=instance_id,
            )
        except MicroStrategyAPIError as error:
            if error.status_code != _PROMPTED_SQL_VIEW_STATUS:
                # The answer ran the report; the caller handles a failed SQL
                # view read after that like any other.
                raise
            self.report.report_prompted_report_still_prompted()
            self.report.warning(
                title="Prompted Report Still Prompted After Answering",
                message=(
                    "Skipping warehouse lineage for this report: its SQL "
                    "view still asks for prompts after their defaults "
                    "were answered."
                ),
                context=context,
            )
            return _ReportSqlOutcome(
                execution=ExecutionOutcome.SUCCEEDED, skipped_by_design=True
            )

    def _prompted_report_without_defaults(
        self, context: str, reason: str, prompts: List[str]
    ) -> "_ReportSqlOutcome":
        self.report.report_prompted_report_without_defaults()
        self.report.warning(
            title="Prompted Report Has No Default Answers",
            message=f"Skipping warehouse lineage for this report: {reason}.",
            context=f"{context}, prompts={prompts}",
        )
        return _ReportSqlOutcome(skipped_by_design=True)

    def _dashboard_instance(
        self,
        project_id: str,
        dashboard_object: MicroStrategyObject,
    ) -> str:
        """The dashboard's one instance, created on first use. Visualization
        details and SQL-view lineage both read from an instance, and creating
        one executes the dashboard, so they share it; a failed creation is
        remembered and re-raised rather than retried, so a dashboard that
        timed out once is not executed (and waited on) a second time."""
        # Only the worker reading this dashboard uses its instance, so the
        # lock guards the shared map, not a concurrent creation.
        with self._execution_lock:
            cached = self._dashboard_instances.get(dashboard_object.id)
        if isinstance(cached, MicroStrategyAPIError):
            raise cached
        if cached is not None:
            self.report.report_dashboard_instance_reused()
            return cached
        try:
            instance_id = self._create_dashboard_instance(
                project_id, dashboard_object, dashboard_object.id
            )
        except MicroStrategyAPIError as error:
            with self._execution_lock:
                self._dashboard_instances[dashboard_object.id] = error
            self._note_dashboard_execution(project_id, error)
            raise
        with self._execution_lock:
            self._dashboard_instances[dashboard_object.id] = instance_id
        self._note_dashboard_execution(project_id, None)
        return instance_id

    def _note_dashboard_execution(
        self,
        project_id: str,
        error: Optional[MicroStrategyAPIError],
    ) -> None:
        outcome = _execution_outcome(error)
        active = self._prefetch_execution_slot.active
        if active is not None:
            active.record(outcome, is_dashboard=True)
            return
        self._record_execution_outcome(project_id, outcome)

    def _release_dashboard_instance(
        self,
        project_id: str,
        dashboard_object: MicroStrategyObject,
    ) -> None:
        with self._execution_lock:
            cached = self._dashboard_instances.pop(dashboard_object.id, None)
        if isinstance(cached, str):
            self._delete_dashboard_instance(
                project_id, dashboard_object, dashboard_object.id, cached
            )

    def _execution_limit_reached(self, project_id: str) -> bool:
        """True once max_consecutive_execution_timeouts tripped for the
        project; the caller then skips its execution and counts the skip."""
        with self._execution_lock:
            limited = project_id in self._execution_limited_projects
        active = self._prefetch_execution_slot.active
        if not limited and active is not None:
            limited = active.limit_reached(
                self.config.max_consecutive_execution_timeouts
            )
        if not limited:
            return False
        self.report.report_execution_skipped_after_timeouts()
        return True

    def _record_execution_outcomes(
        self, project_id: str, outcomes: List[ExecutionOutcome]
    ) -> None:
        for outcome in outcomes:
            self._record_execution_outcome(project_id, outcome)

    def _record_execution_outcome(
        self,
        project_id: str,
        outcome: Optional[ExecutionOutcome],
    ) -> None:
        """Track consecutive execution timeouts per project in consume order.
        A success resets the streak; fast 4xx/5xx failures cost no wait and
        neither count nor reset."""
        if outcome is None:
            return
        with self._execution_lock:
            if outcome == ExecutionOutcome.SUCCEEDED:
                self._consecutive_execution_timeouts[project_id] = 0
                return
            self.report.report_execution_timeout()
            count = self._consecutive_execution_timeouts.get(project_id, 0) + 1
            self._consecutive_execution_timeouts[project_id] = count
            limit = self.config.max_consecutive_execution_timeouts
            if not limit or count < limit:
                return
            if project_id in self._execution_limited_projects:
                return
            self._execution_limited_projects.add(project_id)
        self.report.report_execution_timeout_limit_reached(project_id)
        self.report.warning(
            title="Stopped executing content after repeated timeouts",
            message=(
                "Instance creation timed out max_consecutive_execution_timeouts "
                "times in a row, so the rest of this project's dashboards and "
                "reports are ingested without visualization runtime details or "
                "SQL-view warehouse lineage."
            ),
            context=f"project_id={project_id}, consecutive_timeouts={count}",
        )

    def _create_dashboard_instance(
        self,
        project_id: str,
        dashboard_object: MicroStrategyObject,
        dashboard_id: str,
    ) -> str:
        # On the subtype alone, not is_document_object: a dossier is a document
        # underneath, so the document instance endpoint serves both kinds and
        # is the one the connector has always used for dossiers, which share
        # the subtype; the dossier endpoint remains for the other type-55
        # subtypes. The instance cleanup below mirrors this choice.
        if dashboard_object.subtype == MSTR_OBJECT_SUBTYPE_DOCUMENT:
            return self.client.create_document_instance(project_id, dashboard_id)
        return self.client.create_dossier_instance(project_id, dashboard_id)

    def _delete_dashboard_instance(
        self,
        project_id: str,
        dashboard_object: MicroStrategyObject,
        dashboard_id: str,
        instance_id: str,
    ) -> None:
        try:
            deleted = self.client.delete_dossier_instance(
                project_id,
                dashboard_id,
                instance_id,
            )
            if deleted or dashboard_object.subtype != MSTR_OBJECT_SUBTYPE_DOCUMENT:
                return
            self.client.delete_document_instance(project_id, dashboard_id, instance_id)
        except MicroStrategyAPIError as error:
            self._record_instance_cleanup_failure(
                "dashboard instance", project_id, instance_id, error
            )

    def _delete_report_instance(
        self,
        project_id: str,
        report_id: str,
        instance_id: str,
    ) -> None:
        try:
            self.client.delete_report_instance(project_id, report_id, instance_id)
        except MicroStrategyAPIError as error:
            self._record_instance_cleanup_failure(
                "report instance", project_id, instance_id, error
            )

    def _delete_model_report_instance(
        self,
        project_id: str,
        report_id: str,
        instance_id: str,
    ) -> None:
        try:
            self.client.delete_model_report_instance(project_id, report_id, instance_id)
        except MicroStrategyAPIError as error:
            self._record_instance_cleanup_failure(
                "Modeling report instance", project_id, instance_id, error
            )

    def _record_instance_cleanup_failure(
        self, kind: str, project_id: str, instance_id: str, error: Exception
    ) -> None:
        # A leaked instance holds server resources and counts towards the
        # user's instance limits, so it belongs in the report.
        self.report.report_instance_cleanup_failure()
        self.report.warning(
            title="MicroStrategy instance not deleted",
            message="An execution instance could not be deleted after use.",
            context=f"project_id={project_id}, kind={kind}, instance_id={instance_id}",
            exc=error,
            log=False,
        )

    def _linked_report_object(
        self, project_id: str, report_id: str
    ) -> Optional[MicroStrategyObject]:
        return self._report_object(
            project_id,
            report_id,
            ReportObjectLookupKind.LINKED_REPORT,
            lambda: self._fetch_linked_report_object(project_id, report_id),
        )

    def _linked_report_refused(self, project_id: str, report_id: str) -> bool:
        # A refusal repeats every run, so like a 403 elsewhere it is not a gap
        # in this read; only failures that may pass keep the last read.
        return (
            object_cache_key(project_id, report_id) in self._refused_linked_report_keys
        )

    def _report_object(
        self,
        project_id: str,
        object_id: str,
        kind: ReportObjectLookupKind,
        fetch: Callable[[], Optional[MicroStrategyObject]],
    ) -> Optional[MicroStrategyObject]:
        cache_key = object_cache_key(project_id, object_id)
        lookup = self._type3_objects.get_or_load(
            cache_key, lambda: _ReportObjectLookup.from_fetch(kind, fetch())
        )
        if lookup.report_object is not None or kind in lookup.failed_kinds:
            return lookup.report_object
        # The other lookup kind failed. This one warns differently, so it
        # tries on its own rather than reusing that failure, keyed by kind so
        # concurrent callers of this kind still fetch (and warn) once.
        retried = self._type3_objects.get_or_load(
            f"{cache_key}:{kind.value}",
            lambda: _ReportObjectLookup.from_fetch(kind, fetch()),
        )
        self._type3_objects.put(cache_key, retried.merged_with(lookup))
        return retried.report_object

    def _fetch_linked_report_object(
        self, project_id: str, report_id: str
    ) -> Optional[MicroStrategyObject]:
        report_object: Optional[MicroStrategyObject] = None
        try:
            report_object = self.client.get_report_object(project_id, report_id)
        except MicroStrategyAuthError:
            raise
        except Exception as error:
            if _is_refusal(error):
                self._refused_linked_report_keys.add(
                    object_cache_key(project_id, report_id)
                )
            self.report.warning(
                title="Failed to Fetch Linked Report",
                message=(
                    "Skipping a dashboard-linked report whose object info "
                    "could not be fetched."
                ),
                context=f"project_id={project_id}, report_id={report_id}",
                exc=error,
            )
        return report_object

    def _report_left_out(
        self, project: Project, report_object: MicroStrategyObject
    ) -> bool:
        """Whether the report pass will skip this report for its folder path
        or for being personal content. Mirrors _skip_by_folder_path and
        _skip_personal_object without reporting, which the report pass does."""
        if self._is_personal_object(project.id, report_object):
            return True
        pattern = self.config.folder_path_pattern
        if _is_default_pattern(pattern):
            return False
        folder_path = self.mapper.folder_path(
            project.name, report_object, self._predefined_folders(project.id)
        )
        return folder_path is None or not pattern.allowed(folder_path)

    def _dashboard_report_chart_urns(
        self,
        project: Project,
        dashboard: DashboardDefinition,
        checkpoint: Optional[CheckpointDraft] = None,
    ) -> List[str]:
        if not self.config.extract_reports or self.config.per_report:
            # No Report chart: the dashboard's visualizations link the dataset.
            return []
        project_id = project.id
        # Personal and folder-path exclusion need the report's ancestry, which
        # the dependency lacks; without it a dashboard would list charts the
        # report pass never emits.
        check_ancestry = not self.config.include_personal_folders or not (
            _is_default_pattern(self.config.folder_path_pattern)
        )
        report_urns: List[str] = []
        seen: Set[str] = set()
        for dependency in dashboard.dependencies:
            if not _is_report_dependency(dependency):
                continue
            if not self.config.report_pattern.allowed(dependency.name):
                continue
            if check_ancestry:
                report_object = self._linked_report_object(project_id, dependency.id)
                if report_object is None:
                    # A lookup that may pass next run left the chart link out
                    # of this read, so the read must not be kept as complete.
                    if not self._linked_report_refused(project_id, dependency.id):
                        _mark_incomplete(checkpoint)
                    continue
                if self._report_left_out(project, report_object):
                    continue
            report_urn = self.mapper.report_urn(project_id, dependency.id)
            if report_urn in seen:
                continue
            seen.add(report_urn)
            report_urns.append(report_urn)
        return report_urns

    def _process_dashboard(
        self,
        project_id: str,
        dashboard_object: MicroStrategyObject,
        dashboard: DashboardDefinition,
        parent_key: ProjectKey,
        extra_chart_urns: Sequence[str] = (),
        predefined_folders: Optional[PredefinedFolderResolution] = None,
        checkpoint: Optional[CheckpointDraft] = None,
    ) -> Iterable[MetadataWorkUnit]:
        for dataset in dashboard.datasets:
            self._note_dataset_references(dataset, checkpoint)
        if self.config.extract_cubes and not self.config.per_report:
            for dataset in dashboard.datasets:
                # A dataset is its own catalog object (report or cube) with its
                # own folder, which is usually not the dossier's folder.
                dataset_object = self._dataset_object_info(project_id, dataset.id)
                dataset_parent_key = yield from self._dataset_folder_workunits(
                    project_id,
                    dataset_object,
                    parent_key,
                    predefined_folders,
                    checkpoint,
                )
                self._attach_cube_sql_lineage(
                    project_id, dataset, dataset_object, checkpoint=checkpoint
                )
                yield from self.mapper.gen_dataset_workunits(
                    project_id,
                    dashboard,
                    dataset,
                    dataset_parent_key,
                    dataset_object=dataset_object,
                )

        chart_inputs: Dict[str, List[str]] = {}
        if self.config.extract_charts:
            for visualization in dashboard.visualizations:
                inputs = self.mapper.chart_inputs(project_id, dashboard, visualization)
                chart_inputs[visualization.key] = inputs
                yield from self.mapper.gen_chart_workunits(
                    project_id, dashboard, visualization, parent_key, inputs=inputs
                )

        yield from self.mapper.gen_dashboard_workunits(
            project_id,
            dashboard_object,
            dashboard,
            parent_key,
            extra_chart_urns=extra_chart_urns,
            fingerprint=checkpoint.fingerprint if checkpoint is not None else None,
            chart_inputs=chart_inputs if self.config.extract_charts else None,
        )

    def get_report(self) -> SourceReport:
        return self.report


class _ProjectChangeState(BaseModel):
    """What skip_unchanged_objects tracks within one project, keyed by
    normalized object id; filled in place while the project is processed."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    fingerprinter: Optional[ProjectFingerprinter] = None
    candidates: Dict[str, MicroStrategyObject] = Field(default_factory=dict)
    # Candidate id -> its position in the search results.
    search_order: Dict[str, int] = Field(default_factory=dict)
    read_dashboards: Set[str] = Field(default_factory=set)
    dashboard_fingerprints: Dict[str, str] = Field(default_factory=dict)
    failed_dashboards: Set[str] = Field(default_factory=set)
    failed_reports: Set[str] = Field(default_factory=set)
    report_plan: Optional[ReportDatasetPlan] = None
    # The project's metrics by normalized id, searched once on first use.
    metrics: Optional[Dict[str, MicroStrategyObject]] = None
    metric_search_failed: bool = False
    # Linked reports whose lookup failed: their last read stays.
    unread_linked_reports: Set[str] = Field(default_factory=set)
    # Reports whose definition read failed, so the cube they read is unknown.
    unread_report_definitions: Set[str] = Field(default_factory=set)


class _ReportDatasetKey(BaseModel):
    model_config = ConfigDict(frozen=True)

    project_id: str
    report_id: str


class _ReportDatasetEntry(BaseModel):
    dataset: DatasetObject
    first_dashboard_object: Optional[MicroStrategyObject] = None
    dashboard_ids: List[str] = Field(default_factory=list)
    report_object: Optional[MicroStrategyObject] = None
    report_definition: Optional[ReportDefinition] = None
    lineage_resolved: bool = False
    referenced_by_dashboard: bool = False
    # A cube a view report reads, emitted even when no dashboard embeds it.
    referenced_by_report: bool = False
    # The view reports that registered this cube in this run.
    reader_report_ids: Set[str] = Field(default_factory=set)
    # Every dashboard that read this dataset, including ones that then failed.
    bound_dashboard_ids: Set[str] = Field(default_factory=set)
    # An API failure left part of this run's read out.
    incomplete: bool = False
    # The report definition was not read, so the metrics it uses are unknown.
    references_unknown: bool = False
    # A transient failure left this cube's schema out; a later reader retries.
    cube_definition_retryable: bool = False

    @property
    def from_report_pass(self) -> bool:
        return self.report_object is not None

    def add_dashboard(self, dashboard_object: MicroStrategyObject) -> bool:
        """Records a dashboard that uses the report. True when another dashboard
        already did, so this one is a repeat sighting of the same report."""
        if dashboard_object.id in self.dashboard_ids:
            return False
        repeat = bool(self.dashboard_ids)
        if not repeat:
            self.first_dashboard_object = dashboard_object
        self.dashboard_ids.append(dashboard_object.id)
        return repeat


def _report_dataset_key(project_id: str, dataset_id: str) -> _ReportDatasetKey:
    return _ReportDatasetKey(
        project_id=project_id, report_id=normalize_object_id(dataset_id)
    )


class _ReportObjectLookup(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    report_object: Optional[MicroStrategyObject] = None
    failed_kinds: FrozenSet[ReportObjectLookupKind] = frozenset()

    @classmethod
    def from_fetch(
        cls,
        kind: ReportObjectLookupKind,
        report_object: Optional[MicroStrategyObject],
    ) -> "_ReportObjectLookup":
        if report_object is not None:
            return cls(report_object=report_object)
        return cls(failed_kinds=frozenset({kind}))

    def merged_with(self, earlier: "_ReportObjectLookup") -> "_ReportObjectLookup":
        if self.report_object is not None:
            return self
        return _ReportObjectLookup(
            failed_kinds=self.failed_kinds | earlier.failed_kinds
        )


class _ReportSqlOutcome(BaseModel):
    """A report's SQL read; sql is None when the read failed, so the failure is
    remembered rather than retried."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    sql: Optional[str] = None
    execution: Optional[ExecutionOutcome] = None
    # A prompted report skipped by design (prompt answering off, or a required
    # prompt without a default): it will not change until the recipe or the
    # report does, so the read counts as complete.
    skipped_by_design: bool = False


class _LazyProjectLineage:
    """Per-project lineage context resolved on first use: the datasource lookup and
    model-tables pagination cost API calls, so they are deferred until a dashboard or
    report survives filtering, then cached for the project."""

    def __init__(
        self,
        source: MicroStrategySource,
        project_id: str,
        source_warehouses: List[Datasource],
    ):
        self._source = source
        self._project_id = project_id
        self._source_warehouses = source_warehouses
        self._lock = threading.RLock()
        self._contexts: Optional[ProjectWarehouseContexts] = None
        self._index: Optional[ModelLineageIndex] = None
        self._index_resolved = False
        self._model_tables: Optional[List[Dict[str, object]]] = None
        self._model_tables_resolved = False
        self._context_by_datasource_id: Dict[
            str, Optional[WarehouseLineageContext]
        ] = {}
        self._warned_unresolved_table = False
        # Logical table ids already counted: the cached table list is read by
        # both the lineage index and the semantic model, and refetched on retry.
        self._counted_tables: Set[str] = set()
        self._table_connection_unavailable = False
        self._lookup_failed = False
        self._warned_unresolved_table = False

    def _resolve(self, part: str, fetch: Callable[[], _T]) -> Optional[_T]:
        """Run a project-level lookup once. An unexpected error is reported
        against the project, not the dashboard that happened to trigger it,
        and every later consumer gets None rather than retrying."""
        try:
            return fetch()
        except (MicroStrategyAuthError, ConfigurationError):
            raise
        except Exception as error:
            self._lookup_failed = True
            self._source.report.warning(
                title="Project lineage context unavailable",
                message=(
                    "A project-level lineage lookup failed, so this project's "
                    "dashboards and reports are emitted without it."
                ),
                context=f"project_id={self._project_id}, lookup={part}",
                exc=error,
            )
            return None

    @property
    def source_warehouses(self) -> List[Datasource]:
        return self._source_warehouses

    @property
    def contexts(self) -> ProjectWarehouseContexts:
        # Resolved once even on failure (functools.cached_property would retry).
        with self._lock:
            if self._contexts is None:
                self._contexts = self._resolve(
                    MicroStrategyLineageLookup.WAREHOUSE_CONTEXT,
                    self._resolve_contexts,
                ) or project_warehouse_contexts([])
            return self._contexts

    def _resolve_contexts(self) -> ProjectWarehouseContexts:
        if not self._source.warehouse_lineage_enabled():
            return project_warehouse_contexts([])
        contexts = project_warehouse_contexts(
            self._datasource_context(datasource)
            for datasource in self._source_warehouses
        )
        if contexts.single is None:
            self._source.warn_unresolved_project_warehouse(
                self._project_id, self._source_warehouses, contexts
            )
        return contexts

    def _datasource_context(
        self, datasource: Datasource
    ) -> Optional[WarehouseLineageContext]:
        key = normalize_object_id(datasource.id)
        with self._lock:
            if key not in self._context_by_datasource_id:
                self._context_by_datasource_id[key] = (
                    self._source.datasource_warehouse_context(
                        self._project_id, datasource
                    )
                )
            return self._context_by_datasource_id[key]

    @property
    def warehouse_context(self) -> Optional[WarehouseLineageContext]:
        return self.contexts.single

    def context_for_sql_tables(self, sql: str) -> Optional[WarehouseLineageContext]:
        """The connection an engine-generated SQL view runs on: the project's
        only warehouse, or the one datasource every model table it reads uses.
        None when the tables name no datasource or several."""
        single = self.contexts.single
        if single is not None:
            return single
        if not (
            self.contexts.has_several and self._source.config.extract_model_lineage
        ):
            return None
        tables = self.model_tables
        if not tables:
            return None
        candidates: List[
            Tuple[
                Dict[str, object],
                Optional[Datasource],
                Optional[WarehouseLineageContext],
            ]
        ] = []
        for table in tables:
            datasource = datasource_for_model_table(table, self._source_warehouses)
            context = self._datasource_context(datasource) if datasource else None
            candidates.append((table, datasource, context))
        # Parse in each candidate connection's dialect, so bracket or backtick
        # quoting only its own platform understands still finds its tables.
        platforms = {context.platform for _, _, context in candidates if context}
        read_indexes: Set[int] = set()
        parsed_any = False
        for platform in sorted(platforms):
            sql_tables = sql_source_tables(sql, platform)
            if sql_tables is None:
                continue
            parsed_any = True
            for index, (table, _, context) in enumerate(candidates):
                if model_table_read_by_sql(
                    table, sql_tables, context.database if context else None
                ):
                    read_indexes.add(index)
        if not parsed_any:
            return None
        datasources: Dict[str, Datasource] = {}
        for index in sorted(read_indexes):
            _, datasource, _ = candidates[index]
            if datasource is None:
                return None
            datasources[normalize_object_id(datasource.id)] = datasource
        if len(datasources) != 1:
            return None
        (datasource,) = datasources.values()
        return self._datasource_context(datasource)

    @property
    def table_context_resolver(self) -> TableContextResolver:
        single = self.contexts.single
        if single is not None:
            return lambda _: single
        if self.contexts.has_several:
            return self._table_context
        return lambda _: None

    def _table_context(
        self, table: Dict[str, object]
    ) -> Optional[WarehouseLineageContext]:
        datasource = datasource_for_model_table(table, self._source_warehouses)
        context = self._datasource_context(datasource) if datasource else None
        if context is not None and context.connection_unavailable:
            with self._lock:
                self._table_connection_unavailable = True
        return context

    def _count_table_contexts(self, tables: List[Dict[str, object]]) -> None:
        with self._lock:
            for table in tables:
                table_id = object_id(table.get("information"))
                if table_id:
                    key = normalize_object_id(table_id)
                    if key in self._counted_tables:
                        continue
                    self._counted_tables.add(key)
                if self._table_context(table) is not None:
                    self._source.report.report_model_table_resolved_by_datasource()
                else:
                    self._report_unresolved_table()

    def _report_unresolved_table(self) -> None:
        if not self._warned_unresolved_table:
            self._warned_unresolved_table = True
            self._source.report.warning(
                title="MicroStrategy Logical Tables Without Source Warehouse",
                message=(
                    "Some logical tables name no matching primary datasource, "
                    "or one with no supported platform, so they are emitted "
                    "without warehouse lineage."
                ),
                context=(
                    f"project_id={self._project_id}, {MSTR_DATASOURCE_MAPPING_HINT}"
                ),
            )
        self._source.report.report_model_table_without_warehouse_context()

    @property
    def model_tables(self) -> Optional[List[Dict[str, object]]]:
        """Raw /api/model/tables rows, fetched at most once per project.

        Shared by model_lineage_index (below) and the semantic-model pass, so
        toggling both on for the same run costs one fetch, not two.
        """
        with self._lock:
            if not self._model_tables_resolved:
                self._model_tables_resolved = True
                self._model_tables = self._resolve(
                    MicroStrategyLineageLookup.MODEL_TABLES, self._fetch_tables
                )
            return self._model_tables

    def _fetch_tables(self) -> Optional[List[Dict[str, object]]]:
        several = self.contexts.has_several
        tables = self._source.fetch_project_model_tables(
            self._project_id, include_datasource=several
        )
        if tables and several:
            self._count_table_contexts(tables)
        return tables

    def model_tables_retrying_failure(self) -> Optional[List[Dict[str, object]]]:
        # The first fetch is hours earlier; one failure drops the semantic model.
        # A refusal such as a 403 is not worth a second request.
        with self._lock:
            if (
                self._model_tables_resolved
                and self._model_tables is None
                and self._project_id
                not in self._source._model_tables_non_retryable_projects
            ):
                logger.info(
                    "Retrying the model tables fetch for the semantic model "
                    "(project=%s); the earlier fetch failed",
                    self._project_id,
                )
                self._model_tables_resolved = False
            return self.model_tables

    @property
    def model_lineage_index(self) -> Optional[ModelLineageIndex]:
        with self._lock:
            if not self._index_resolved:
                self._index_resolved = True
                self._index = self._resolve(
                    MicroStrategyLineageLookup.MODEL_LINEAGE_INDEX,
                    lambda: self._source.build_project_model_lineage_index(self),
                )
            return self._index

    @property
    def lineage_degraded(self) -> bool:
        """True when a project-level lookup failed, so an object read after the
        model lineage index was asked for is missing lineage even though the
        read itself raised nothing."""
        return (
            self._lookup_failed
            or (self._model_tables_resolved and self._model_tables is None)
            or self._table_connection_unavailable
            or self._source.connection_lookup_failed(self._project_id)
        )


def _enrichment_ids(dataset: DatasetObject) -> List[str]:
    # The dataset's report definition and its metrics' models.
    return [
        dataset.id,
        *(
            str(metric.get("id") or "")
            for metric in _metric_items(dataset.available_objects)
        ),
    ]


def _is_refusal(error: Exception) -> bool:
    # A 4xx answers the same way every run; a 5xx or timeout may pass later.
    return (
        isinstance(error, MicroStrategyAPIError)
        and error.status_code is not None
        and 400 <= error.status_code < 500
        and error.status_code not in _RETRYABLE_CLIENT_STATUSES
    )


def _is_transient_failure(error: Optional[Exception]) -> bool:
    # A timeout or dropped connection reaches callers without a status code.
    return isinstance(error, MicroStrategyAPIError) and (
        error.status_code is None or error.status_code in _TRANSIENT_FAILURE_STATUSES
    )


def _metric_items(available_objects: Dict[str, object]) -> Iterable[Dict[str, object]]:
    metrics = available_objects.get("metrics")
    if isinstance(metrics, list):
        for metric in metrics:
            if isinstance(metric, dict):
                yield metric


def _is_default_pattern(pattern: AllowDenyPattern) -> bool:
    """The field default: everything allowed, nothing denied."""
    default = AllowDenyPattern.allow_all()
    return pattern.allow == default.allow and pattern.deny == default.deny


def _unique_object_ids(object_ids: Iterable[str]) -> List[str]:
    # Keeps the first spelling so lookups reuse the casing the API returned.
    unique: Dict[str, str] = {}
    for candidate in object_ids:
        unique.setdefault(normalize_object_id(candidate), candidate)
    return [unique[key] for key in sorted(unique)]


def _recording_urns(
    workunits: Iterable[MetadataWorkUnit],
    checkpoint: Optional[CheckpointDraft],
) -> Iterable[MetadataWorkUnit]:
    for workunit in workunits:
        if checkpoint is not None and workunit.is_primary_source:
            checkpoint.urns.extend(_checkpoint_urns(workunit))
        yield workunit


def _details_unread(visualization: Visualization) -> Visualization:
    return visualization.model_copy(update={"details_unread": True})


def _mark_details_unread(dashboard: DashboardDefinition) -> None:
    dashboard.visualizations = [
        _details_unread(visualization)
        if visualization.chapter_key and visualization.native_key
        else visualization
        for visualization in dashboard.visualizations
    ]


def _mark_incomplete(checkpoint: Optional[CheckpointDraft]) -> None:
    if checkpoint is not None:
        checkpoint.mark_incomplete()


def _checkpoint_urns(workunit: MetadataWorkUnit) -> Iterable[str]:
    yield workunit.get_urn()
    # Tags and terms are emitted at stream end; a skipped object must keep them.
    for urn in list_urns(workunit.metadata):
        if guess_entity_type(urn) in SHARED_REFERENCE_ENTITY_TYPES:
            yield urn


def _is_report_dependency(dependency: MicroStrategyObject) -> bool:
    # Match on the MicroStrategy object type only; a name-substring heuristic
    # would fabricate report chart URNs for anything named "...Report...".
    return (dependency.type or "").strip() == str(MSTR_OBJECT_TYPE_REPORT)


def _source_platform_summary(source_warehouses: List[Datasource]) -> str:
    types = Counter(
        datasource.database_type
        or datasource.datasource_type
        or datasource.dbms_name
        or MSTR_UNKNOWN_DATASOURCE_TYPE
        for datasource in source_warehouses
    )
    return "datasource_types=" + ", ".join(
        f"{name}:{count}" for name, count in sorted(types.items())
    )


def _error_summary(error: Exception) -> str:
    """One-line error for report samples: HTTP status first when the client
    recorded one, then the message, bounded so a long server body cannot
    bloat the report."""
    if isinstance(error, MicroStrategyAPIError):
        text = error.summary()
    else:
        text = f"{type(error).__name__}: {error}"
    return text[:_ERROR_SUMMARY_MAX_CHARS]


def _metric_expression_summary(model: Dict[str, object]) -> Optional[MetricEnrichment]:
    expression = model.get("expression")
    if not isinstance(expression, dict):
        return None
    return metric_enrichment_from_expression(expression)
