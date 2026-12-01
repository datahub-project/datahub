import contextlib
import logging
from collections import Counter
from dataclasses import replace
from typing import (
    Callable,
    Dict,
    Generator,
    Iterable,
    List,
    Mapping,
    Optional,
    Sequence,
    Set,
    Tuple,
    TypeVar,
    Union,
)

import requests
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from datahub.configuration.common import AllowDenyPattern, ConfigurationError
from datahub.emitter.emit_mode import EmitMode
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
    SourceReport,
    TestableSource,
    TestConnectionReport,
)
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.microstrategy.client import (
    MicroStrategyAPIError,
    MicroStrategyAuthError,
    MicroStrategyClient,
)
from datahub.ingestion.source.microstrategy.config import MicroStrategyConfig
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
    MSTR_MODEL_TABLE_DATASOURCE_FIELD,
    MSTR_MODEL_TABLE_FIELDS,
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
    MicroStrategyCache,
    UsageTargetKind,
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
    project_warehouse_contexts,
    sql_statement_from_sql_view_entry,
    sql_view_dataset_key,
    sql_view_dataset_name,
    unique_derived_object_owners,
    warehouse_context_from_datasource,
    warehouse_context_with_connection,
)
from datahub.ingestion.source.microstrategy.mapper import MicroStrategyMapper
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
    MicroStrategyObject,
    PersonalFolderResolution,
    PredefinedFolderResolution,
    Project,
    ProjectKey,
    ReportDefinition,
    ReportDerivedMetric,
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
from datahub.ingestion.source.state.stateful_ingestion_base import (
    StatefulIngestionSourceBase,
)
from datahub.ingestion.source_report.ingestion_stage import METADATA_EXTRACTION
from datahub.utilities.sentinels import Unset

logger = logging.getLogger(__name__)

_T = TypeVar("_T")

_ERROR_SUMMARY_MAX_CHARS = 300


# Modeling document answers that mean the whole project lacks access. 404 is
# left out: the endpoint can answer it for a single unmodelled document.
_MODEL_DOCUMENT_PROJECT_WIDE_STATUSES = frozenset({403, 501})

# Model tables answers that a second request will not change.
_MODEL_TABLES_NON_RETRYABLE_STATUSES = frozenset({403, 501})


class _ReportObjectUnavailable(Exception):
    pass


def _searched_report_key(project_id: str, report_id: str) -> str:
    return f"{object_cache_key(project_id, report_id)}:search"


class _PredefinedFoldersUnavailable(Exception):
    """Predefined folders could not be resolved, so the project's dashboards
    and reports are skipped rather than filed under raw folder names."""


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
        # The caches of a project share one temporary SQLite file.
        self._spill_connection = SpillConnection()
        self.mapper = MicroStrategyMapper(config, self.report, self._spill_connection)
        self.lineage = self.mapper.lineage
        # A failed fetch is cached as None and reused, except by the semantic model.
        self._metric_model_cache: SpillCache[Optional[Dict[str, object]]] = SpillCache(
            self._spill_connection,
            str(MicroStrategyCache.METRIC_MODEL),
            MSTR_PAYLOAD_CACHE_MEMORY_ENTRIES,
            compress=True,
        )
        self._model_document_unavailable_projects: Set[str] = set()
        self._model_tables_non_retryable_projects: Set[str] = set()
        # The Modeling document of the dashboard in flight, so binding and
        # document derived metrics share one GET. Dashboards are processed one
        # at a time, so only the latest is kept.
        self._model_document_key: Optional[Tuple[str, str]] = None
        self._model_document_value: Optional[Dict[str, object]] = None
        self._predefined_folder_cache: Dict[str, PredefinedFolderResolution] = {}
        self._personal_folder_cache: Dict[str, PersonalFolderResolution] = {}
        # Only found objects are shared; each lookup keeps its own failed keys,
        # because a dataset and a linked report fail and warn differently.
        # Search results are kept under their own keys and only used for
        # linked reports: their payload is not the object endpoint's.
        self._report_object_cache: SpillCache[MicroStrategyObject] = SpillCache(
            self._spill_connection,
            str(MicroStrategyCache.REPORT_OBJECT),
            MSTR_CACHE_MEMORY_ENTRIES,
        )
        self._failed_dataset_object_keys: Set[str] = set()
        self._failed_linked_report_keys: Set[str] = set()
        # A failed read is cached, so a shared report is not executed again.
        self._report_sql_cache: SpillCache[Optional[str]] = SpillCache(
            self._spill_connection,
            str(MicroStrategyCache.REPORT_SQL),
            MSTR_CACHE_MEMORY_ENTRIES,
            compress=True,
        )
        self._report_v2_payload_cache: SpillCache[Dict[str, object]] = SpillCache(
            self._spill_connection,
            str(MicroStrategyCache.REPORT_DEFINITION),
            MSTR_PAYLOAD_CACHE_MEMORY_ENTRIES,
            compress=True,
        )
        # Released twice per project; both must count as one reset.
        self._report_caches_released = False
        self._project_caches_released = False
        # "project id:report id" -> derived metric definitions, or None once
        # every definition endpoint failed for it.
        self._report_derived_metric_cache: SpillCache[
            Optional[List[ReportDerivedMetric]]
        ] = SpillCache(
            self._spill_connection,
            str(MicroStrategyCache.REPORT_DERIVED_METRIC),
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
        # Normalized connection id -> connection, or None once a fetch failed.
        # Connections are environment-level objects, so this spans projects.
        # Keyed by (project id, connection id): a failed lookup only affects
        # the project it was made for.
        self._datasource_connections: Dict[
            Tuple[str, str], Optional[DatasourceConnection]
        ] = {}
        self._failed_connection_keys: Set[Tuple[str, str]] = set()
        self._project_datasources: List[Datasource] = []
        self._dashboards_processed = 0

    @classmethod
    def create(
        cls,
        config_dict: Dict[str, object],
        ctx: PipelineContext,
    ) -> "MicroStrategySource":
        config = MicroStrategyConfig.model_validate(config_dict)
        return cls(config, ctx)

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
                self.report.filtered_projects.append(project.name)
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
                self._reset_project_caches()
        if self.config.extract_usage_statistics and not auth_lost:
            yield from self._process_usage_statistics(projects)

    def _cleanup(self) -> None:
        # Callbacks run last-registered first, each even if an earlier one raises.
        with contextlib.ExitStack() as cleanup:
            cleanup.callback(self.client.close)
            for cache in self._spill_caches():
                cleanup.callback(cache.close)
            cleanup.callback(self.lineage.close)
            cleanup.callback(self._warn_if_every_sql_view_failed)

    def _spill_caches(self) -> List[Closeable]:
        return [
            self._metric_model_cache,
            self._report_object_cache,
            self._report_sql_cache,
            self._report_v2_payload_cache,
            self._report_derived_metric_cache,
            self._spill_connection,
        ]

    def _release_report_caches(self) -> None:
        # The semantic model does not read these, so its per-metric work does not stack on them.
        if self._report_caches_released:
            return
        self._report_caches_released = True
        self._report_sql_cache.reset()
        self._report_object_cache.reset()
        self._failed_dataset_object_keys.clear()
        self._failed_linked_report_keys.clear()
        self._report_derived_metric_cache.reset()
        self._report_v2_payload_cache.reset()
        self._report_datasets.clear()
        self.lineage.reset_project_caches()

    def _reset_project_caches(self) -> None:
        # Memory and temporary disk track the largest project, not the whole run.
        if self._project_caches_released:
            return
        self._project_caches_released = True
        self._release_report_caches()
        self._metric_model_cache.reset()
        self._spill_connection.close()
        self.report.cache_project_resets += 1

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
        parsed = self.report.sql_views_parsed
        # Cache hits count in sql_views_parsed; a failure counts once, plus its reuses.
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

    def _process_project(self, project: Project) -> Iterable[MetadataWorkUnit]:
        self._report_caches_released = False
        self._project_caches_released = False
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

    def _process_project_content(
        self,
        project: Project,
        lineage_context: "_LazyProjectLineage",
    ) -> Iterable[MetadataWorkUnit]:
        if not (self.config.extract_dashboards or self.config.extract_reports):
            return
        if not self._resolve_project_folders(project):
            return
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
            return
        semantic_model_mapper = MicroStrategySemanticModelMapper(
            config=self.config,
            report=self.report,
            client=self.client,
            lineage=self.lineage,
            metric_model_cache=self._metric_model_cache,
            graph=self.ctx.graph,
        )
        yield from semantic_model_mapper.emit(
            project_id=project.id,
            project_name=project.name,
            model_tables=model_tables,
            warehouse_context=lineage_context.warehouse_context,
            project_container_key=self.mapper.project_key(project.id),
            table_context_resolver=lineage_context.table_context_resolver,
        )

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

    def _warehouse_lineage_enabled(self) -> bool:
        return self.config.extract_lineage and (
            self.config.extract_warehouse_lineage
            or self.config.extract_model_lineage
            or self.config.extract_report_sql_lineage
        )

    def _project_warehouse_contexts(
        self, project_id: str, source_warehouses: List[Datasource]
    ) -> ProjectWarehouseContexts:
        if not self._warehouse_lineage_enabled():
            return project_warehouse_contexts([])
        # Compared after each datasource's connection is applied: a datasource
        # listing rarely carries its database, so two datasources on different
        # databases only differ once their connections are read.
        return project_warehouse_contexts(
            self._datasource_warehouse_context(project_id, datasource)
            for datasource in source_warehouses
        )

    def _project_has_several_warehouse_contexts(
        self, project_id: str, source_warehouses: List[Datasource]
    ) -> bool:
        return self._project_warehouse_contexts(
            project_id, source_warehouses
        ).has_several

    @staticmethod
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

    def _warn_unresolved_project_warehouse(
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
        several = contexts.has_several
        self.report.warning(
            title=(
                "MicroStrategy Project Has Several Source Warehouses"
                if several
                else "MicroStrategy Project Has No Supported Source Warehouse"
            ),
            message=(
                "No single project-level warehouse can be chosen, so warehouse "
                "lineage only covers datasets that name their own source "
                "warehouse and logical tables whose primary datasource maps "
                "to a platform. A report's dataset names one only when a "
                "dashboard embeds it, so other reports get no warehouse "
                f"lineage. {MSTR_DATASOURCE_MAPPING_HINT}"
                if several
                else "None of the project's datasources maps to a supported "
                "platform, so warehouse lineage is skipped. "
                f"{MSTR_DATASOURCE_MAPPING_HINT}"
            ),
            context=(
                f"project_id={project_id}, "
                f"{self._source_platform_summary(source_warehouses)}"
            ),
        )

    def _get_project_warehouse_context(
        self,
        project_id: str,
        source_warehouses: List[Datasource],
    ) -> Optional[WarehouseLineageContext]:
        if not self._warehouse_lineage_enabled():
            return None

        contexts = self._project_warehouse_contexts(project_id, source_warehouses)
        if contexts.single is None:
            self._warn_unresolved_project_warehouse(
                project_id, source_warehouses, contexts
            )
        return contexts.single

    def _datasource_warehouse_context(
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
    ) -> WarehouseLineageContext:
        if not datasource.connection_id:
            return context
        connection = self._datasource_connection(project_id, datasource.connection_id)
        if connection is None:
            key = (project_id, normalize_object_id(datasource.connection_id))
            if key in self._failed_connection_keys:
                return replace(context, connection_unavailable=True)
            return context
        return warehouse_context_with_connection(
            context,
            connection,
            self.config.datasource_platform_mapping,
        )

    def _datasource_connection(
        self, project_id: str, connection_id: str
    ) -> Optional[DatasourceConnection]:
        key = (project_id, normalize_object_id(connection_id))
        if key in self._datasource_connections:
            return self._datasource_connections[key]
        connection: Optional[DatasourceConnection] = None
        try:
            connection = self.client.get_datasource_connection(
                connection_id,
                project_id=project_id,
            )
        except MicroStrategyAPIError as error:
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
        self._datasource_connections[key] = connection
        return connection

    def _process_project_dashboards(
        self,
        project: Project,
        lineage_context: "_LazyProjectLineage",
        linked_report_ids: Optional[Set[str]] = None,
    ) -> Iterable[MetadataWorkUnit]:
        project_id = project.id
        for dashboard_object in self.client.search_dashboards(project_id):
            if not self.config.dashboard_pattern.allowed(dashboard_object.name):
                self.report.filtered_dashboards.append(dashboard_object.name)
                continue
            if self._skip_by_folder_path(
                project,
                dashboard_object,
                self.report.report_dashboard_filtered_by_folder_path,
            ):
                continue
            if self._skip_personal_object(project_id, dashboard_object):
                continue
            # Progress before the expensive per-dashboard work so the log never goes silent.
            logger.info(
                "Processing dashboard %r (%s) in project %s",
                dashboard_object.name,
                dashboard_object.id,
                project_id,
            )
            try:
                yield from self._process_dashboard_object(
                    project,
                    dashboard_object,
                    lineage_context,
                    linked_report_ids,
                )
            except (MicroStrategyAuthError, ConfigurationError):
                # Not a per-dashboard problem; must abort the whole run.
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
            finally:
                self._log_dashboard_progress()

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
        if project_id in self._predefined_folder_cache:
            return self._predefined_folder_cache[project_id]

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
        resolution = PredefinedFolderResolution(labels=labels, hidden_ids=hidden_ids)
        self._predefined_folder_cache[project_id] = resolution
        return resolution

    def _personal_folders(self, project_id: str) -> PersonalFolderResolution:
        """How to recognise personal (per-user profile) content in a project,
        resolved once per project. By id when possible: the predefined-folder
        call names the logged-in principal's own profile folder (type 19) and
        My Reports (type 20); the profile folder's immediate parent is the
        project's Profiles system folder, under which every user's profile
        folder lives. Any failure falls back to matching ancestor folder
        names, which is exact but breaks on localized or renamed folders."""
        if project_id in self._personal_folder_cache:
            return self._personal_folder_cache[project_id]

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
                    profiles_root_ids = self._profiles_root_ids(project_id, folder.id)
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
        resolution = PersonalFolderResolution(
            root_ids=root_ids,
            names=names,
            profiles_root_resolved=bool(profiles_root_ids),
        )
        self._personal_folder_cache[project_id] = resolution
        return resolution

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
                    f"project_id={project.id}, object_id={mstr_object.id}, "
                    f"object_name={mstr_object.name}"
                ),
                log=False,
            )
            if _is_default_pattern(pattern):
                return False
        elif pattern.allowed(folder_path):
            return False
        on_skip(f"{mstr_object.name} ({folder_path or 'unresolved'})")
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
        return self._report_datasets.get(_report_dataset_key(project_id, dataset_id))

    def _shared_report_dataset(
        self, project_id: str, dataset: DatasetObject
    ) -> DatasetObject:
        # Later dashboards share the first one's instance, so enrichment accumulates once.
        cache_key = _report_dataset_key(project_id, dataset.id)
        entry = self._report_datasets.get(cache_key)
        if entry is None:
            entry = _ReportDatasetEntry(dataset=dataset)
            self._report_datasets[cache_key] = entry
        elif entry.dataset.source_warehouse is None:
            entry.dataset.source_warehouse = dataset.source_warehouse
        # Set before the dashboard's charts are emitted, so a dashboard that fails
        # part-way cannot leave charts pointing at a dataset that is never emitted.
        entry.referenced_by_dashboard = True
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
            entry.referenced_by_dashboard and self.config.extract_cubes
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
        project_keys = [
            key for key in self._report_datasets if key.project_id == project_id
        ]
        for cache_key in project_keys:
            entry = self._report_datasets.pop(cache_key)
            if not self._emits_report_dataset(entry):
                continue
            workunits = self._build_report_dataset_workunits(
                project_id, entry, predefined_folders, cached_only
            )
            if workunits is None:
                continue
            self.report.report_report_dataset_emitted()
            self._register_usage_target(
                entry.dataset.id,
                UsageTargetKind.DATASET,
                self.lineage.report_dataset_urn(project_id, entry.dataset),
            )
            yield from workunits

    def _build_report_dataset_workunits(
        self,
        project_id: str,
        entry: "_ReportDatasetEntry",
        predefined_folders: PredefinedFolderResolution,
        cached_only: bool,
    ) -> Optional[List[MetadataWorkUnit]]:
        # Built whole so a failure part-way emits nothing for this report.
        try:
            return list(
                self._report_dataset_entry_workunits(
                    project_id, entry, predefined_folders, cached_only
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
        cached_only: bool,
    ) -> Iterable[MetadataWorkUnit]:
        dataset = entry.dataset
        dataset_object = entry.report_object
        if dataset_object is None and cached_only:
            # The session is gone, so a lookup would only fail again.
            cached_object = self._report_object_cache.get(
                object_cache_key(project_id, dataset.id)
            )
            dataset_object = None if isinstance(cached_object, Unset) else cached_object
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
            project_id, dataset_object, fallback_key, predefined_folders
        )
        yield from self.mapper.gen_report_dataset_workunits(
            project_id,
            dataset,
            parent_key,
            dataset_object=dataset_object,
            dashboard_ids=entry.dashboard_ids,
            report_definition=entry.report_definition,
        )

    def _dataset_folder_workunits(
        self,
        project_id: str,
        dataset_object: Optional[MicroStrategyObject],
        fallback_key: ProjectKey,
        predefined_folders: Optional[PredefinedFolderResolution],
    ) -> Generator[MetadataWorkUnit, None, ProjectKey]:
        folder_object = self._folder_object(project_id, dataset_object)
        if folder_object is not None:
            yield from self.mapper.gen_folder_containers(
                project_id, folder_object, predefined_folders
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

    def _process_dashboard_object(
        self,
        project: Project,
        dashboard_object: MicroStrategyObject,
        lineage_context: "_LazyProjectLineage",
        linked_report_ids: Optional[Set[str]] = None,
    ) -> Iterable[MetadataWorkUnit]:
        project_id = project.id
        predefined_folders = self._predefined_folders(project_id)
        yield from self.mapper.gen_folder_containers(
            project_id, dashboard_object, predefined_folders
        )
        parent_key = self.mapper.folder_container_for_dashboard(
            project_id, dashboard_object, predefined_folders
        )
        model_lineage_index = lineage_context.model_lineage_index
        try:
            dashboard = self._get_dashboard_definition(project_id, dashboard_object)
            if dashboard is None:
                return
            needs_sql_view_context = (
                self.config.extract_warehouse_lineage or model_lineage_index is not None
            )
            has_warehouse_context = lineage_context.warehouse_context or any(
                dataset.source_warehouse for dataset in dashboard.datasets
            )
            if needs_sql_view_context and has_warehouse_context:
                self._enrich_warehouse_lineage(
                    project_id=project_id,
                    dashboard_object=dashboard_object,
                    dashboard=dashboard,
                    context=lineage_context.warehouse_context,
                )
        finally:
            # Last consumer of the shared instance is done.
            self._release_dashboard_instance(project_id, dashboard_object)
        if model_lineage_index:
            self.mapper.attach_model_lineage(dashboard, model_lineage_index)
        if self.config.extract_derived_metrics:
            self.mapper.attach_derived_metrics(dashboard)
            self._enrich_report_derived_metrics(project_id, dashboard)
            self._enrich_document_derived_metrics(
                project_id, dashboard_object, dashboard
            )
        if linked_report_ids is not None:
            linked_report_ids.update(
                dependency.id.upper()
                for dependency in dashboard.dependencies
                if _is_report_dependency(dependency)
            )
        extra_chart_urns = self._dashboard_report_chart_urns(project, dashboard)
        self._register_usage_target(
            dashboard_object.id,
            UsageTargetKind.DASHBOARD,
            self.mapper.dashboard_urn(project_id, dashboard_object.id),
        )
        yield from self._process_dashboard(
            project_id,
            dashboard_object,
            dashboard,
            parent_key,
            extra_chart_urns=extra_chart_urns,
            predefined_folders=predefined_folders,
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
            self._failed_dataset_object_keys,
            lambda: self._fetch_dataset_object(project_id, dataset_id),
        )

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
        model_document = self._model_document(project_id, dashboard.id)
        if model_document is None:
            return

        by_dataset = extract_document_derived_metric_definitions(model_document)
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
        return self._report_derived_metric_cache.get_or_load(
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
        return self._report_v2_payload_cache.get_or_load(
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
        for report_object in self.client.search_reports(project_id):
            self._remember_searched_report(project_id, report_object)
            if not self.config.report_pattern.allowed(report_object.name):
                self.report.filtered_reports.append(report_object.name)
                continue
            if self._skip_by_folder_path(
                project,
                report_object,
                self.report.report_report_filtered_by_folder_path,
            ):
                continue
            if self._skip_personal_object(project_id, report_object):
                continue
            yield from self._process_report_with_boundary(
                project_id,
                report_object,
                lineage_context,
            )

    def _remember_searched_report(
        self, project_id: str, report_object: MicroStrategyObject
    ) -> None:
        # A linked report needs only what a search result carries, so it can
        # use one instead of a lookup, including a lookup that failed.
        self._report_object_cache.put(
            _searched_report_key(project_id, report_object.id), report_object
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
        for report_id in sorted(linked_report_ids):
            report_object = self._linked_report_object(project_id, report_id)
            if report_object is None:
                continue
            if not self.config.report_pattern.allowed(report_object.name):
                self.report.filtered_reports.append(report_object.name)
                continue
            if self._skip_by_folder_path(
                project,
                report_object,
                self.report.report_report_filtered_by_folder_path,
            ):
                continue
            if self._skip_personal_object(project_id, report_object):
                continue
            yield from self._process_report_with_boundary(
                project_id,
                report_object,
                lineage_context,
            )

    def _process_report_with_boundary(
        self,
        project_id: str,
        report_object: MicroStrategyObject,
        lineage_context: "_LazyProjectLineage",
    ) -> Iterable[MetadataWorkUnit]:
        # Progress before the expensive per-report work so the log never goes silent.
        logger.info(
            "Processing report %r (%s) in project %s",
            report_object.name,
            report_object.id,
            project_id,
        )
        if not self.config.per_report:
            self._register_usage_target(
                report_object.id,
                UsageTargetKind.CHART,
                self.mapper.report_urn(project_id, report_object.id),
            )
        try:
            yield from self._process_report_object(
                project_id,
                report_object,
                lineage_context,
            )
        except (MicroStrategyAuthError, ConfigurationError):
            # Not a per-report problem; must abort the whole run.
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

    def _process_report_object(
        self,
        project_id: str,
        report_object: MicroStrategyObject,
        lineage_context: "_LazyProjectLineage",
    ) -> Iterable[MetadataWorkUnit]:
        if self.config.per_report:
            self._process_report_as_dataset(project_id, report_object, lineage_context)
            return
        predefined_folders = self._predefined_folders(project_id)
        yield from self.mapper.gen_folder_containers(
            project_id, report_object, predefined_folders
        )
        parent_key = self.mapper.folder_container_for_dashboard(
            project_id,
            report_object,
            predefined_folders,
        )
        report_definition = self._get_report_definition(project_id, report_object)
        source_dataset = self._report_source_dataset(
            report_object,
            report_definition,
        )
        if source_dataset is not None:
            self._enrich_report_dataset(
                project_id, report_object, source_dataset, lineage_context
            )
            # A report without a source id gets a placeholder dataset id, which
            # names no catalog object to look up.
            dataset_object = (
                self._dataset_object_info(project_id, report_definition.source_id)
                if report_definition and report_definition.source_id
                else None
            )
            dataset_parent_key = yield from self._dataset_folder_workunits(
                project_id, dataset_object, parent_key, predefined_folders
            )
            yield from self.mapper.gen_report_source_dataset_workunits(
                project_id,
                report_object,
                source_dataset,
                dataset_parent_key,
                dataset_object=dataset_object,
            )
        yield from self.mapper.gen_report_workunits(
            project_id,
            report_object,
            report_definition,
            source_dataset,
            parent_key,
        )

    def _process_report_as_dataset(
        self,
        project_id: str,
        report_object: MicroStrategyObject,
        lineage_context: "_LazyProjectLineage",
    ) -> None:
        self.report.report_report_scanned()
        # Only a definition the API returned: the search-result fallback carries
        # prompt and filter values that were never read.
        report_definition = self._fetch_report_definition(project_id, report_object)
        entry = self._register_report_dataset(
            project_id, report_object, report_definition
        )
        self._enrich_report_dataset(
            project_id, report_object, entry.dataset, lineage_context, entry
        )
        if (
            self.config.extract_derived_metrics
            and (report_object.subtype or "").strip() not in MSTR_CUBE_SUBTYPES
        ):
            definitions = self._report_derived_metric_definitions(
                project_id, report_object.id
            )
            if definitions:
                self.mapper.attach_report_derived_metrics(entry.dataset, definitions)

    def _enrich_report_dataset(
        self,
        project_id: str,
        report_object: MicroStrategyObject,
        dataset: DatasetObject,
        lineage_context: "_LazyProjectLineage",
        entry: Optional["_ReportDatasetEntry"] = None,
    ) -> None:
        if self.config.extract_metric_expressions:
            self._enrich_dataset_metric_expressions(project_id, dataset)
        self._enrich_report_dataset_sql_lineage(
            project_id, report_object, dataset, lineage_context, entry
        )
        model_lineage_index = lineage_context.model_lineage_index
        if model_lineage_index:
            self.mapper.attach_dataset_model_lineage(dataset, model_lineage_index)

    def _enrich_report_dataset_sql_lineage(
        self,
        project_id: str,
        report_object: MicroStrategyObject,
        dataset: DatasetObject,
        lineage_context: "_LazyProjectLineage",
        entry: Optional["_ReportDatasetEntry"] = None,
    ) -> None:
        if not self.config.extract_report_sql_lineage:
            return
        context = self._dataset_warehouse_context(
            project_id, dataset, lineage_context.warehouse_context
        )
        if context:
            self._enrich_report_sql_lineage(
                project_id=project_id,
                report_object=report_object,
                dataset=dataset,
                context=context,
                entry=entry,
            )

    def _get_dashboard_definition(
        self,
        project_id: str,
        dashboard_object: MicroStrategyObject,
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
        if self.config.per_report:
            # Before enrichment, so every dashboard writes onto the one shared instance.
            dashboard.datasets = [
                self._shared_report_dataset(project_id, dataset)
                for dataset in dashboard.datasets
            ]
        if is_document_object(dashboard_object) and not dashboard.visualizations:
            self.report.report_document_definition_without_visualizations()
        if self.config.extract_lineage and self.config.extract_visualization_details:
            self._enrich_visualization_details(project_id, dashboard_object, dashboard)
        if self.config.extract_lineage:
            self._resolve_visualization_bindings(project_id, dashboard)
        if self.config.extract_dashboard_dependencies:
            self._enrich_dashboard_dependencies(
                project_id=project_id,
                dashboard_object=dashboard_object,
                dashboard=dashboard,
            )
        if self.config.extract_metric_expressions:
            self._enrich_metric_expressions(project_id, dashboard)
        return dashboard

    def _model_document(
        self, project_id: str, dashboard_id: str
    ) -> Optional[Dict[str, object]]:
        """GET /api/model/documents/{id}, read at most once per dashboard. None
        once it has failed in the project: Modeling access is project-scoped,
        so the failure is reported once rather than for every dashboard."""
        key = (project_id, dashboard_id)
        if self._model_document_key == key:
            return self._model_document_value
        if project_id in self._model_document_unavailable_projects:
            return None
        model_document: Optional[Dict[str, object]] = None
        try:
            model_document = self.client.get_model_document(project_id, dashboard_id)
        except MicroStrategyAuthError:
            raise
        except Exception as error:
            self.report.report_document_model_definition_failure()
            # Missing privilege or an unsupported endpoint applies to the whole
            # project; other failures (the endpoint answers 500 for some
            # documents) only affect this dashboard.
            project_wide = (
                isinstance(error, MicroStrategyAPIError)
                and error.status_code in _MODEL_DOCUMENT_PROJECT_WIDE_STATUSES
            )
            if project_wide:
                self._model_document_unavailable_projects.add(project_id)
            self.report.warning(
                title="Modeling document API unavailable",
                message=(
                    "GET /api/model/documents/{id} failed, so visualizations are "
                    "bound to datasets by object and name inference only, and "
                    "document-level derived metrics are not read"
                    + (" for the rest of this project." if project_wide else ".")
                ),
                context=f"project_id={project_id}, dashboard_id={dashboard_id}",
                exc=error,
            )
        self._model_document_key = key
        self._model_document_value = model_document
        return model_document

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
        model_document = self._model_document(project_id, dashboard.id)
        if model_document is None:
            return

        owner_by_derived_id = unique_derived_object_owners(model_document)
        if not owner_by_derived_id:
            return
        bound = bind_visualizations_by_derived_objects(dashboard, owner_by_derived_id)
        if bound:
            self.report.report_visualizations_bound_by_derived_objects(bound)

    def _get_report_definition(
        self,
        project_id: str,
        report_object: MicroStrategyObject,
    ) -> Optional[ReportDefinition]:
        return self._fetch_report_definition(
            project_id, report_object
        ) or ReportDefinition.from_search_result(report_object)

    def _fetch_report_definition(
        self,
        project_id: str,
        report_object: MicroStrategyObject,
    ) -> Optional[ReportDefinition]:
        """The definition API's answer, None when it is off or failed."""
        if not self.config.extract_report_definitions:
            return None

        # Last reader, so a miss is fetched without being cached.
        cached = self._report_v2_payload_cache.get(
            object_cache_key(project_id, report_object.id)
        )
        response = None if isinstance(cached, Unset) else cached
        try:
            if response is None:
                response = self.client.get_report_definition(
                    project_id, report_object.id
                )
        except MicroStrategyAPIError as error:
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

    def _fetch_project_model_tables(
        self, project_id: str, include_datasource: bool = False
    ) -> Optional[List[Dict[str, object]]]:
        """Paginate /api/model/tables for a project.

        Returns None on API failure (already reported/warned); an empty list is
        a genuine "no model tables" result, distinct from a failed fetch.
        Shared by the classic per-report model-lineage path and the
        project-level semantic-model path, so it is fetched at most once per
        project regardless of how many consumers need it.
        """
        model_tables: List[Dict[str, object]] = []
        offset = 0
        fields = (
            f"{MSTR_MODEL_TABLE_FIELDS},{MSTR_MODEL_TABLE_DATASOURCE_FIELD}"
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

    def _get_project_model_lineage_index(
        self,
        project_id: str,
        warehouse_context: Optional[WarehouseLineageContext],
        model_tables_provider: Callable[[], Optional[List[Dict[str, object]]]],
        table_context_resolver: Optional[TableContextResolver] = None,
    ) -> Optional[ModelLineageIndex]:
        if not self.config.extract_lineage or not self.config.extract_model_lineage:
            return None
        if warehouse_context is None and table_context_resolver is None:
            # Warned once when the project warehouse context was resolved.
            return None

        # Deferred until here (not called unconditionally by the caller) so the
        # fetch stays skipped when these flags are off, exactly as before.
        model_tables = model_tables_provider()
        if not model_tables:
            return None
        return self.lineage.model_lineage_index_from_tables(
            model_tables,
            warehouse_context,
            graph=self.ctx.graph,
            table_context_resolver=table_context_resolver,
        )

    def _enrich_dashboard_dependencies(
        self,
        project_id: str,
        dashboard_object: MicroStrategyObject,
        dashboard: DashboardDefinition,
    ) -> None:
        object_type = dashboard_object.type
        if not object_type:
            return
        try:
            dependencies = self.client.get_object_dependencies(
                project_id=project_id,
                object_id=dashboard.id,
                object_type=object_type,
            )
        except MicroStrategyAPIError as error:
            self.report.warning(
                title="Failed to Fetch Dashboard Dependencies",
                message=(
                    "Skipping direct dashboard component metadata from metadata search."
                ),
                context=f"project_id={project_id}, dashboard_id={dashboard.id}",
                exc=error,
            )
            return
        dashboard.dependencies = dependencies
        self.report.report_dashboard_dependencies_scanned(len(dependencies))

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
        model = self._metric_model_cache.get_or_load(
            object_cache_key(project_id, metric_id),
            lambda: self._fetch_metric_model(project_id, metric_id),
        )
        return model if model is not None else {}

    def _fetch_metric_model(
        self, project_id: str, metric_id: str
    ) -> Optional[Dict[str, object]]:
        # None marks a failed fetch, already warned and counted.
        try:
            model = self.client.get_metric_model(project_id, metric_id)
        except MicroStrategyAPIError as error:
            self.report.report_metric_expression_api_failure()
            self.report.report_failed_metric_model(
                f"{metric_id} (HTTP {getattr(error, 'status_code', None)})"
            )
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
                exc_info=True,
            )
            return None
        self.report.report_metric_expression_scanned()
        return model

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
    ) -> None:
        if not dashboard.visualizations:
            return
        if self._execution_limit_reached(project_id):
            return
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
            return

        enriched = []
        for visualization in dashboard.visualizations:
            if not visualization.chapter_key:
                enriched.append(visualization)
                continue
            try:
                detail = self.client.get_dossier_visualization(
                    project_id=project_id,
                    dossier_id=dashboard.id,
                    instance_id=instance_id,
                    chapter_key=visualization.chapter_key,
                    visualization_key=visualization.key,
                )
            except MicroStrategyAPIError as error:
                self.report.warning(
                    title="Failed to Fetch Visualization Definition",
                    message=(
                        "Keeping visualization without runtime lineage enrichment."
                    ),
                    context=(
                        f"project_id={project_id}, dashboard_id={dashboard.id}, "
                        f"visualization_key={visualization.key}"
                    ),
                    exc=error,
                )
                enriched.append(visualization)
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
                enriched.append(visualization)
        dashboard.visualizations = enriched

    def _enrich_warehouse_lineage(
        self,
        project_id: str,
        dashboard_object: MicroStrategyObject,
        dashboard: DashboardDefinition,
        context: Optional[WarehouseLineageContext],
    ) -> None:
        if not dashboard.datasets:
            return
        if is_document_object(dashboard_object):
            # The dossier SQL-view endpoint answers a document instance with
            # views that carry no SQL (or a 406), so calling it would only
            # spend an execution; a document's datasets are read through
            # report instances instead, when enabled.
            if self.config.extract_document_dataset_sql_lineage:
                self._enrich_document_warehouse_lineage(project_id, dashboard, context)
            return
        if self._execution_limit_reached(project_id):
            return
        try:
            instance_id = self._dashboard_instance(project_id, dashboard_object)
        except MicroStrategyAPIError as error:
            self.report.report_warehouse_lineage_api_failure()
            self.report.warning(
                title="Failed to Create Dashboard Instance for Warehouse Lineage",
                message="Skipping SQL-view warehouse lineage for this dashboard.",
                context=f"project_id={project_id}, dashboard_id={dashboard.id}",
                exc=error,
            )
            return

        try:
            sql_view_rows = self.client.get_dossier_datasets_sql(
                project_id=project_id,
                dossier_id=dashboard.id,
                instance_id=instance_id,
            )
        except MicroStrategyAPIError as error:
            self.report.report_warehouse_lineage_api_failure()
            self.report.warning(
                title="Failed to Fetch Dataset SQL View",
                message="Skipping source warehouse lineage for this dashboard.",
                context=f"project_id={project_id}, dashboard_id={dashboard.id}",
                exc=error,
            )
            return

        self.report.report_warehouse_lineage_sql_views_scanned(len(sql_view_rows))
        entries = {
            normalize_object_id(dataset.id): self._report_dataset_entry(
                project_id, dataset.id
            )
            for dataset in dashboard.datasets
        }
        self._attach_dataset_warehouse_upstreams(
            sql_view_rows, dashboard, context, project_id, entries
        )

    def _enrich_document_warehouse_lineage(
        self,
        project_id: str,
        dashboard: DashboardDefinition,
        context: Optional[WarehouseLineageContext],
    ) -> None:
        """Warehouse lineage for a Report Services document's datasets. They
        are grid reports, so each one's SQL is read through its own report
        instance (the create / sqlView / delete sequence of
        extract_report_sql_lineage, one execution per distinct report per
        run) and attached to the document-scoped dataset. Cubes and datasets
        of unknown type have no report SQL view and are skipped and counted."""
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
            entry = self._report_dataset_entry(project_id, dataset.id)
            # A parsed SQL view means this report is not executed again.
            if entry is not None and entry.lineage_resolved:
                self.report.report_document_dataset_sql_view_reused()
                continue
            cache_key = object_cache_key(project_id, dataset.id)
            cached = self._report_sql_cache.get(cache_key)
            if not isinstance(cached, Unset):
                # Dataset URNs are document-scoped but the report's SQL is
                # not, so a report shared by many documents is read once and
                # its lineage attached to each; a remembered failure is not
                # retried and not counted again.
                sql_statement = cached
                self.report.report_document_dataset_sql_view_reused()
            else:
                if self._execution_limit_reached(project_id):
                    continue
                sql_statement = self._report_sql_statement(
                    project_id,
                    dataset.id,
                    context=(
                        f"project_id={project_id}, document_id={dashboard.id}, "
                        f"dataset_id={dataset.id}"
                    ),
                )
                self._report_sql_cache.put(cache_key, sql_statement)
                if sql_statement is None:
                    self.report.report_document_dataset_sql_view_failure()
            if not sql_statement:
                continue
            self.report.report_document_dataset_sql_view_scanned()
            self.report.report_warehouse_lineage_sql_views_scanned(1)
            lineage = self._attach_sql_view_lineage(
                sql_statement, dataset, dataset_context, entry
            )
            if lineage.upstream_urns:
                self.report.report_document_dataset_sql_view_parsed()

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
            return self._datasource_warehouse_context(
                project_id, datasource or reference
            )
        return context

    def _attach_dataset_warehouse_upstreams(
        self,
        sql_view_rows: List[Dict[str, object]],
        dashboard: DashboardDefinition,
        context: Optional[WarehouseLineageContext],
        project_id: str,
        entries: Mapping[str, Optional["_ReportDatasetEntry"]],
    ) -> None:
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
            if entry is not None:
                entry.lineage_resolved = True
        if result.field_upstreams:
            dataset.field_warehouse_upstreams = result.field_upstreams
        return result

    def _enrich_report_sql_lineage(
        self,
        project_id: str,
        report_object: MicroStrategyObject,
        dataset: DatasetObject,
        context: WarehouseLineageContext,
        entry: Optional["_ReportDatasetEntry"],
    ) -> None:
        if entry is not None and entry.lineage_resolved:
            return
        cache_key = object_cache_key(project_id, report_object.id)
        cached = self._report_sql_cache.get(cache_key)
        if not isinstance(cached, Unset):
            # Already read this run as the dataset of a document.
            sql_statement = cached
        else:
            if self._execution_limit_reached(project_id):
                return
            sql_statement = self._report_sql_statement(
                project_id,
                report_object.id,
                context=f"project_id={project_id}, report_id={report_object.id}",
            )
            self._report_sql_cache.put(cache_key, sql_statement)
        if not sql_statement:
            return

        self.report.report_warehouse_lineage_sql_views_scanned(1)
        self._attach_sql_view_lineage(sql_statement, dataset, context, entry)

    def _report_sql_statement(
        self,
        project_id: str,
        report_id: str,
        context: str,
    ) -> Optional[str]:
        """One report's SQL, read through a report execution instance that is
        deleted again afterwards. None when the instance could not be created
        or its SQL view not read (counted in report_sql_view_api_failures and
        warned with `context`); otherwise the statement, empty (and counted
        in sql_views_without_statement) when the view carried none. The
        instance creation is the call that may execute the report, and the
        one that counts towards max_consecutive_execution_timeouts. Callers
        memoize the result in _report_sql_cache."""
        try:
            instance_id = self.client.create_report_instance(project_id, report_id)
        except MicroStrategyAPIError as error:
            self._record_execution(project_id, error)
            self.report.report_report_sql_view_api_failure()
            self.report.warning(
                title="Failed to Create Report Instance for Warehouse Lineage",
                message="Skipping SQL-view warehouse lineage for this report.",
                context=context,
                exc=error,
            )
            return None

        self._record_execution(project_id, None)

        try:
            sql_view = self.client.get_report_sql_view(
                project_id=project_id,
                report_id=report_id,
                instance_id=instance_id,
            )
        except (MicroStrategyAPIError, ValidationError) as error:
            # ValidationError: a response body that does not fit SqlView.
            self.report.report_report_sql_view_api_failure()
            self.report.warning(
                title="Failed to Fetch Report SQL View",
                message="Skipping source warehouse lineage for this report.",
                context=context,
                exc=error,
            )
            return None
        finally:
            self._delete_report_instance(project_id, report_id, instance_id)

        sql_statement = sql_view.get_statement()
        self.report.report_sql_view_fetched()
        if not sql_statement:
            self.report.report_sql_view_without_statement()
        return sql_statement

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
            self._record_execution(project_id, error)
            self._dashboard_instances[dashboard_object.id] = error
            raise
        self._record_execution(project_id, None)
        self._dashboard_instances[dashboard_object.id] = instance_id
        return instance_id

    def _release_dashboard_instance(
        self,
        project_id: str,
        dashboard_object: MicroStrategyObject,
    ) -> None:
        cached = self._dashboard_instances.pop(dashboard_object.id, None)
        if isinstance(cached, str):
            self._delete_dashboard_instance(
                project_id, dashboard_object, dashboard_object.id, cached
            )

    def _execution_limit_reached(self, project_id: str) -> bool:
        """True once max_consecutive_execution_timeouts tripped for the
        project; the caller then skips its execution and counts the skip."""
        if project_id not in self._execution_limited_projects:
            return False
        self.report.report_execution_skipped_after_timeouts()
        return True

    def _record_execution(
        self,
        project_id: str,
        error: Optional[MicroStrategyAPIError],
    ) -> None:
        """Track consecutive execution timeouts per project. A success resets
        the run; any other failure (a fast 4xx/5xx) costs no wait and neither
        counts nor resets."""
        if error is None:
            self._consecutive_execution_timeouts[project_id] = 0
            return
        if not isinstance(error.__cause__, requests.Timeout):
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
        searched = self._report_object_cache.get(
            _searched_report_key(project_id, report_id)
        )
        if not isinstance(searched, Unset):
            return searched
        return self._report_object(
            project_id,
            report_id,
            self._failed_linked_report_keys,
            lambda: self._fetch_linked_report_object(project_id, report_id),
        )

    def _report_object(
        self,
        project_id: str,
        object_id: str,
        failed_keys: Set[str],
        fetch: Callable[[], Optional[MicroStrategyObject]],
    ) -> Optional[MicroStrategyObject]:
        cache_key = object_cache_key(project_id, object_id)
        cached = self._report_object_cache.get(cache_key)
        if not isinstance(cached, Unset):
            return cached
        if cache_key in failed_keys:
            return None

        def load() -> MicroStrategyObject:
            report_object = fetch()
            if report_object is None:
                raise _ReportObjectUnavailable
            return report_object

        try:
            return self._report_object_cache.get_or_load(cache_key, load)
        except _ReportObjectUnavailable:
            failed_keys.add(cache_key)
            return None

    def _fetch_linked_report_object(
        self, project_id: str, report_id: str
    ) -> Optional[MicroStrategyObject]:
        report_object: Optional[MicroStrategyObject] = None
        try:
            report_object = self.client.get_report_object(project_id, report_id)
        except MicroStrategyAuthError:
            raise
        except Exception as error:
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
                if report_object is None or self._report_left_out(
                    project, report_object
                ):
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
    ) -> Iterable[MetadataWorkUnit]:
        if self.config.extract_cubes and not self.config.per_report:
            for dataset in dashboard.datasets:
                # A dataset is its own catalog object (report or cube) with its
                # own folder, which is usually not the dossier's folder.
                dataset_object = self._dataset_object_info(project_id, dataset.id)
                dataset_parent_key = yield from self._dataset_folder_workunits(
                    project_id, dataset_object, parent_key, predefined_folders
                )
                yield from self.mapper.gen_dataset_workunits(
                    project_id,
                    dashboard,
                    dataset,
                    dataset_parent_key,
                    dataset_object=dataset_object,
                )

        if self.config.extract_charts:
            for visualization in dashboard.visualizations:
                yield from self.mapper.gen_chart_workunits(
                    project_id, dashboard, visualization, parent_key
                )

        yield from self.mapper.gen_dashboard_workunits(
            project_id,
            dashboard_object,
            dashboard,
            parent_key,
            extra_chart_urns=extra_chart_urns,
        )

    def get_report(self) -> SourceReport:
        return self.report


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
        self._context: Optional[WarehouseLineageContext] = None
        self._context_resolved = False
        self._index: Optional[ModelLineageIndex] = None
        self._index_resolved = False
        self._model_tables: Optional[List[Dict[str, object]]] = None
        self._model_tables_resolved = False
        self._table_context_resolver: Optional[TableContextResolver] = None
        self._table_context_resolver_resolved = False
        # Object identity: the cached table list is shared by both passes.
        self._counted_tables: Set[int] = set()

    def _resolve(self, part: str, fetch: Callable[[], _T]) -> Optional[_T]:
        """Run a project-level lookup once. An unexpected error is reported
        against the project, not the dashboard that happened to trigger it,
        and every later consumer gets None rather than retrying."""
        try:
            return fetch()
        except (MicroStrategyAuthError, ConfigurationError):
            raise
        except Exception as error:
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
    def warehouse_context(self) -> Optional[WarehouseLineageContext]:
        # Resolved once even on failure (functools.cached_property would retry).
        if not self._context_resolved:
            self._context_resolved = True
            self._context = self._resolve(
                "warehouse_context",
                lambda: self._source._get_project_warehouse_context(
                    self._project_id, self._source_warehouses
                ),
            )
        return self._context

    @property
    def table_context_resolver(self) -> Optional[TableContextResolver]:
        # Only for a project whose several datasources give no single context.
        if not self._table_context_resolver_resolved:
            self._table_context_resolver_resolved = True
            if (
                self.warehouse_context is None
                and self._source._project_has_several_warehouse_contexts(
                    self._project_id, self._source_warehouses
                )
            ):
                self._table_context_resolver = self._table_context
        return self._table_context_resolver

    def _table_context(
        self, table: Dict[str, object]
    ) -> Optional[WarehouseLineageContext]:
        datasource = datasource_for_model_table(table, self._source_warehouses)
        context = (
            self._source._datasource_warehouse_context(self._project_id, datasource)
            if datasource
            else None
        )
        if id(table) not in self._counted_tables:
            self._counted_tables.add(id(table))
            if context is not None:
                self._source.report.report_model_table_resolved_by_datasource()
            else:
                self._report_unresolved_table()
        return context

    def _report_unresolved_table(self) -> None:
        if not self._source.report.model_tables_without_warehouse_context:
            self._source.report.warning(
                title="MicroStrategy Logical Tables Without Source Warehouse",
                message=(
                    "This project has several source warehouses and some "
                    "logical tables name no matching primary datasource, or "
                    "one with no supported platform, so they are emitted "
                    "without warehouse lineage. The run report counts them in "
                    "model_tables_without_warehouse_context. "
                    f"{MSTR_DATASOURCE_MAPPING_HINT}"
                ),
                context=f"project_id={self._project_id}",
            )
        self._source.report.report_model_table_without_warehouse_context()

    @property
    def model_tables(self) -> Optional[List[Dict[str, object]]]:
        """Raw /api/model/tables rows, fetched at most once per project.

        Shared by model_lineage_index (below) and the semantic-model pass, so
        toggling both on for the same run costs one fetch, not two.
        """
        if not self._model_tables_resolved:
            self._model_tables_resolved = True
            self._model_tables = self._resolve(
                "model_tables",
                lambda: self._source._fetch_project_model_tables(
                    self._project_id,
                    include_datasource=self.table_context_resolver is not None,
                ),
            )
        return self._model_tables

    def model_tables_retrying_failure(self) -> Optional[List[Dict[str, object]]]:
        # The first fetch is hours earlier; one failure drops the semantic model.
        # A refusal such as a 403 is not worth a second request.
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
        if not self._index_resolved:
            self._index_resolved = True
            self._index = self._resolve(
                "model_lineage_index",
                lambda: self._source._get_project_model_lineage_index(
                    self._project_id,
                    self.warehouse_context,
                    lambda: self.model_tables,
                    self.table_context_resolver,
                ),
            )
        return self._index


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


def _is_report_dependency(dependency: MicroStrategyObject) -> bool:
    # Match on the MicroStrategy object type only; a name-substring heuristic
    # would fabricate report chart URNs for anything named "...Report...".
    return (dependency.type or "").strip() == str(MSTR_OBJECT_TYPE_REPORT)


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
