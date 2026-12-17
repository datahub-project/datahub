import logging
import re
from base64 import b32decode
from collections import defaultdict
from dataclasses import replace
from typing import (
    Callable,
    Dict,
    Iterable,
    List,
    Optional,
    Set,
    Tuple,
    Type,
    Union,
    cast,
)

from google.api_core.exceptions import GoogleAPICallError
from google.cloud.bigquery.table import TableListItem

from datahub.api.entities.platformresource.platform_resource import PlatformResource
from datahub.configuration.pattern_utils import is_schema_allowed, is_tag_allowed
from datahub.emitter.mce_builder import (
    get_sys_time,
    make_dataset_urn_with_platform_instance,
    make_schema_field_urn,
    make_tag_urn,
    make_ts_millis,
)
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.mcp_builder import BigQueryDatasetKey, ContainerKey, ProjectIdKey
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.glossary.classification_mixin import (
    SAMPLE_SIZE_MULTIPLIER,
    ClassificationHandler,
    classification_workunit_processor,
)
from datahub.ingestion.graph.client import DataHubGraph
from datahub.ingestion.source.bigquery_v2.bigquery_audit import (
    BigQueryShardPatternMatcher,
    BigqueryTableIdentifier,
    BigQueryTableRef,
)
from datahub.ingestion.source.bigquery_v2.bigquery_config import BigQueryV2Config
from datahub.ingestion.source.bigquery_v2.bigquery_data_reader import BigQueryDataReader
from datahub.ingestion.source.bigquery_v2.bigquery_platform_resource_helper import (
    BigQueryLabel,
    BigQueryLabelInfo,
    BigQueryPlatformResourceHelper,
)
from datahub.ingestion.source.bigquery_v2.bigquery_report import BigQueryV2Report
from datahub.ingestion.source.bigquery_v2.bigquery_schema import (
    BigqueryColumn,
    BigqueryDataset,
    BigqueryProject,
    BigQuerySchemaApi,
    BigqueryTable,
    BigqueryTableConstraint,
    BigqueryTableSnapshot,
    BigqueryView,
)
from datahub.ingestion.source.bigquery_v2.bigquery_sharing import (
    BigQuerySharingHandler,
)
from datahub.ingestion.source.bigquery_v2.bigquery_unread_parts import (
    UnreadPartOutcome,
)
from datahub.ingestion.source.bigquery_v2.common import (
    BQ_EXTERNAL_DATASET_URL_TEMPLATE,
    BQ_EXTERNAL_TABLE_URL_TEMPLATE,
    BigQueryFilter,
    BigQueryIdentifierBuilder,
)
from datahub.ingestion.source.bigquery_v2.profiling.profiler import BigqueryProfiler
from datahub.ingestion.source.bigquery_v2.queries import BigqueryTableType
from datahub.ingestion.source.common.gcp_errors import is_service_disabled
from datahub.ingestion.source.common.subtypes import (
    DatasetContainerSubTypes,
    DatasetSubTypes,
)
from datahub.ingestion.source.sql.sql_utils import (
    add_table_to_schema_container,
    check_table_with_profile_pattern,
    gen_database_container,
    gen_schema_container,
    get_domain_wu,
)
from datahub.ingestion.source_report.ingestion_stage import (
    METADATA_EXTRACTION,
    IngestionHighStage,
)
from datahub.metadata.com.linkedin.pegasus2avro.common import (
    Status,
    SubTypes,
    TimeStamp,
)
from datahub.metadata.com.linkedin.pegasus2avro.dataset import (
    DatasetProperties,
    ViewProperties,
)
from datahub.metadata.com.linkedin.pegasus2avro.schema import (
    ArrayType,
    BooleanType,
    BytesType,
    DateType,
    ForeignKeyConstraint,
    MySqlDDL,
    NullType,
    NumberType,
    RecordType,
    SchemaField,
    SchemaFieldDataType,
    SchemaMetadata,
    StringType,
    TimeType,
)
from datahub.metadata.schema_classes import (
    DataPlatformInstanceClass,
    DatasetProfileClass,
    GlobalTagsClass,
    PartitionSpecClass,
    PartitionTypeClass,
    TagAssociationClass,
)
from datahub.metadata.urns import TagUrn
from datahub.sql_parsing.schema_resolver import SchemaResolver
from datahub.utilities.file_backed_collections import FileBackedDict
from datahub.utilities.groupby import groupby_unsorted
from datahub.utilities.hive_schema_to_avro import (
    HiveColumnToAvroConverter,
    get_schema_fields_for_hive_column,
)
from datahub.utilities.perf_timer import PerfTimer
from datahub.utilities.ratelimiter import RateLimiter
from datahub.utilities.registries.domain_registry import DomainRegistry
from datahub.utilities.threaded_iterator_executor import ThreadedIteratorExecutor

ENCODED_TAG_PREFIX = "urn_li_encoded_tag_"

logger: logging.Logger = logging.getLogger(__name__)
# Handle table snapshots
# See https://cloud.google.com/bigquery/docs/table-snapshots-intro.
SNAPSHOT_TABLE_REGEX = re.compile(r"^(.+)@(\d{13})$")
CLUSTERING_COLUMN_TAG = "CLUSTERING_COLUMN"

# Upper bound on the number of materialized views for which we fetch stats via
# tables.get within a single (project, dataset). Materialized views are
# structurally rare, but this caps the serial metadata fetch on the schema
# critical path for estates with an unusually large number of MVs. Beyond this
# limit the fetch is skipped and a warning is emitted; the views are still
# ingested, just without row count / size stats.
_MAX_MV_STATS_PER_DATASET = 1000
# After this many consecutive tables.get failures in one (project, dataset),
# skip stats fetches for the rest of that dataset: a systematic error
# (permissions, quota) fails every call, and retry=None only bounds each
# failure's duration, not how many we attempt.
_MV_STATS_MAX_CONSECUTIVE_FAILURES = 5

# Dynamic batch sizing constants for sharded table optimization
# For datasets with many tables, we increase batch size to reduce API calls
# Thresholds chosen based on typical BigQuery dataset sizes:
# - Small datasets (<100 tables): use base batch size
# - Medium datasets (100-200 tables): 2x batch size (max 300)
# - Large datasets (>200 tables): 3x batch size (max 500)
DYNAMIC_BATCH_HIGH_TABLE_THRESHOLD = 200
DYNAMIC_BATCH_LOW_TABLE_THRESHOLD = 100
DYNAMIC_BATCH_HIGH_MULTIPLIER = 3
DYNAMIC_BATCH_LOW_MULTIPLIER = 2
DYNAMIC_BATCH_MAX_SIZE_HIGH = 500
DYNAMIC_BATCH_MAX_SIZE_LOW = 300


def calculate_dynamic_batch_size(base_batch_size: int, table_count: int) -> int:
    """Scale batch size for datasets with many tables (typically sharded tables)."""
    if table_count > DYNAMIC_BATCH_HIGH_TABLE_THRESHOLD:
        return min(
            base_batch_size * DYNAMIC_BATCH_HIGH_MULTIPLIER,
            DYNAMIC_BATCH_MAX_SIZE_HIGH,
        )
    elif table_count > DYNAMIC_BATCH_LOW_TABLE_THRESHOLD:
        return min(
            base_batch_size * DYNAMIC_BATCH_LOW_MULTIPLIER,
            DYNAMIC_BATCH_MAX_SIZE_LOW,
        )
    else:
        return base_batch_size


def is_shard_newer(shard: str, stored_shard: str) -> bool:
    """
    Compare shard IDs: numeric comparison for all-digit shards, lexicographic otherwise.

    Note: Numeric comparison on mixed-length shards may be semantically incorrect
    (e.g., "2024" > "20230101"), but BigQuery uses consistent shard formats per table.
    """
    if shard.isdigit() and stored_shard.isdigit():
        return int(shard) > int(stored_shard)
    else:
        return shard > stored_shard


class BigQuerySchemaGenerator:
    # https://cloud.google.com/bigquery/docs/reference/standard-sql/data-types
    # Note: We use the hive schema parser to parse nested BigQuery types. We also have
    # some extra type mappings in that file.
    BIGQUERY_FIELD_TYPE_MAPPINGS: Dict[
        str,
        Type[
            Union[
                ArrayType,
                BytesType,
                BooleanType,
                NumberType,
                RecordType,
                StringType,
                TimeType,
                DateType,
                NullType,
            ]
        ],
    ] = {
        "BYTES": BytesType,
        "BOOL": BooleanType,
        "INT": NumberType,
        "INT64": NumberType,
        "SMALLINT": NumberType,
        "INTEGER": NumberType,
        "BIGINT": NumberType,
        "TINYINT": NumberType,
        "BYTEINT": NumberType,
        "BIGNUMERIC": NumberType,
        "NUMERIC": NumberType,
        "DECIMAL": NumberType,
        "BIGDECIMAL": NumberType,
        "FLOAT64": NumberType,
        "RANGE": NullType,
        "STRING": StringType,
        "TIME": TimeType,
        "TIMESTAMP": TimeType,
        "DATE": DateType,
        "DATETIME": TimeType,
        "GEOGRAPHY": NullType,
        "JSON": RecordType,
        "INTERVAL": NullType,
        "ARRAY": ArrayType,
        "STRUCT": RecordType,
    }

    def __init__(
        self,
        config: BigQueryV2Config,
        report: BigQueryV2Report,
        bigquery_data_dictionary: BigQuerySchemaApi,
        domain_registry: Optional[DomainRegistry],
        sql_parser_schema_resolver: SchemaResolver,
        profiler: BigqueryProfiler,
        identifiers: BigQueryIdentifierBuilder,
        filters: BigQueryFilter,
        shard_matcher: BigQueryShardPatternMatcher,
        graph: Optional[DataHubGraph] = None,
        sharing_handler: Optional[BigQuerySharingHandler] = None,
        *,
        # Default: every project counts as ingested before, so the failure stays.
        project_in_last_state: Callable[[str], bool] = lambda _: True,
        # Keeps an unread project, or a dataset in it, from stale removal. UNSAFE
        # (the default) keeps the failure.
        keep_unread_part: Callable[
            [str, Optional[str]], UnreadPartOutcome
        ] = lambda _p, _d: UnreadPartOutcome.UNSAFE,
    ):
        self.config = config
        self.report = report
        self.schema_api = bigquery_data_dictionary
        self.domain_registry = domain_registry
        self.sql_parser_schema_resolver = sql_parser_schema_resolver
        self.profiler = profiler
        self.identifiers = identifiers
        self.filters = filters
        self.shard_matcher = shard_matcher
        self.graph = graph
        self.sharing_handler = sharing_handler
        self.project_in_last_state = project_in_last_state
        self.keep_unread_part = keep_unread_part
        # Read by queries extraction, which starts after every project is processed.
        self.projects_without_bigquery: Set[str] = set()
        # Datasets whose tables were listed, and the projects and datasets skipped
        # without failing the run; together they tell whether the run read anything.
        self.datasets_read: Set[str] = set()
        self.parts_skipped: Set[str] = set()

        self.classification_handler = ClassificationHandler(self.config, self.report)
        self.data_reader: Optional[BigQueryDataReader] = None
        if self.classification_handler.is_classification_enabled():
            self.data_reader = BigQueryDataReader.create(
                self.config.get_bigquery_client()
            )

        # Per-(project, dataset) bookkeeping for materialized-view stats fetches.
        # The rate limiter is NOT built here: it is the per-dataset limiter
        # `_process_schema` builds for `get_columns_for_dataset`, threaded
        # through to the fetch so `requests_per_min` means per-dataset on both
        # paths (a second, __init__-scoped limiter would add its bucket to this
        # one and make the config mean two different things at once).
        self._mv_stats_fetch_count: Dict[str, int] = defaultdict(int)
        self._mv_stats_cap_warned: Set[str] = set()
        self._mv_stats_consecutive_failures: Dict[str, int] = defaultdict(int)
        self._mv_stats_consecutive_warned: Set[str] = set()

        # Global store of table identifiers for lineage filtering
        self.table_refs: Set[str] = set()
        # Dataset locations seen during schema extraction; consumed downstream
        # to auto-extend region_qualifiers and avoid silent INFORMATION_SCHEMA misses.
        self.discovered_locations: Set[str] = set()

        # Maps project -> view_ref, so we can find all views in a project
        self.view_refs_by_project: Dict[str, Set[str]] = defaultdict(set)
        # Maps project -> snapshot_ref, so we can find all snapshots in a project
        self.snapshot_refs_by_project: Dict[str, Set[str]] = defaultdict(set)
        # Maps view ref -> actual sql
        self.view_definitions: FileBackedDict[str] = FileBackedDict()
        # Maps snapshot ref -> Snapshot
        self.snapshots_by_ref: FileBackedDict[BigqueryTableSnapshot] = FileBackedDict()
        # Add External BQ table
        self.external_tables: Dict[str, BigqueryTable] = defaultdict()
        self.bq_external_table_pattern = (
            r".*create\s+external\s+table\s+`?(?:project_id\.)?.*`?"
        )

        bq_project = (
            self.config.project_on_behalf
            if self.config.project_on_behalf
            else self.config.credential.project_id
            if self.config.credential
            else None
        )

        self.platform_resource_helper: BigQueryPlatformResourceHelper = (
            BigQueryPlatformResourceHelper(
                bq_project,
                self.graph,
            )
        )

    @property
    def store_table_refs(self):
        return (
            self.config.include_table_lineage
            or self.config.include_usage_statistics
            or self.config.use_queries_v2
        )

    def modified_base32decode(self, text_to_decode: str) -> str:
        # When we sync from DataHub to BigQuery, we encode the tags as modified base32 strings.
        # BiqQuery labels only support lowercase letters, international characters, numbers, or underscores.
        # So we need to modify the base32 encoding to replace the padding character `=` with `_` and convert to lowercase.
        if not text_to_decode.startswith("%s" % ENCODED_TAG_PREFIX):
            return text_to_decode
        text_to_decode = (
            text_to_decode.replace(ENCODED_TAG_PREFIX, "").upper().replace("_", "=")
        )
        text = b32decode(text_to_decode.encode("utf-8")).decode("utf-8")
        return text

    def get_project_workunits(
        self, project: BigqueryProject
    ) -> Iterable[MetadataWorkUnit]:
        with self.report.new_stage(f"{project.id}: {METADATA_EXTRACTION}"):
            logger.info(f"Processing project: {project.id}")
            yield from self._process_project(project)

    def get_dataplatform_instance_aspect(
        self, dataset_urn: str, project_id: str
    ) -> MetadataWorkUnit:
        aspect = DataPlatformInstanceClass(
            platform=self.identifiers.make_data_platform_urn(),
            instance=self.identifiers.make_dataplatform_instance_urn(project_id),
        )
        return MetadataChangeProposalWrapper(
            entityUrn=dataset_urn, aspect=aspect
        ).as_workunit()

    def gen_dataset_key(self, db_name: str, schema: str) -> ContainerKey:
        return BigQueryDatasetKey(
            project_id=db_name,
            dataset_id=schema,
            platform=self.identifiers.platform,
            env=self.config.env,
            backcompat_env_as_instance=True,
        )

    def gen_project_id_key(self, database: str) -> ContainerKey:
        return ProjectIdKey(
            project_id=database,
            platform=self.identifiers.platform,
            env=self.config.env,
            backcompat_env_as_instance=True,
        )

    def gen_project_id_containers(self, database: str) -> Iterable[MetadataWorkUnit]:
        database_container_key = self.gen_project_id_key(database)

        yield from gen_database_container(
            database=database,
            name=database,
            qualified_name=database,
            sub_types=[DatasetContainerSubTypes.BIGQUERY_PROJECT],
            domain_registry=self.domain_registry,
            domain_config=self.config.domain,
            database_container_key=database_container_key,
        )

    def gen_dataset_containers(
        self,
        dataset: str,
        project_id: str,
        description: Optional[str] = None,
        tags: Optional[Dict[str, str]] = None,
        extra_properties: Optional[Dict[str, str]] = None,
        created: Optional[int] = None,
        last_modified: Optional[int] = None,
        is_linked_dataset: bool = False,
    ) -> Iterable[MetadataWorkUnit]:
        schema_container_key = self.gen_dataset_key(project_id, dataset)

        tags_joined: List[str] = []
        if tags and self.config.capture_dataset_label_as_tag:
            for k, v in tags.items():
                if is_tag_allowed(self.config.capture_dataset_label_as_tag, k):
                    tag_urn = TagUrn.from_string(self.make_tag_urn_from_label(k, v))
                    label = BigQueryLabel(key=k, value=v)
                    try:
                        platform_resource: PlatformResource = self.platform_resource_helper.generate_label_platform_resource(
                            label, tag_urn, managed_by_datahub=False
                        )
                        label_info: BigQueryLabelInfo = (
                            platform_resource.resource_info.value.as_pydantic_object(  # type: ignore
                                BigQueryLabelInfo
                            )
                        )
                        tag_urn = TagUrn.from_string(label_info.datahub_urn)

                        yield from self.platform_resource_helper.emit_platform_resource_once(
                            platform_resource
                        )
                    except ValueError as e:
                        logger.warning(
                            f"Failed to generate platform resource for label {k}:{v}: {e}"
                        )
                    tags_joined.append(tag_urn.name)

        database_container_key = self.gen_project_id_key(database=project_id)

        yield from gen_schema_container(
            database=project_id,
            schema=dataset,
            qualified_name=f"{project_id}.{dataset}",
            sub_types=[
                DatasetContainerSubTypes.BIGQUERY_LINKED_DATASET
                if is_linked_dataset
                else DatasetContainerSubTypes.BIGQUERY_DATASET
            ],
            domain_registry=self.domain_registry,
            domain_config=self.config.domain,
            schema_container_key=schema_container_key,
            database_container_key=database_container_key,
            description=description,
            external_url=(
                BQ_EXTERNAL_DATASET_URL_TEMPLATE.format(
                    project=project_id, dataset=dataset
                )
                if self.config.include_external_url
                else None
            ),
            tags=tags_joined,
            extra_properties=extra_properties,
            created=created,
            last_modified=last_modified,
        )

    def _skip_unread_project(self, project_id: str) -> UnreadPartOutcome:
        outcome = self.keep_unread_part(project_id, None)
        if outcome is not UnreadPartOutcome.UNSAFE:
            self.parts_skipped.add(project_id)
        return outcome

    def _process_project(
        self, bigquery_project: BigqueryProject
    ) -> Iterable[MetadataWorkUnit]:
        db_tables: Dict[str, List[BigqueryTable]] = {}

        project_id = bigquery_project.id
        try:
            bigquery_project.datasets = self.schema_api.get_datasets_for_project_id(
                project_id,
                dataset_filter=lambda dataset_name: self.filters.is_dataset_allowed(
                    dataset_name=dataset_name, project_id=project_id
                ),
            )
        except Exception as e:
            bigquery_off = "not enabled BigQuery." in str(e)
            if bigquery_off:
                self.projects_without_bigquery.add(project_id)
            if self.config.project_ids and bigquery_off:
                action_mesage = (
                    "The project has not enabled BigQuery API. "
                    "Did you mistype project id in recipe ?"
                )
            elif bigquery_off and not self.project_in_last_state(project_id):
                self.report.warning(
                    title="BigQuery API not enabled for project",
                    message="Skipped: the BigQuery API is not enabled in this project. "
                    "Add it to `project_id_pattern.deny` to stop this warning.",
                    context=project_id,
                    exc=e,
                )
                return None
            elif isinstance(e, GoogleAPICallError) and is_service_disabled(
                e, match_message=True
            ):
                # Activation is checked on the calling project, so every project
                # fails the same way: a recipe mistake, not an unread project.
                action_mesage = (
                    "The BigQuery API is disabled in the project that runs the "
                    "queries. Enable it, or use credentials of a project that has it."
                )
            elif bigquery_off:
                outcome = self._skip_unread_project(project_id)
                if outcome is UnreadPartOutcome.KEPT:
                    self.report.warning(
                        title="Unable to get datasets for project",
                        message="The BigQuery API is not enabled in this project, but "
                        "its metadata was ingested before, so its entities are kept. "
                        "Add the project to `project_id_pattern.deny` to retire it, "
                        "or enable the BigQuery API again.",
                        context=project_id,
                        exc=e,
                    )
                    return None
                if outcome is UnreadPartOutcome.NOTHING_TO_DELETE:
                    self.report.warning(
                        title="Unable to get datasets for project",
                        message="The BigQuery API is not enabled in this project. Add "
                        "the project to `project_id_pattern.deny`, or enable the "
                        "BigQuery API again.",
                        context=project_id,
                        exc=e,
                    )
                    return None
                action_mesage = (
                    "The BigQuery API is not enabled in this project, but its metadata "
                    "was ingested before. Add the project to `project_id_pattern.deny` "
                    "to retire it, or enable the BigQuery API again."
                )
            else:
                outcome = self._skip_unread_project(project_id)
                if outcome is UnreadPartOutcome.KEPT:
                    self.report.warning(
                        title="Unable to get datasets for project",
                        message="Its entities from the last run are kept. Does your "
                        "service account have `bigquery.datasets.get` and "
                        "INFORMATION_SCHEMA query permissions? Assign predefined role "
                        "`roles/bigquery.metadataViewer` and ensure "
                        "`bigquery.jobs.create` permission is granted.",
                        context=project_id,
                        exc=e,
                    )
                    return None
                action_mesage = (
                    "Does your service account have `bigquery.datasets.get` and "
                    "INFORMATION_SCHEMA query permissions? "
                    "Assign predefined role `roles/bigquery.metadataViewer` and ensure "
                    "`bigquery.jobs.create` permission is granted."
                )
                if outcome is UnreadPartOutcome.NOTHING_TO_DELETE:
                    self.report.warning(
                        title="Unable to get datasets for project",
                        message=action_mesage,
                        context=project_id,
                        exc=e,
                    )
                    return None

            # Stale-entity removal is skipped for the whole run.
            self.report.failure(
                title="Unable to get datasets for project",
                message=action_mesage,
                context=project_id,
                exc=e,
            )
            return None

        if len(bigquery_project.datasets) == 0:
            action_message = (
                "Either there are no datasets in this project or missing `bigquery.datasets.get` permission. "
                "You can assign predefined roles/bigquery.metadataViewer role to your service account."
            )
            if self.config.exclude_empty_projects:
                self.report.report_dropped(project_id)
                logger.info(
                    f"Excluded project '{project_id}' since no datasets were found. {action_message}"
                )
            else:
                if self.config.include_schema_metadata:
                    yield from self.gen_project_id_containers(project_id)
                self.report.warning(
                    title="No datasets found in project",
                    message=action_message,
                    context=project_id,
                )
            return

        if self.config.include_schema_metadata:
            yield from self.gen_project_id_containers(project_id)

        self.report.num_project_datasets_to_scan[project_id] = len(
            bigquery_project.datasets
        )
        if self.sharing_handler is not None:
            # Must precede the fan-out: it writes the shared lookup the per-dataset workers read.
            self.sharing_handler.populate_for_project(
                project_id, bigquery_project.datasets
            )
        yield from self._process_project_datasets(bigquery_project, db_tables)

        if self.config.is_profiling_enabled():
            logger.info(f"Starting profiling project {project_id}")
            with self.report.new_high_stage(IngestionHighStage.PROFILING):
                yield from self.profiler.get_workunits(
                    project_id=project_id,
                    tables=db_tables,
                )

    def _process_project_datasets(
        self,
        bigquery_project: BigqueryProject,
        db_tables: Dict[str, List[BigqueryTable]],
    ) -> Iterable[MetadataWorkUnit]:
        db_views: Dict[str, List[BigqueryView]] = {}
        db_snapshots: Dict[str, List[BigqueryTableSnapshot]] = {}
        project_id = bigquery_project.id

        def _process_schema_worker(
            bigquery_dataset: BigqueryDataset,
        ) -> Iterable[MetadataWorkUnit]:
            if not is_schema_allowed(
                self.config.dataset_pattern,
                bigquery_dataset.name,
                project_id,
                self.config.match_fully_qualified_names,
            ):
                self.report.report_dropped(f"{bigquery_dataset.name}.*")
                return
            try:
                for wu in self._process_schema(
                    project_id, bigquery_dataset, db_tables, db_views, db_snapshots
                ):
                    yield wu
                self.datasets_read.add(f"{project_id}.{bigquery_dataset.name}")
            except Exception as e:
                # If configuration indicates we need table data access (for profiling or use_tables_list_query_v2),
                # include bigquery.tables.getData in the error message since that's likely the missing permission
                if self.config.have_table_data_read_permission:
                    action_mesage = "Does your service account have bigquery.tables.list, bigquery.routines.get, bigquery.routines.list, bigquery.tables.getData permissions?"
                else:
                    action_mesage = "Does your service account have bigquery.tables.list, bigquery.routines.get, bigquery.routines.list permissions?"

                # A kept dataset is named again in the stale-removal "kept
                # entities" warning; without a keep, stale removal is skipped.
                outcome = self.keep_unread_part(project_id, bigquery_dataset.name)
                if outcome is UnreadPartOutcome.UNSAFE:
                    report = self.report.failure
                else:
                    report = self.report.warning
                    self.parts_skipped.add(f"{project_id}.{bigquery_dataset.name}")
                report(
                    title="Unable to get tables for dataset",
                    message=action_mesage,
                    context=f"{project_id}.{bigquery_dataset.name}",
                    exc=e,
                )

        for wu in ThreadedIteratorExecutor.process(
            worker_func=_process_schema_worker,
            args_list=[(bq_dataset,) for bq_dataset in bigquery_project.datasets],
            max_workers=self.config.max_threads_dataset_parallelism,
        ):
            yield wu

    def _add_table_to_refs(
        self, table_item: TableListItem, project_id: str, dataset_name: str
    ) -> None:
        """Add a table to table_refs if it passes pattern filtering."""
        table_id = table_item.table_id
        table_type = getattr(table_item, "table_type", None)

        identifier = BigqueryTableIdentifier(
            project_id=project_id,
            dataset=dataset_name,
            table=table_id,
        )

        logger.debug(f"Processing {table_type}: {identifier.raw_table_name()}")

        # table_refs feeds the COPY edge, queries-v2, audit-log lineage, and usage, so gating a
        # linked dataset's views/snapshots here affects all four. list_tables spells MVs with "_".
        pattern = self.config.table_pattern
        pattern_name = "table_pattern"
        if (
            self.sharing_handler is not None
            and self.sharing_handler.get_info(project_id, dataset_name) is not None
        ):
            normalized_type = (table_type or "").replace("_", " ")
            # include_views / include_table_snapshots mean "ingest this object's schema"
            # (sql_config.py:87-89), not "include it in lineage", so they don't gate this path.
            if normalized_type in (
                BigqueryTableType.VIEW,
                BigqueryTableType.MATERIALIZED_VIEW,
            ):
                pattern, pattern_name = self.config.view_pattern, "view_pattern"
            elif normalized_type == BigqueryTableType.SNAPSHOT:
                pattern, pattern_name = (
                    self.config.table_snapshot_pattern,
                    "table_snapshot_pattern",
                )
        if not pattern.allowed(identifier.raw_table_name()):
            logger.debug(f"Dropped by {pattern_name}: {identifier.raw_table_name()}")
            self.report.report_dropped(identifier.raw_table_name())
            return

        try:
            table_ref = str(BigQueryTableRef(identifier).get_sanitized_table_ref())
            self.table_refs.add(table_ref)
            logger.debug(f"Added to table_refs: {table_ref}")
        except Exception as e:
            logger.warning(f"Could not create table ref for {table_item.path}: {e}")

    def _process_schema(
        self,
        project_id: str,
        bigquery_dataset: BigqueryDataset,
        db_tables: Dict[str, List[BigqueryTable]],
        db_views: Dict[str, List[BigqueryView]],
        db_snapshots: Dict[str, List[BigqueryTableSnapshot]],
    ) -> Iterable[MetadataWorkUnit]:
        dataset_name = bigquery_dataset.name

        if bigquery_dataset.location:
            # BigLake/Omni locations (aws-*, azure-*) are not valid
            # INFORMATION_SCHEMA region qualifiers, so skip auto-detection.
            if bigquery_dataset.is_biglake_dataset():
                self.report.num_biglake_datasets_skipped_for_region_autodetect += 1
            else:
                self.discovered_locations.add(bigquery_dataset.location)

        if self.config.include_schema_metadata:
            yield from self.gen_dataset_containers(
                dataset=dataset_name,
                project_id=project_id,
                tags=bigquery_dataset.labels,
                extra_properties=self._dataset_container_properties(
                    project_id, dataset_name, bigquery_dataset
                ),
                is_linked_dataset=(
                    self.config.include_linked_dataset_lineage
                    and bigquery_dataset.is_linked_dataset()
                ),
                description=bigquery_dataset.comment,
                created=make_ts_millis(bigquery_dataset.created)
                if bigquery_dataset.created
                else None,
                last_modified=make_ts_millis(bigquery_dataset.last_altered)
                if bigquery_dataset.last_altered
                else None,
            )

        columns = None
        constraints: Optional[Dict[str, List[BigqueryTableConstraint]]] = None

        rate_limiter: Optional[RateLimiter] = None
        if self.config.rate_limit:
            rate_limiter = RateLimiter(
                max_calls=self.config.requests_per_min, period=60
            )

        if not self.config.include_schema_metadata and self.store_table_refs:
            # Need table_refs to calculate lineage and usage
            logger.debug(
                f"Lightweight table discovery for dataset {dataset_name} in project {project_id}"
            )

            sharded_tables: Dict[str, Tuple[TableListItem, str]] = {}
            non_sharded_tables: List[TableListItem] = []

            for table_item in self.schema_api.list_tables(dataset_name, project_id):
                table_id = table_item.table_id

                match = self.shard_matcher.match(table_id)
                if match:
                    base_name = BigqueryTableIdentifier.extract_base_table_name(
                        table_id, dataset_name, match
                    )
                    shard = match[3]

                    self.report.num_sharded_tables_scanned += 1

                    if base_name not in sharded_tables:
                        sharded_tables[base_name] = (table_item, shard)
                        logger.debug(
                            f"Found sharded table base {project_id}.{dataset_name}.{base_name} "
                            f"(initial shard: {table_id})"
                        )
                    else:
                        stored_shard = sharded_tables[base_name][1]
                        if is_shard_newer(shard, stored_shard):
                            logger.debug(
                                f"Updating sharded table {project_id}.{dataset_name}.{base_name} "
                                f"to use newer shard {table_id} (was {sharded_tables[base_name][0].table_id})"
                            )
                            sharded_tables[base_name] = (table_item, shard)
                        else:
                            logger.debug(
                                f"Skipping older shard {project_id}.{dataset_name}.{table_id} "
                                f"(keeping {sharded_tables[base_name][0].table_id})"
                            )
                        self.report.num_sharded_tables_deduped += 1
                    continue

                non_sharded_tables.append(table_item)

            for _base_name, (table_item, _shard) in sharded_tables.items():
                self._add_table_to_refs(table_item, project_id, dataset_name)

            for table_item in non_sharded_tables:
                self._add_table_to_refs(table_item, project_id, dataset_name)
            return

        # `columns` is a file-backed dict holding a temp sqlite file; acquire and
        # consume it inside the try so any failure - fetching columns/constraints
        # or downstream processing - still closes the temp file deterministically.
        try:
            if self.config.include_schema_metadata:
                columns = self.schema_api.get_columns_for_dataset(
                    project_id=project_id,
                    dataset_name=dataset_name,
                    column_limit=self.config.column_limit,
                    run_optimized_column_query=self.config.run_optimized_column_query,
                    extract_policy_tags_from_catalog=self.config.extract_policy_tags_from_catalog,
                    report=self.report,
                    rate_limiter=rate_limiter,
                )
                if (
                    self.config.include_table_constraints
                    and bigquery_dataset.supports_table_constraints()
                ):
                    constraints = self.schema_api.get_table_constraints_for_dataset(
                        project_id=project_id,
                        dataset_name=dataset_name,
                        report=self.report,
                    )

            if self.config.include_tables:
                db_tables[dataset_name] = list(
                    self.get_tables_for_dataset(project_id, bigquery_dataset)
                )

                for table in db_tables[dataset_name]:
                    table_columns = (
                        columns.get(table.name, []) if columns is not None else []
                    )
                    table_constraints = (
                        constraints.get(table.name, []) if constraints else []
                    )

                    table.constraints = table_constraints
                    table_wu_generator = self._process_table(
                        table=table,
                        columns=table_columns,
                        project_id=project_id,
                        dataset_name=dataset_name,
                    )
                    yield from classification_workunit_processor(
                        table_wu_generator,
                        self.classification_handler,
                        self.data_reader,
                        [project_id, dataset_name, table.name],
                        data_reader_kwargs=dict(
                            sample_size_percent=(
                                self.config.classification.sample_size
                                * SAMPLE_SIZE_MULTIPLIER
                                / table.rows_count
                                if table.rows_count
                                else None
                            )
                        ),
                    )

            # Views/snapshots get last_altered/row/size only from the undocumented __TABLES__
            # (PARTITIONS does not cover them), so gate that solely on the legacy opt-in.
            fetch_legacy_table_stats = self.config.use_legacy_table_stats

            if self.config.include_views:
                db_views[dataset_name] = list(
                    self.schema_api.get_views_for_dataset(
                        project_id,
                        dataset_name,
                        fetch_legacy_table_stats,
                        self.report,
                    )
                )
                yield from self._process_views_for_dataset(
                    project_id=project_id,
                    dataset_name=dataset_name,
                    views=db_views[dataset_name],
                    columns=columns,
                    rate_limiter=rate_limiter,
                )

            if self.config.include_table_snapshots:
                db_snapshots[dataset_name] = list(
                    self.schema_api.get_snapshots_for_dataset(
                        project_id,
                        dataset_name,
                        fetch_legacy_table_stats,
                        self.report,
                    )
                )

                for snapshot in db_snapshots[dataset_name]:
                    snapshot_columns = (
                        columns.get(snapshot.name, []) if columns is not None else []
                    )
                    yield from self._process_snapshot(
                        snapshot=snapshot,
                        columns=snapshot_columns,
                        project_id=project_id,
                        dataset_name=dataset_name,
                    )
        finally:
            if columns is not None:
                columns.close()

    def _dataset_container_properties(
        self, project_id: str, dataset_name: str, bigquery_dataset: BigqueryDataset
    ) -> Optional[Dict[str, str]]:
        properties: Dict[str, str] = {}
        if bigquery_dataset.location:
            properties["location"] = bigquery_dataset.location
        sharing_info = (
            self.sharing_handler.get_info(project_id, dataset_name)
            if self.sharing_handler is not None
            else None
        )
        if sharing_info is not None:
            properties.update(sharing_info.to_extra_properties())
        return properties or None

    def _process_table(
        self,
        table: BigqueryTable,
        columns: List[BigqueryColumn],
        project_id: str,
        dataset_name: str,
    ) -> Iterable[MetadataWorkUnit]:
        table_identifier = BigqueryTableIdentifier(project_id, dataset_name, table.name)

        self.report.report_entity_scanned(table_identifier.raw_table_name())
        logger.debug(
            f"Full schema processing - Scanning TABLE: {table_identifier.raw_table_name()}"
        )

        if not self.config.table_pattern.allowed(table_identifier.raw_table_name()):
            logger.debug(
                f"Full schema processing - Dropped TABLE by table_pattern: {table_identifier.raw_table_name()}"
            )
            self.report.report_dropped(table_identifier.raw_table_name())
            return

        if self.store_table_refs:
            table_ref = str(
                BigQueryTableRef(table_identifier).get_sanitized_table_ref()
            )
            self.table_refs.add(table_ref)
            logger.debug(
                f"Full schema processing - Added TABLE to table_refs: {table_ref}"
            )
        table.column_count = len(columns)

        if not table.column_count:
            logger.warning(
                f"Table doesn't have any column or unable to get columns for table: {table_identifier}"
            )

        # If table has partitioning, attach the resolved partition columns. Build the
        # tuple in partition-field order (not physical schema order) so columns[i]
        # corresponds to fields[i], and only attach when every field resolved to a
        # column: a partial tuple is a fields/columns length mismatch that PartitionInfo
        # rejects, and there is no correct positional mapping for it anyway.
        if table.partition_info and table.partition_info.fields:
            columns_by_name = {column.name: column for column in columns}
            matched_columns = tuple(
                columns_by_name[field]
                for field in table.partition_info.fields
                if field in columns_by_name
            )
            if len(matched_columns) == len(table.partition_info.fields):
                table.partition_info = replace(
                    table.partition_info, columns=matched_columns
                )
        yield from self.gen_table_dataset_workunits(
            table, columns, project_id, dataset_name
        )

    def _mv_stats_in_profile_pattern(
        self, project_id: str, dataset_name: str, table_name: str
    ) -> bool:
        """Single predicate for both the fetch and the emit side.

        These two must agree: gating only the emit side means an excluded view
        still costs a tables.get whose result is then discarded. `view_pattern`
        is checked here (not just in `_process_view`) because the fetch runs
        before `_process_view` applies it, so an excluded materialized view
        would otherwise consume a tables.get call and count toward the
        per-dataset cap before being dropped.
        """
        table_name_fqn = f"{project_id}.{dataset_name}.{table_name}"
        return self.config.view_pattern.allowed(table_name_fqn) and (
            check_table_with_profile_pattern(
                self.config.profile_pattern,
                table_name_fqn,
            )
        )

    def _enrich_materialized_view_stats(
        self,
        view: BigqueryView,
        project_id: str,
        dataset_name: str,
        rate_limiter: Optional[RateLimiter] = None,
    ) -> None:
        """Populate row count / size / last-altered for a materialized view via tables.get.

        No-op when the legacy `__TABLES__` path already supplied stats (so the two
        configs never duplicate work). Bounded per (project, dataset) to avoid a
        serial fetch dominating the schema critical path on estates with many MVs.

        `rate_limiter` is the per-dataset limiter from `_process_schema` (shared
        with `get_columns_for_dataset`); None when `rate_limit` is off.

        Note this also fills `last_altered`, which flows into
        `DatasetProperties.lastModified` — so enabling MV stats changes that field
        too, not just the emitted `datasetProfile`.
        """
        if not self.config.include_materialized_view_stats:
            return
        if not self._mv_stats_in_profile_pattern(project_id, dataset_name, view.name):
            return
        if view.rows_count is not None:
            self.report.num_mv_stats_skipped_legacy += 1
            return

        cap_key = f"{project_id}.{dataset_name}"
        # A systematic error (permissions, quota) fails every call; after K in a
        # row, skip the rest of this dataset so the schema path isn't dominated
        # by per-call timeouts on a broken estate.
        if (
            self._mv_stats_consecutive_failures[cap_key]
            >= _MV_STATS_MAX_CONSECUTIVE_FAILURES
        ):
            self.report.num_mv_stats_skipped_consecutive += 1
            if cap_key not in self._mv_stats_consecutive_warned:
                self._mv_stats_consecutive_warned.add(cap_key)
                self.report.warning(
                    title="Materialized view stats skipped",
                    message=(
                        f"Skipped materialized view stats for the rest of {cap_key} "
                        f"after {_MV_STATS_MAX_CONSECUTIVE_FAILURES} consecutive "
                        f"tables.get failures; remaining MVs in this dataset will "
                        f"be ingested without row count / size stats. Fix the "
                        f"failure (see prior warnings) rather than raising this "
                        f"threshold."
                    ),
                    context=cap_key,
                )
            return
        if self._mv_stats_fetch_count[cap_key] >= _MAX_MV_STATS_PER_DATASET:
            self.report.num_mv_stats_skipped_cap += 1
            if cap_key not in self._mv_stats_cap_warned:
                self._mv_stats_cap_warned.add(cap_key)
                # The cap counts attempts, not successes — a failed call still
                # costs up to the request timeout, so it is work the cap exists
                # to bound. But an operator who hits the cap purely because every
                # call failed needs pointing at the failure, not at the cap, so
                # say which it was.
                failed = self.report.num_mv_stats_failed
                self.report.warning(
                    title="Materialized view stats skipped",
                    message=(
                        "Reached the per-dataset materialized view stats cap; "
                        "remaining materialized views in this dataset will be "
                        "ingested without row count / size stats."
                        + (
                            f" Note {failed} fetch(es) failed — if that accounts "
                            "for most of the cap, fix the failure rather than "
                            "raising the cap."
                            if failed
                            else ""
                        )
                    ),
                    context=cap_key,
                )
            return

        self._mv_stats_fetch_count[cap_key] += 1

        table = self.schema_api.get_materialized_views_metadata(
            project_id,
            dataset_name,
            view.name,
            self.report,
            rate_limiter=rate_limiter,
        )
        if table is None:
            self._mv_stats_consecutive_failures[cap_key] += 1
            return
        # A successful call resets the streak; a no-stats result is not a failure.
        self._mv_stats_consecutive_failures[cap_key] = 0

        # Use is-not-None checks so a zero-row / zero-byte MV still records 0.
        if view.rows_count is None and table.num_rows is not None:
            view.rows_count = table.num_rows
        if view.size_in_bytes is None and table.num_bytes is not None:
            view.size_in_bytes = table.num_bytes
        # Count the fetch only if it actually yielded stats. Counting every
        # non-None table resource reported "1000 fetched, 0 emitted" with no
        # counter explaining the gap and num_mv_stats_failed sitting at 0.
        if view.rows_count is not None or view.size_in_bytes is not None:
            self.report.num_mv_stats_fetched += 1
        else:
            self.report.num_mv_stats_no_data += 1
        # `Table.modified` is the table-resource last-modified time (same clock the
        # legacy __TABLES__ path reports); keep parity, do not use lastRefreshTime.
        if view.last_altered is None and table.modified is not None:
            view.last_altered = table.modified

    def _process_views_for_dataset(
        self,
        project_id: str,
        dataset_name: str,
        views: List[BigqueryView],
        columns: Optional[FileBackedDict[List[BigqueryColumn]]],
        rate_limiter: Optional[RateLimiter] = None,
    ) -> Iterable[MetadataWorkUnit]:
        for view in views:
            if view.materialized and self.config.include_materialized_view_stats:
                self._enrich_materialized_view_stats(
                    view=view,
                    project_id=project_id,
                    dataset_name=dataset_name,
                    rate_limiter=rate_limiter,
                )
            view_columns = columns.get(view.name, []) if columns is not None else []
            yield from self._process_view(
                view=view,
                columns=view_columns,
                project_id=project_id,
                dataset_name=dataset_name,
            )

    def _process_view(
        self,
        view: BigqueryView,
        columns: List[BigqueryColumn],
        project_id: str,
        dataset_name: str,
    ) -> Iterable[MetadataWorkUnit]:
        table_identifier = BigqueryTableIdentifier(project_id, dataset_name, view.name)

        self.report.report_entity_scanned(table_identifier.raw_table_name(), "view")
        logger.debug(
            f"Full schema processing - Scanning VIEW: {table_identifier.raw_table_name()}"
        )

        if not self.config.view_pattern.allowed(table_identifier.raw_table_name()):
            logger.debug(
                f"Full schema processing - Dropped VIEW by view_pattern: {table_identifier.raw_table_name()}"
            )
            self.report.report_dropped(table_identifier.raw_table_name())
            return

        table_ref = str(BigQueryTableRef(table_identifier).get_sanitized_table_ref())
        self.table_refs.add(table_ref)
        logger.debug(f"Full schema processing - Added VIEW to table_refs: {table_ref}")
        if view.view_definition:
            self.view_refs_by_project[project_id].add(table_ref)
            self.view_definitions[table_ref] = view.view_definition

        view.column_count = len(columns)
        if not view.column_count:
            logger.warning(
                f"View doesn't have any column or unable to get columns for view: {table_identifier}"
            )

        yield from self.gen_view_dataset_workunits(
            table=view,
            columns=columns,
            project_id=project_id,
            dataset_name=dataset_name,
        )

    def _process_snapshot(
        self,
        snapshot: BigqueryTableSnapshot,
        columns: List[BigqueryColumn],
        project_id: str,
        dataset_name: str,
    ) -> Iterable[MetadataWorkUnit]:
        table_identifier = BigqueryTableIdentifier(
            project_id, dataset_name, snapshot.name
        )

        self.report.snapshots_scanned += 1

        if not self.config.table_snapshot_pattern.allowed(
            table_identifier.raw_table_name()
        ):
            self.report.report_dropped(table_identifier.raw_table_name())
            return

        snapshot.columns = columns
        snapshot.column_count = len(columns)
        if not snapshot.column_count:
            logger.warning(
                f"Snapshot doesn't have any column or unable to get columns for snapshot: {table_identifier}"
            )

        table_ref = str(BigQueryTableRef(table_identifier).get_sanitized_table_ref())
        self.table_refs.add(table_ref)
        logger.debug(
            f"Full schema processing - Added SNAPSHOT to table_refs: {table_ref}"
        )
        if snapshot.base_table_identifier:
            self.snapshot_refs_by_project[project_id].add(table_ref)
            self.snapshots_by_ref[table_ref] = snapshot

        yield from self.gen_snapshot_dataset_workunits(
            table=snapshot,
            columns=columns,
            project_id=project_id,
            dataset_name=dataset_name,
        )

    def make_tag_urn_from_label(self, key: str, value: str) -> str:
        if value:
            return make_tag_urn(f"""{key}:{value}""")
        else:
            return make_tag_urn(key)

    def gen_foreign_keys(
        self,
        table: BigqueryTable,
        dataset_name: str,
        project_id: str,
    ) -> Iterable[ForeignKeyConstraint]:
        table_id = f"{project_id}.{dataset_name}.{table.name}"
        foreign_keys: List[BigqueryTableConstraint] = list(
            filter(lambda x: x.type == "FOREIGN KEY", table.constraints)
        )
        for key, group in groupby_unsorted(
            foreign_keys,
            lambda x: (
                f"{x.referenced_project_id}.{x.referenced_dataset}.{x.referenced_table_name}"
            ),
        ):
            dataset_urn = make_dataset_urn_with_platform_instance(
                platform="bigquery",
                name=table_id,
                platform_instance=self.config.platform_instance,
                env=self.config.env,
            )

            foreign_dataset = make_dataset_urn_with_platform_instance(
                platform="bigquery",
                name=key,
                platform_instance=self.config.platform_instance,
                env=self.config.env,
            )
            source_fields: List[str] = list()
            referenced_fields: List[str] = list()

            for item in group:
                source_field = make_schema_field_urn(
                    parent_urn=dataset_urn,
                    field_path=item.field_path.lower()
                    if self.config.convert_column_urns_to_lowercase
                    else item.field_path,
                )
                assert item.referenced_column_name
                referenced_field = make_schema_field_urn(
                    parent_urn=foreign_dataset,
                    field_path=item.referenced_column_name.lower()
                    if self.config.convert_column_urns_to_lowercase
                    else item.referenced_column_name,
                )

                source_fields.append(source_field)
                referenced_fields.append(referenced_field)

            foreign_key_aspect = ForeignKeyConstraint(
                name=key,
                foreignFields=referenced_fields,
                sourceFields=source_fields,
                foreignDataset=foreign_dataset,
            )

            yield foreign_key_aspect

    def gen_table_dataset_workunits(
        self,
        table: BigqueryTable,
        columns: List[BigqueryColumn],
        project_id: str,
        dataset_name: str,
    ) -> Iterable[MetadataWorkUnit]:
        custom_properties: Dict[str, str] = {}
        if table.expires:
            custom_properties["expiration_date"] = str(table.expires)

        if table.partition_info:
            custom_properties["partition_info"] = str(table.partition_info)

        # A collapsed sharded table reports the totals of all its shards.
        stats = table.sharded_table_stats or table
        if stats.size_in_bytes:
            custom_properties["size_in_bytes"] = str(stats.size_in_bytes)

        if stats.active_billable_bytes:
            custom_properties["billable_bytes_active"] = str(
                stats.active_billable_bytes
            )

        if stats.long_term_billable_bytes:
            custom_properties["billable_bytes_long_term"] = str(
                stats.long_term_billable_bytes
            )

        if table.max_partition_id:
            custom_properties["number_of_partitions"] = str(table.num_partitions)
            custom_properties["max_partition_id"] = str(table.max_partition_id)
            custom_properties["is_partitioned"] = str(True)

        sub_types: List[str] = [DatasetSubTypes.TABLE]
        if table.max_shard_id:
            custom_properties["max_shard_id"] = str(table.max_shard_id)
            custom_properties["is_sharded"] = str(True)
            sub_types = [DatasetSubTypes.SHARDED_TABLE] + sub_types
        if table.external:
            sub_types = [DatasetSubTypes.EXTERNAL_TABLE] + sub_types
            if table.external_source_format:
                custom_properties["external_source_format"] = (
                    table.external_source_format
                )
            if table.external_source_uris:
                custom_properties["external_source_uris"] = ", ".join(
                    table.external_source_uris
                )
            if table.external_compression:
                custom_properties["external_compression"] = table.external_compression
            if table.external_max_bad_records is not None:
                custom_properties["external_max_bad_records"] = str(
                    table.external_max_bad_records
                )

        tags_to_add = None
        if table.labels and self.config.capture_table_label_as_tag:
            tags_to_add = []
            for k, v in table.labels.items():
                if is_tag_allowed(self.config.capture_table_label_as_tag, k):
                    tag_urn = TagUrn.from_string(self.make_tag_urn_from_label(k, v))
                    try:
                        label = BigQueryLabel(key=k, value=v)
                        platform_resource: PlatformResource = self.platform_resource_helper.generate_label_platform_resource(
                            label, tag_urn, managed_by_datahub=False
                        )
                        label_info: BigQueryLabelInfo = (
                            platform_resource.resource_info.value.as_pydantic_object(  # type: ignore
                                BigQueryLabelInfo
                            )
                        )
                        tag_urn = TagUrn.from_string(label_info.datahub_urn)

                        yield from self.platform_resource_helper.emit_platform_resource_once(
                            platform_resource
                        )
                    except ValueError as e:
                        logger.warning(
                            f"Failed to generate platform resource for label {k}:{v}: {e}"
                        )
                    tags_to_add.append(tag_urn.urn())

        yield from self.gen_dataset_workunits(
            table=table,
            columns=columns,
            project_id=project_id,
            dataset_name=dataset_name,
            sub_types=sub_types,
            tags_to_add=tags_to_add,
            custom_properties=custom_properties,
        )

    def gen_view_dataset_workunits(
        self,
        table: BigqueryView,
        columns: List[BigqueryColumn],
        project_id: str,
        dataset_name: str,
    ) -> Iterable[MetadataWorkUnit]:
        tags_to_add = []
        if table.labels and self.config.capture_view_label_as_tag:
            for k, v in table.labels.items():
                if is_tag_allowed(self.config.capture_view_label_as_tag, k):
                    tag_urn = TagUrn.from_string(self.make_tag_urn_from_label(k, v))
                    try:
                        label = BigQueryLabel(key=k, value=v)
                        platform_resource: PlatformResource = self.platform_resource_helper.generate_label_platform_resource(
                            label, tag_urn, managed_by_datahub=False
                        )
                        label_info: BigQueryLabelInfo = (
                            platform_resource.resource_info.value.as_pydantic_object(  # type: ignore
                                BigQueryLabelInfo
                            )
                        )
                        tag_urn = TagUrn.from_string(label_info.datahub_urn)

                        yield from self.platform_resource_helper.emit_platform_resource_once(
                            platform_resource
                        )
                    except ValueError as e:
                        logger.warning(
                            f"Failed to generate platform resource for label {k}:{v}: {e}"
                        )

                    tags_to_add.append(tag_urn.urn())
        yield from self.gen_dataset_workunits(
            table=table,
            columns=columns,
            project_id=project_id,
            dataset_name=dataset_name,
            tags_to_add=tags_to_add,
            sub_types=[DatasetSubTypes.VIEW],
        )

        view = cast(BigqueryView, table)
        view_definition_string = view.view_definition
        view_properties_aspect = ViewProperties(
            materialized=view.materialized,
            viewLanguage="SQL",
            viewLogic=view_definition_string or "",
        )
        yield MetadataChangeProposalWrapper(
            entityUrn=self.identifiers.gen_dataset_urn(
                project_id, dataset_name, table.name
            ),
            aspect=view_properties_aspect,
        ).as_workunit()

        if (
            view.materialized
            and self.config.include_materialized_view_stats
            and (view.rows_count is not None or view.size_in_bytes is not None)
            and self._mv_stats_in_profile_pattern(project_id, dataset_name, table.name)
        ):
            yield MetadataChangeProposalWrapper(
                entityUrn=self.identifiers.gen_dataset_urn(
                    project_id, dataset_name, table.name
                ),
                aspect=DatasetProfileClass(
                    # Stamped at emission, matching every other source that emits
                    # datasetProfile (sql_generic_profiler, unity, salesforce, …).
                    timestampMillis=get_sys_time(),
                    rowCount=view.rows_count,
                    sizeInBytes=view.size_in_bytes,
                    # Set explicitly for readability; DatasetProfileClass
                    # already defaults to exactly this. It matters because the
                    # UI's latestFullTableProfile alias filters on
                    # partitionSpec.partition START_WITH
                    # ["FULL_TABLE_SNAPSHOT","SAMPLE"] — so the value is load
                    # bearing even though setting it here is redundant.
                    partitionSpec=PartitionSpecClass(
                        partition="FULL_TABLE_SNAPSHOT",
                        type=PartitionTypeClass.FULL_TABLE,
                    ),
                ),
            ).as_workunit()
            self.report.num_mv_stats_emitted += 1

    def gen_snapshot_dataset_workunits(
        self,
        table: BigqueryTableSnapshot,
        columns: List[BigqueryColumn],
        project_id: str,
        dataset_name: str,
    ) -> Iterable[MetadataWorkUnit]:
        custom_properties: Dict[str, str] = {}
        if table.ddl:
            custom_properties["snapshot_ddl"] = table.ddl
        if table.snapshot_time:
            custom_properties["snapshot_time"] = str(table.snapshot_time)
        if table.size_in_bytes:
            custom_properties["size_in_bytes"] = str(table.size_in_bytes)
        if table.rows_count:
            custom_properties["rows_count"] = str(table.rows_count)
        yield from self.gen_dataset_workunits(
            table=table,
            columns=columns,
            project_id=project_id,
            dataset_name=dataset_name,
            sub_types=[DatasetSubTypes.BIGQUERY_TABLE_SNAPSHOT],
            custom_properties=custom_properties,
        )

    def gen_dataset_workunits(
        self,
        table: Union[BigqueryTable, BigqueryView, BigqueryTableSnapshot],
        columns: List[BigqueryColumn],
        project_id: str,
        dataset_name: str,
        sub_types: List[str],
        tags_to_add: Optional[List[str]] = None,
        custom_properties: Optional[Dict[str, str]] = None,
    ) -> Iterable[MetadataWorkUnit]:
        dataset_urn = self.identifiers.gen_dataset_urn(
            project_id, dataset_name, table.name
        )

        # Added for bigquery to gcs lineage extraction
        if (
            isinstance(table, BigqueryTable)
            and table.table_type == "EXTERNAL"
            and table.ddl is not None
            and re.search(self.bq_external_table_pattern, table.ddl, re.IGNORECASE)
        ):
            self.external_tables[dataset_urn] = table

        status = Status(removed=False)
        yield MetadataChangeProposalWrapper(
            entityUrn=dataset_urn, aspect=status
        ).as_workunit()

        datahub_dataset_name = BigqueryTableIdentifier(
            project_id, dataset_name, table.name
        )

        yield self.gen_schema_metadata(
            dataset_urn, table, columns, datahub_dataset_name
        )

        dataset_properties = DatasetProperties(
            name=datahub_dataset_name.get_table_display_name(),
            description=table.comment if table.comment else "",
            qualifiedName=str(datahub_dataset_name),
            created=(
                TimeStamp(time=int(table.created.timestamp() * 1000))
                if table.created is not None
                else None
            ),
            lastModified=(
                TimeStamp(time=int(table.last_altered.timestamp() * 1000))
                if table.last_altered is not None
                else None
            ),
            externalUrl=(
                BQ_EXTERNAL_TABLE_URL_TEMPLATE.format(
                    project=project_id, dataset=dataset_name, table=table.name
                )
                if self.config.include_external_url
                else None
            ),
        )
        if custom_properties:
            dataset_properties.customProperties.update(custom_properties)

        yield MetadataChangeProposalWrapper(
            entityUrn=dataset_urn, aspect=dataset_properties
        ).as_workunit()

        if tags_to_add:
            yield self.gen_tags_aspect_workunit(dataset_urn, tags_to_add)

        yield from add_table_to_schema_container(
            dataset_urn=dataset_urn,
            parent_container_key=self.gen_dataset_key(project_id, dataset_name),
        )
        yield self.get_dataplatform_instance_aspect(
            dataset_urn=dataset_urn, project_id=project_id
        )

        subTypes = SubTypes(typeNames=sub_types)
        yield MetadataChangeProposalWrapper(
            entityUrn=dataset_urn, aspect=subTypes
        ).as_workunit()

        if self.domain_registry:
            yield from get_domain_wu(
                dataset_name=str(datahub_dataset_name),
                entity_urn=dataset_urn,
                domain_registry=self.domain_registry,
                domain_config=self.config.domain,
            )

    def gen_tags_aspect_workunit(
        self, dataset_urn: str, tags_to_add: List[str]
    ) -> MetadataWorkUnit:
        tags = GlobalTagsClass(
            tags=[TagAssociationClass(tag_to_add) for tag_to_add in tags_to_add]
        )
        return MetadataChangeProposalWrapper(
            entityUrn=dataset_urn, aspect=tags
        ).as_workunit()

    def is_primary_key(
        self, field_path: str, constraints: List[BigqueryTableConstraint]
    ) -> bool:
        for constraint in constraints:
            if constraint.field_path == field_path and constraint.type == "PRIMARY KEY":
                return True
        return False

    def gen_schema_fields(
        self, columns: List[BigqueryColumn], constraints: List[BigqueryTableConstraint]
    ) -> List[SchemaField]:
        schema_fields: List[SchemaField] = []

        # Below line affects HiveColumnToAvroConverter._STRUCT_TYPE_SEPARATOR in global scope
        # TODO: Refractor this such that
        # converter = HiveColumnToAvroConverter(struct_type_separator=" ");
        # converter.get_schema_fields_for_hive_column(...)
        original_struct_type_separator = (
            HiveColumnToAvroConverter._STRUCT_TYPE_SEPARATOR
        )
        HiveColumnToAvroConverter._STRUCT_TYPE_SEPARATOR = " "
        _COMPLEX_TYPE = re.compile("^(struct|array)")
        last_id = -1
        for col in columns:
            # if col.data_type is empty that means this column is part of a complex type
            if col.data_type is None or _COMPLEX_TYPE.match(col.data_type.lower()):
                # If the we have seen the ordinal position that most probably means we already processed this complex type
                if last_id != col.ordinal_position:
                    schema_fields.extend(
                        get_schema_fields_for_hive_column(
                            col.name, col.data_type.lower(), description=col.comment
                        )
                    )

                # Attach complex field metadata at the matching level, not its parent.
                if col.comment or col.policy_tags:
                    for idx, field in enumerate(schema_fields):
                        # Remove all the [version=2.0].[type=struct]. tags to get the field path
                        if (
                            re.sub(
                                r"\[.*?\]\.",
                                repl="",
                                string=field.fieldPath.lower(),
                                count=0,
                                flags=re.MULTILINE,
                            )
                            == col.field_path.lower()
                        ):
                            if col.comment:
                                field.description = col.comment
                            if col.policy_tags:
                                field.globalTags = GlobalTagsClass(
                                    tags=[
                                        TagAssociationClass(make_tag_urn(policy_tag))
                                        for policy_tag in col.policy_tags
                                    ]
                                )
                            schema_fields[idx] = field
                            break
            else:
                tags = []
                if col.cluster_column_position is not None:
                    tags.append(
                        TagAssociationClass(
                            make_tag_urn(
                                f"{CLUSTERING_COLUMN_TAG}_{col.cluster_column_position}"
                            )
                        )
                    )

                if col.policy_tags:
                    for policy_tag in col.policy_tags:
                        tags.append(TagAssociationClass(make_tag_urn(policy_tag)))
                field = SchemaField(
                    fieldPath=col.name.lower()
                    if self.config.convert_column_urns_to_lowercase
                    else col.name,
                    type=SchemaFieldDataType(
                        self.BIGQUERY_FIELD_TYPE_MAPPINGS.get(col.data_type, NullType)()
                    ),
                    isPartitioningKey=col.is_partition_column,
                    isPartOfKey=self.is_primary_key(col.field_path, constraints),
                    nativeDataType=col.data_type,
                    description=col.comment,
                    nullable=col.is_nullable,
                    globalTags=GlobalTagsClass(tags=tags),
                )
                schema_fields.append(field)
            last_id = col.ordinal_position
        HiveColumnToAvroConverter._STRUCT_TYPE_SEPARATOR = (
            original_struct_type_separator
        )
        return schema_fields

    def _linked_copy_needs_schema(self, dataset_name: BigqueryTableIdentifier) -> bool:
        # The linked-dataset COPY edge builds identity column lineage from this schema, so
        # it is needed even with the SQL parser off: the copy is verbatim, not parsed.
        if self.sharing_handler is None:
            return False
        return self.sharing_handler.needs_schema_for_copy_lineage(
            dataset_name.project_id, dataset_name.dataset
        )

    def gen_schema_metadata(
        self,
        dataset_urn: str,
        table: Union[BigqueryTable, BigqueryView, BigqueryTableSnapshot],
        columns: List[BigqueryColumn],
        dataset_name: BigqueryTableIdentifier,
    ) -> MetadataWorkUnit:
        foreign_keys: List[ForeignKeyConstraint] = []
        # Foreign keys only make sense for tables
        if isinstance(table, BigqueryTable):
            foreign_keys = list(
                self.gen_foreign_keys(
                    table, dataset_name.dataset, dataset_name.project_id
                )
            )

        schema_metadata = SchemaMetadata(
            schemaName=str(dataset_name),
            platform=self.identifiers.make_data_platform_urn(),
            version=0,
            hash="",
            platformSchema=MySqlDDL(tableSchema=""),
            # fields=[],
            fields=self.gen_schema_fields(
                columns,
                (
                    table.constraints
                    if (isinstance(table, BigqueryTable) and table.constraints)
                    else []
                ),
            ),
            foreignKeys=foreign_keys if foreign_keys else None,
        )

        if self.config.lineage_use_sql_parser or self._linked_copy_needs_schema(
            dataset_name
        ):
            self.sql_parser_schema_resolver.add_schema_metadata(
                dataset_urn, schema_metadata
            )

        return MetadataChangeProposalWrapper(
            entityUrn=dataset_urn, aspect=schema_metadata
        ).as_workunit()

    def get_tables_for_dataset(
        self,
        project_id: str,
        dataset: BigqueryDataset,
    ) -> Iterable[BigqueryTable]:
        # In bigquery there is no way to query all tables in a Project id
        with PerfTimer() as timer:
            with_partitions = (
                self.config.have_table_data_read_permission
                and dataset.supports_table_partitions()
            )

            # Partitions view throw exception if we try to query partition info for too many tables
            # so we have to limit the number of tables we query partition info.
            # The conn.list_tables returns table infos that information_schema doesn't contain and this
            # way we can merge that info with the queried one.
            # https://cloud.google.com/bigquery/docs/information-schema-partitions

            # We get the list of tables in the dataset to get core table properties and to be able to process the tables in batches
            # We collect only the latest shards from sharded tables (tables with _YYYYMMDD suffix) and ignore temporary tables
            shard_families: Dict[str, List[str]] = {}
            table_items = self.get_core_table_details(
                dataset.name,
                project_id,
                self.config.temp_table_dataset_prefix,
                shard_families=shard_families,
            )

            if with_partitions:
                base_batch_size = (
                    self.config.number_of_datasets_process_in_batch_if_profiling_enabled
                )
            else:
                base_batch_size = self.config.number_of_datasets_process_in_batch

            max_batch_size = calculate_dynamic_batch_size(
                base_batch_size, len(table_items)
            )

            items_to_get: Dict[str, TableListItem] = {}
            for table_item in table_items:
                items_to_get[table_item] = table_items[table_item]
                if len(items_to_get) % max_batch_size == 0:
                    yield from self._get_table_batch(
                        project_id,
                        dataset.name,
                        items_to_get,
                        with_partitions,
                        shard_families,
                    )
                    items_to_get.clear()

            if items_to_get:
                yield from self._get_table_batch(
                    project_id,
                    dataset.name,
                    items_to_get,
                    with_partitions,
                    shard_families,
                )

        self.report.metadata_extraction_sec[f"{project_id}.{dataset.name}"] = (
            timer.elapsed_seconds(digits=2)
        )

    def _get_table_batch(
        self,
        project_id: str,
        dataset_name: str,
        items_to_get: Dict[str, TableListItem],
        with_partitions: bool,
        shard_families: Dict[str, List[str]],
    ) -> Iterable[BigqueryTable]:
        tables = self.schema_api.get_tables_for_dataset(
            project_id,
            dataset_name,
            items_to_get,
            with_partitions=with_partitions,
            use_legacy_table_stats=self.config.use_legacy_table_stats,
            report=self.report,
        )
        # Only the latest shard of a collapsed sharded table is queried above, so its
        # stats cover that one shard. Sum the whole family separately.
        families = {
            name: shard_families[name]
            for name in items_to_get
            if name in shard_families
        }
        if not with_partitions or not families:
            yield from tables
            return

        try:
            totals = self.schema_api.get_sharded_table_stats(
                project_id, dataset_name, families
            )
        except Exception as e:
            totals = {}
            self.report.warning(
                title="Failed to sum sharded table stats",
                message="Sharded tables keep the stats of their latest shard only",
                context=f"{project_id}.{dataset_name}",
                exc=e,
            )
        for table in tables:
            table.sharded_table_stats = totals.get(table.name)
            yield table

    @staticmethod
    def _collides_with_base_table(
        project_id: str, dataset_name: str, table_id: str, base_name: str
    ) -> bool:
        """Whether collapsing the shard suffix off `table_id` yields the same DataHub
        name as the un-suffixed `base_name` table, i.e. the two would share a URN."""
        shard = BigqueryTableIdentifier(project_id, dataset_name, table_id)
        base = BigqueryTableIdentifier(project_id, dataset_name, base_name)
        return shard.get_table_name() == base.get_table_name()

    def get_core_table_details(
        self,
        dataset_name: str,
        project_id: str,
        temp_table_dataset_prefix: str,
        shard_families: Optional[Dict[str, List[str]]] = None,
    ) -> Dict[str, TableListItem]:
        """List the dataset's tables, keeping only the latest shard of each sharded
        table. If shard_families is given, it is filled with each kept latest shard
        mapped to every shard of its family, for families of more than one shard."""
        table_items: Dict[str, TableListItem] = {}
        sharded_tables: Dict[str, Tuple[TableListItem, str]] = {}
        shard_ids: Dict[str, List[str]] = defaultdict(list)
        # Every table id in the dataset, including ones dropped by the filters below.
        # Whether an un-suffixed table physically exists is a fact about BigQuery, so
        # it must not depend on which tables the recipe happens to select. Otherwise an
        # un-suffixed view hidden by include_views/view_pattern would let the copies
        # take its URN, and they would lose it again once the view is ingested.
        all_table_ids: Set[str] = set()

        for table in self.schema_api.list_tables(dataset_name, project_id):
            table_id = table.table_id
            all_table_ids.add(table_id)

            match = self.shard_matcher.match(table_id)

            if match:
                base_name = BigqueryTableIdentifier.extract_base_table_name(
                    table_id, dataset_name, match
                )
                shard = match[3]

                self.report.num_sharded_tables_scanned += 1

                if table.table_type == "VIEW":
                    table_identifier = BigqueryTableIdentifier(
                        project_id=project_id, dataset=dataset_name, table=table_id
                    )
                    if (
                        not self.config.include_views
                        or not self.config.view_pattern.allowed(
                            table_identifier.raw_table_name()
                        )
                    ):
                        self.report.report_dropped(table_identifier.raw_table_name())
                        continue
                else:
                    qualified_base = f"{project_id}.{dataset_name}.{base_name}"
                    if not self.config.table_pattern.allowed(qualified_base):
                        self.report.report_dropped(qualified_base)
                        continue

                shard_ids[base_name].append(table_id)
                if base_name not in sharded_tables:
                    sharded_tables[base_name] = (table, shard)
                else:
                    stored_shard = sharded_tables[base_name][1]
                    if is_shard_newer(shard, stored_shard):
                        sharded_tables[base_name] = (table, shard)
                    self.report.num_sharded_tables_deduped += 1
                continue

            table_identifier = BigqueryTableIdentifier(
                project_id=project_id,
                dataset=dataset_name,
                table=table_id,
            )

            if table.table_type == "VIEW":
                if (
                    not self.config.include_views
                    or not self.config.view_pattern.allowed(
                        table_identifier.raw_table_name()
                    )
                ):
                    self.report.report_dropped(table_identifier.raw_table_name())
                    continue
            else:
                if not self.config.table_pattern.allowed(
                    table_identifier.raw_table_name()
                ):
                    self.report.report_dropped(table_identifier.raw_table_name())
                    continue

            if str(table_identifier).startswith(temp_table_dataset_prefix):
                logger.debug(f"Dropping temporary table {table_identifier.table}")
                self.report.report_dropped(table_identifier.raw_table_name())
                continue

            table_items[table_id] = table

        for base_name, (table, _shard) in sharded_tables.items():
            # A genuine sharded set has no un-suffixed member: `events_20251121` is a
            # shard of the wildcard table `events_*`, and no table named `events`
            # exists. When one does, the date-suffixed tables are separate physical
            # tables (a dated copy, a backup) that merely look like shards.
            #
            # That only causes harm if collapsing lands them on the base table's URN,
            # where their schema and profile overwrite the real table's. Compare the
            # names rather than reading the config: with
            # enable_legacy_sharded_table_support disabled the shard keeps a
            # `_yyyymmdd` suffix and stays a dataset of its own, so it is safe to
            # ingest and dropping it would lose metadata.
            if base_name in all_table_ids and self._collides_with_base_table(
                project_id, dataset_name, table.table_id, base_name
            ):
                self.report.num_sharded_tables_shadowed_by_base_table += len(
                    shard_ids[base_name]
                )
                self.report.warning(
                    title="Date-suffixed tables skipped",
                    message="Table(s) with a date suffix were skipped because a table "
                    "of the same name without the suffix exists, so they are copies "
                    "rather than shards, and ingesting them would overwrite the "
                    "un-suffixed table's schema and profile. Rename them, or set "
                    "enable_legacy_sharded_table_support to false to give sharded "
                    "tables their own URNs, if they should be ingested.",
                    context=f"{project_id}.{dataset_name}.{base_name}",
                )
                continue

            table_items[table.table_id] = table
            # INFORMATION_SCHEMA.PARTITIONS has no rows for views, so a view family
            # would only cost a query that returns nothing.
            if (
                shard_families is not None
                and table.table_type != "VIEW"
                and len(shard_ids[base_name]) > 1
            ):
                shard_families[table.table_id] = shard_ids[base_name]

        return table_items
