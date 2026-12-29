import contextlib
import logging
import re
import time
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime
from functools import lru_cache
from typing import (
    Any,
    Callable,
    ClassVar,
    Dict,
    FrozenSet,
    Iterable,
    Iterator,
    List,
    Optional,
    Set,
    Tuple,
)

from google.api_core import retry
from google.cloud import bigquery, datacatalog_v1, resourcemanager_v3
from google.cloud.bigquery import retry as bq_retry
from google.cloud.bigquery.table import (
    RowIterator,
    TableListItem,
    TimePartitioning,
    TimePartitioningType,
)

from datahub.emitter.mce_builder import parse_ts_millis
from datahub.ingestion.api.source import SourceReport
from datahub.ingestion.source.bigquery_v2.bigquery_audit import BigqueryTableIdentifier
from datahub.ingestion.source.bigquery_v2.bigquery_helper import (
    parse_labels,
    unquote_and_decode_escape_seq,
)
from datahub.ingestion.source.bigquery_v2.bigquery_report import (
    BigQuerySchemaApiPerfReport,
    BigQueryV2Report,
)
from datahub.ingestion.source.bigquery_v2.common import BigQueryFilter
from datahub.ingestion.source.bigquery_v2.queries import (
    BigqueryQuery,
    BigqueryTableType,
)
from datahub.ingestion.source.common.gcp_project_filter import (
    GcpProjectFilterConfig,
    resolve_gcp_projects,
)
from datahub.ingestion.source.sql.sql_generic import BaseColumn, BaseTable, BaseView
from datahub.utilities.file_backed_collections import FileBackedDict
from datahub.utilities.perf_timer import PerfTimer
from datahub.utilities.ratelimiter import RateLimiter

logger: logging.Logger = logging.getLogger(__name__)

# While a caller walks query rows, say how far it has got. The page log already
# records that BigQuery delivered the page; this one shows local consumption.
_QUERY_RESULT_PROGRESS_SECONDS = 5


def _iter_bigquery_results(
    rows: RowIterator, job_id: str, total_rows: Optional[int]
) -> Iterator[bigquery.Row]:
    """Yield query rows, logging page delivery separately from local consumption.

    ``QueryJob.result()`` only waits until the job is complete. The rows are
    pulled afterwards, one page per request, as this iterator advances.
    """
    read = 0
    pages = 0
    completed = False
    last_progress = time.perf_counter()
    try:
        # result() returns _EmptyRowIterator for dry runs and jobs without
        # totalRows; it has no api_request, so reading .pages would raise.
        for page in rows.pages if rows.api_request is not None else ():
            pages += 1
            logger.debug(
                "BigQuery job %s returned page %s to DataHub (%s rows on this page, %s rows in the job)",
                job_id,
                pages,
                page.num_items,
                total_rows if total_rows is not None else "unknown",
            )
            for row in page:
                read += 1
                yield row
                now = time.perf_counter()
                if now - last_progress >= _QUERY_RESULT_PROGRESS_SECONDS:
                    logger.debug(
                        "DataHub has read %s of %s rows from BigQuery job %s",
                        read,
                        total_rows if total_rows is not None else "unknown",
                        job_id,
                    )
                    last_progress = now
        completed = True
    finally:
        logger.debug(
            "%s reading BigQuery job %s (%s rows, %s pages)",
            "Finished" if completed else "Stopped",
            job_id,
            read,
            pages,
        )


# Per-call timeout for materialized view stats fetched via tables.get. The fetch
# runs with retry=None (see get_materialized_views_metadata), so this bounds
# the whole call rather than one HTTP attempt of DEFAULT_RETRY's ~600s storm.
_MV_STATS_TIMEOUT_SEC = 30

# tables.list page size. The API's default page is small, so datasets with many tables
# (date-sharded tables list every shard) took many round trips. The API may still return
# fewer per page; pagination continues either way.
_LIST_TABLES_PAGE_SIZE = 1000

# INFORMATION_SCHEMA.PARTITIONS rejects a query that reads more than 1000 tables.
_PARTITIONS_MAX_TABLES_PER_QUERY = 1000


@dataclass
class ExternalTableOptions:
    _FORMAT_RE: ClassVar[re.Pattern] = re.compile(
        r"format\s*=\s*['\"]([^'\"]+)['\"]", re.IGNORECASE
    )
    _URIS_RE: ClassVar[re.Pattern] = re.compile(
        r"uris\s*=\s*\[([^\]]+)\]", re.IGNORECASE
    )
    _URI_ITEM_RE: ClassVar[re.Pattern] = re.compile(r"['\"]([^'\"]+)['\"]")
    _COMPRESSION_RE: ClassVar[re.Pattern] = re.compile(
        r"compression\s*=\s*['\"]([^'\"]+)['\"]", re.IGNORECASE
    )
    _MAX_BAD_RECORDS_RE: ClassVar[re.Pattern] = re.compile(
        r"max_bad_records\s*=\s*(\d+)", re.IGNORECASE
    )

    source_format: Optional[str] = None
    source_uris: Optional[List[str]] = None
    compression: Optional[str] = None
    max_bad_records: Optional[int] = None

    @classmethod
    def from_ddl(cls, ddl: str) -> "ExternalTableOptions":
        """Parse source_format, source_uris, compression, and max_bad_records from a BigQuery external table DDL."""
        opts = cls()

        if m := cls._FORMAT_RE.search(ddl):
            opts.source_format = m.group(1).upper()
        if m := cls._URIS_RE.search(ddl):
            if items := cls._URI_ITEM_RE.findall(m.group(1)):
                opts.source_uris = items
        if m := cls._COMPRESSION_RE.search(ddl):
            opts.compression = m.group(1).upper()
        if m := cls._MAX_BAD_RECORDS_RE.search(ddl):
            opts.max_bad_records = int(m.group(1))

        return opts


@dataclass
class BigqueryColumn(BaseColumn):
    field_path: str
    is_partition_column: bool
    cluster_column_position: Optional[int]
    policy_tags: Optional[List[str]] = None


@dataclass
class BigqueryTableConstraint:
    name: str
    project_id: str
    dataset_name: str
    table_name: str
    type: str
    field_path: str
    referenced_project_id: Optional[str] = None
    referenced_dataset: Optional[str] = None
    referenced_table_name: Optional[str] = None
    referenced_column_name: Optional[str] = None


RANGE_PARTITION_NAME: str = "RANGE"

# BigQuery Sharing. `type` arrives on the datasets.list payload; `linkState` only on
# the full dataset resource from datasets.get.
LINKED_DATASET_TYPE: str = "LINKED"
LINK_STATE_LINKED: str = "LINKED"

_POLICY_TAG_TAXONOMY_RE: re.Pattern = re.compile(
    r"(projects/[^/]+/locations/[^/]+/taxonomies/[^/]+)/policyTags/"
)


def _parse_taxonomy_id(policy_tag_resource_name: str) -> Optional[str]:
    """Extract taxonomy resource name from a policy tag resource name.

    Input:  "projects/123/locations/us/taxonomies/456/policyTags/789"
    Output: "projects/123/locations/us/taxonomies/456"
    Returns None for malformed resource names.
    """
    match = _POLICY_TAG_TAXONOMY_RE.match(policy_tag_resource_name)
    return match.group(1) if match else None


# Not frozen: the optional nested BigqueryColumn tuple is mutable, so a frozen
# dataclass would advertise __hash__ but raise TypeError the moment it is used as a
# dict key or set member. Keep it plain and treat it as value-like by convention.
@dataclass
class PartitionInfo:
    fields: Tuple[str, ...]
    columns: Optional[Tuple[BigqueryColumn, ...]] = None
    type: str = TimePartitioningType.DAY
    expiration_ms: Optional[int] = None
    require_partition_filter: Optional[bool] = False

    def __post_init__(self) -> None:
        if not self.fields:
            raise ValueError("PartitionInfo must have at least one field")
        if any(not f or not f.strip() for f in self.fields):
            raise ValueError("PartitionInfo fields must not contain blank names")
        if self.columns is not None and len(self.fields) != len(self.columns):
            raise ValueError(
                f"fields/columns length mismatch: {len(self.fields)} fields vs {len(self.columns)} columns"
            )

    @property
    def field(self) -> str:
        return self.fields[0]

    @property
    def column(self) -> Optional[BigqueryColumn]:
        if not self.columns:
            return None
        return self.columns[0]

    def __repr__(self) -> str:
        # Keep the pre-multi-column custom-property string for single-field
        # partitions so existing catalog values and connector-test goldens stay stable.
        if len(self.fields) == 1:
            return (
                "PartitionInfo("
                f"field={self.fields[0]!r}, "
                f"column={self.column!r}, "
                f"type={self.type!r}, "
                f"expiration_ms={self.expiration_ms!r}, "
                f"require_partition_filter={self.require_partition_filter!r})"
            )
        return (
            "PartitionInfo("
            f"fields={self.fields!r}, "
            f"columns={self.columns!r}, "
            f"type={self.type!r}, "
            f"expiration_ms={self.expiration_ms!r}, "
            f"require_partition_filter={self.require_partition_filter!r})"
        )

    @classmethod
    def from_time_partitioning(
        cls,
        time_partitioning: TimePartitioning,
        require_partition_filter: Optional[bool] = None,
    ) -> "PartitionInfo":
        """Convert BigQuery time partitioning to PartitionInfo."""
        if require_partition_filter is None:
            # Fall back to the deprecated copy of the flag inside timePartitioning,
            # in case the table-level field was absent from the API response.
            require_partition_filter = time_partitioning.require_partition_filter
        return cls(
            fields=(time_partitioning.field or "_PARTITIONTIME",),
            type=time_partitioning.type_,
            expiration_ms=time_partitioning.expiration_ms,
            require_partition_filter=bool(require_partition_filter),
        )

    @classmethod
    def from_range_partitioning(
        cls,
        range_partitioning: Dict[str, Any],
        require_partition_filter: bool = False,
    ) -> Optional["PartitionInfo"]:
        field: Optional[str] = range_partitioning.get("field")
        if not field:
            return None

        return cls(
            fields=(field,),
            type=RANGE_PARTITION_NAME,
            require_partition_filter=require_partition_filter,
        )

    @classmethod
    def from_table_info(cls, table_info: TableListItem) -> Optional["PartitionInfo"]:
        RANGE_PARTITIONING_KEY: str = "rangePartitioning"

        # BigQuery exposes requirePartitionFilter at the table level; the copy
        # inside timePartitioning is deprecated and is left unset for tables
        # configured through the current API/console, and rangePartitioning
        # never carries it. TableListItem does not expose a property for the
        # table-level field, but the raw tables.list resource includes it.
        require_partition_filter: Optional[bool] = table_info._properties.get(
            "requirePartitionFilter"
        )

        if table_info.time_partitioning:
            return PartitionInfo.from_time_partitioning(
                table_info.time_partitioning, require_partition_filter
            )
        elif RANGE_PARTITIONING_KEY in table_info._properties:
            return PartitionInfo.from_range_partitioning(
                table_info._properties[RANGE_PARTITIONING_KEY],
                bool(require_partition_filter),
            )
        else:
            return None


@dataclass
class ShardedTableStats:
    rows_count: int = 0
    size_in_bytes: int = 0
    active_billable_bytes: int = 0
    long_term_billable_bytes: int = 0


@dataclass
class BigqueryTable(BaseTable):
    expires: Optional[datetime] = None
    clustering_fields: Optional[List[str]] = None
    labels: Optional[Dict[str, str]] = None
    num_partitions: Optional[int] = None
    max_partition_id: Optional[str] = None
    max_shard_id: Optional[str] = None
    active_billable_bytes: Optional[int] = None
    long_term_billable_bytes: Optional[int] = None
    partition_info: Optional[PartitionInfo] = None
    external: bool = False
    external_source_format: Optional[str] = None
    external_source_uris: Optional[List[str]] = None
    external_compression: Optional[str] = None
    external_max_bad_records: Optional[int] = None
    constraints: List[BigqueryTableConstraint] = field(default_factory=list)
    table_type: Optional[str] = None
    # Totals across every shard of a collapsed sharded table. The other stats describe
    # its latest shard, which is the data that profiling and classification read.
    sharded_table_stats: Optional[ShardedTableStats] = None
    dataset_location: Optional[str] = None


@dataclass
class BigqueryView(BaseView):
    columns: List[BigqueryColumn] = field(default_factory=list)
    materialized: bool = False
    labels: Optional[Dict[str, str]] = None


@dataclass
class BigqueryTableSnapshot(BaseTable):
    # Upstream table identifier
    base_table_identifier: Optional[BigqueryTableIdentifier] = None
    snapshot_time: Optional[datetime] = None
    columns: List[BigqueryColumn] = field(default_factory=list)


@dataclass
class BigqueryDataset:
    name: str
    labels: Optional[Dict[str, str]] = None
    created: Optional[datetime] = None
    last_altered: Optional[datetime] = None
    location: Optional[str] = None
    comment: Optional[str] = None
    type: Optional[str] = None
    tables: List[BigqueryTable] = field(default_factory=list)
    views: List[BigqueryView] = field(default_factory=list)
    snapshots: List[BigqueryTableSnapshot] = field(default_factory=list)
    columns: List[BigqueryColumn] = field(default_factory=list)

    def is_linked_dataset(self) -> bool:
        return self.type == LINKED_DATASET_TYPE

    # Some INFORMATION_SCHEMA views are not available for BigLake tables
    # based on Amazon S3 and Blob Storage data.
    # https://cloud.google.com/bigquery/docs/omni-introduction#limitations
    # Omni Locations - https://cloud.google.com/bigquery/docs/omni-introduction#locations
    def is_biglake_dataset(self) -> bool:
        return self.location is not None and self.location.lower().startswith(
            ("aws-", "azure-")
        )

    def supports_table_constraints(self) -> bool:
        return not self.is_biglake_dataset()

    def supports_table_partitions(self) -> bool:
        return not self.is_biglake_dataset()


@dataclass
class BigqueryProject:
    id: str
    name: str
    datasets: List[BigqueryDataset] = field(default_factory=list)


class BigQuerySchemaApi:
    def __init__(
        self,
        report: BigQuerySchemaApiPerfReport,
        client: bigquery.Client,
        projects_client: resourcemanager_v3.ProjectsClient,
        datacatalog_client: Optional[datacatalog_v1.PolicyTagManagerClient] = None,
    ) -> None:
        self.bq_client = client
        self.projects_client = projects_client
        self.report = report
        self.datacatalog_client = datacatalog_client
        # Cache mapping policy tag resource names to display names, shared across all datasets
        # in a single ingestion run to avoid redundant API calls per taxonomy.
        self._policy_tag_mapping_cache: Dict[str, str] = {}

    def get_query_result(
        self, query: str, location: Optional[str] = None
    ) -> Iterator[bigquery.Row]:
        """Run a query and yield its rows.

        The return value is a plain iterator, not
        ``google.cloud.bigquery.table.RowIterator``. ``result()`` is consumed
        here so page downloads can be logged separately from job completion.
        Callers can only iterate the rows. ``RowIterator`` attributes such as
        ``total_rows`` and ``schema`` are not available on the return value.
        The row count is logged when the job completes, before the first page
        is read.
        """

        def _should_retry(exc: BaseException) -> bool:
            logger.debug(f"Exception occurred for job query. Reason: {exc}")
            # Jobs sometimes fail with transient errors.
            # This is not currently handled by the python-bigquery client.
            # https://github.com/googleapis/python-bigquery/issues/23
            return "Retrying the job may solve the problem" in str(exc)

        logger.debug(f"Query : {query}")
        resp = self.bq_client.query(
            query,
            location=location,
            job_retry=retry.Retry(
                predicate=lambda exc: (
                    bq_retry.DEFAULT_JOB_RETRY._predicate(exc) or _should_retry(exc)
                ),
                deadline=bq_retry.DEFAULT_JOB_RETRY._deadline,
            ),
        )
        # query() returns once the job is submitted. result() blocks until
        # BigQuery marks it complete; it does not download the rows.
        logger.debug("Submitted BigQuery job %s; waiting for completion", resp.job_id)
        rows = resp.result()
        total_rows = rows.total_rows
        logger.debug(
            "BigQuery job %s completed; results are ready to download (%s rows)",
            resp.job_id,
            total_rows if total_rows is not None else "unknown",
        )
        return _iter_bigquery_results(rows, resp.job_id, total_rows)

    @lru_cache(maxsize=1)
    def get_projects(self, max_results_per_page: int = 100) -> List[BigqueryProject]:
        def _should_retry(exc: BaseException) -> bool:
            logger.debug(
                f"Exception occurred for project.list api. Reason: {exc}. Retrying api request..."
            )
            self.report.num_list_projects_retry_request += 1
            return True

        page_token = None
        projects: List[BigqueryProject] = []
        with self.report.list_projects_timer:
            while True:
                try:
                    self.report.num_list_projects_api_requests += 1
                    # Bigquery API has limit in calling project.list request i.e. 2 request per second.
                    # https://cloud.google.com/bigquery/quotas#api_request_quotas
                    # Whenever this limit reached an exception occur with msg
                    # 'Quota exceeded: Your user exceeded quota for concurrent project.lists requests.'
                    # Hence, added the api request retry of 15 min.
                    # We already tried adding rate_limit externally, proving max_result and page_size
                    # to restrict the request calls inside list_project but issue still occurred.
                    projects_iterator = self.bq_client.list_projects(
                        max_results=max_results_per_page,
                        page_token=page_token,
                        timeout=900,
                        retry=retry.Retry(
                            predicate=_should_retry,
                            initial=10,
                            maximum=180,
                            multiplier=4,
                            timeout=900,
                        ),
                    )
                    _projects: List[BigqueryProject] = [
                        BigqueryProject(id=p.project_id, name=p.friendly_name)
                        for p in projects_iterator
                    ]
                    projects.extend(_projects)
                    self.report.num_listed_projects = len(projects)
                    page_token = projects_iterator.next_page_token
                    if not page_token:
                        break
                except Exception as e:
                    logger.error(f"Error getting projects. {e}", exc_info=True)
                    return []
        return projects

    @lru_cache(maxsize=1)
    def get_projects_with_labels(self, labels: FrozenSet[str]) -> List[BigqueryProject]:
        with self.report.list_projects_with_labels_timer:
            try:
                projects = []
                labels_query = " OR ".join([f"labels.{label}" for label in labels])
                for project in self.projects_client.search_projects(query=labels_query):
                    projects.append(
                        BigqueryProject(
                            id=project.project_id, name=project.display_name
                        )
                    )

                return projects

            except Exception as e:
                logger.error(
                    f"Error getting projects with labels: {labels}. {e}", exc_info=True
                )
                return []

    def get_datasets_for_project_id(
        self,
        project_id: str,
        maxResults: Optional[int] = None,
        dataset_filter: Optional[Callable[[str], bool]] = None,
    ) -> List[BigqueryDataset]:
        with self.report.list_datasets_timer:
            self.report.num_list_datasets_api_requests += 1
            datasets = list(
                self.bq_client.list_datasets(project_id, max_results=maxResults)
            )

        filtered_datasets: List[BigqueryDataset] = []
        for d in datasets:
            if dataset_filter is not None and not dataset_filter(d.dataset_id):
                logger.debug(
                    f"Skipping dataset {project_id}.{d.dataset_id} due to dataset_pattern filter"
                )
                continue

            # google-cloud-bigquery exposes neither `location` nor `type` on
            # DatasetListItem, so both come off the raw payload.
            properties = (
                d._properties
                if hasattr(d, "_properties") and isinstance(d._properties, dict)
                else {}
            )
            location = properties.get("location")
            dataset_type = properties.get("type")
            if dataset_type is None:
                # A client upgrade that stops returning `type` would make every
                # dataset read as non-linked. The counter surfaces that in the report.
                self.report.num_datasets_missing_type += 1
            filtered_datasets.append(
                BigqueryDataset(
                    name=d.dataset_id,
                    location=location,
                    type=dataset_type,
                    labels=d.labels,
                )
            )

        if not filtered_datasets:
            return []

        # Batch fetch metadata (description, created, modified) per location
        with self.report.enrich_datasets_timer:
            self._enrich_datasets_with_metadata(project_id, filtered_datasets)

        return filtered_datasets

    def _enrich_datasets_with_metadata(
        self, project_id: str, datasets: List[BigqueryDataset]
    ) -> None:
        """
        Enrich datasets with metadata (description, created, modified) fetched in batch.
        Uses INFORMATION_SCHEMA queries grouped by location for efficiency.
        """
        datasets_by_location: Dict[str, List[BigqueryDataset]] = defaultdict(list)
        for dataset in datasets:
            # "US" acts as the default multi-region location in BigQuery
            # when no specific region is designated for datasets
            location_key = dataset.location or "US"
            datasets_by_location[location_key].append(dataset)

        for location, location_datasets in datasets_by_location.items():
            dataset_names = {ds.name for ds in location_datasets}
            metadata = self._fetch_dataset_metadata_batch(
                project_id, location, dataset_names
            )
            for dataset in location_datasets:
                if dataset.name in metadata:
                    description = metadata[dataset.name].get("description")
                    dataset.comment = (
                        unquote_and_decode_escape_seq(description)
                        if description
                        else None
                    )
                    dataset.created = metadata[dataset.name].get("created")
                    dataset.last_altered = metadata[dataset.name].get("modified")
                else:
                    logger.warning(
                        f"Dataset {project_id}.{dataset.name} not found in "
                        f"INFORMATION_SCHEMA.SCHEMATA for location {location}"
                    )

    def _fetch_dataset_metadata_batch(
        self, project_id: str, location: str, dataset_names: Set[str]
    ) -> Dict[str, Dict[str, Any]]:
        """
        Fetch dataset metadata in batch using INFORMATION_SCHEMA.SCHEMATA.
        """
        query = BigqueryQuery.datasets_for_project_id.format(project_id=project_id)
        rows = self.get_query_result(query, location=location)

        result: Dict[str, Dict[str, Any]] = {}
        for row in rows:
            if row.table_schema in dataset_names:
                result[row.table_schema] = {
                    "description": row.comment,
                    "created": row.created,
                    "modified": row.last_altered,
                }
        return result

    def list_tables(
        self, dataset_name: str, project_id: str
    ) -> Iterator[TableListItem]:
        with PerfTimer() as current_timer:
            for table in self.bq_client.list_tables(
                f"{project_id}.{dataset_name}", page_size=_LIST_TABLES_PAGE_SIZE
            ):
                with current_timer.pause():
                    yield table
            self.report.num_list_tables_api_requests += 1
            self.report.list_tables_sec += current_timer.elapsed_seconds()

    def get_tables_for_dataset(
        self,
        project_id: str,
        dataset_name: str,
        tables: Dict[str, TableListItem],
        report: BigQueryV2Report,
        with_partitions: bool = False,
        use_legacy_table_stats: bool = False,
        *,
        location: Optional[str] = None,
    ) -> Iterator[BigqueryTable]:
        with PerfTimer() as current_timer:
            filter_clause: str = ", ".join(f"'{table}'" for table in tables)

            if not with_partitions:
                query_template = BigqueryQuery.tables_for_dataset_without_stats
            elif use_legacy_table_stats:
                query_template = BigqueryQuery.tables_for_dataset_with_legacy_stats
            else:
                query_template = BigqueryQuery.tables_for_dataset_with_partition_stats

            # Tables are ordered by name and table suffix to make sure we always process the latest sharded table
            # and skip the others. Sharded tables are tables with suffix _20220102
            cur = self.get_query_result(
                query_template.format(
                    project_id=project_id,
                    dataset_name=dataset_name,
                    table_filter=(
                        f" and t.table_name in ({filter_clause})"
                        if filter_clause
                        else ""
                    ),
                ),
                location=location,
            )

            for table in cur:
                try:
                    with current_timer.pause():
                        yield BigQuerySchemaApi._make_bigquery_table(
                            table, tables.get(table.table_name), location=location
                        )
                except Exception as e:
                    table_name = f"{project_id}.{dataset_name}.{table.table_name}"
                    report.warning(
                        title="Failed to process table",
                        message="Error encountered while processing table",
                        context=table_name,
                        exc=e,
                    )
            self.report.num_get_tables_for_dataset_api_requests += 1
            self.report.get_tables_for_dataset_sec += current_timer.elapsed_seconds()

    def get_sharded_table_stats(
        self,
        project_id: str,
        dataset_name: str,
        shard_families: Dict[str, List[str]],
        *,
        location: Optional[str] = None,
    ) -> Dict[str, ShardedTableStats]:
        """Sum PARTITIONS stats over every shard of each family.

        shard_families maps a family's latest shard to all of its shards, and the result
        uses the same keys. A family with no shard in PARTITIONS (e.g. external tables)
        is left out.
        """
        family_of = {
            shard: latest
            for latest, shards in shard_families.items()
            for shard in shards
        }
        totals: Dict[str, ShardedTableStats] = {}
        shard_names = sorted(family_of)
        for start in range(0, len(shard_names), _PARTITIONS_MAX_TABLES_PER_QUERY):
            chunk = shard_names[start : start + _PARTITIONS_MAX_TABLES_PER_QUERY]
            query = BigqueryQuery.partition_stats_for_tables.format(
                project_id=project_id,
                dataset_name=dataset_name,
                table_filter=", ".join(f"'{name}'" for name in chunk),
            )
            for row in self.get_query_result(query, location=location):
                stats = totals.setdefault(
                    family_of[row.table_name], ShardedTableStats()
                )
                stats.rows_count += row.total_rows or 0
                stats.size_in_bytes += row.total_logical_bytes or 0
                stats.active_billable_bytes += row.active_billable_bytes or 0
                stats.long_term_billable_bytes += row.long_term_billable_bytes or 0
        return totals

    @staticmethod
    def _make_bigquery_table(
        table: bigquery.Row,
        table_basic: Optional[TableListItem],
        *,
        location: Optional[str] = None,
    ) -> BigqueryTable:
        # Some properties we want to capture are only available from the TableListItem
        # we get from an earlier query of the list of tables.
        try:
            expiration = table_basic.expires if table_basic else None
        except OverflowError:
            logger.info(f"Invalid expiration time for table {table.table_name}.")
            expiration = None

        _, shard = BigqueryTableIdentifier.get_table_and_shard(table.table_name)
        external = table.table_type == BigqueryTableType.EXTERNAL
        ext_opts = (
            ExternalTableOptions.from_ddl(table.ddl)
            if external and table.ddl
            else ExternalTableOptions()
        )
        return BigqueryTable(
            name=table.table_name,
            dataset_location=location,
            created=table.created,
            table_type=table.table_type,
            last_altered=parse_ts_millis(table.get("last_altered")),
            size_in_bytes=table.get("bytes"),
            rows_count=table.get("row_count"),
            comment=unquote_and_decode_escape_seq(table.comment)
            if table.comment
            else None,
            ddl=table.ddl,
            expires=expiration,
            labels=table_basic.labels if table_basic else None,
            partition_info=(
                PartitionInfo.from_table_info(table_basic) if table_basic else None
            ),
            clustering_fields=table_basic.clustering_fields if table_basic else None,
            max_partition_id=table.get("max_partition_id"),
            max_shard_id=shard,
            num_partitions=table.get("num_partitions"),
            active_billable_bytes=table.get("active_billable_bytes"),
            long_term_billable_bytes=table.get("long_term_billable_bytes"),
            external=external,
            external_source_format=ext_opts.source_format,
            external_source_uris=ext_opts.source_uris,
            external_compression=ext_opts.compression,
            external_max_bad_records=ext_opts.max_bad_records,
        )

    def get_views_for_dataset(
        self,
        project_id: str,
        dataset_name: str,
        use_legacy_table_stats: bool,
        report: BigQueryV2Report,
        *,
        location: Optional[str] = None,
    ) -> Iterator[BigqueryView]:
        with PerfTimer() as current_timer:
            if use_legacy_table_stats:
                cur = self.get_query_result(
                    BigqueryQuery.views_for_dataset_with_legacy_stats.format(
                        project_id=project_id, dataset_name=dataset_name
                    ),
                    location=location,
                )
            else:
                cur = self.get_query_result(
                    BigqueryQuery.views_for_dataset_without_stats.format(
                        project_id=project_id, dataset_name=dataset_name
                    ),
                    location=location,
                )

            for table in cur:
                try:
                    with current_timer.pause():
                        yield BigQuerySchemaApi._make_bigquery_view(table)
                except Exception as e:
                    view_name = f"{project_id}.{dataset_name}.{table.table_name}"
                    report.warning(
                        title="Failed to process view",
                        message="Error encountered while processing view",
                        context=view_name,
                        exc=e,
                    )
            self.report.num_get_views_for_dataset_api_requests += 1
            self.report.get_views_for_dataset_sec += current_timer.elapsed_seconds()

    def get_materialized_views_metadata(
        self,
        project_id: str,
        dataset_name: str,
        table_name: str,
        report: BigQueryV2Report,
        rate_limiter: Optional[RateLimiter] = None,
    ) -> Optional[bigquery.Table]:
        """Fetch a single materialized view's metadata via the BigQuery `tables.get` API.

        This is a metadata-only call (no data scan, no `getData`), used to source
        row count / size / last-modified time for materialized views, which are not
        covered by `INFORMATION_SCHEMA.PARTITIONS`. Returns None on failure (a
        warning is recorded and the caller should proceed without stats).

        `rate_limiter` follows this source's convention: built by the caller from
        `rate_limit` / `requests_per_min`, and None (no throttling) by default.
        """
        table_ref = f"{project_id}.{dataset_name}.{table_name}"
        # Acquire the limiter BEFORE starting the timer. Throttle wait is not
        # BigQuery latency, and booking it as such reported 263s of "API time"
        # for 400 instantaneous calls, pointing anyone reading the perf report
        # at BigQuery when the cost was entirely local.
        with rate_limiter or contextlib.nullcontext():
            # Accounting lives in `finally` so a failed call still records the
            # request and the time it burned — a systematic permission error
            # would otherwise report zero API activity while spending the full
            # timeout on every view.
            try:
                with PerfTimer() as current_timer:
                    try:
                        # retry=None: a failed/throttled fetch skips this view
                        # instead of retrying rateLimitExceeded for ~600s. The
                        # stubs type retry as Retry (not Optional), but _call_api
                        # gates on `if retry:`, so None disables retries at runtime.
                        return self.bq_client.get_table(
                            table_ref,
                            retry=None,  # type: ignore[arg-type]
                            timeout=_MV_STATS_TIMEOUT_SEC,
                        )
                    except Exception as e:
                        report.warning(
                            title="Failed to fetch materialized view stats",
                            message="Error fetching materialized view metadata via tables.get",
                            context=table_ref,
                            exc=e,
                        )
                        report.num_mv_stats_failed += 1
                        return None
            finally:
                self.report.num_get_materialized_views_metadata_api_requests += 1
                self.report.get_materialized_views_metadata_sec += (
                    current_timer.elapsed_seconds()
                )

    @staticmethod
    def _make_bigquery_view(view: bigquery.Row) -> BigqueryView:
        return BigqueryView(
            name=view.table_name,
            created=view.created,
            last_altered=(parse_ts_millis(view.get("last_altered"))),
            comment=unquote_and_decode_escape_seq(view.comment)
            if view.comment
            else None,
            view_definition=view.view_definition,
            materialized=view.table_type == BigqueryTableType.MATERIALIZED_VIEW,
            size_in_bytes=view.get("size_bytes"),
            rows_count=view.get("row_count"),
            labels=parse_labels(view.labels) if view.get("labels") else None,
        )

    def build_policy_tag_display_name_mapping(
        self,
        policy_tag_resource_names: Set[str],
        report: BigQueryV2Report,
        rate_limiter: Optional[RateLimiter] = None,
    ) -> Dict[str, str]:
        """Build a mapping of policy tag resource names to display names.

        Uses taxonomy-level batch API (list_policy_tags) so that all tags in a
        taxonomy are resolved with a single API call instead of one call per tag.
        Results are cached in self._policy_tag_mapping_cache across datasets for
        the entire ingestion run.

        Returns a dict mapping resource_name -> display_name. For any tag that
        cannot be resolved (API failure, deleted tag, malformed name) the resource
        name itself is used as the display name value so callers always get a
        usable string.
        """
        assert self.datacatalog_client

        uncached_names = {
            name
            for name in policy_tag_resource_names
            if name not in self._policy_tag_mapping_cache
        }

        if not uncached_names:
            return {
                name: self._policy_tag_mapping_cache[name]
                for name in policy_tag_resource_names
            }

        # Parse taxonomy IDs from uncached resource names, skipping any that are malformed.
        taxonomy_ids: Set[str] = set()
        malformed_names: Set[str] = set()
        for resource_name in uncached_names:
            taxonomy_id = _parse_taxonomy_id(resource_name)
            if taxonomy_id:
                taxonomy_ids.add(taxonomy_id)
            else:
                malformed_names.add(resource_name)
                report.warning(
                    title="Malformed policy tag resource name",
                    message="Could not parse taxonomy ID from policy tag resource name; tag will be skipped",
                    context=resource_name,
                )

        # One list_policy_tags() call per unique taxonomy resolves all tags at once.
        logger.info(
            f"Resolving policy tag display names from {len(taxonomy_ids)} "
            f"{'taxonomy' if len(taxonomy_ids) == 1 else 'taxonomies'}: {sorted(taxonomy_ids)}"
        )
        for taxonomy_id in taxonomy_ids:
            try:
                if rate_limiter:
                    with rate_limiter:
                        policy_tags = self.datacatalog_client.list_policy_tags(
                            parent=taxonomy_id
                        )
                else:
                    policy_tags = self.datacatalog_client.list_policy_tags(
                        parent=taxonomy_id
                    )

                self.report.num_list_policy_tags_api_requests += 1
                for policy_tag in policy_tags:
                    self._policy_tag_mapping_cache[policy_tag.name] = (
                        policy_tag.display_name
                    )

            except Exception as e:
                report.warning(
                    title="Failed to list policy tags for taxonomy",
                    message=(
                        "Data Catalog API call failed; policy tag resource names will be "
                        "stored instead of display names for this taxonomy"
                    ),
                    context=taxonomy_id,
                    exc=e,
                )

        return {
            name: self._policy_tag_mapping_cache.get(name, name)
            for name in policy_tag_resource_names
            if name not in malformed_names
        }

    def get_table_constraints_for_dataset(
        self,
        project_id: str,
        dataset_name: str,
        report: BigQueryV2Report,
        *,
        location: Optional[str] = None,
    ) -> Optional[Dict[str, List[BigqueryTableConstraint]]]:
        constraints: Dict[str, List[BigqueryTableConstraint]] = defaultdict(list)
        with PerfTimer() as timer:
            try:
                cur = self.get_query_result(
                    BigqueryQuery.constraints_for_table.format(
                        project_id=project_id, dataset_name=dataset_name
                    ),
                    location=location,
                )
            except Exception as e:
                report.warning(
                    title="Failed to retrieve table constraints for dataset",
                    message="Query to get table constraints for dataset failed with exception",
                    context=f"{project_id}.{dataset_name}",
                    exc=e,
                )
                return None

            for constraint in cur:
                constraints[constraint.table_name].append(
                    BigqueryTableConstraint(
                        name=constraint.constraint_name,
                        project_id=constraint.table_catalog,
                        dataset_name=constraint.table_schema,
                        table_name=constraint.table_name,
                        type=constraint.constraint_type,
                        field_path=constraint.column_name,
                        referenced_project_id=(
                            constraint.referenced_catalog
                            if constraint.constraint_type == "FOREIGN KEY"
                            else None
                        ),
                        referenced_dataset=(
                            constraint.referenced_schema
                            if constraint.constraint_type == "FOREIGN KEY"
                            else None
                        ),
                        referenced_table_name=(
                            constraint.referenced_table
                            if constraint.constraint_type == "FOREIGN KEY"
                            else None
                        ),
                        referenced_column_name=(
                            constraint.referenced_column
                            if constraint.constraint_type == "FOREIGN KEY"
                            else None
                        ),
                    )
                )
            self.report.num_get_table_constraints_for_dataset_api_requests += 1
            self.report.get_table_constraints_for_dataset_sec += timer.elapsed_seconds()

        return constraints

    def get_columns_for_dataset(
        self,
        project_id: str,
        dataset_name: str,
        column_limit: int,
        report: BigQueryV2Report,
        run_optimized_column_query: bool = False,
        extract_policy_tags_from_catalog: bool = False,
        rate_limiter: Optional[RateLimiter] = None,
        *,
        location: Optional[str] = None,
    ) -> Optional[FileBackedDict[List[BigqueryColumn]]]:
        # File-backed so a dataset with very many columns - e.g. hundreds of
        # date shards times hundreds of nested field paths - does not have to
        # keep every column resident in memory. The query orders rows by
        # table_name, so each table's columns arrive contiguously: we build one
        # table at a time and flush it, bounding peak memory to a single table.
        # cache_max_size=1 keeps at most one prior table in the in-memory LRU;
        # the default (900) would hold whole datasets resident and defeat the
        # file-backed spill. Pickled columns compress well, which keeps the temp
        # file small on pods with little ephemeral storage.
        columns: FileBackedDict[List[BigqueryColumn]] = FileBackedDict(
            tablename="bigquery_columns",
            cache_max_size=1,
            should_compress_value=True,
        )
        # Close the file-backed dict on any failure after allocation (streaming,
        # policy-tag resolution, etc). The caller only closes it on a successful
        # return, so without this its temp sqlite file would leak until GC.
        try:
            return self._populate_columns_for_dataset(
                columns=columns,
                project_id=project_id,
                dataset_name=dataset_name,
                column_limit=column_limit,
                report=report,
                run_optimized_column_query=run_optimized_column_query,
                extract_policy_tags_from_catalog=extract_policy_tags_from_catalog,
                rate_limiter=rate_limiter,
                location=location,
            )
        except Exception:
            columns.close()
            raise

    def _populate_columns_for_dataset(
        self,
        columns: "FileBackedDict[List[BigqueryColumn]]",
        project_id: str,
        dataset_name: str,
        column_limit: int,
        report: BigQueryV2Report,
        run_optimized_column_query: bool,
        extract_policy_tags_from_catalog: bool,
        rate_limiter: Optional[RateLimiter],
        location: Optional[str],
    ) -> Optional["FileBackedDict[List[BigqueryColumn]]"]:
        with PerfTimer() as timer:
            try:
                cur = self.get_query_result(
                    (
                        BigqueryQuery.columns_for_dataset.format(
                            project_id=project_id, dataset_name=dataset_name
                        )
                        if not run_optimized_column_query
                        else BigqueryQuery.optimized_columns_for_dataset.format(
                            project_id=project_id,
                            dataset_name=dataset_name,
                            column_limit=column_limit,
                        )
                    ),
                    location=location,
                )
            except Exception as e:
                report.warning(
                    title="Failed to retrieve columns for dataset",
                    message="Query to get columns for dataset failed with exception",
                    context=f"{project_id}.{dataset_name}",
                    exc=e,
                )
                columns.close()
                return None

            # Policy tag display names are resolved in one batch after the stream
            # (one Data Catalog call per taxonomy). While streaming we keep the
            # raw resource names on each column and collect the distinct set; a
            # second bounded pass rewrites them once the mapping is known.
            all_resource_names: Set[str] = set()
            # Tables holding any raw policy tags; only these need the second pass.
            tables_with_policy_tags: Set[str] = set()
            policy_tags_failed = False
            written_tables: Set[str] = set()

            current_table: Optional[str] = None
            current_columns: List[BigqueryColumn] = []
            truncated_table: str = ""

            for column in cur:
                table_name = column.table_name
                if table_name != current_table:
                    if current_table is not None:
                        columns[current_table] = current_columns
                        written_tables.add(current_table)
                    current_table = table_name
                    current_columns = []
                    if table_name in written_tables:
                        # The query orders by table_name, so this only happens if
                        # that ordering changes. Append rather than overwrite the
                        # columns already stored for this table.
                        report.warning(
                            title="Column rows for a table were not contiguous",
                            message="The columns query returned a table's rows out of order. "
                            "Its columns were merged, but the query's ORDER BY should be checked.",
                            context=f"{project_id}.{dataset_name}.{table_name}",
                        )
                        current_columns = columns[table_name]

                if column_limit and len(current_columns) >= column_limit:
                    if truncated_table != table_name:
                        logger.warning(
                            f"{project_id}.{dataset_name}.{table_name} contains more than {column_limit} columns, only processing {column_limit} columns"
                        )
                        truncated_table = table_name
                    continue

                policy_tags: List[str] = []
                if extract_policy_tags_from_catalog and not policy_tags_failed:
                    raw_tags = getattr(column, "policy_tags", None)
                    if raw_tags:
                        try:
                            policy_tags = list(raw_tags)
                            all_resource_names.update(policy_tags)
                            tables_with_policy_tags.add(table_name)
                        except Exception as e:
                            report.warning(
                                title="Policy tags column not available in INFORMATION_SCHEMA",
                                message="Requires BigQuery API v2. Skipping policy tag extraction for this dataset.",
                                context=f"{project_id}.{dataset_name}",
                                exc=e,
                            )
                            policy_tags_failed = True
                            policy_tags = []

                current_columns.append(
                    BigqueryColumn(
                        name=column.column_name,
                        ordinal_position=column.ordinal_position,
                        field_path=column.field_path,
                        is_nullable=column.is_nullable == "YES",
                        data_type=column.data_type,
                        comment=column.comment,
                        is_partition_column=column.is_partitioning_column == "YES",
                        cluster_column_position=column.clustering_ordinal_position,
                        policy_tags=policy_tags,
                    )
                )

            if current_table is not None:
                columns[current_table] = current_columns

            # Resolve policy tag display names for the whole dataset at once, then
            # rewrite only the tables that hold tags (one table resident at a time).
            # If extraction failed part-way, clear the raw resource names already
            # stored rather than emit them as tags, matching the all-or-nothing
            # behaviour for the dataset.
            if tables_with_policy_tags:
                policy_tag_display_name_map: Dict[str, str] = {}
                if not policy_tags_failed:
                    with PerfTimer() as policy_tag_timer:
                        policy_tag_display_name_map = (
                            self.build_policy_tag_display_name_mapping(
                                all_resource_names,
                                report,
                                rate_limiter,
                            )
                        )
                    elapsed = policy_tag_timer.elapsed_seconds()
                    logger.info(
                        f"Resolved policy tags for {project_id}.{dataset_name} "
                        f"in {elapsed:.2f}s"
                    )
                    self.report.list_policy_tags_sec += elapsed

                for table_name in tables_with_policy_tags:
                    table_columns = columns[table_name]
                    for col in table_columns:
                        if col.policy_tags:
                            col.policy_tags = (
                                []
                                if policy_tags_failed
                                else [
                                    policy_tag_display_name_map.get(name, name)
                                    for name in col.policy_tags
                                ]
                            )
                    columns[table_name] = table_columns

            self.report.num_get_columns_for_dataset_api_requests += 1
            self.report.get_columns_for_dataset_sec += timer.elapsed_seconds()

        return columns

    def get_snapshots_for_dataset(
        self,
        project_id: str,
        dataset_name: str,
        use_legacy_table_stats: bool,
        report: BigQueryV2Report,
        *,
        location: Optional[str] = None,
    ) -> Iterator[BigqueryTableSnapshot]:
        with PerfTimer() as current_timer:
            if use_legacy_table_stats:
                cur = self.get_query_result(
                    BigqueryQuery.snapshots_for_dataset_with_legacy_stats.format(
                        project_id=project_id, dataset_name=dataset_name
                    ),
                    location=location,
                )
            else:
                cur = self.get_query_result(
                    BigqueryQuery.snapshots_for_dataset_without_stats.format(
                        project_id=project_id, dataset_name=dataset_name
                    ),
                    location=location,
                )

            for table in cur:
                try:
                    with current_timer.pause():
                        yield BigQuerySchemaApi._make_bigquery_table_snapshot(table)
                except Exception as e:
                    snapshot_name = f"{project_id}.{dataset_name}.{table.table_name}"
                    report.warning(
                        title="Failed to process snapshot",
                        message="Error encountered while processing snapshot",
                        context=snapshot_name,
                        exc=e,
                    )
            self.report.num_get_snapshots_for_dataset_api_requests += 1
            self.report.get_snapshots_for_dataset_sec += current_timer.elapsed_seconds()

    @staticmethod
    def _make_bigquery_table_snapshot(snapshot: bigquery.Row) -> BigqueryTableSnapshot:
        return BigqueryTableSnapshot(
            name=snapshot.table_name,
            created=snapshot.created,
            last_altered=parse_ts_millis(snapshot.get("last_altered")),
            comment=unquote_and_decode_escape_seq(snapshot.comment)
            if snapshot.comment
            else None,
            ddl=snapshot.ddl,
            snapshot_time=snapshot.snapshot_time,
            size_in_bytes=snapshot.get("size_bytes"),
            rows_count=snapshot.get("row_count"),
            base_table_identifier=BigqueryTableIdentifier(
                project_id=snapshot.base_table_catalog,
                dataset=snapshot.base_table_schema,
                table=snapshot.base_table_name,
            ),
        )


def query_project_list(
    schema_api: BigQuerySchemaApi,
    report: SourceReport,
    filters: BigQueryFilter,
) -> Iterable[BigqueryProject]:
    try:
        projects = schema_api.get_projects()

        if not projects:  # Report failure on exception and if empty list is returned
            report.failure(
                title="Get projects didn't return any project. ",
                message="Maybe resourcemanager.projects.get permission is missing for the service account. "
                "You can assign predefined roles/bigquery.metadataViewer role to your service account.",
            )
    except Exception as e:
        report.failure(
            title="Failed to get BigQuery Projects",
            message="Maybe resourcemanager.projects.get permission is missing for the service account. "
            "You can assign predefined roles/bigquery.metadataViewer role to your service account.",
            exc=e,
        )
        projects = []

    for project in projects:
        if filters.filter_config.project_id_pattern.allowed(project.id):
            yield project
        else:
            logger.debug(
                f"Ignoring project {project.id} as it's not allowed by project_id_pattern"
            )


def get_projects(
    schema_api: BigQuerySchemaApi,
    report: SourceReport,
    filters: BigQueryFilter,
) -> List[BigqueryProject]:
    logger.info("Getting projects")
    if filters.filter_config.project_ids:
        return [
            BigqueryProject(id=project_id, name=project_id)
            for project_id in filters.filter_config.project_ids
        ]
    elif filters.filter_config.project_labels:
        filter_cfg = GcpProjectFilterConfig(
            project_labels=filters.filter_config.project_labels,
            project_id_pattern=filters.filter_config.project_id_pattern,
        )
        resolved_projects = resolve_gcp_projects(
            filter_cfg, report, projects_client=schema_api.projects_client
        )
        return [BigqueryProject(id=p.id, name=p.name) for p in resolved_projects]
    else:
        return list(query_project_list(schema_api, report, filters))


def query_project_list_from_labels(
    schema_api: BigQuerySchemaApi,
    report: SourceReport,
    filters: BigQueryFilter,
) -> Iterable[BigqueryProject]:
    projects = schema_api.get_projects_with_labels(
        frozenset(filters.filter_config.project_labels)
    )

    if not projects:  # Report failure on exception and if empty list is returned
        report.failure(
            "metadata-extraction",
            "Get projects didn't return any project with any of the specified label(s). "
            "Maybe resourcemanager.projects.list permission is missing for the service account. "
            "You can assign predefined roles/bigquery.metadataViewer role to your service account.",
        )

    for project in projects:
        if filters.filter_config.project_id_pattern.allowed(project.id):
            yield project
        else:
            logger.debug(
                f"Ignoring project {project.id} as it's not allowed by project_id_pattern"
            )
