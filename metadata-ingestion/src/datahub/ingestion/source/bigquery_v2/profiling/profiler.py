import copy
import logging
import threading
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from functools import partial
from typing import TYPE_CHECKING, Dict, Iterable, List, Optional, Set, Tuple

import requests
from google.api_core.exceptions import GoogleAPICallError
from google.cloud import bigquery
from google.cloud.bigquery import QueryJobConfig
from sqlalchemy import create_engine, inspect
from typing_extensions import TypeGuard

if TYPE_CHECKING:
    from datahub.ingestion.source.sqlalchemy_profiler.sqlalchemy_profiler import (
        SQLAlchemyProfiler,
    )

from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.bigquery_v2.bigquery_audit import BigqueryTableIdentifier
from datahub.ingestion.source.bigquery_v2.bigquery_config import BigQueryV2Config
from datahub.ingestion.source.bigquery_v2.bigquery_connection import (
    default_engine_request_timeout,
)
from datahub.ingestion.source.bigquery_v2.bigquery_report import BigQueryV2Report
from datahub.ingestion.source.bigquery_v2.bigquery_schema import (
    RANGE_PARTITION_NAME,
    BigqueryTable,
)
from datahub.ingestion.source.bigquery_v2.common import BQ_SPECIAL_PARTITION_IDS
from datahub.ingestion.source.bigquery_v2.profiling import queries
from datahub.ingestion.source.bigquery_v2.profiling.constants import (
    BACKTICK_COLUMN_NAME_RE,
    BQ_SAFETY_ROW_LIMIT,
    BQ_SAFETY_ROW_LIMIT_THRESHOLD,
    CUSTOM_SQL_KWARG,
    DATE_FORMAT_DATETIME_OFFSET,
    DATE_FORMAT_YYYY_MM_DD,
    DATE_LIKE_COLUMN_NAMES,
    DATE_LITERAL_SHAPES,
    DATE_WRAPPER_RE,
    HOURS_ONLY_OFFSET_RE,
    PARTITION_EQ_LITERAL_RE,
    PARTITION_GE_BOUND_RE,
    PARTITION_HANDLING_ENABLED,
    PARTITION_HANDLING_KWARG,
    PARTITION_LE_BOUND_RE,
    PARTITION_RANGE_COLUMN_RE,
    PARTITION_RANGE_OPERATOR_RE,
    PARTITION_UPPER_BOUND_RE,
    PARTITIONING_COLUMN_FLAG,
    PSEUDO_PARTITION_COLUMN_TYPES,
    STRFTIME_FORMATS,
    TEMPORAL_PARTITION_TYPES,
)
from datahub.ingestion.source.bigquery_v2.profiling.partition_discovery.discovery import (
    PartitionDiscovery,
)
from datahub.ingestion.source.bigquery_v2.profiling.partition_discovery.types import (
    CachedPartitionMetadata,
)
from datahub.ingestion.source.bigquery_v2.profiling.query_executor import QueryExecutor
from datahub.ingestion.source.bigquery_v2.profiling.security import (
    build_safe_table_reference,
    validate_and_filter_expressions,
)
from datahub.ingestion.source.sql.sql_generic import BaseTable
from datahub.ingestion.source.sql.sql_generic_profiler import (
    GenericProfiler,
    TableProfilerRequest,
)
from datahub.ingestion.source.sqlalchemy_profiler.profiling_context import (
    SAMPLED_PARTITION_SUFFIX,
)
from datahub.ingestion.source.state.profiling_state_handler import ProfilingHandler
from datahub.metadata.schema_classes import (
    DatasetProfileClass,
    PartitionSpecClass,
    PartitionTypeClass,
)
from datahub.utilities.threaded_iterator_executor import ThreadedIteratorExecutor

logger = logging.getLogger(__name__)

_FULL_TABLE_SNAPSHOT_PARTITION = "FULL_TABLE_SNAPSHOT"

_COPY_SKIPPED_NO_FIELD_PROFILES = "partition profile has no column stats"
_COPY_SKIPPED_SAMPLED_PARTITION = "partition was sampled"


def _is_partition_profile(profile: DatasetProfileClass) -> bool:
    # Full-table and query-scoped (sample, limit/offset) profiles use other types.
    assert profile.partitionSpec is not None
    return profile.partitionSpec.type == PartitionTypeClass.PARTITION


def _partition_copy_skip_reason(profile: DatasetProfileClass) -> Optional[str]:
    """Why a partition profile's column stats cannot be copied, or None if they can."""
    if not profile.fieldProfiles:
        return _COPY_SKIPPED_NO_FIELD_PROFILES
    assert profile.partitionSpec is not None
    # A full-table label would hide that these stats come from a sample.
    if profile.partitionSpec.partition.endswith(SAMPLED_PARTITION_SUFFIX):
        return _COPY_SKIPPED_SAMPLED_PARTITION
    return None


def _full_table_profile_from_partition(
    profile: DatasetProfileClass,
) -> DatasetProfileClass:
    """Copy of a partition profile, labelled as the full-table profile.

    Column stats still describe the profiled partition. rowCount, columnCount,
    and size are already the table totals on the partition profile.
    """
    assert profile.partitionSpec is not None
    full_table = copy.deepcopy(profile)
    # The UI selects the full-table profile by this prefix, so the suffix keeps
    # it selected while recording which partition the column stats describe.
    full_table.partitionSpec = PartitionSpecClass(
        type=PartitionTypeClass.FULL_TABLE,
        partition=f"{_FULL_TABLE_SNAPSHOT_PARTITION} (from partition {profile.partitionSpec.partition})",
    )
    return full_table


class _PartitionProfilingDisabledSkip(Exception):
    # Raised from get_batch_kwargs when discovery finds a table is partitioned but
    # partition_profiling_enabled is False. get_profile_request's up-front skip only sees
    # crawl metadata (max_partition_id/max_shard_id/partition_info); a table the crawl
    # didn't mark still reaches discovery, so this lets get_profile_request skip it
    # quietly (matching the up-front skip) instead of emitting partition-filtered SQL.
    def __init__(self, table_ref: str) -> None:
        super().__init__(table_ref)
        self.table_ref = table_ref


@dataclass
class DeferredExternalTable:
    # Carries an external table's context with its request for deferred partition
    # discovery, instead of monkey-patching fields onto TableProfilerRequest.
    request: TableProfilerRequest
    bq_table: BigqueryTable
    db_name: str
    schema_name: str


@dataclass
class _DeferredPartitionResult:
    # Result of deferred external-partition discovery for one table. The discovery worker
    # runs on a background thread, so it must not touch the shared report directly; it
    # records the intended report mutations here and the main thread applies them while
    # consuming results. warnings is a list of (title, message, context) to emit.
    request: Optional[TableProfilerRequest] = None
    warnings: List[Tuple[str, str, str]] = field(default_factory=list)
    partition_profiling_disabled: Optional[str] = None


@dataclass
class DateLiteralSpec:
    # A parsed partition equality literal: the strftime format key, whether it was
    # quoted, any DATE()/TIMESTAMP() wrapper, and the resolved moment. This is a full
    # datetime (not a date) so an hourly YYYYMMDDHH partition keeps its hour through
    # windowing and rendering; date-only formats simply carry hour 0.
    fmt: str
    quoted: bool
    wrapper: Optional[str]
    moment: datetime


def _widen_client_connection_pool(client: bigquery.Client, size: int) -> None:
    # The client's urllib3 pool defaults to maxsize 10; profiling threads share it,
    # so above 10 workers connections are discarded and reopened. Match it to size.
    session = getattr(client, "_http", None)
    if session is None or not hasattr(session, "mount"):
        return
    adapter = requests.adapters.HTTPAdapter(pool_connections=size, pool_maxsize=size)
    session.mount("https://", adapter)
    session.mount("http://", adapter)


class BigqueryProfiler(GenericProfiler):
    """Profiler for BigQuery tables.

    Extends GenericProfiler to add partition-aware query generation: tables that
    require a partition filter get a custom SQL SELECT with a WHERE clause derived
    from the latest real partition values, preventing expensive full-table scans.
    External tables use deferred parallel discovery so they don't block the main loop.
    """

    config: BigQueryV2Config
    report: BigQueryV2Report

    def __init__(
        self,
        config: BigQueryV2Config,
        report: BigQueryV2Report,
        state_handler: Optional[ProfilingHandler] = None,
    ) -> None:
        super().__init__(config, report, "bigquery", state_handler)
        self.config = config
        self.report = report
        self.partition_discovery = PartitionDiscovery(config, report)
        self.query_executor = QueryExecutor(config)
        self._tables_profiled = 0
        self._external_tables_processed = 0
        self._partition_discovery_calls = 0
        # {(project, dataset): {table_name: {partition_columns: [...], column_types: {...}}}}
        self._partition_metadata_cache: Dict[
            Tuple[str, str], Dict[str, CachedPartitionMetadata]
        ] = {}
        # External-table discovery runs the cache lookups from parallel discovery
        # workers, so the check-then-populate and the hit/miss counters must be
        # serialized. Without
        # this, workers for tables in the same dataset each see an empty cache and run the
        # dataset-wide INFORMATION_SCHEMA query concurrently, defeating the cache.
        self._cache_lock = threading.Lock()
        self._cache_hits = 0
        self._cache_misses = 0
        # Datasets whose cache population *failed*. A table absent from a successfully
        # populated dataset cache is authoritatively unpartitioned (the cache query only
        # returns is_partitioning_column='YES' rows), but a table absent because the
        # whole population failed is unknown and must fall back to per-table probing.
        self._partition_cache_failed: Set[Tuple[str, str]] = set()

    def get_profiler_instance(
        self, db_name: Optional[str] = None
    ) -> "SQLAlchemyProfiler":
        # Override the parent so the SQLAlchemy engine reuses our in-memory
        # bigquery.Client (built with explicit credentials) instead of letting
        # the dialect fall back to google.auth.default() — which would require
        # the GOOGLE_APPLICATION_CREDENTIALS env var to be set and would leak
        # the service account key through the process environment.
        from datahub.ingestion.source.sqlalchemy_profiler.sqlalchemy_profiler import (
            SQLAlchemyProfiler,
        )

        logger.debug(f"Getting profiler instance from {self.platform}")
        url = self.config.get_sql_alchemy_url()
        connect_args: Dict[str, object] = {}
        if self.config.has_explicit_credentials():
            # user_supplied_client=true tells the BigQuery dialect to short
            # circuit its own client construction and use the one we pass via
            # connect_args. Requires sqlalchemy-bigquery>=1.5.0.
            # Covers both the service-account and WIF paths — anywhere we hold
            # an in-memory credential, we pass it through explicitly rather
            # than leaking the key via GOOGLE_APPLICATION_CREDENTIALS.
            separator = "&" if "?" in url else "?"
            url = f"{url}{separator}user_supplied_client=true"
            client = self.config.get_bigquery_client()
            _widen_client_connection_pool(
                client, max(self.config.profiling.max_workers, 10)
            )
            connect_args["client"] = client
        logger.debug(f"sql_alchemy_url={url}")

        engine = create_engine(url, connect_args=connect_args, **self.config.options)
        if "client" not in connect_args:
            default_engine_request_timeout(engine)
        with engine.connect() as conn:
            inspector = inspect(conn)

        logger.info(
            f"Using SQLAlchemyProfiler for profiling (platform: {self.platform})"
        )
        return SQLAlchemyProfiler(
            conn=inspector.bind,
            report=self.report,
            config=self.config.profiling,
            platform=self.platform,
            env=self.config.env,
        )

    def _populate_partition_metadata_cache(
        self, project: str, dataset: str, location: Optional[str]
    ) -> None:
        """Pre-fetch partition metadata for all tables in a dataset in one query.

        A single INFORMATION_SCHEMA.COLUMNS query per dataset is far cheaper than
        issuing one query per table during get_batch_kwargs, which is called for
        every table and runs in the same thread.
        """
        cache_key = (project, dataset)

        if cache_key in self._partition_metadata_cache:
            return

        try:
            safe_info_schema_ref = build_safe_table_reference(
                project, dataset, "INFORMATION_SCHEMA.COLUMNS"
            )

            query = queries.PARTITION_METADATA_CACHE.format(
                info_schema_ref=safe_info_schema_ref, flag=PARTITIONING_COLUMN_FLAG
            )

            job_config = QueryJobConfig()

            rows = self.query_executor.execute_query_safely(
                query,
                job_config,
                f"partition metadata cache for {project}.{dataset}",
                location=location,
            )

            dataset_cache: Dict[str, CachedPartitionMetadata] = {}

            for row in rows:
                table_name = row.table_name
                if table_name not in dataset_cache:
                    dataset_cache[table_name] = {
                        "partition_columns": [],
                        "column_types": {},
                    }
                dataset_cache[table_name]["partition_columns"].append(row.column_name)
                dataset_cache[table_name]["column_types"][row.column_name] = (
                    row.data_type
                )

            self._partition_metadata_cache[cache_key] = dataset_cache

        except Exception as e:
            # Population failed: mark the dataset so tables absent from it stay "unknown"
            # (per-table probing) rather than being mistaken for unpartitioned. Surface
            # it so operators know why partition filters may be missing across a whole
            # dataset (commonly an IAM/permissions issue).
            self.report.warning(
                title="Partition metadata cache population failed",
                message="Failed to pre-fetch partition columns from "
                "INFORMATION_SCHEMA.COLUMNS for a dataset; tables in it will fall back "
                "to per-table partition probing and may be full-scanned or skipped",
                context=f"{project}.{dataset}: {e}",
            )
            self._partition_metadata_cache[cache_key] = {}
            self._partition_cache_failed.add(cache_key)

    def _get_cached_partition_metadata(
        self, project: str, dataset: str, table_name: str, location: Optional[str]
    ) -> Optional[CachedPartitionMetadata]:
        cache_key = (project, dataset)

        with self._cache_lock:
            if cache_key not in self._partition_metadata_cache:
                self._populate_partition_metadata_cache(project, dataset, location)

            dataset_cache = self._partition_metadata_cache.get(cache_key, {})
            table_metadata = dataset_cache.get(table_name)

            if table_metadata is not None:
                self._cache_hits += 1
                return table_metadata

            # Table absent from the dataset cache. If population succeeded, that absence
            # is authoritative — the cache query only returns partitioning columns, so a
            # missing table has none. Return an empty (but non-None) entry so discovery
            # treats it as unpartitioned without issuing another per-table
            # INFORMATION_SCHEMA.COLUMNS query. Only a *failed* population leaves the
            # state genuinely unknown -> miss -> per-table probe.
            if cache_key in self._partition_cache_failed:
                self._cache_misses += 1
                return None

            self._cache_hits += 1
            return {"partition_columns": [], "column_types": {}}

    def log_cache_statistics(self) -> None:
        total_requests = self._cache_hits + self._cache_misses
        if total_requests > 0:
            hit_rate = (self._cache_hits / total_requests) * 100
            logger.info(
                f"Partition metadata cache: "
                f"{self._cache_hits} hits, {self._cache_misses} misses, "
                f"{hit_rate:.1f}% hit rate, "
                f"{len(self._partition_metadata_cache)} datasets cached"
            )

    @staticmethod
    def get_partition_range_from_partition_id(
        partition_id: str, partition_datetime: Optional[datetime]
    ) -> Tuple[datetime, datetime]:
        return PartitionDiscovery.get_partition_range_from_partition_id(
            partition_id, partition_datetime
        )

    def _should_sample(self, rows_count: Optional[int]) -> TypeGuard[int]:
        return bool(
            self.config.profiling.use_sampling
            and self.config.profiling.sample_size > 0
            and rows_count
            and rows_count > self.config.profiling.sample_size
        )

    def _sample_fits_row_cap(self) -> bool:
        # The adapter samples about sample_size rows with no LIMIT, so leaving sampling
        # to it only keeps within the row cap when sample_size fits under that cap.
        row_limit = self.config.profiling.profiling_row_limit
        row_cap = row_limit if row_limit > 0 else BQ_SAFETY_ROW_LIMIT
        return self.config.profiling.sample_size <= row_cap

    def _build_partition_profiling_sql(
        self, safe_table_ref: str, partition_where: str, bq_table: BigqueryTable
    ) -> str:
        """Build the profiling SELECT for a table that has a partition filter.

        Applies the partition WHERE and the configured row limit but deliberately does
        NOT emit TABLESAMPLE. BigQuery applies TABLESAMPLE to whole-table storage blocks
        *before* the WHERE, and sizes the sampled percentage from the whole-table row
        count, so a small target partition of a very large table can come back empty or
        badly undersized. When use_sampling is on, the shared SQLAlchemy profiler samples
        the materialized partition result instead, which is both correct and avoids
        double-sampling. Shared by the inline (internal table) and deferred (external
        table) code paths so their SQL cannot drift. `bq_table` is retained for a stable
        shared signature and possible future per-table shaping.
        """
        select_all = queries.SELECT_ALL.format(table_ref=safe_table_ref)
        where_clause = queries.WHERE_CLAUSE.format(where=partition_where)

        if self.config.profiling.profiling_row_limit > 0:
            row_limit = max(1, int(self.config.profiling.profiling_row_limit))
            limit_clause = queries.LIMIT_CLAUSE.format(limit=row_limit)
            return f"{select_all}\n{where_clause}\n{limit_clause}"

        return f"{select_all}\n{where_clause}"

    @staticmethod
    def _row_count_unavailable(bq_table: BigqueryTable) -> bool:
        # A row count of 0 is a genuinely empty native table, but for external tables
        # BigQuery's legacy `__TABLES__` reports row_count as 0 even when data exists,
        # so 0 there means "unknown", not "empty". Treat unknown as unavailable.
        rows_count = getattr(bq_table, "rows_count", None)
        return rows_count is None or (bq_table.external and not rows_count)

    def _build_custom_sql(
        self, db_name: str, schema_name: str, bq_table: BigqueryTable
    ) -> Optional[str]:
        # Custom SQL for a table without a partition filter: cap at the row limit, or
        # apply the safety cap for very large tables. Returns None when the table should
        # be profiled without custom SQL (FULL_TABLE partitionSpec) — including when it
        # is large enough to sample, because sampling is applied downstream (see below).
        table_ref = f"{db_name}.{schema_name}.{bq_table.name}"
        rows_count = getattr(bq_table, "rows_count", None)

        def select_all() -> str:
            return queries.SELECT_ALL.format(
                table_ref=build_safe_table_reference(
                    db_name, schema_name, bq_table.name
                )
            )

        if self._should_sample(rows_count) and self._sample_fits_row_cap():
            # Do NOT emit TABLESAMPLE here. The SQLAlchemy profiler adapter
            # (_setup_sampling) already runs a single
            # TABLESAMPLE on the source table when use_sampling is on and no LIMIT is
            # configured. Emitting it here as well would double-sample (adapter re-samples
            # the materialized custom-SQL result) and change the default profiling path
            # vs. the pre-rewrite profiler, which emitted no TABLESAMPLE. Returning None
            # lets the adapter sample the whole table directly, which is more
            # representative than sampling a first-N LIMIT slice.
            logger.debug(
                f"{table_ref} exceeds sample_size ({rows_count:,} rows); deferring "
                f"sampling to the profiler adapter (no inline TABLESAMPLE)"
            )
            return None

        row_limit = self.config.profiling.profiling_row_limit

        if self._row_count_unavailable(bq_table):
            # Row count unavailable: we can neither size a sample nor decide whether the
            # table fits under the limit, so apply a bounded cap rather than leaving the
            # scan unbounded — a full scan of a large external table is exactly the
            # runaway cost we avoid. A known-empty native table (rows_count == 0) is not
            # unavailable: it falls through to normal full-table profiling below.
            limit = max(1, int(row_limit)) if row_limit > 0 else BQ_SAFETY_ROW_LIMIT
            logger.info(
                f"Row count unavailable for {table_ref}; applying bounded limit "
                f"({limit:,}) instead of an unbounded scan"
            )
            return f"{select_all()} {queries.LIMIT_CLAUSE.format(limit=limit)}"

        # The unavailable guard above returns for any None row count, so the remaining
        # comparisons operate on a known integer.
        assert rows_count is not None
        if row_limit > 0 and rows_count > row_limit:
            limit = max(1, int(row_limit))
            logger.info(
                f"Applied row limit ({limit:,}) to non-partitioned table "
                f"{table_ref} ({rows_count:,} rows)"
            )
            return f"{select_all()} {queries.LIMIT_CLAUSE.format(limit=limit)}"

        if row_limit == 0 and rows_count > BQ_SAFETY_ROW_LIMIT_THRESHOLD:
            logger.info(
                f"Applied safety limit of {BQ_SAFETY_ROW_LIMIT:,} rows to large table "
                f"{table_ref} ({rows_count:,} rows)"
            )
            return f"{select_all()} {queries.LIMIT_CLAUSE.format(limit=BQ_SAFETY_ROW_LIMIT)}"

        return None

    @staticmethod
    def _as_bq_table(table: BaseTable) -> BigqueryTable:
        if not isinstance(table, BigqueryTable):
            raise TypeError(f"Expected BigqueryTable, got {type(table).__name__}")
        return table

    def get_batch_kwargs(
        self, table: BaseTable, schema_name: str, db_name: str
    ) -> dict:
        bq_table = self._as_bq_table(table)
        table_ref = f"{db_name}.{schema_name}.{bq_table.name}"

        base_kwargs = {
            "schema": db_name,
            "table": f"{schema_name}.{table.name}",
            "project": db_name,
            "dataset": schema_name,
            "table_name": bq_table.name,
            # Pass the row count the crawl already collected so the SQLAlchemy
            # profiler's sampling decision avoids a COUNT(*).
            "row_count": bq_table.rows_count,
        }

        if bq_table.external:
            base_kwargs["is_external"] = "true"
            # Partition discovery for external tables is deferred to parallel threads in
            # generate_profile_workunits_with_deferred_partitions to avoid blocking.
            return base_kwargs

        if self._profiles_table_level_only(bq_table):
            # A table-level profile reads no rows, so it needs no partition filter,
            # and discovery would query the tables the size limits protect.
            return base_kwargs

        logger.debug(f"Starting partition discovery for {table_ref}")
        self._partition_discovery_calls += 1

        cached_metadata = self._get_cached_partition_metadata(
            db_name, schema_name, bq_table.name, bq_table.dataset_location
        )

        partition_filters = self.partition_discovery.get_required_partition_filters(
            bq_table,
            db_name,
            schema_name,
            partial(
                self.query_executor.execute_query_safely,
                location=bq_table.dataset_location,
            ),
            cached_partition_metadata=cached_metadata,
        )

        if partition_filters is None:
            # Table requires a partition filter but one couldn't be constructed.
            # Callers should catch ValueError and skip the table.
            raise ValueError(
                f"Could not construct required partition filters for {table_ref}"
            )

        if partition_filters and not self.config.profiling.partition_profiling_enabled:
            # Discovery found this table is partitioned even though the crawl metadata
            # didn't mark it (so get_profile_request's up-front check let it through).
            # Honor partition_profiling_enabled=False by skipping it rather than emitting
            # partition-filtered SQL.
            raise _PartitionProfilingDisabledSkip(table_ref)

        validated_filters: List[str] = []
        partition_where = ""
        windowed = False

        if partition_filters:
            validated_filters = validate_and_filter_expressions(
                partition_filters, "batch kwargs"
            )

            # Apply partition date windowing once here so it isn't duplicated in
            # get_profile_request. Only None disables windowing (per the config docs); a
            # 0-day window is a valid same-day window, so test `is not None` rather than
            # truthiness.
            if (
                validated_filters
                and self.config.profiling.partition_datetime_window_days is not None
            ):
                discovered_filters = validated_filters
                validated_filters = self._apply_partition_date_windowing(
                    validated_filters, bq_table
                )
                windowed = validated_filters != discovered_filters

            if validated_filters:
                partition_where = " AND ".join(validated_filters)
                logger.info(
                    f"Applied partition filters for {table_ref}: {partition_where}"
                )
            else:
                # Discovery produced filters but all failed validation, so partition_where
                # stays empty and the table is profiled unfiltered (a full scan, or an
                # error if it has require_partition_filter=true). Surface it, don't just log.
                self.report.warning(
                    title="Partition filters rejected during profiling",
                    message="Discovered partition filters failed validation; profiling "
                    "will proceed without a partition filter (full scan), or fail if the "
                    "table requires a partition filter.",
                    context=table_ref,
                )

        # A partitioned table gets the partition-filtered SELECT; otherwise fall back to
        # sampling / row-limit SQL (or None, so GE profiles the full table normally).
        if partition_where:
            custom_sql: Optional[str] = self._build_partition_profiling_sql(
                build_safe_table_reference(db_name, schema_name, bq_table.name),
                partition_where,
                bq_table,
            )
            logger.info(f"Applied partition profiling SQL for {table_ref}")
        else:
            custom_sql = self._build_custom_sql(db_name, schema_name, bq_table)

        if custom_sql:
            base_kwargs.update(
                {
                    CUSTOM_SQL_KWARG: custom_sql,
                    PARTITION_HANDLING_KWARG: PARTITION_HANDLING_ENABLED,
                }
            )
            logger.debug(
                f"Generated batch kwargs for {table_ref} with custom_sql: {custom_sql[:100]}..."
            )
        else:
            logger.debug(f"Generated batch kwargs for {table_ref} without custom_sql")

        partition_label = self._single_partition_label(
            partition_where, bq_table, windowed
        )
        if partition_label is not None:
            base_kwargs["partition"] = partition_label

        return base_kwargs

    def _profiles_table_level_only(self, bq_table: BigqueryTable) -> bool:
        # GenericProfiler.get_profile_request only calls get_batch_kwargs for a table
        # that passed every other eligibility check, so here the request is table-level
        # only exactly when it says so in config or the table is over a size limit.
        # is_dataset_eligible_for_profiling isn't called again: it updates the report.
        profiling = self.config.profiling
        size_limit = profiling.profile_table_size_limit
        row_limit = profiling.profile_table_row_limit
        return bool(
            profiling.profile_table_level_only
            or (
                size_limit is not None
                and bq_table.size_in_bytes is not None
                and bq_table.size_in_bytes / (2**30) > size_limit
            )
            or (
                row_limit is not None
                and bq_table.rows_count is not None
                and bq_table.rows_count > row_limit
            )
        )

    def _single_partition_label(
        self, partition_where: str, bq_table: BigqueryTable, windowed: bool
    ) -> Optional[str]:
        # The profile is labeled with the real partition ID (type=PARTITION rather than
        # type=QUERY) only when the generated predicate actually scanned exactly that
        # one partition. The decision is derived from the predicate itself, not from
        # config flags, so a windowing config that didn't widen anything (no date
        # column) or a zero-day window (same-day range) is still labeled, while a
        # genuine multi-partition scan is not.
        partition_id = bq_table.max_partition_id or getattr(
            bq_table, "max_shard_id", None
        )
        # No usable ID or a synthetic partition has no honest single-partition label.
        if not partition_id or partition_id in BQ_SPECIAL_PARTITION_IDS:
            return None
        # A multi-column partition is described by several dimensions, but
        # max_partition_id is a single time ID that silently drops the others.
        if (
            bq_table.partition_info
            and bq_table.partition_info.fields
            and len(bq_table.partition_info.fields) > 1
        ):
            return None
        # For integer-range tables max_partition_id is a string max ("9000" sorts after
        # "19000"), so it can name a different bucket from the numeric top bucket that
        # discovery filtered on.
        if (
            bq_table.partition_info
            and bq_table.partition_info.type == RANGE_PARTITION_NAME
        ):
            return None
        # An empty predicate on a *partitioned* table means no partition WHERE was derived,
        # so the table was full/sample/row-limit scanned — labeling that with
        # max_partition_id would misdescribe the data, so drop the label. A date-*sharded*
        # table is the exception: each shard is a standalone table, so discovery correctly
        # emits no WHERE and scanning the shard table IS scanning exactly that shard —
        # keep the shard id as an honest label (matching the pre-rewrite profiler).
        if not partition_where:
            is_sharded = (
                getattr(bq_table, "max_shard_id", None) and not bq_table.partition_info
            )
            return partition_id if is_sharded else None
        # profiling.partition_datetime makes discovery scan the partition holding
        # that time, which max_partition_id doesn't name.
        if self.config.profiling.partition_datetime is not None:
            return None
        # Discovery's own filters scan exactly the max partition, whatever their
        # shape (a DAY equality, a MONTH or HOUR half-open range, a RANGE bucket's
        # lower bound). Only a predicate that windowing rewrote can span several.
        if windowed and not self._predicate_scans_single_partition(partition_where):
            return None
        return partition_id

    @staticmethod
    def _predicate_scans_single_partition(partition_where: str) -> bool:
        # Pure equality predicates each pin one partition value.
        if not PARTITION_RANGE_OPERATOR_RE.search(partition_where):
            return True
        # A range that collapses to a single value per column (a zero-day window's
        # `col >= X AND col <= X`) still scans one partition. Any other range — a
        # multi-day window, or a full-year range using a strict `<` upper bound —
        # spans several partitions, so it is not a single-partition scan.
        lows = {
            m.group(1): m.group(2).strip()
            for m in PARTITION_GE_BOUND_RE.finditer(partition_where)
        }
        highs = {
            m.group(1): m.group(2).strip()
            for m in PARTITION_LE_BOUND_RE.finditer(partition_where)
        }
        if not lows or lows.keys() != highs.keys():
            return False
        return all(highs.get(col) == low for col, low in lows.items())

    def get_profile_request(
        self, table: BaseTable, schema_name: str, db_name: str
    ) -> Optional[TableProfilerRequest]:
        bq_table = self._as_bq_table(table)
        table_ref = f"{db_name}.{schema_name}.{bq_table.name}"

        # Check staleness before super().get_profile_request(), which runs partition
        # discovery (issuing BigQuery queries). last_altered is already available, so
        # there's no need to discover partitions for a table we're about to skip.
        if self._should_skip_profiling_due_to_staleness(bq_table):
            # Surface in the report, not just the log: skip_stale_tables is opt-in, so
            # once an operator enables it they need visibility into which long-idle
            # tables were dropped rather than silently losing their profiles.
            self.report.warning(
                title="Profiling skipped for stale table",
                message="Table was not modified within profiling.staleness_threshold_days; "
                "profiling was skipped. Set profiling.skip_stale_tables=false to profile it anyway.",
                context=table_ref,
            )
            return None

        # Skip partitioned tables up front when partition profiling is disabled, before
        # super().get_profile_request() runs partition metadata/value discovery (issuing
        # BigQuery queries) only for the result to be discarded below. bq_table already
        # carries enough to tell whether the table is partitioned. Non-partitioned tables
        # still fall through and profile normally.
        if not self.config.profiling.partition_profiling_enabled:
            is_partitioned = (
                bq_table.max_partition_id
                or getattr(bq_table, "max_shard_id", None)
                or (hasattr(bq_table, "partition_info") and bq_table.partition_info)
            )
            if is_partitioned:
                logger.info(f"Skipping partition profiling (disabled): {table_ref}")
                self.report.profiling_skipped_partition_profiling_disabled.append(
                    table_ref
                )
                return None

        try:
            profile_request = super().get_profile_request(table, schema_name, db_name)
        except _PartitionProfilingDisabledSkip as skip:
            # Quiet skip matching the up-front partition_profiling_enabled check above:
            # info log + report counter, no warning (disabling partition profiling is an
            # intentional operator choice, not an error).
            logger.info(f"Skipping partition profiling (disabled): {skip.table_ref}")
            self.report.profiling_skipped_partition_profiling_disabled.append(
                skip.table_ref
            )
            return None
        except Exception as e:
            # super().get_profile_request runs partition discovery (BigQuery queries), which
            # can fail for one table in many ways — bad identifiers / unbuildable filters
            # (ValueError), API/IAM/quota (GoogleAPICallError), plus transient
            # RetryError / auth RefreshError / TimeoutError / connection drops. A single
            # table's failure must never abort the whole project's loop, so catch broadly,
            # report it, and skip — matching the deferred external worker, which also
            # treats any per-table error as a skip.
            self.report.warning(
                title="Table skipped during profiling",
                message=str(e),
                context=table_ref,
            )
            return None

        if not profile_request:
            return None

        if bq_table.external and not self.config.profiling.profile_external_tables:
            logger.info(
                f"Skipping profiling for external table {profile_request.pretty_name} (profiling.profile_external_tables is disabled)"
            )
            return None

        # External-table partition discovery is deferred to a worker pool by get_workunits.
        logger.info(f"Successfully created profile request for {table_ref}")
        return profile_request

    def generate_profile_workunits(
        self,
        requests: List[TableProfilerRequest],
        *,
        max_workers: int,
        db_name: Optional[str] = None,
        platform: Optional[str] = None,
        profiler_args: Optional[Dict] = None,
    ) -> Iterable[MetadataWorkUnit]:
        workunits = super().generate_profile_workunits(
            requests,
            max_workers=max_workers,
            db_name=db_name,
            platform=platform,
            profiler_args=profiler_args,
        )
        if not self.config.profiling.copy_partition_field_profiles_to_full_table_profile:
            yield from workunits
            return

        for workunit in workunits:
            profile = workunit.get_aspect_of_type(DatasetProfileClass)
            if profile is None or not _is_partition_profile(profile):
                yield workunit
                continue
            urn = workunit.get_urn()
            skip_reason = _partition_copy_skip_reason(profile)
            if skip_reason is not None:
                self.report.full_table_profile_copy_skipped[urn] = skip_reason
                yield workunit
                continue
            # Copy before yielding so transformers that edit the partition
            # profile in place do not change the copy.
            full_table_profile = _full_table_profile_from_partition(profile)
            yield workunit
            # Timeseries workunit ids do not include the partition, so the copy
            # needs its own id. GMS keys the document on urn, timestamp and
            # partitionSpec, so both profiles are kept.
            yield MetadataWorkUnit(
                id=f"{workunit.id}-full-table",
                mcp=MetadataChangeProposalWrapper(
                    entityUrn=urn, aspect=full_table_profile
                ),
            )
            self.report.num_full_table_profiles_copied_from_partition += 1

    def get_workunits(
        self, project_id: str, tables: Dict[str, List[BigqueryTable]]
    ) -> Iterable[MetadataWorkUnit]:
        profile_requests: List[TableProfilerRequest] = []
        deferred_external: List[DeferredExternalTable] = []
        total_tables = sum(len(dataset_tables) for dataset_tables in tables.values())

        self._tables_profiled = 0
        self._external_tables_processed = 0
        self._partition_discovery_calls = 0

        for dataset in tables:
            dataset_tables = tables[dataset]
            logger.info(
                f"Processing dataset {project_id}.{dataset} ({len(dataset_tables)} tables)"
            )

            for table in dataset_tables:
                normalized_table_name = BigqueryTableIdentifier(
                    project_id=project_id, dataset=dataset, table=table.name
                ).get_table_name()

                if table.external and not self.config.profiling.profile_external_tables:
                    self.report.profiling_skipped_other[f"{project_id}.{dataset}"] += 1
                    continue

                profile_request = self.get_profile_request(table, dataset, project_id)

                if profile_request is not None:
                    # A table-level profile needs no partition filter, so it skips
                    # discovery, which would query a table the size limits protect.
                    if table.external and not profile_request.profile_table_level_only:
                        # External tables still need partition discovery in a worker
                        # pool, which can drop the table. Defer the profiled/accepted
                        # accounting to generate_profile_workunits_with_deferred_partitions
                        # so a table that discovery later skips is not counted as profiled.
                        deferred_external.append(
                            DeferredExternalTable(
                                request=profile_request,
                                bq_table=table,
                                db_name=project_id,
                                schema_name=dataset,
                            )
                        )
                        self._external_tables_processed += 1
                    else:
                        self.report.report_entity_profiled(profile_request.pretty_name)
                        profile_requests.append(profile_request)
                        self._tables_profiled += 1
                    logger.info(
                        f"Accepted table for profiling: {normalized_table_name}"
                    )
                else:
                    logger.debug(
                        f"Table not eligible for profiling: {normalized_table_name}"
                    )

        candidate_tables = len(profile_requests) + len(deferred_external)
        if candidate_tables == 0:
            logger.warning(f"No tables eligible for profiling in project {project_id}")
            self._log_profiling_statistics(project_id, total_tables, 0)
            return

        # A profile's rowCount and sizeInBytes describe the whole dataset. For a
        # collapsed sharded table that is every shard, although only the latest shard
        # is profiled, so eligibility and sampling above still use that shard's stats.
        sharded_totals = {
            self.dataset_urn_builder(
                request.pretty_name
            ): request.table.sharded_table_stats
            for request in [
                *profile_requests,
                *(deferred.request for deferred in deferred_external),
            ]
            if isinstance(request.table, BigqueryTable)
            and request.table.sharded_table_stats
        }
        for wu in self.generate_profile_workunits_with_deferred_partitions(
            profile_requests,
            deferred_external,
            max_workers=self.config.profiling.max_workers,
            platform=self.platform,
            profiler_args=self.get_profile_args(),
        ):
            totals = sharded_totals.get(wu.get_urn())
            profile = wu.get_aspect_of_type(DatasetProfileClass)
            if totals and profile:
                profile.rowCount = totals.rows_count
                profile.sizeInBytes = totals.size_in_bytes
            yield wu

        # Log statistics only after deferred external discovery has run: an external table
        # counted as a candidate above can still be dropped by partition discovery in the
        # worker pool. self._tables_profiled is the authoritative accepted count (internal
        # tables + external tables that discovery actually produced a request for), so the
        # reported acceptance rate reflects reality rather than the optimistic candidate set.
        self._log_profiling_statistics(project_id, total_tables, self._tables_profiled)

    def _log_profiling_statistics(
        self, project_id: str, total_tables: int, eligible_tables: int
    ) -> None:
        skipped_tables = total_tables - eligible_tables
        acceptance_rate = (
            (eligible_tables / total_tables * 100) if total_tables > 0 else 0.0
        )

        logger.info(
            f"Profiling statistics for {project_id}: "
            f"{eligible_tables}/{total_tables} tables accepted, "
            f"{skipped_tables} skipped, "
            f"{self._external_tables_processed} external, "
            f"{self._partition_discovery_calls} partition discovery calls, "
            f"{acceptance_rate:.1f}% acceptance rate"
        )

        self.report.profile_table_selection_criteria[project_id] = (
            f"{eligible_tables}/{total_tables} tables accepted for profiling "
            f"({acceptance_rate:.1f}% acceptance rate)"
        )

    def _discover_external_partition_filter(
        self, deferred: DeferredExternalTable
    ) -> _DeferredPartitionResult:
        request = deferred.request
        bq_table = deferred.bq_table
        table_ref = f"{deferred.db_name}.{deferred.schema_name}.{bq_table.name}"
        # Runs on a background thread, so report mutations are recorded here and applied
        # by the main-thread consumer rather than calling self.report directly.
        warnings: List[Tuple[str, str, str]] = []

        try:
            logger.info(
                f"Starting parallel partition discovery for external table: {table_ref}"
            )

            cached_metadata = self._get_cached_partition_metadata(
                deferred.db_name,
                deferred.schema_name,
                bq_table.name,
                bq_table.dataset_location,
            )

            partition_filters = self.partition_discovery.get_required_partition_filters(
                bq_table,
                deferred.db_name,
                deferred.schema_name,
                partial(
                    self.query_executor.execute_query_safely,
                    location=bq_table.dataset_location,
                ),
                cached_partition_metadata=cached_metadata,
            )

            if partition_filters is None:
                # Mirror the internal path (get_profile_request) which reports skips
                # via the report: an external table that requires a filter we can't
                # build is dropped from output, and operators need to see why.
                warnings.append(
                    (
                        "External table skipped during profiling",
                        "Could not construct required partition filters for this "
                        "external table; profiling was skipped to avoid a full scan.",
                        table_ref,
                    )
                )
                return _DeferredPartitionResult(warnings=warnings)

            if (
                partition_filters
                and not self.config.profiling.partition_profiling_enabled
            ):
                # Mirror get_batch_kwargs: crawl metadata didn't mark this external table
                # partitioned (so it passed get_profile_request's up-front skip), but
                # deferred discovery found partition filters. Honor
                # partition_profiling_enabled=False by skipping it rather than emitting
                # partition-filtered SQL.
                logger.info(f"Skipping partition profiling (disabled): {table_ref}")
                return _DeferredPartitionResult(
                    warnings=warnings, partition_profiling_disabled=table_ref
                )

            partition_where = ""
            windowed = False
            if partition_filters:
                validated_filters = validate_and_filter_expressions(
                    partition_filters, "external table profile request"
                )

                if validated_filters:
                    windowed_filters = self._apply_partition_date_windowing(
                        validated_filters, bq_table
                    )
                    windowed = windowed_filters != validated_filters
                    partition_where = " AND ".join(windowed_filters)
                else:
                    # Mirror the internal path: discovery produced filters but all
                    # failed validation, so this external table is profiled unfiltered.
                    warnings.append(
                        (
                            "Partition filters rejected during profiling",
                            "Discovered partition filters for this external table "
                            "failed validation; profiling will proceed without a "
                            "partition filter (full scan), or fail if the table "
                            "requires one.",
                            table_ref,
                        )
                    )

            # A partition-filtered SELECT when we have a filter; otherwise fall back to the
            # sampling / row-limit SQL like the internal path (get_profile_request), so a
            # large unpartitioned external table is sampled instead of fully scanned.
            if partition_where:
                custom_sql: Optional[str] = self._build_partition_profiling_sql(
                    build_safe_table_reference(
                        deferred.db_name, deferred.schema_name, bq_table.name
                    ),
                    partition_where,
                    bq_table,
                )
            else:
                custom_sql = self._build_custom_sql(
                    deferred.db_name, deferred.schema_name, bq_table
                )

            if custom_sql:
                if self._row_count_unavailable(bq_table):
                    # Either a partition scan or the bounded fallback gives the profile a
                    # non-FULL_TABLE partitionSpec, which makes the shared profiler
                    # overwrite the measured rowCount with request.table.rows_count. For an
                    # external table that stale value is an unreliable 0 (legacy
                    # __TABLES__), so it would publish rowCount=0 for a table (or partition)
                    # that actually holds data. Clear it so rowCount is reported as unknown
                    # rather than a false "empty table".
                    request.table.rows_count = None
                request.batch_kwargs.update(
                    {
                        CUSTOM_SQL_KWARG: custom_sql,
                        PARTITION_HANDLING_KWARG: PARTITION_HANDLING_ENABLED,
                    }
                )

            # Mirror the inline path (get_batch_kwargs): when the predicate scanned
            # exactly one partition, label the profile with the real partition ID
            # (type=PARTITION rather than type=QUERY). Without this the external profile
            # is always emitted as an unlabeled QUERY scan.
            partition_label = self._single_partition_label(
                partition_where, bq_table, windowed
            )
            if partition_label is not None:
                request.batch_kwargs["partition"] = partition_label

            return _DeferredPartitionResult(request=request, warnings=warnings)

        except (
            ValueError,
            AttributeError,
            KeyError,
            GoogleAPICallError,
        ) as e:
            # Same reporting as the internal path. Catch only the failures partition
            # discovery / validation realistically raises (bad identifiers, missing
            # request plumbing, BigQuery API/IAM/quota errors) — an unexpected error
            # should surface loudly rather than silently drop the table.
            warnings.append(
                (
                    "External table skipped during profiling",
                    "Partition discovery failed for this external table; "
                    "profiling was skipped.",
                    f"{table_ref}: {e}",
                )
            )
            return _DeferredPartitionResult(warnings=warnings)

    def _deferred_partition_worker(
        self, deferred: DeferredExternalTable
    ) -> Iterable[_DeferredPartitionResult]:
        # Generator wrapper for ThreadedIteratorExecutor. A worker exception would be
        # re-raised by the executor and abort discovery for every remaining table, so
        # swallow the unexpected errors _discover_external_partition_filter does not
        # already handle (RetryError, token RefreshError, TimeoutError, connection drops)
        # and surface them as a main-thread warning instead.
        try:
            yield self._discover_external_partition_filter(deferred)
        except Exception as e:
            yield _DeferredPartitionResult(
                warnings=[
                    (
                        "External table skipped during profiling",
                        "Partition discovery worker failed with an unexpected error; "
                        "profiling was skipped for this table.",
                        f"{deferred.request.pretty_name}: {e}",
                    )
                ]
            )

    def generate_profile_workunits_with_deferred_partitions(
        self,
        profile_requests: List[TableProfilerRequest],
        deferred_external: List[DeferredExternalTable],
        max_workers: int,
        platform: str,
        profiler_args: Dict,
    ) -> Iterable[MetadataWorkUnit]:
        processed_requests = list(profile_requests)

        # Normalize once so both the partition-discovery executor below and the parent
        # generate_profile_workunits flow get a valid worker count; a misconfigured
        # max_workers <= 0 would otherwise make the executor raise ValueError.
        max_workers = max(1, max_workers)

        if deferred_external:
            logger.info(
                f"Processing partition discovery for {len(deferred_external)} external table(s) in parallel"
            )

            # Warm the per-dataset partition-metadata cache in this thread before fanning
            # out. The workers then hit an already-populated cache (a fast locked dict
            # read) instead of racing to run the dataset-wide INFORMATION_SCHEMA query,
            # and the cache lock never wraps network I/O during the parallel phase.
            for project, dataset, location in {
                (d.db_name, d.schema_name, d.bq_table.dataset_location)
                for d in deferred_external
            }:
                self._populate_partition_metadata_cache(project, dataset, location)

            # ThreadedIteratorExecutor yields results on the main thread as workers
            # complete, so all report mutations (warnings, skip accounting, profiled
            # counters) happen here rather than off-thread inside the worker.
            for result in ThreadedIteratorExecutor.process(
                worker_func=self._deferred_partition_worker,
                args_list=[(d,) for d in deferred_external],
                max_workers=min(max_workers, len(deferred_external)),
            ):
                # Counted here on the main thread: every deferred worker runs discovery.
                self._partition_discovery_calls += 1
                for title, message, context in result.warnings:
                    self.report.warning(title=title, message=message, context=context)
                if result.partition_profiling_disabled is not None:
                    self.report.profiling_skipped_partition_profiling_disabled.append(
                        result.partition_profiling_disabled
                    )
                if result.request is not None:
                    # Account external tables as profiled only now that partition
                    # discovery has returned a usable request (see get_workunits,
                    # which defers this for external tables).
                    self.report.report_entity_profiled(result.request.pretty_name)
                    self._tables_profiled += 1
                    processed_requests.append(result.request)

        if processed_requests:
            yield from self.generate_profile_workunits(
                processed_requests,
                max_workers=max_workers,
                platform=platform,
                profiler_args=profiler_args,
            )

        self.log_cache_statistics()

    def get_dataset_name(self, table_name: str, schema_name: str, db_name: str) -> str:
        return BigqueryTableIdentifier(
            project_id=db_name, dataset=schema_name, table=table_name
        ).get_table_name()

    def _should_skip_profiling_due_to_staleness(self, table: BigqueryTable) -> bool:
        if not self.config.profiling.skip_stale_tables:
            return False

        now = datetime.now(timezone.utc)
        threshold_date = now - timedelta(
            days=self.config.profiling.staleness_threshold_days
        )

        if table.last_altered:
            last_modified = table.last_altered
        else:
            logger.debug(
                f"Table {table.name} has no last_altered time, will not skip profiling"
            )
            return False

        if last_modified.tzinfo is None:
            last_modified = last_modified.replace(tzinfo=timezone.utc)

        is_stale = last_modified < threshold_date

        if is_stale:
            days_since_modified = (now - last_modified).days
            logger.debug(
                f"Table {table.name} is stale - "
                f"last modified {days_since_modified} days ago ({last_modified.strftime('%Y-%m-%d')})"
            )
            return True

        return False

    def _apply_partition_date_windowing(
        self, partition_filters: List[str], table: BigqueryTable
    ) -> List[str]:
        # Only None disables windowing (per the config docs); a 0-day window is valid
        # (a same-day range), so guard on None rather than truthiness.
        if self.config.profiling.partition_datetime_window_days is None:
            return partition_filters

        window_days = self.config.profiling.partition_datetime_window_days

        # Ingestion-time pseudo-columns never carry a resolved type, but BigQuery fixes it.
        column_types = {
            **PSEUDO_PARTITION_COLUMN_TYPES,
            **self._resolved_partition_column_types(table),
        }
        date_columns = self._extract_date_columns_from_filters(
            partition_filters, column_types
        )

        if not date_columns:
            logger.debug(
                f"No date columns found in partition filters for {table.name}, skipping date windowing"
            )
            return partition_filters

        # Build one range per date column, reproducing the exact shape (format,
        # quoting, and any DATE()/TIMESTAMP() wrapper) of that column's equality
        # literal so the comparison keeps the column's type — a STRING column
        # must not be compared against an unquoted integer, which BigQuery
        # rejects with "No matching signature for operator >=".
        ranges: Dict[str, str] = {}
        range_rewrites: Dict[str, str] = {}
        for col_name in date_columns:
            literal = self._find_equality_literal(partition_filters, col_name)
            if literal is None:
                if self._column_has_range_predicate(partition_filters, col_name):
                    # Discovery already produced a bounded range for this column (a
                    # half-open month/year DATE range, or a TIMESTAMP/DATETIME range).
                    # Narrow it to its last `window_days`, anchored on the discovered
                    # upper bound rather than today — this focuses a wide (month/year)
                    # partition on recent data while a today-based window could fall
                    # outside an older partition and empty the profile. If the bounds
                    # can't be parsed, or the window already spans the whole range, the
                    # discovered range is left untouched.
                    narrowed = self._window_existing_range(
                        partition_filters, col_name, window_days
                    )
                    if narrowed is not None:
                        range_rewrites[col_name] = narrowed
                    continue
                # No pinned date and no range (e.g. an IS NOT NULL fallback): window from
                # today using a quoted ISO literal, which BigQuery coerces for
                # STRING/DATE/TIMESTAMP columns. A column matched only by its name
                # could be INT64, which rejects a string bound, so leave it unwindowed.
                if col_name not in column_types:
                    continue
                spec = DateLiteralSpec(
                    DATE_FORMAT_YYYY_MM_DD,
                    True,
                    None,
                    datetime.now(timezone.utc),
                )
            else:
                parsed = self._parse_date_literal(literal)
                if parsed is None:
                    # Unrecognised literal shape: leave the equality untouched
                    # rather than risk a type-mismatched range.
                    continue
                spec = parsed

            start_moment = spec.moment - timedelta(days=window_days)
            start_str = self._render_date_bound(
                start_moment, spec.fmt, spec.quoted, spec.wrapper
            )
            end_str = self._render_date_bound(
                spec.moment, spec.fmt, spec.quoted, spec.wrapper
            )
            ranges[col_name] = (
                f"`{col_name}` >= {start_str} AND `{col_name}` <= {end_str}"
            )

        if not ranges and not range_rewrites:
            return partition_filters

        # Drop each windowed column's old predicate; the new range replaces it. For an
        # equality column, drop `col = X` (keeping it would AND-collapse the range back to
        # the single date). For a narrowed range column, drop its existing `col >= ...`
        # range (every discovered temporal range starts with a >= lower bound).
        windowed_filters = [
            f
            for f in partition_filters
            if not any(f"`{col}` = " in f for col in ranges)
            and not any(f"`{col}` >=" in f for col in range_rewrites)
        ]
        windowed_filters.extend(ranges.values())
        windowed_filters.extend(range_rewrites.values())

        logger.debug(
            f"Applied {window_days}-day partition window for {table.name}: "
            f"windowed columns {sorted({*ranges, *range_rewrites})}"
        )

        return windowed_filters

    @staticmethod
    def _column_has_range_predicate(
        partition_filters: List[str], col_name: str
    ) -> bool:
        # True when any filter constrains col_name with a range operator (>=, <=, >, <,
        # BETWEEN) rather than an equality — i.e. discovery already bounded this column.
        for filter_expr in partition_filters:
            for match in PARTITION_RANGE_COLUMN_RE.finditer(filter_expr):
                if match.group(1) == col_name:
                    return True
        return False

    def _window_existing_range(
        self, partition_filters: List[str], col_name: str, window_days: int
    ) -> Optional[str]:
        # Narrow a discovered half-open temporal range (`col >= L AND col < U`) to its
        # last `window_days`, anchored on the discovered upper bound U. Returns the
        # rewritten predicate, or None when either bound can't be parsed as a date literal
        # or the window does not strictly
        # fall inside (L, U) — i.e. it already spans the whole range (window_days wider
        # than the partition) or collapses to an empty range (window_days == 0). In those
        # cases the caller leaves the discovered range untouched.
        lower_spec: Optional[DateLiteralSpec] = None
        upper_spec: Optional[DateLiteralSpec] = None
        upper_op = "<"
        for filter_expr in partition_filters:
            ge_match = PARTITION_GE_BOUND_RE.search(filter_expr)
            if lower_spec is None and ge_match and ge_match.group(1) == col_name:
                lower_spec = self._parse_date_literal(ge_match.group(2).strip())
            up_match = PARTITION_UPPER_BOUND_RE.search(filter_expr)
            if upper_spec is None and up_match and up_match.group(1) == col_name:
                upper_op = up_match.group(2)
                upper_spec = self._parse_date_literal(up_match.group(3).strip())

        if lower_spec is None or upper_spec is None:
            return None

        new_lower_moment = upper_spec.moment - timedelta(days=window_days)
        if not (lower_spec.moment < new_lower_moment < upper_spec.moment):
            return None

        new_lower = self._render_date_bound(
            new_lower_moment, lower_spec.fmt, lower_spec.quoted, lower_spec.wrapper
        )
        upper = self._render_date_bound(
            upper_spec.moment, upper_spec.fmt, upper_spec.quoted, upper_spec.wrapper
        )
        return f"`{col_name}` >= {new_lower} AND `{col_name}` {upper_op} {upper}"

    def _find_equality_literal(
        self, partition_filters: List[str], col_name: str
    ) -> Optional[str]:
        for filter_expr in partition_filters:
            match = PARTITION_EQ_LITERAL_RE.search(filter_expr)
            if match and match.group(1) == col_name:
                return match.group(2).strip()
        return None

    def _parse_date_literal(self, literal: str) -> Optional[DateLiteralSpec]:
        # Recognises bare and quoted YYYYMMDD / YYYY-MM-DD / YYYYMMDDHH literals and the
        # `YYYY-MM-DD HH:MM:SS[+HH:MM]` bounds discovery renders for DATETIME/TIMESTAMP,
        # optionally wrapped in DATE()/DATETIME()/TIMESTAMP(). Returns None for
        # anything else so the caller can leave that filter unchanged.
        text = literal.strip()
        wrapper: Optional[str] = None
        wrapper_match = DATE_WRAPPER_RE.fullmatch(text)
        if wrapper_match:
            wrapper = wrapper_match.group(1).upper()
            text = wrapper_match.group(2).strip()

        quoted = len(text) >= 2 and text[0] == "'" and text[-1] == "'"
        inner = text[1:-1] if quoted else text

        for fmt, pattern in DATE_LITERAL_SHAPES:
            if pattern.fullmatch(inner):
                if fmt == DATE_FORMAT_DATETIME_OFFSET and HOURS_ONLY_OFFSET_RE.search(
                    inner
                ):
                    # BigQuery's CAST(TIMESTAMP AS STRING) emits "+00"; %z needs minutes.
                    inner = f"{inner}:00"
                try:
                    # Parse to a full datetime (no .date()) so an hourly YYYYMMDDHH
                    # literal keeps its hour; date-only shapes get hour 0.
                    parsed = datetime.strptime(inner, STRFTIME_FORMATS[fmt])
                except ValueError:
                    return None
                return DateLiteralSpec(fmt, quoted, wrapper, parsed)
        return None

    @staticmethod
    def _render_date_bound(
        value: datetime, fmt: str, quoted: bool, wrapper: Optional[str]
    ) -> str:
        if fmt == DATE_FORMAT_DATETIME_OFFSET:
            # strftime's %z renders "+0000"; keep the "+00:00" form the bound was read in.
            rendered = value.isoformat(sep=" ", timespec="seconds")
        else:
            rendered = value.strftime(STRFTIME_FORMATS[fmt])
        if quoted:
            rendered = f"'{rendered}'"
        if wrapper:
            rendered = f"{wrapper}({rendered})"
        return rendered

    @staticmethod
    def _resolved_partition_column_types(table: BigqueryTable) -> Dict[str, str]:
        # Partition-column types resolved during the crawl, when the schema carried them.
        # Used to decide which partition columns are temporal instead of guessing from the
        # column name. Empty when the table has no resolved partition columns.
        info = table.partition_info
        if not info or not info.columns:
            return {}
        return {col.name: col.data_type for col in info.columns if col.data_type}

    def _extract_date_columns_from_filters(
        self,
        partition_filters: List[str],
        column_types: Optional[Dict[str, str]] = None,
    ) -> List[str]:
        """Identify the temporal partition columns referenced in the filters.

        When a column's resolved type is known it is authoritative: only
        DATE/DATETIME/TIMESTAMP columns are windowed, so a non-temporal column with a
        date-like name (e.g. a STRING ``last_update_date``) is not widened and a temporal
        column with an unfamiliar name is not missed. When the type is unavailable, fall
        back to a name heuristic (the full name or any underscore-separated token is a
        known date-like name, so ``event_ts`` matches via ``ts``)."""
        column_types = column_types or {}
        date_columns: List[str] = []

        for filter_expr in partition_filters:
            for col_name in BACKTICK_COLUMN_NAME_RE.findall(filter_expr):
                if col_name in date_columns:
                    continue
                resolved = column_types.get(col_name)
                if resolved is not None:
                    if resolved.upper() in TEMPORAL_PARTITION_TYPES:
                        date_columns.append(col_name)
                    continue
                name_lower = col_name.lower()
                tokens = set(name_lower.split("_"))
                if name_lower in DATE_LIKE_COLUMN_NAMES or (
                    tokens & DATE_LIKE_COLUMN_NAMES
                ):
                    date_columns.append(col_name)

        return date_columns
