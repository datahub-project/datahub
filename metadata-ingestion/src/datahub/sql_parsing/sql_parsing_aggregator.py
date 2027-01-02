import contextlib
import dataclasses
import enum
import functools
import json
import logging
import pathlib
import tempfile
import time
import uuid
from collections import defaultdict
from datetime import datetime, timezone
from typing import Callable, Dict, Iterable, List, Optional, Set, Tuple, Union, cast

import datahub.emitter.mce_builder as builder
import datahub.metadata.schema_classes as models
from datahub.configuration.env_vars import (
    get_report_info_sample_size,
    get_sql_agg_max_queries_per_downstream,
    get_sql_agg_query_log,
    get_sql_agg_skip_joins,
)
from datahub.configuration.time_window_config import get_time_bucket
from datahub.emitter.mce_builder import get_sys_time, make_ts_millis
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.transform_operation import cap_transform_operation
from datahub.ingestion.api.closeable import Closeable
from datahub.ingestion.api.report import Report
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.graph.client import DataHubGraph
from datahub.ingestion.source.usage.usage_common import BaseUsageConfig, UsageAggregator
from datahub.metadata.urns import (
    CorpGroupUrn,
    CorpUserUrn,
    DataPlatformUrn,
    DatasetUrn,
    QueryUrn,
    SchemaFieldUrn,
    Urn,
)
from datahub.sql_parsing.fingerprint_utils import generate_hash
from datahub.sql_parsing.schema_resolver import (
    SchemaResolver,
    SchemaResolverInterface,
    SchemaResolverReport,
    _SchemaResolverWithExtras,
)
from datahub.sql_parsing.schema_resolver_provider import (
    make_schema_resolver,
    provide_schema_resolver,
)
from datahub.sql_parsing.sql_parsing_common import QueryType, QueryTypeProps
from datahub.sql_parsing.sqlglot_lineage import (
    ColumnLineageInfo,
    ColumnRef,
    DownstreamColumnRef,
    SqlParsingResult,
    _sqlglot_lineage_cached,
    infer_output_schema,
    sqlglot_lineage,
)
from datahub.sql_parsing.sqlglot_utils import (
    DialectOrStr,
    _parse_statement,
    get_query_fingerprint,
    get_query_shape,
    try_format_query,
)
from datahub.sql_parsing.tool_meta_extractor import (
    ToolMetaExtractor,
    ToolMetaExtractorReport,
)
from datahub.utilities.cooperative_timeout import CooperativeTimeoutError
from datahub.utilities.dedup_list import deduplicate_list
from datahub.utilities.file_backed_collections import (
    ConnectionWrapper,
    FileBackedDict,
    FileBackedList,
)
from datahub.utilities.groupby import groupby_unsorted
from datahub.utilities.lossy_collections import LossyDict, LossyList
from datahub.utilities.ordered_set import OrderedSet
from datahub.utilities.perf_timer import PerfTimer
from datahub.utilities.stats_collections import TopKDict

logger = logging.getLogger(__name__)
QueryId = str
UrnStr = str


def strip_platform_instance(name: str, platform_instance: Optional[str]) -> str:
    """Return a dataset URN name without its platform_instance prefix.

    This is the name form is_allowed_table and is_temp_table receive.
    """
    if platform_instance and name.startswith(platform_instance):
        return name[len(platform_instance) + 1 :]
    return name


class QueryLogSetting(enum.Enum):
    DISABLED = "DISABLED"
    STORE_ALL = "STORE_ALL"
    STORE_FAILED = "STORE_FAILED"


_DEFAULT_USER_URN = CorpUserUrn("_ingestion")
_MISSING_SESSION_ID = "__MISSING_SESSION_ID"
_DEFAULT_QUERY_LOG_SETTING = QueryLogSetting[
    get_sql_agg_query_log() or QueryLogSetting.DISABLED.name
]
MAX_UPSTREAM_TABLES_COUNT = 300
MAX_FINEGRAINEDLINEAGE_COUNT = 2000
# Opt-in cap on the queries considered per downstream (0 = unlimited); see
# _select_lineage_query_ids. Memory for hot downstreams is bounded by the lazy walk
# in _gen_lineage_for_downstream, not by this cap.
MAX_QUERIES_PER_DOWNSTREAM = get_sql_agg_max_queries_per_downstream()
_SLOW_DOWNSTREAM_WARNING_SECONDS = 60
_SLOWEST_DOWNSTREAMS_TRACKED = 10


def _parse_failure_sample(
    error: Exception,
    sql: str,
    platform: DialectOrStr,
    query_id: Optional[str] = None,
    source_query_id: Optional[str] = None,
) -> str:
    # The report is uploaded to DataHub, so the sample must not quote the SQL. Parser
    # messages can repeat SQL text, even without quotes, so only the error type is kept.
    sample = type(error).__name__
    if query_id:
        sample += f" on query {query_id}"
    if source_query_id:
        sample += f", source id {source_query_id}"
    shape = get_query_shape(sql, platform)
    return f"{sample}: {shape}" if shape else sample


@dataclasses.dataclass
class _ColumnLineageMergeResult:
    """What merging one query's column lineage into a downstream's lineage added."""

    entries_added: int = 0
    columns_with_new_edges: Set[str] = dataclasses.field(default_factory=set)


@dataclasses.dataclass
class LoggedQuery:
    query: str
    session_id: Optional[str]
    timestamp: Optional[datetime]
    user: Optional[UrnStr]
    default_db: Optional[str]
    default_schema: Optional[str]


@dataclasses.dataclass
class ObservedQuery:
    query: str
    session_id: Optional[str] = None
    timestamp: Optional[datetime] = None
    user: Optional[Union[CorpUserUrn, CorpGroupUrn]] = None
    default_db: Optional[str] = None
    default_schema: Optional[str] = None
    query_hash: Optional[str] = None
    usage_multiplier: int = 1
    override_dialect: Optional[DialectOrStr] = None

    # Use this to store additional key-value information about the query for debugging.
    extra_info: Optional[dict] = None
    # Emitted as queryProperties.customProperties on the Query entity.
    custom_properties: Optional[Dict[str, str]] = None
    # The platform's own query id (e.g. a BigQuery job id), to find a failed query there.
    source_query_id: Optional[str] = None


@dataclasses.dataclass
class ViewDefinition:
    view_urn: UrnStr
    view_definition: str
    default_db: Optional[str] = None
    default_schema: Optional[str] = None
    override_dialect: Optional[DialectOrStr] = None
    # Table-level fallback for an unparseable definition; see add_view_definition.
    table_level_fallback_upstreams: Optional[List[UrnStr]] = None
    # Object that writes into view_urn, never view_urn itself; see add_view_definition.
    defining_urn: Optional[UrnStr] = None

    @property
    def lineage_key(self) -> str:
        """Key for this definition's lineage; it seeds the hash of its Query URNs.

        Changing its format changes the emitted Query URNs and orphans the old ones.
        """
        if self.defining_urn is None:
            return self.view_urn
        return json.dumps([self.view_urn, self.defining_urn])


@dataclasses.dataclass
class QueryComposition:
    """The raw component statements merged into a composite query during
    temp-table resolution."""

    # The base statement: the one that writes the real (non-temp) downstream.
    # Its usage counts represent how often the pipeline ran.
    base: QueryId
    # The merged temp-loading statements that feed the base statement.
    others: List[QueryId]

    @property
    def all_queries(self) -> List[QueryId]:
        return [self.base, *self.others]


@dataclasses.dataclass
class QueryMetadata:
    query_id: QueryId

    # raw_query_string: str
    formatted_query_string: str

    session_id: str  # will be _MISSING_SESSION_ID if not present
    query_type: QueryType
    lineage_type: str  # from models.DatasetLineageTypeClass
    latest_timestamp: Optional[datetime]
    actor: Optional[Union[CorpUserUrn, CorpGroupUrn]]

    upstreams: List[UrnStr]  # this is direct upstreams, which may be temp tables
    column_lineage: List[ColumnLineageInfo]
    column_usage: Dict[UrnStr, Set[UrnStr]]  # TODO: Change to an OrderedSet
    confidence_score: float

    used_temp_tables: bool = True

    # Set only on composite queries produced by temp-table resolution: the raw
    # component statements that were merged into this query. Tracked so their
    # usage can be attributed to the composite and so they can be suppressed from
    # being emitted as separate (orphan) Query entities.
    composed_of: Optional[QueryComposition] = None

    extra_info: Optional[dict] = None
    origin: Optional[Urn] = None
    custom_properties: Optional[Dict[str, str]] = None

    # When true, this query's lineage/operations are still recorded (so downstream
    # tables get UpstreamLineage aspects and Operation aspects), but the Query
    # entity itself is not emitted and per-Query URN references (in
    # UpstreamClass.query and OperationClass.queries) are suppressed. Used for
    # queries whose SQL text isn't meaningful (e.g. Databricks masks it to
    # "<REDACTED>" for non-account-admins) to avoid polluting the catalog with
    # placeholder Query entities while preserving lineage and operation signals.
    redacted_query_text: bool = False

    @property
    def usage_query_id(self) -> QueryId:
        """Usage counts are keyed by raw statement fingerprint. For a composite
        query (temp-table resolution) the emitted query_id is the composite hash,
        so usage must be looked up under the base component fingerprint instead."""
        return self.composed_of.base if self.composed_of else self.query_id

    def make_created_audit_stamp(self) -> models.AuditStampClass:
        return models.AuditStampClass(
            time=make_ts_millis(self.latest_timestamp) or 0,
            actor=(self.actor or _DEFAULT_USER_URN).urn(),
        )

    def make_last_modified_audit_stamp(self) -> models.AuditStampClass:
        return models.AuditStampClass(
            time=make_ts_millis(self.latest_timestamp or datetime.now(tz=timezone.utc))
            or 0,
            actor=(self.actor or _DEFAULT_USER_URN).urn(),
        )

    def get_subjects(
        self,
        downstream_urn: Optional[str],
        include_fields: bool,
    ) -> List[UrnStr]:
        query_subject_urns = OrderedSet[UrnStr]()
        for upstream in self.upstreams:
            query_subject_urns.add(upstream)
            if include_fields:
                for column in sorted(self.column_usage.get(upstream, [])):
                    # Skip empty column names to avoid creating invalid URNs
                    if not column or not column.strip():
                        logger.warning(
                            f"Skipping empty upstream column name for query {self.query_id} on upstream {upstream}"
                        )
                        continue
                    query_subject_urns.add(
                        builder.make_schema_field_urn(upstream, column)
                    )
        if downstream_urn:
            query_subject_urns.add(downstream_urn)
            if include_fields:
                for column_lineage in self.column_lineage:
                    # Skip empty downstream columns to avoid creating invalid URNs
                    if (
                        not column_lineage.downstream.column
                        or not column_lineage.downstream.column.strip()
                    ):
                        logger.warning(
                            f"Skipping empty downstream column name for query {self.query_id} on downstream {downstream_urn}"
                        )
                        continue
                    query_subject_urns.add(
                        builder.make_schema_field_urn(
                            downstream_urn, column_lineage.downstream.column
                        )
                    )
        return list(query_subject_urns)

    def make_query_properties(self) -> models.QueryPropertiesClass:
        return models.QueryPropertiesClass(
            statement=models.QueryStatementClass(
                value=self.formatted_query_string,
                language=models.QueryLanguageClass.SQL,
            ),
            source=models.QuerySourceClass.SYSTEM,
            created=self.make_created_audit_stamp(),
            lastModified=self.make_last_modified_audit_stamp(),
            origin=self.origin.urn() if self.origin else None,
            customProperties=self.custom_properties,
        )


def make_query_subjects(urns: List[UrnStr]) -> models.QuerySubjectsClass:
    return models.QuerySubjectsClass(
        subjects=[models.QuerySubjectClass(entity=urn) for urn in urns]
    )


@dataclasses.dataclass
class KnownQueryLineageInfo:
    query_text: str

    downstream: UrnStr
    upstreams: List[UrnStr]
    column_lineage: Optional[List[ColumnLineageInfo]] = None
    column_usage: Optional[Dict[UrnStr, Set[UrnStr]]] = None

    timestamp: Optional[datetime] = None
    session_id: Optional[str] = None
    query_type: QueryType = QueryType.UNKNOWN
    query_id: Optional[str] = None


@dataclasses.dataclass
class KnownLineageMapping:
    upstream_urn: UrnStr
    downstream_urn: UrnStr
    lineage_type: str = models.DatasetLineageTypeClass.COPY


@dataclasses.dataclass
class TableRename:
    original_urn: UrnStr
    new_urn: UrnStr
    query: Optional[str] = None
    session_id: str = _MISSING_SESSION_ID
    timestamp: Optional[datetime] = None
    # Set it when the query text alone does not identify the tables, such as
    # Snowflake's `alter table identifier(...)`. Defaults to the text's fingerprint.
    query_id: Optional[QueryId] = None


@dataclasses.dataclass
class TableSwap:
    urn1: UrnStr
    urn2: UrnStr
    query: Optional[str] = None
    session_id: str = _MISSING_SESSION_ID
    timestamp: Optional[datetime] = None

    def id(self) -> str:
        # TableSwap(A,B) is same as TableSwap(B,A)
        return str(hash(frozenset([self.urn1, self.urn2])))


@dataclasses.dataclass
class PreparsedQuery:
    # If not provided, we will generate one using the fingerprint generator.
    query_id: Optional[QueryId]

    query_text: str

    upstreams: List[UrnStr]
    downstream: Optional[UrnStr] = None
    column_lineage: Optional[List[ColumnLineageInfo]] = None
    column_usage: Optional[Dict[UrnStr, Set[UrnStr]]] = None
    inferred_schema: Optional[List[models.SchemaFieldClass]] = None
    confidence_score: float = 1.0

    query_count: int = 1
    user: Optional[Union[CorpUserUrn, CorpGroupUrn]] = None
    timestamp: Optional[datetime] = None
    session_id: str = _MISSING_SESSION_ID
    query_type: QueryType = QueryType.UNKNOWN
    query_type_props: QueryTypeProps = dataclasses.field(
        default_factory=lambda: QueryTypeProps()
    )
    # Use this to store additional key-value information about the query for debugging.
    extra_info: Optional[dict] = None
    origin: Optional[Urn] = None
    custom_properties: Optional[Dict[str, str]] = None

    # When true, feed the usage aggregator so table-level stats (totalSqlQueries,
    # userCounts, etc.) still land, but skip emitting a Query entity and any
    # per-Query URN usage counters. Use for sources that know lineage/timestamps
    # but can't provide meaningful SQL text (e.g. Databricks masks query text to
    # "<REDACTED>" for non-account-admins outside databricks_pii_access), to
    # avoid polluting the catalog with placeholder Query entities.
    redacted_query_text: bool = False


@dataclasses.dataclass
class SqlAggregatorReport(Report):
    _aggregator: "SqlParsingAggregator"
    query_log_path: Optional[str] = None

    # Observed queries.
    num_observed_queries: int = 0
    num_observed_queries_failed: int = 0
    num_observed_queries_column_timeout: int = 0
    num_observed_queries_column_failed: int = 0
    observed_query_parse_failures: LossyList[str] = dataclasses.field(
        default_factory=LossyList
    )

    # Views.
    num_view_definitions: int = 0
    num_views_failed: int = 0
    num_views_table_level_fallback: int = 0
    num_views_self_reference_dropped: int = 0
    num_views_column_timeout: int = 0
    num_views_column_failed: int = 0
    # Keyed by ViewDefinition.lineage_key.
    views_parse_failures: LossyDict[str, str] = dataclasses.field(
        default_factory=LossyDict
    )

    # Stored Procedures.
    num_procedures_failed: int = 0
    procedure_parse_failures: LossyList[str] = dataclasses.field(
        default_factory=LossyList
    )

    # SQL parsing (over all invocations).
    num_sql_parsed: int = 0
    # Parses whose column lineage needed the vendored sqlglot 30.20 projection pushdown.
    num_sql_parsed_legacy_pushdown_projections: int = 0
    sql_parsing_timer: PerfTimer = dataclasses.field(default_factory=PerfTimer)
    sql_fingerprinting_timer: PerfTimer = dataclasses.field(default_factory=PerfTimer)
    sql_formatting_timer: PerfTimer = dataclasses.field(default_factory=PerfTimer)
    sql_parsing_cache_stats: Optional[dict] = dataclasses.field(default=None)
    parse_statement_cache_stats: Optional[dict] = dataclasses.field(default=None)
    format_query_cache_stats: Optional[dict] = dataclasses.field(default=None)

    # Other lineage loading metrics.
    num_known_query_lineage: int = 0
    num_preparsed_queries: int = 0
    num_known_mapping_lineage: int = 0
    num_table_renames: int = 0
    num_table_swaps: int = 0

    # Temp tables.
    num_temp_sessions: Optional[int] = None
    num_inferred_temp_schemas: Optional[int] = None
    num_queries_with_temp_tables_in_session: int = 0
    queries_with_temp_upstreams: LossyDict[QueryId, LossyList] = dataclasses.field(
        default_factory=LossyDict
    )
    queries_with_non_authoritative_session: LossyList[QueryId] = dataclasses.field(
        default_factory=LossyList
    )
    make_schema_resolver_timer: PerfTimer = dataclasses.field(default_factory=PerfTimer)
    # Seconds spent resolving each downstream's queries through temp tables,
    # for the slowest downstreams only, slowest first.
    slowest_downstreams_lineage_seconds: TopKDict[UrnStr, float] = dataclasses.field(
        default_factory=lambda: TopKDict(top_k=_SLOWEST_DOWNSTREAMS_TRACKED)
    )
    slowest_downstreams_operations_seconds: TopKDict[UrnStr, float] = dataclasses.field(
        default_factory=lambda: TopKDict(top_k=_SLOWEST_DOWNSTREAMS_TRACKED)
    )
    # Downstreams whose resolution took over 60 s, counted once per pass.
    num_slow_downstreams: int = 0

    # Lineage-related.
    schema_resolver_count: Optional[int] = None
    # Set only on a degraded run: as_obj() drops None, so a healthy run stays
    # silent while a degraded one flags that the schema count went unread.
    schema_resolver_unavailable: Optional[bool] = None
    num_unique_query_fingerprints: Optional[int] = None
    num_urns_with_lineage: Optional[int] = None
    num_lineage_skipped_due_to_filters: int = 0
    # How much lineage a downstream has before MAX_UPSTREAM_TABLES_COUNT and
    # MAX_FINEGRAINEDLINEAGE_COUNT apply, collected so the caps can be set from data.
    # The maxima and the two trimmed-downstream dicts cover completed walks only, so
    # every count in them is exact. A walk stops early only when a downstream is over
    # both caps, so the heaviest downstreams are never in them: their counts would be
    # minimums pinned at the caps, because the queries left unread are never resolved,
    # which is what bounds their memory. Look those up in
    # lineage_walk_stopped_early_downstreams instead, with their query counts. The
    # trimmed counters below count every trim, so they can exceed the dict sizes.
    max_upstream_tables_before_trim_completed_walks: int = 0
    max_fine_grained_lineages_before_trim_completed_walks: int = 0
    # Downstreams over a cap, with the count before the trim. The report shows the
    # ten largest.
    table_lineage_trimmed_downstreams: TopKDict[UrnStr, int] = dataclasses.field(
        default_factory=TopKDict
    )
    column_lineage_trimmed_downstreams: TopKDict[UrnStr, int] = dataclasses.field(
        default_factory=TopKDict
    )
    num_table_lineage_trimmed_due_to_large_size: int = 0
    num_column_lineage_trimmed_due_to_large_size: int = 0
    # Downstreams whose lineage walk stopped once both output caps were full, each
    # with the number of queries that write to it. The report shows the ten with the
    # most queries.
    num_downstreams_with_lineage_walk_stopped_early: int = 0
    lineage_walk_stopped_early_downstreams: TopKDict[UrnStr, int] = dataclasses.field(
        default_factory=TopKDict
    )
    # Downstreams whose query set exceeded the opt-in MAX_QUERIES_PER_DOWNSTREAM,
    # each with the number of queries that write to it.
    num_downstreams_with_capped_lineage_queries: int = 0
    capped_lineage_downstreams: LossyDict[str, int] = dataclasses.field(
        default_factory=LossyDict
    )

    # Lineage consistency tracking
    num_tables_added_from_column_lineage: int = 0
    num_queries_with_lineage_inconsistencies_fixed: int = 0

    # Queries.
    num_queries_entities_generated: int = 0
    num_queries_used_in_lineage: Optional[int] = None
    num_queries_skipped_due_to_filters: int = 0

    # Usage-related.
    usage_skipped_missing_timestamp: int = 0
    num_query_usage_stats_generated: int = 0
    num_query_usage_stats_outside_window: int = 0

    # Operation-related.
    num_operations_generated: int = 0
    num_operations_skipped_due_to_filters: int = 0

    # Tool Metadata Extraction
    tool_meta_report: Optional[ToolMetaExtractorReport] = None

    # The schema resolver's version and cache, search and shadow counters.
    schema_resolver: Optional[SchemaResolverReport] = None

    def compute_stats(self) -> None:
        if self._aggregator._closed:
            return
        # The resolver can be borrowed (see the schema_resolver argument), so its
        # owner may close it while this aggregator is still open, which _closed
        # does not describe. Clear the count rather than early-return: compute_stats
        # runs on every render, so a skip would leave a mid-run value in the report.
        resolver = self._aggregator._schema_resolver
        if resolver.closed:
            self.schema_resolver_unavailable = True
            self.schema_resolver_count = None
        else:
            self.schema_resolver_count = resolver.schema_count()
        self.num_unique_query_fingerprints = len(self._aggregator._query_map)

        self.num_urns_with_lineage = len(self._aggregator._lineage_map)
        self.num_temp_sessions = len(self._aggregator._temp_lineage_map)
        self.num_inferred_temp_schemas = len(self._aggregator._inferred_temp_schemas)

        self.sql_parsing_cache_stats = _sqlglot_lineage_cached.cache_info()._asdict()
        self.parse_statement_cache_stats = _parse_statement.cache_info()._asdict()
        self.format_query_cache_stats = try_format_query.cache_info()._asdict()

        return super().compute_stats()


class SqlParsingAggregator(Closeable):
    def __init__(
        self,
        *,
        platform: str,
        platform_instance: Optional[str] = None,
        env: str = builder.DEFAULT_ENV,
        schema_resolver: Optional[SchemaResolver] = None,
        graph: Optional[DataHubGraph] = None,
        eager_graph_load: bool = True,
        generate_lineage: bool = True,
        generate_queries: bool = True,
        generate_query_subject_fields: bool = True,
        generate_usage_statistics: bool = False,
        generate_query_usage_statistics: bool = False,
        generate_operations: bool = False,
        usage_config: Optional[BaseUsageConfig] = None,
        is_temp_table: Optional[Callable[[str], bool]] = None,
        is_allowed_table: Optional[Callable[[str], bool]] = None,
        format_queries: bool = True,
        query_log: QueryLogSetting = _DEFAULT_QUERY_LOG_SETTING,
    ) -> None:
        self.platform = DataPlatformUrn(platform)
        self.platform_instance = platform_instance
        self.env = env

        self.generate_lineage = generate_lineage
        self.generate_queries = generate_queries
        self.generate_query_subject_fields = generate_query_subject_fields
        self.generate_usage_statistics = generate_usage_statistics
        self.generate_query_usage_statistics = generate_query_usage_statistics
        self.generate_operations = generate_operations
        if self.generate_queries and not (
            self.generate_lineage or self.generate_query_usage_statistics
        ):
            logger.warning(
                "Queries will not be generated, as neither lineage nor query usage statistics are enabled"
            )

        self.usage_config = usage_config
        if (
            self.generate_usage_statistics or self.generate_query_usage_statistics
        ) and self.usage_config is None:
            raise ValueError("Usage statistics generation requires a usage config")

        self.report = SqlAggregatorReport(_aggregator=self)

        # can be used by BQ where we have a "temp_table_dataset_prefix"
        self._is_temp_table = is_temp_table
        self._is_allowed_table = is_allowed_table

        self.format_queries = format_queries
        self.query_log = query_log

        # The exit stack helps ensure that we close all the resources we open.
        self._exit_stack = contextlib.ExitStack()
        self._closed: bool = False

        # Set up the schema resolver.
        self._schema_resolver: SchemaResolver
        if schema_resolver is not None:
            # If explicitly provided, use it.
            assert self.platform.platform_name == schema_resolver.platform
            assert self.platform_instance == schema_resolver.platform_instance
            assert self.env == schema_resolver.env
            self._schema_resolver = schema_resolver
        elif graph is not None and eager_graph_load and self._need_schemas:
            # Bulk load schemas using the graph client.
            try:
                self._schema_resolver = provide_schema_resolver(
                    graph=graph,
                    platform=self.platform.platform_name,
                    platform_instance=self.platform_instance,
                    env=self.env,
                )
            except Exception:
                logger.warning(
                    "Failed to bulk-load schemas from DataHub. "
                    "Falling back to lazy-loading schema resolver.",
                    exc_info=True,
                )
                self._schema_resolver = self._exit_stack.enter_context(
                    make_schema_resolver(
                        platform=self.platform.platform_name,
                        platform_instance=self.platform_instance,
                        env=self.env,
                        graph=graph,
                    )
                )
        else:
            # Otherwise, use a lazy-loading schema resolver.
            self._schema_resolver = self._exit_stack.enter_context(
                make_schema_resolver(
                    platform=self.platform.platform_name,
                    platform_instance=self.platform_instance,
                    env=self.env,
                    graph=graph,
                )
            )
        self.report.schema_resolver = self._schema_resolver.report

        # Schema resolver for special case (_MISSING_SESSION_ID)
        # This is particularly useful for via temp table lineage if session id is not available.
        self._missing_session_schema_resolver = _SchemaResolverWithExtras(
            base_resolver=self._schema_resolver,
            extra_schemas={},
            cache_lineage=True,
        )

        # Log join processing configuration
        if get_sql_agg_skip_joins():
            logger.info("Skipping join processing in column-level lineage")
        else:
            logger.info("Processing join clauses in column-level lineage")

        # Initialize internal data structures.
        # This leans pretty heavily on the our query fingerprinting capabilities.
        # In particular, it must be true that if two queries have the same fingerprint,
        # they must generate the same lineage.

        self._shared_connection: Optional[ConnectionWrapper] = None
        if self.query_log != QueryLogSetting.DISABLED:
            # Initialize and log a file to store the queries.
            query_log_path = pathlib.Path(tempfile.mkdtemp()) / "query_log.db"
            self.report.query_log_path = str(query_log_path)

            # By providing a filename explicitly here, we also ensure that the file
            # is not automatically deleted on exit.
            self._shared_connection = self._exit_stack.enter_context(
                ConnectionWrapper(filename=query_log_path)
            )

        # Stores the logged queries.
        self._logged_queries = FileBackedList[LoggedQuery](
            shared_connection=self._shared_connection, tablename="stored_queries"
        )
        self._exit_stack.push(self._logged_queries)

        # Map of query_id -> QueryMetadata
        self._query_map = FileBackedDict[QueryMetadata](
            shared_connection=self._shared_connection, tablename="query_map"
        )
        self._exit_stack.push(self._query_map)

        # Map of downstream urn -> { query ids }
        self._lineage_map = FileBackedDict[OrderedSet[QueryId]](
            shared_connection=self._shared_connection, tablename="lineage_map"
        )
        self._exit_stack.push(self._lineage_map)

        # Ids of queries added through add_known_query_lineage. They keep their own or
        # fingerprinted ids, so the opt-in per-downstream cap can't recognise them by
        # prefix the way it recognises known_ and view_ lineage.
        self._known_query_lineage_ids = FileBackedDict[bool](
            shared_connection=self._shared_connection,
            tablename="known_query_lineage_ids",
        )
        self._exit_stack.push(self._known_query_lineage_ids)

        # Map of view urn, or [view urn, defining urn] as JSON -> view definition
        self._view_definitions = FileBackedDict[ViewDefinition](
            shared_connection=self._shared_connection, tablename="view_definitions"
        )
        self._exit_stack.push(self._view_definitions)

        # Map of session ID -> {temp table name -> query id}
        # Needs to use the query_map to find the info about the query.
        self._temp_lineage_map = FileBackedDict[Dict[UrnStr, OrderedSet[QueryId]]](
            shared_connection=self._shared_connection, tablename="temp_lineage_map"
        )
        self._exit_stack.push(self._temp_lineage_map)

        # Map of query ID -> schema fields, only for query IDs that generate temp tables.
        self._inferred_temp_schemas = FileBackedDict[List[models.SchemaFieldClass]](
            shared_connection=self._shared_connection,
            tablename="inferred_temp_schemas",
        )
        self._exit_stack.push(self._inferred_temp_schemas)

        # Map of table renames, from original UrnStr to new UrnStr.
        self._table_renames = FileBackedDict[UrnStr](
            shared_connection=self._shared_connection, tablename="table_renames"
        )
        self._exit_stack.push(self._table_renames)

        # Map of table swaps, from unique swap id to TableSwap
        self._table_swaps = FileBackedDict[TableSwap](
            shared_connection=self._shared_connection, tablename="table_swaps"
        )
        self._exit_stack.push(self._table_swaps)

        # Usage aggregator. This will only be initialized if usage statistics are enabled.
        # TODO: The BaseUsageConfig class is much too broad for our purposes, and has a number of
        # configs that won't be respected here. Using it is misleading.
        self._usage_aggregator: Optional[UsageAggregator[UrnStr]] = None
        if self.generate_usage_statistics:
            assert self.usage_config is not None
            self._usage_aggregator = UsageAggregator(
                config=self.usage_config,
                shared_connection=self._shared_connection,
            )
            self._exit_stack.push(self._usage_aggregator)

        # Query usage aggregator.
        # Map of query ID -> { bucket -> count }
        self._query_usage_counts: Optional[FileBackedDict[Dict[datetime, int]]] = None
        if self.generate_query_usage_statistics:
            self._query_usage_counts = FileBackedDict[Dict[datetime, int]](
                shared_connection=self._shared_connection,
                tablename="query_usage_counts",
            )
            self._exit_stack.push(self._query_usage_counts)

        # Tool Extractor
        self._tool_meta_extractor = ToolMetaExtractor.create(graph)
        self.report.tool_meta_report = self._tool_meta_extractor.report

    def close(self) -> None:
        # Compute stats once before closing connections
        self.report.compute_stats()
        self._closed = True
        self._exit_stack.close()

    @property
    def schema_resolver(self) -> SchemaResolver:
        """The resolver backing this aggregator's SQL parsing.

        Borrowed, not given — but the aggregator only manages the lifecycle of a
        resolver it lazily constructed (that one is registered in
        ``_exit_stack``). A resolver passed in by the caller, or one built by the
        eager ``provide_schema_resolver`` bulk load, is never entered into the
        stack and so is not closed by ``close()``. Either way, closing it is not
        this object's caller's business: leave it to whoever owns it.
        """
        if self._closed:
            raise AssertionError("SqlParsingAggregator is closed")
        return self._schema_resolver

    @property
    def _need_schemas(self) -> bool:
        # Unless the aggregator is totally disabled, we will need schema information.
        return (
            self.generate_lineage
            or self.generate_usage_statistics
            or self.generate_queries
            or self.generate_operations
            or self.generate_query_usage_statistics
        )

    def register_schema(
        self, urn: Union[str, DatasetUrn], schema: models.SchemaMetadataClass
    ) -> None:
        # If lineage or usage is enabled, adds the schema to the schema resolver
        # by putting the condition in here, we can avoid all the conditional
        # logic that we previously needed in each source

        if self._need_schemas:
            self._schema_resolver.add_schema_metadata(str(urn), schema)

    def register_schemas_from_stream(
        self, stream: Iterable[MetadataWorkUnit]
    ) -> Iterable[MetadataWorkUnit]:
        for wu in stream:
            schema_metadata = wu.get_aspect_of_type(models.SchemaMetadataClass)
            if schema_metadata:
                self.register_schema(wu.get_urn(), schema_metadata)

            yield wu

    def _maybe_format_query(self, query: str) -> str:
        if self.format_queries:
            with self.report.sql_formatting_timer:
                return try_format_query(query, self.platform.platform_name)
        return query

    @functools.lru_cache(maxsize=128)
    def _name_from_urn(self, urn: UrnStr) -> Optional[str]:
        urn_obj = DatasetUrn.from_string(urn)
        if urn_obj.platform != self.platform.urn():
            # If this is external (e.g. s3), we don't know the name.
            return None

        return strip_platform_instance(
            urn_obj.name, self._schema_resolver.platform_instance
        )

    def is_temp_table(self, urn: UrnStr) -> bool:
        if self._is_temp_table is None:
            return False
        name = self._name_from_urn(urn)
        if name is None:
            # External tables are not temp tables.
            return False
        return self._is_temp_table(name)

    def is_allowed_table(self, urn: UrnStr, allow_external: bool = True) -> bool:
        if self.is_temp_table(urn):
            return False
        if self._is_allowed_table is None:
            return True
        name = self._name_from_urn(urn)
        if name is None:
            # Treat external tables specially.
            return allow_external
        return self._is_allowed_table(name)

    def add(
        self,
        item: Union[
            KnownQueryLineageInfo,
            KnownLineageMapping,
            PreparsedQuery,
            ObservedQuery,
            TableRename,
            TableSwap,
        ],
    ) -> None:
        """
        This assumes that queries come in order of increasing timestamps.
        """
        if isinstance(item, KnownQueryLineageInfo):
            self.add_known_query_lineage(item)
        elif isinstance(item, KnownLineageMapping):
            self.add_known_lineage_mapping(item.upstream_urn, item.downstream_urn)
        elif isinstance(item, PreparsedQuery):
            self.add_preparsed_query(item)
        elif isinstance(item, ObservedQuery):
            self.add_observed_query(item)
        elif isinstance(item, TableRename):
            self.add_table_rename(item)
        elif isinstance(item, TableSwap):
            self.add_table_swap(item)
        else:
            raise ValueError(f"Cannot add unknown item type: {type(item)}")

    def add_known_query_lineage(
        self, known_query_lineage: KnownQueryLineageInfo, merge_lineage: bool = False
    ) -> None:
        """Add a query and it's precomputed lineage to the aggregator.

        This is useful for cases where we have lineage information that was
        computed outside of the SQL parsing aggregator, e.g. from a data
        warehouse's system tables.

        This will also generate an operation aspect for the query if there is
        a timestamp and the query type field is set to a mutation type.

        Args:
            known_query_lineage: The known query lineage information.
            merge_lineage: Whether to merge the lineage with any existing lineage
                for the query ID.
        """

        self.report.num_known_query_lineage += 1

        # Generate a fingerprint for the query.
        query_fingerprint = known_query_lineage.query_id
        if not query_fingerprint:
            with self.report.sql_fingerprinting_timer:
                query_fingerprint = get_query_fingerprint(
                    known_query_lineage.query_text,
                    platform=self.platform.platform_name,
                )
        formatted_query = self._maybe_format_query(known_query_lineage.query_text)

        # Register the query.
        self._add_to_query_map(
            QueryMetadata(
                query_id=query_fingerprint,
                formatted_query_string=formatted_query,
                session_id=known_query_lineage.session_id or _MISSING_SESSION_ID,
                query_type=known_query_lineage.query_type,
                lineage_type=models.DatasetLineageTypeClass.TRANSFORMED,
                latest_timestamp=known_query_lineage.timestamp,
                actor=None,
                upstreams=known_query_lineage.upstreams,
                column_lineage=known_query_lineage.column_lineage or [],
                column_usage=known_query_lineage.column_usage or {},
                confidence_score=1.0,
            ),
            merge_lineage=merge_lineage,
        )

        # Register the lineage.
        self._known_query_lineage_ids[query_fingerprint] = True
        self._lineage_map.for_mutation(
            known_query_lineage.downstream, OrderedSet()
        ).add(query_fingerprint)

    def add_known_lineage_mapping(
        self,
        upstream_urn: UrnStr,
        downstream_urn: UrnStr,
        lineage_type: str = models.DatasetLineageTypeClass.COPY,
    ) -> None:
        """Add a known lineage mapping to the aggregator.

        By mapping, we mean that the downstream is effectively a copy or
        alias of the upstream. This is useful for things like external tables
        (e.g. Redshift Spectrum, Redshift UNLOADs, Snowflake external tables).

        Because this method takes in urns, it does not require that the urns
        are part of the platform that the aggregator is configured for.

        The known lineage mapping does not contribute to usage statistics or operations.

        Args:
            upstream_urn: The upstream dataset URN.
            downstream_urn: The downstream dataset URN.
        """
        if logger.getEffectiveLevel() <= logging.DEBUG:
            logger.debug(
                f"Adding lineage to the map, downstream: {downstream_urn}, upstream: {upstream_urn}"
            )
        self.report.num_known_mapping_lineage += 1

        # We generate a fake "query" object to hold the lineage.
        query_id = self._known_lineage_query_id()

        # Generate CLL if schema of downstream is known
        column_lineage: List[ColumnLineageInfo] = (
            self._generate_identity_column_lineage(
                upstream_urn=upstream_urn, downstream_urn=downstream_urn
            )
        )

        # Register the query.
        self._add_to_query_map(
            QueryMetadata(
                query_id=query_id,
                formatted_query_string="-skip-",
                session_id=_MISSING_SESSION_ID,
                query_type=QueryType.UNKNOWN,
                lineage_type=lineage_type,
                latest_timestamp=None,
                actor=None,
                upstreams=[upstream_urn],
                column_lineage=column_lineage,
                column_usage={},
                confidence_score=1.0,
            )
        )

        # Register the lineage.
        self._lineage_map.for_mutation(downstream_urn, OrderedSet()).add(query_id)

    def _generate_identity_column_lineage(
        self, *, upstream_urn: UrnStr, downstream_urn: UrnStr
    ) -> List[ColumnLineageInfo]:
        column_lineage: List[ColumnLineageInfo] = []
        if self._schema_resolver.has_urn(downstream_urn):
            schema = self._schema_resolver._resolve_schema_info(downstream_urn)
            if schema:
                column_lineage = [
                    ColumnLineageInfo(
                        downstream=DownstreamColumnRef(
                            table=downstream_urn, column=field_path
                        ),
                        upstreams=[ColumnRef(table=upstream_urn, column=field_path)],
                    )
                    for field_path in schema
                ]

        return column_lineage

    def add_view_definition(
        self,
        view_urn: Union[DatasetUrn, UrnStr],
        view_definition: str,
        default_db: Optional[str] = None,
        default_schema: Optional[str] = None,
        override_dialect: Optional[DialectOrStr] = None,
        table_level_fallback_upstreams: Optional[List[UrnStr]] = None,
        defining_urn: Optional[Union[DatasetUrn, UrnStr]] = None,
    ) -> None:
        """Add a view definition to the aggregator.

        View definitions always contribute to lineage, but do not count towards
        usage statistics or operations.

        The actual processing of view definitions is deferred until output time,
        since all schemas will be registered at that point.

        ``override_dialect`` parses this view's SQL with a specific dialect instead
        of the aggregator's platform default — useful for catalogs whose views span
        multiple dialects (e.g. Glue/Hive catalogs holding both Presto/Trino and
        Hive views).

        ``table_level_fallback_upstreams`` is emitted as table-level upstreams (no
        column-level detail) when the definition is present but yields no usable
        lineage: either it does not parse (``table_error``), or it parses but resolves
        to nothing (e.g. a partial MERGE-INTO-SELF parse referencing only the view). It
        is ignored when the definition yields real upstreams. Snowflake CUSTOM_INCREMENTAL
        dynamic tables are the motivating case: their MERGE-INTO-SELF DDL does not parse,
        but the base tables are known from the catalog.

        ``defining_urn`` is the named object whose definition writes into ``view_urn``,
        when that object is not ``view_urn`` itself. Several definitions can then share
        one ``view_urn``: each keeps its own lineage and Query instead of replacing the
        others. Examples: ClickHouse materialized views with a ``TO`` table, Databricks
        append flows into a streaming table, RisingWave ``CREATE SINK ... INTO``. A
        ``defining_urn`` equal to ``view_urn`` is treated as unset.
        """

        self.report.num_view_definitions += 1

        definition = ViewDefinition(
            view_urn=str(view_urn),
            view_definition=view_definition,
            default_db=default_db,
            default_schema=default_schema,
            override_dialect=override_dialect,
            table_level_fallback_upstreams=table_level_fallback_upstreams,
            defining_urn=(
                str(defining_urn)
                if defining_urn is not None and str(defining_urn) != str(view_urn)
                else None
            ),
        )
        self._view_definitions[definition.lineage_key] = definition

    def add_observed_query(
        self,
        observed: ObservedQuery,
        is_known_temp_table: bool = False,
        require_out_table_schema: bool = False,
    ) -> None:
        """Add an observed query to the aggregator.

        This will always generate usage. If it's a mutation query, it will also generate
        lineage and an operation. If it's a temp table, the lineage gets logged in a separate
        map, which will get used in subsequent queries with the same session ID.

        This assumes that queries come in order of increasing timestamps.
        """
        self.report.num_observed_queries += 1

        # All queries with no session ID are assumed to be part of the same session.
        session_id = observed.session_id or _MISSING_SESSION_ID

        with self.report.make_schema_resolver_timer:
            # Load in the temp tables for this session.
            schema_resolver: SchemaResolverInterface = (
                self._make_schema_resolver_for_session(session_id)
            )
            session_has_temp_tables = schema_resolver.includes_temp_tables()

        # Run the SQL parser.
        parsed = self._run_sql_parser(
            observed.query,
            default_db=observed.default_db,
            default_schema=observed.default_schema,
            schema_resolver=schema_resolver,
            session_id=session_id,
            timestamp=observed.timestamp,
            user=observed.user,
            override_dialect=observed.override_dialect,
        )
        if parsed.debug_info.error:
            query_id = observed.query_hash or parsed.query_fingerprint
            logger.debug(f"Failed to parse query {query_id}: {parsed.debug_info.error}")
            self.report.observed_query_parse_failures.append(
                _parse_failure_sample(
                    parsed.debug_info.error,
                    observed.query,
                    observed.override_dialect or self.platform.platform_name,
                    query_id=query_id,
                    source_query_id=observed.source_query_id,
                )
            )
        if parsed.debug_info.table_error:
            self.report.num_observed_queries_failed += 1
            return  # we can't do anything with this query
        elif parsed.debug_info.column_error:
            self.report.num_observed_queries_column_failed += 1
            if isinstance(parsed.debug_info.column_error, CooperativeTimeoutError):
                self.report.num_observed_queries_column_timeout += 1

        query_fingerprint = observed.query_hash or parsed.query_fingerprint

        # Register the first output table (standard single-query behavior).
        # For stored procedures with multiple DML statements, each statement
        # is added separately via add_observed_query, so each has one output.
        downstream_urn = parsed.out_tables[0] if parsed.out_tables else None

        self.add_preparsed_query(
            PreparsedQuery(
                query_id=query_fingerprint,
                query_text=observed.query,
                query_count=observed.usage_multiplier,
                timestamp=observed.timestamp,
                user=observed.user,
                session_id=session_id,
                query_type=parsed.query_type,
                query_type_props=parsed.query_type_props,
                upstreams=parsed.in_tables,
                downstream=downstream_urn,
                column_lineage=parsed.column_lineage,
                # TODO: We need a full list of columns referenced, not just the out tables.
                column_usage=self._compute_upstream_fields(parsed.column_lineage),
                inferred_schema=infer_output_schema(parsed),
                confidence_score=parsed.debug_info.confidence,
                extra_info=observed.extra_info,
                custom_properties=observed.custom_properties,
            ),
            is_known_temp_table=is_known_temp_table,
            require_out_table_schema=require_out_table_schema,
            session_has_temp_tables=session_has_temp_tables,
            _is_internal=True,
        )

    def add_preparsed_query(
        self,
        parsed: PreparsedQuery,
        is_known_temp_table: bool = False,
        require_out_table_schema: bool = False,
        session_has_temp_tables: bool = True,
        _is_internal: bool = False,
    ) -> None:
        # Adding tool specific metadata extraction here allows it
        # to work for both ObservedQuery and PreparsedQuery as
        # add_preparsed_query it used within add_observed_query.
        self._tool_meta_extractor.extract_bi_metadata(parsed)

        if not _is_internal:
            self.report.num_preparsed_queries += 1

        if parsed.timestamp:
            # Sanity check - some of our usage subroutines require the timestamp to be in UTC.
            # Ideally we'd actually reject missing tzinfo too, but we can tighten that later.
            assert parsed.timestamp.tzinfo in {None, timezone.utc}

        query_fingerprint = parsed.query_id
        if not query_fingerprint:
            query_fingerprint = get_query_fingerprint(
                parsed.query_text,
                platform=self.platform.platform_name,
            )

        # Format the query.
        formatted_query = self._maybe_format_query(parsed.query_text)

        # Register the query's usage.
        if not self._usage_aggregator:
            pass  # usage is not enabled
        elif parsed.timestamp is None:
            self.report.usage_skipped_missing_timestamp += 1
        else:
            upstream_fields = parsed.column_usage or {}
            for upstream_urn in parsed.upstreams:
                # If the upstream table is a temp table or otherwise denied by filters, don't log usage for it.
                if not self.is_allowed_table(upstream_urn, allow_external=False) or (
                    require_out_table_schema
                    and not self._schema_resolver.has_urn(upstream_urn)
                ):
                    continue

                self._usage_aggregator.aggregate_event(
                    resource=upstream_urn,
                    start_time=parsed.timestamp,
                    query=formatted_query,
                    user=parsed.user.urn() if parsed.user else None,
                    fields=sorted(upstream_fields.get(upstream_urn, [])),
                    count=parsed.query_count,
                )

        # For redacted_query_text entries, skip per-Query URN usage counters (those
        # would reference a Query entity we won't emit) but still register the
        # query in _query_map and _lineage_map below so lineage aspects and
        # operation MCPs can be generated for the downstream table. Query-entity
        # emission and dangling Query URN references are suppressed downstream
        # via QueryMetadata.redacted_query_text.
        if (
            not parsed.redacted_query_text
            and self._query_usage_counts is not None
            and parsed.timestamp is not None
        ):
            assert self.usage_config is not None
            bucket = get_time_bucket(
                parsed.timestamp, self.usage_config.bucket_duration
            )
            counts = self._query_usage_counts.for_mutation(query_fingerprint, {})
            counts[bucket] = counts.get(bucket, 0) + parsed.query_count

        # Register the query.
        self._add_to_query_map(
            QueryMetadata(
                query_id=query_fingerprint,
                formatted_query_string=formatted_query,
                session_id=parsed.session_id,
                query_type=parsed.query_type,
                lineage_type=models.DatasetLineageTypeClass.TRANSFORMED,
                latest_timestamp=parsed.timestamp,
                actor=parsed.user,
                upstreams=parsed.upstreams,
                column_lineage=parsed.column_lineage or [],
                column_usage=parsed.column_usage or {},
                confidence_score=parsed.confidence_score,
                used_temp_tables=session_has_temp_tables,
                extra_info=parsed.extra_info,
                origin=parsed.origin,
                custom_properties=parsed.custom_properties,
                redacted_query_text=parsed.redacted_query_text,
            ),
            replace_custom_properties=True,
        )

        if not parsed.downstream:
            return
        out_table = parsed.downstream

        # Register the query's lineage.
        # Check if output table is a temp table
        is_temp = (
            is_known_temp_table
            or (
                parsed.query_type.is_create()
                and parsed.query_type_props.get("temporary")
            )
            or self.is_temp_table(out_table)
            or (
                require_out_table_schema
                and not self._schema_resolver.has_urn(out_table)
            )
        )

        if is_temp:
            # Infer the schema of the output table and track it for later.
            if parsed.inferred_schema is not None:
                self._inferred_temp_schemas[query_fingerprint] = parsed.inferred_schema

            # Also track the lineage for the temp table, for merging purposes later.
            self._temp_lineage_map.for_mutation(parsed.session_id, {}).setdefault(
                out_table, OrderedSet()
            ).add(query_fingerprint)

            # Also update schema resolver for missing session id
            if parsed.session_id == _MISSING_SESSION_ID and parsed.inferred_schema:
                self._missing_session_schema_resolver.add_temp_tables(
                    {out_table: parsed.inferred_schema}
                )

        else:
            # Non-temp tables immediately generate lineage.
            self._lineage_map.for_mutation(out_table, OrderedSet()).add(
                query_fingerprint
            )

    def add_table_rename(
        self,
        table_rename: TableRename,
    ) -> None:
        """Add a table rename to the aggregator.

        This records the rename as a query with lineage from the original urn
        to the new urn, including identity column-level lineage.

        Other queries that reference the original urn are not redirected to
        the new urn; they still generate lineage for the original urn.
        """

        self.report.num_table_renames += 1

        # This will not work if the table is renamed multiple times.
        self._table_renames[table_rename.original_urn] = table_rename.new_urn

        original_table = self._name_from_urn(table_rename.original_urn)
        new_table = self._name_from_urn(table_rename.new_urn)

        self.add_preparsed_query(
            PreparsedQuery(
                query_id=table_rename.query_id,
                query_text=table_rename.query
                or f"--Datahub generated query text--\n"
                f"alter table {original_table} rename to {new_table}",
                upstreams=[table_rename.original_urn],
                downstream=table_rename.new_urn,
                column_lineage=self._generate_identity_column_lineage(
                    downstream_urn=table_rename.new_urn,
                    upstream_urn=table_rename.original_urn,
                ),
                session_id=table_rename.session_id,
                timestamp=table_rename.timestamp,
            )
        )

    def add_table_swap(self, table_swap: TableSwap) -> None:
        """Add a table swap to the aggregator.

        Args:
            table_swap.urn1, table_swap.urn2: The dataset URNs to swap.
        """

        if table_swap.id() in self._table_swaps:
            # We have already processed this table swap once
            return

        self.report.num_table_swaps += 1
        self._table_swaps[table_swap.id()] = table_swap
        table1 = self._name_from_urn(table_swap.urn1)
        table2 = self._name_from_urn(table_swap.urn2)

        # NOTE: Both queries are different on purpose. Currently, we can not
        # store (A->B) and (B->A) lineage against same query.

        # NOTE: we do not store upstreams for temp table on purpose, as that would
        # otherwise overwrite original upstream query of temp table because
        # currently a temporay table can have only one upstream query.

        if not self.is_temp_table(table_swap.urn2):
            self.add_preparsed_query(
                PreparsedQuery(
                    query_id=None,
                    query_text=f"--Datahub generated query text--"
                    f"\nalter table {table1} swap with {table2}",
                    upstreams=[table_swap.urn1],
                    downstream=table_swap.urn2,
                    column_lineage=self._generate_identity_column_lineage(
                        upstream_urn=table_swap.urn1, downstream_urn=table_swap.urn2
                    ),
                    session_id=table_swap.session_id,
                    timestamp=table_swap.timestamp,
                )
            )

        if not self.is_temp_table(table_swap.urn1):
            self.add_preparsed_query(
                PreparsedQuery(
                    query_id=None,
                    query_text=f"--Datahub generated query text--\n"
                    f"alter table {table2} swap with {table1}",
                    upstreams=[table_swap.urn2],
                    downstream=table_swap.urn1,
                    column_lineage=self._generate_identity_column_lineage(
                        upstream_urn=table_swap.urn2, downstream_urn=table_swap.urn1
                    ),
                    session_id=table_swap.session_id,
                    timestamp=table_swap.timestamp,
                )
            )

    def _make_schema_resolver_for_session(
        self, session_id: str
    ) -> SchemaResolverInterface:
        schema_resolver: SchemaResolverInterface = self._schema_resolver
        if session_id == _MISSING_SESSION_ID:
            schema_resolver = self._missing_session_schema_resolver
        elif session_id in self._temp_lineage_map:
            temp_table_schemas: Dict[str, Optional[List[models.SchemaFieldClass]]] = {}
            for temp_table_urn, query_ids in self._temp_lineage_map[session_id].items():
                for query_id in query_ids:
                    temp_table_schemas[temp_table_urn] = (
                        self._inferred_temp_schemas.get(query_id)
                    )
                    if temp_table_schemas:
                        break

            if temp_table_schemas:
                schema_resolver = self._schema_resolver.with_temp_tables(
                    temp_table_schemas
                )
                self.report.num_queries_with_temp_tables_in_session += 1

        return schema_resolver

    @staticmethod
    def _exclude_self_upstreams(
        view_urn: UrnStr, upstreams: List[UrnStr]
    ) -> List[UrnStr]:
        return [u for u in upstreams if u != view_urn]

    @staticmethod
    def _exclude_self_column_lineage(
        view_urn: UrnStr, column_lineage: Optional[List[ColumnLineageInfo]]
    ) -> List[ColumnLineageInfo]:
        # Valid only for SQL-parsed views. Unity metric views self-reference and are
        # excluded from this path (unity/source.py), so don't widen this guard.
        result: List[ColumnLineageInfo] = []
        for cl in column_lineage or []:
            kept = [uc for uc in cl.upstreams if uc.table != view_urn]
            if len(kept) == len(cl.upstreams):
                result.append(cl)
            elif kept:
                result.append(cl.model_copy(update={"upstreams": kept}))
        return result

    def _process_view_definition(self, view_definition: ViewDefinition) -> None:
        view_urn = view_definition.view_urn
        # Note that in some cases, the view definition will be a SELECT statement
        # instead of a CREATE VIEW ... AS SELECT statement. In those cases, we can't
        # trust the parsed query type or downstream urn.

        # Run the SQL parser.
        parsed = self._run_sql_parser(
            view_definition.view_definition,
            default_db=view_definition.default_db,
            default_schema=view_definition.default_schema,
            schema_resolver=self._schema_resolver,
            override_dialect=view_definition.override_dialect,
        )
        if parsed.debug_info.error:
            logger.debug(f"Failed to parse view {view_urn}: {parsed.debug_info.error}")
            self.report.views_parse_failures[view_definition.lineage_key] = (
                _parse_failure_sample(
                    parsed.debug_info.error,
                    view_definition.view_definition,
                    view_definition.override_dialect or self.platform.platform_name,
                )
            )
        if parsed.debug_info.table_error:
            self.report.num_views_failed += 1
            if view_definition.table_level_fallback_upstreams:
                self._add_table_level_fallback_lineage(
                    view_definition, view_definition.table_level_fallback_upstreams
                )
            return  # table_error: only the table-level fallback (if any) is emitted
        elif isinstance(parsed.debug_info.column_error, CooperativeTimeoutError):
            self.report.num_views_column_timeout += 1
        elif parsed.debug_info.column_error:
            self.report.num_views_column_failed += 1

        query_fingerprint = self._view_query_id(view_definition.lineage_key)
        formatted_view_definition = self._maybe_format_query(
            view_definition.view_definition
        )

        # Exact-URN match, so a schema-resolver casing mismatch fails open (a self-loop
        # slips through) to the pre-guard behavior.
        upstreams = self._exclude_self_upstreams(view_urn, parsed.in_tables)
        column_lineage = self._exclude_self_column_lineage(
            view_urn, parsed.column_lineage
        )
        self_ref_in_parse = view_urn in parsed.in_tables or any(
            uc.table == view_urn
            for cl in (parsed.column_lineage or [])
            for uc in cl.upstreams
        )
        if self_ref_in_parse:
            self.report.num_views_self_reference_dropped += 1

        # Fall back only when nothing usable was derived (no upstreams, no real column
        # edge), so a real column edge is not discarded.
        derived_nothing = not upstreams and not any(
            cl.upstreams for cl in column_lineage
        )
        if derived_nothing and view_definition.table_level_fallback_upstreams:
            self._add_table_level_fallback_lineage(
                view_definition,
                view_definition.table_level_fallback_upstreams,
                count_self_drop=not self_ref_in_parse,
            )
            return

        # Register the query.
        self._add_to_query_map(
            QueryMetadata(
                query_id=query_fingerprint,
                formatted_query_string=formatted_view_definition,
                session_id=_MISSING_SESSION_ID,
                query_type=QueryType.CREATE_VIEW,
                lineage_type=models.DatasetLineageTypeClass.VIEW,
                latest_timestamp=None,
                actor=None,
                upstreams=upstreams,
                column_lineage=column_lineage,
                column_usage=self._compute_upstream_fields(column_lineage),
                confidence_score=parsed.debug_info.confidence,
            )
        )

        # Register the query's lineage.
        self._lineage_map.for_mutation(view_urn, OrderedSet()).add(query_fingerprint)

    def _add_table_level_fallback_lineage(
        self,
        view_definition: ViewDefinition,
        upstreams: List[UrnStr],
        count_self_drop: bool = True,
    ) -> None:
        view_urn = view_definition.view_urn
        self.report.num_views_table_level_fallback += 1
        # Skip when the parse path already counted this view's self-loop.
        if count_self_drop and view_urn in upstreams:
            self.report.num_views_self_reference_dropped += 1
        upstreams = self._exclude_self_upstreams(view_urn, upstreams)
        query_fingerprint = self._view_fallback_query_id(view_definition.lineage_key)
        self._add_to_query_map(
            QueryMetadata(
                query_id=query_fingerprint,
                formatted_query_string="-skip-",
                session_id=_MISSING_SESSION_ID,
                query_type=QueryType.CREATE_VIEW,
                lineage_type=models.DatasetLineageTypeClass.VIEW,
                latest_timestamp=None,
                actor=None,
                upstreams=upstreams,
                # Table-level only: identity CLL from INPUTS would be wrong for aliased/aggregated columns.
                column_lineage=[],
                column_usage={},
                confidence_score=1.0,
            )
        )
        self._lineage_map.for_mutation(view_urn, OrderedSet()).add(query_fingerprint)

    def _run_sql_parser(
        self,
        query: str,
        default_db: Optional[str],
        default_schema: Optional[str],
        schema_resolver: SchemaResolverInterface,
        session_id: str = _MISSING_SESSION_ID,
        timestamp: Optional[datetime] = None,
        user: Optional[Union[CorpUserUrn, CorpGroupUrn]] = None,
        override_dialect: Optional[DialectOrStr] = None,
    ) -> SqlParsingResult:
        with self.report.sql_parsing_timer:
            parsed = sqlglot_lineage(
                query,
                schema_resolver=schema_resolver,
                default_db=default_db,
                default_schema=default_schema,
                override_dialect=override_dialect,
            )
        self.report.num_sql_parsed += 1
        if parsed.debug_info.used_legacy_pushdown_projections:
            self.report.num_sql_parsed_legacy_pushdown_projections += 1

        # Conditionally log the query.
        if self.query_log == QueryLogSetting.STORE_ALL or (
            self.query_log == QueryLogSetting.STORE_FAILED and parsed.debug_info.error
        ):
            query_log_entry = LoggedQuery(
                query=query,
                session_id=session_id if session_id != _MISSING_SESSION_ID else None,
                timestamp=timestamp,
                user=user.urn() if user else None,
                default_db=default_db,
                default_schema=default_schema,
            )
            self._logged_queries.append(query_log_entry)

        # Also add some extra logging.
        if parsed.debug_info.error:
            if logger.getEffectiveLevel() <= logging.DEBUG:
                logger.debug(
                    f"Error parsing query {query}: {parsed.debug_info.error}",
                    exc_info=parsed.debug_info.error,
                )

        return parsed

    def _add_to_query_map(
        self,
        new: QueryMetadata,
        merge_lineage: bool = False,
        replace_custom_properties: bool = False,
    ) -> None:
        query_fingerprint = new.query_id

        if query_fingerprint in self._query_map:
            current = self._query_map.for_mutation(query_fingerprint)

            # This assumes that queries come in order of increasing timestamps,
            # so the current query is more authoritative than the previous one.
            current.formatted_query_string = new.formatted_query_string
            current.latest_timestamp = new.latest_timestamp or current.latest_timestamp
            current.actor = new.actor or current.actor
            # Unlike actor, the latest observation wins even when empty, so the result
            # doesn't depend on whether earlier runs fell in the same ingestion window.
            # Only callers that carry custom properties opt in; known lineage and view
            # definitions never set them and must not wipe an observed query's.
            if replace_custom_properties:
                current.custom_properties = new.custom_properties

            if current.used_temp_tables and not new.used_temp_tables:
                # If we see the same query again, but in a different session,
                # it's possible that we didn't capture the temp tables in the newer session,
                # but did in the older one. If that happens, we treat the older session's
                # lineage as more authoritative. This isn't technically correct, but it's
                # better than using the newer session's lineage, which is likely incorrect.
                self.report.queries_with_non_authoritative_session.append(
                    query_fingerprint
                )
                return
            current.session_id = new.session_id

            if not merge_lineage:
                # An invariant of the fingerprinting is that if two queries have the
                # same fingerprint, they must also have the same lineage. We overwrite
                # here just in case more schemas got registered in the interim.
                current.upstreams = new.upstreams
                current.column_lineage = new.column_lineage
                current.column_usage = new.column_usage
                current.confidence_score = new.confidence_score
            else:
                # In the case of known query lineage, we might get things one at a time.
                # TODO: We don't yet support merging CLL for a single query.
                current.upstreams = list(
                    OrderedSet(current.upstreams) | OrderedSet(new.upstreams)
                )
                current.confidence_score = min(
                    current.confidence_score, new.confidence_score
                )
        else:
            self._query_map[query_fingerprint] = new

    def gen_metadata(self) -> Iterable[MetadataChangeProposalWrapper]:
        queries_generated: Set[QueryId] = set()

        yield from self._gen_lineage_mcps(queries_generated)
        self.report.num_queries_used_in_lineage = len(queries_generated)
        yield from self._gen_usage_statistics_mcps()
        yield from self._gen_operation_mcps(queries_generated)
        yield from self._gen_remaining_queries(queries_generated)

    def _gen_lineage_mcps(
        self, queries_generated: Set[QueryId]
    ) -> Iterable[MetadataChangeProposalWrapper]:
        if not self.generate_lineage:
            return

        # Process all views and inject them into the lineage map.
        # The parsing of view definitions is deferred until this point
        # to ensure the availability of all schema metadata.
        for view_definition in self._view_definitions.values():
            self._process_view_definition(view_definition)
        self._view_definitions.clear()

        # Generate lineage and queries.
        for downstream_urn in sorted(self._lineage_map):
            yield from self._gen_lineage_for_downstream(
                downstream_urn, queries_generated=queries_generated
            )

    @classmethod
    def _query_type_precedence(cls, query_type: str) -> int:
        query_precedence = [
            models.DatasetLineageTypeClass.COPY,
            models.DatasetLineageTypeClass.VIEW,
            models.DatasetLineageTypeClass.TRANSFORMED,
        ]

        # Lower value = higher precedence.
        idx = query_precedence.index(query_type)
        if idx == -1:
            return len(query_precedence)
        return idx

    def _process_column_lineage_for_query(
        self,
        query: QueryMetadata,
        upstreams: Dict[UrnStr, QueryId],
        cll: Dict[str, Dict[SchemaFieldUrn, QueryId]],
        queries_with_inconsistencies: Set[QueryId],
    ) -> _ColumnLineageMergeResult:
        """Process column lineage for a query and apply consistency fixes.

        This method:
        1. Validates downstream and upstream column references
        2. Adds missing tables from column lineage to table lineage (consistency fix)
        3. Updates the column lineage mapping (cll)

        Returns how many entries it added to `upstreams` and `cll`, so the caller can
        tell whether the query contributed anything, and the downstream columns it
        added an edge to, so the caller can count column-lineage groups incrementally.

        Args:
            query: The query metadata containing column lineage
            upstreams: Mapping of upstream URN to query ID (modified in-place)
            cll: Column lineage mapping (modified in-place)
            queries_with_inconsistencies: Set tracking queries that needed fixes (modified in-place)
        """
        result = _ColumnLineageMergeResult()
        for lineage_info in query.column_lineage:
            # Validate downstream column
            if (
                not lineage_info.downstream.column
                or not lineage_info.downstream.column.strip()
            ):
                if logger.getEffectiveLevel() <= logging.DEBUG:
                    logger.debug(
                        f"Skipping lineage entry with empty downstream column in query {query.query_id}"
                    )
                continue

            for upstream_ref in lineage_info.upstreams:
                # Validate upstream reference has required fields
                if not upstream_ref.table or not upstream_ref.table.strip():
                    if logger.getEffectiveLevel() <= logging.DEBUG:
                        logger.debug(
                            f"Skipping upstream reference with empty or invalid table URN in query {query.query_id}"
                        )
                    continue

                if not upstream_ref.column or not upstream_ref.column.strip():
                    if logger.getEffectiveLevel() <= logging.DEBUG:
                        logger.debug(
                            f"Skipping empty column reference in lineage for query {query.query_id}"
                        )
                    continue

                table_urn = upstream_ref.table

                # Consistency fix: Add table to upstreams if only exists in column lineage
                # This handles cases where table-level lineage is incomplete but column-level is complete
                if table_urn not in upstreams:
                    if logger.getEffectiveLevel() <= logging.DEBUG:
                        logger.debug(
                            f"Found missing table urn {table_urn} in cll. The query_id was: {query.query_id}"
                        )
                    upstreams[table_urn] = query.query_id
                    queries_with_inconsistencies.add(query.query_id)
                    self.report.num_tables_added_from_column_lineage += 1
                    result.entries_added += 1

                # Add to column lineage mapping
                column_upstreams = cll[lineage_info.downstream.column]
                upstream_field = SchemaFieldUrn(table_urn, upstream_ref.column)
                if upstream_field not in column_upstreams:
                    column_upstreams[upstream_field] = query.query_id
                    result.entries_added += 1
                    result.columns_with_new_edges.add(lineage_info.downstream.column)
        return result

    def _report_lineage_before_trim(
        self,
        downstream_urn: UrnStr,
        *,
        num_upstream_tables: int,
        num_fine_grained_lineages: int,
    ) -> None:
        self.report.max_upstream_tables_before_trim_completed_walks = max(
            self.report.max_upstream_tables_before_trim_completed_walks,
            num_upstream_tables,
        )
        self.report.max_fine_grained_lineages_before_trim_completed_walks = max(
            self.report.max_fine_grained_lineages_before_trim_completed_walks,
            num_fine_grained_lineages,
        )
        if num_upstream_tables > MAX_UPSTREAM_TABLES_COUNT:
            self.report.table_lineage_trimmed_downstreams[downstream_urn] = (
                num_upstream_tables
            )
        if num_fine_grained_lineages > MAX_FINEGRAINEDLINEAGE_COUNT:
            self.report.column_lineage_trimmed_downstreams[downstream_urn] = (
                num_fine_grained_lineages
            )

    def _gen_lineage_for_downstream(
        self, downstream_urn: str, queries_generated: Set[QueryId]
    ) -> Iterable[MetadataChangeProposalWrapper]:
        query_ids: OrderedSet[QueryId] = self._lineage_map.get(
            downstream_urn, OrderedSet()
        )

        if not self.is_allowed_table(downstream_urn):
            self.report.num_lineage_skipped_due_to_filters += 1
            return

        selected_query_ids = self._select_lineage_query_ids(downstream_urn, query_ids)
        ordered_query_ids = self._order_lineage_query_ids(selected_query_ids)

        # mapping of upstream urn -> query id that produced it
        upstreams: Dict[UrnStr, QueryId] = {}
        # mapping of downstream column -> { upstream column -> query id that produced it }
        cll: Dict[str, Dict[SchemaFieldUrn, QueryId]] = defaultdict(dict)
        # Track queries with lineage inconsistencies for metrics
        queries_with_inconsistencies: Set[QueryId] = set()

        # Queries are resolved one at a time, highest precedence first, and merged with
        # setdefault so an earlier query always wins. Only queries that contributed an
        # upstream or a column edge are kept; the rest are dropped as soon as they have
        # been merged. That bounds memory by the size of the emitted aspect rather than
        # by the number of queries that ever wrote the table, which is what made a
        # single hot downstream take hours and tens of GB before.
        queries_map: Dict[QueryId, QueryMetadata] = {}
        last_query: Optional[QueryMetadata] = None
        # One fineGrainedLineages entry is emitted per (downstream column, query id),
        # so this set tracks the entry count without rescanning cll after each query.
        cll_groups: Set[Tuple[str, QueryId]] = set()
        resolution_seconds = 0.0
        num_resolved = 0
        walk_stopped_early = False
        for query_id in ordered_query_ids:
            if (
                len(upstreams) >= MAX_UPSTREAM_TABLES_COUNT
                and len(cll_groups) >= MAX_FINEGRAINEDLINEAGE_COUNT
            ):
                # Both output caps are full, so stop resolving the rest of this
                # table's queries. Upstream tables come out the same as with a full
                # walk: later queries could only append tables past the cap. Column
                # lineage can differ. A full walk also merges lower-precedence queries
                # that add a second upstream to an already-seen column; those edges
                # sit next to that column's other edges, inside the cap, and push
                # later columns out when the list is truncated below. Stopping keeps
                # the edges of the highest-precedence queries instead. Only tables
                # over both caps are affected, and everything kept is real lineage.
                self.report.num_downstreams_with_lineage_walk_stopped_early += 1
                self.report.lineage_walk_stopped_early_downstreams[downstream_urn] = (
                    len(ordered_query_ids)
                )
                logger.warning(
                    f"Both lineage caps are full for {downstream_urn}; stopped "
                    f"resolving its {len(ordered_query_ids)} queries early."
                )
                walk_stopped_early = True
                break

            start = time.perf_counter()
            query = self._resolve_query_with_temp_tables(self._query_map[query_id])
            resolution_seconds += time.perf_counter() - start
            num_resolved += 1
            last_query = query

            added = 0
            for upstream in query.upstreams:
                if upstream not in upstreams:
                    upstreams[upstream] = query.query_id
                    added += 1
            merge = self._process_column_lineage_for_query(
                query, upstreams, cll, queries_with_inconsistencies
            )
            added += merge.entries_added
            cll_groups.update(
                (column, query.query_id) for column in merge.columns_with_new_edges
            )
            if added:
                queries_map[query.query_id] = query

        self._track_downstream_resolution_time(
            downstream_urn,
            num_resolved,
            # Only the kept queries' components: collecting them for every walked
            # query would grow with the number of queries again on hot downstreams.
            {
                component_id
                for kept_query in queries_map.values()
                if kept_query.composed_of
                for component_id in kept_query.composed_of.all_queries
            },
            resolution_seconds,
            self.report.slowest_downstreams_lineage_seconds,
        )

        # Log and update metrics if we applied the consistency fix
        if queries_with_inconsistencies:
            self.report.num_queries_with_lineage_inconsistencies_fixed += len(
                queries_with_inconsistencies
            )

        # Finally, we can build our lineage edge.
        required_queries = OrderedSet[QueryId]()
        upstream_aspect = models.UpstreamLineageClass(upstreams=[])
        for upstream_urn, query_id in upstreams.items():
            required_queries.add(query_id)

            upstream_aspect.upstreams.append(
                models.UpstreamClass(
                    dataset=upstream_urn,
                    type=queries_map[query_id].lineage_type,
                    query=self._query_urn_if_emitted(queries_map[query_id]),
                    # Long-standing behaviour: `created` comes from the last query
                    # walked, not from the query that produced this upstream. When the
                    # walk stops early because both caps are full, that is the last
                    # query before the stop, not the lowest-precedence query overall.
                    created=(
                        last_query or queries_map[query_id]
                    ).make_created_audit_stamp(),
                    auditStamp=models.AuditStampClass(
                        time=get_sys_time(),
                        actor=_DEFAULT_USER_URN.urn(),
                    ),
                )
            )
        upstream_aspect.fineGrainedLineages = []
        for downstream_column, all_upstream_columns in cll.items():
            # Group by query ID.
            for query_id, upstream_columns_for_query in groupby_unsorted(
                all_upstream_columns.items(),
                key=lambda x: x[1],
            ):
                upstream_columns = [x[0] for x in upstream_columns_for_query]
                required_queries.add(query_id)
                query = queries_map[query_id]

                column_logic = None
                for lineage_info in query.column_lineage:
                    if lineage_info.downstream.column == downstream_column:
                        column_logic = lineage_info.logic
                        break

                upstream_aspect.fineGrainedLineages.append(
                    models.FineGrainedLineageClass(
                        upstreamType=models.FineGrainedLineageUpstreamTypeClass.FIELD_SET,
                        upstreams=[
                            upstream_column.urn()
                            for upstream_column in upstream_columns
                        ],
                        downstreamType=models.FineGrainedLineageDownstreamTypeClass.FIELD,
                        downstreams=[
                            SchemaFieldUrn(downstream_urn, downstream_column).urn()
                        ],
                        query=self._query_urn_if_emitted(query),
                        confidenceScore=query.confidence_score,
                        # Cut before EnsureAspectSizeProcessor measures it; make_mcp() cuts only later.
                        transformOperation=cap_transform_operation(
                            (
                                f"COPY: {column_logic.column_logic}"
                                if column_logic.is_direct_copy
                                else f"SQL: {column_logic.column_logic}"
                            )
                            if column_logic
                            else None
                        ),
                    )
                )

        if not walk_stopped_early:
            self._report_lineage_before_trim(
                downstream_urn,
                num_upstream_tables=len(upstream_aspect.upstreams),
                num_fine_grained_lineages=len(upstream_aspect.fineGrainedLineages),
            )

        if len(upstream_aspect.upstreams) > MAX_UPSTREAM_TABLES_COUNT:
            logger.warning(
                f"Too many upstream tables for {downstream_urn}: {len(upstream_aspect.upstreams)}"
                f"Keeping only {MAX_UPSTREAM_TABLES_COUNT} table level upstreams/"
            )
            upstream_aspect.upstreams = upstream_aspect.upstreams[
                :MAX_UPSTREAM_TABLES_COUNT
            ]
            self.report.num_table_lineage_trimmed_due_to_large_size += 1
        if len(upstream_aspect.fineGrainedLineages) > MAX_FINEGRAINEDLINEAGE_COUNT:
            logger.warning(
                f"Too many upstream columns for {downstream_urn}: {len(upstream_aspect.fineGrainedLineages)}"
                f"Keeping only {MAX_FINEGRAINEDLINEAGE_COUNT} column level upstreams/"
            )
            upstream_aspect.fineGrainedLineages = upstream_aspect.fineGrainedLineages[
                :MAX_FINEGRAINEDLINEAGE_COUNT
            ]
            self.report.num_column_lineage_trimmed_due_to_large_size += 1

        upstream_aspect.fineGrainedLineages = (
            upstream_aspect.fineGrainedLineages or None
        )

        if not upstream_aspect.upstreams and not upstream_aspect.fineGrainedLineages:
            return

        yield MetadataChangeProposalWrapper(
            entityUrn=downstream_urn,
            aspect=upstream_aspect,
        )

        for query_id in required_queries:
            # Avoid generating the same query twice.
            if query_id in queries_generated:
                continue
            queries_generated.add(query_id)

            query = queries_map[query_id]
            # A composite query subsumes its raw component statements. Mark those
            # components generated too, so _gen_remaining_queries doesn't re-emit
            # them as orphan Query entities carrying the same usage.
            if query.composed_of:
                queries_generated.update(query.composed_of.all_queries)
            yield from self._gen_query(query, downstream_urn)

    def _order_lineage_query_ids(self, query_ids: List[QueryId]) -> List[QueryId]:
        """Order query ids highest precedence first, then latest timestamp, preferring
        queries with a known query type and, on total ties, the most recently added
        query. Only the sort key is kept per query, so this is cheap even for a
        downstream written by millions of queries.

        Tricky: by converting the timestamp to a number, we also can ignore the
        differences between naive and aware datetimes.
        """
        keyed: List[Tuple[Tuple[int, int, bool], QueryId]] = []
        for query_id in query_ids:
            query = self._query_map[query_id]
            keyed.append(
                (
                    (
                        self._query_type_precedence(query.lineage_type),
                        -(make_ts_millis(query.latest_timestamp) or 0),
                        query.query_type == QueryType.UNKNOWN,
                    ),
                    query_id,
                )
            )
        # Reverse before the stable sort so that total ties prefer the most recently
        # added query.
        keyed.reverse()
        keyed.sort(key=lambda item: item[0])
        return [query_id for _, query_id in keyed]

    def _select_lineage_query_ids(
        self, downstream_urn: UrnStr, query_ids: OrderedSet[QueryId]
    ) -> List[QueryId]:
        """Apply the opt-in MAX_QUERIES_PER_DOWNSTREAM cap, if set.

        Query ids are registered in the order the query log was read, which is time
        order, so the tail of the set is the most recent queries. Known lineage (from
        add_known_lineage_mapping or add_known_query_lineage) and view query ids
        outrank every parsed query, so they are always kept. This can
        drop an upstream that only an older query references, which is why it is off
        by default.
        """
        if (
            MAX_QUERIES_PER_DOWNSTREAM <= 0
            or len(query_ids) <= MAX_QUERIES_PER_DOWNSTREAM
        ):
            return list(query_ids)

        all_ids = list(query_ids)
        selected = OrderedSet[QueryId](
            query_id
            for query_id in all_ids
            if self._is_known_lineage_query_id(query_id)
            or query_id.startswith("view_")
            or query_id in self._known_query_lineage_ids
        )
        selected.update(all_ids[-MAX_QUERIES_PER_DOWNSTREAM:])

        self.report.num_downstreams_with_capped_lineage_queries += 1
        self.report.capped_lineage_downstreams[downstream_urn] = len(all_ids)
        logger.warning(
            f"{len(all_ids)} queries write to {downstream_urn}; resolving lineage "
            f"from the {len(selected)} most recent plus known/view lineage. "
            "Set DATAHUB_SQL_AGG_MAX_QUERIES_PER_DOWNSTREAM to change the limit."
        )
        return list(selected)

    @classmethod
    def _query_urn(cls, query_id: QueryId) -> str:
        return QueryUrn(query_id).urn()

    @classmethod
    def _composite_query_id(cls, composed_of_queries: List[QueryId]) -> str:
        combined = json.dumps(composed_of_queries)
        return f"composite_{generate_hash(combined)}"

    @classmethod
    def _view_query_id(cls, lineage_key: str) -> str:
        return f"view_{generate_hash(lineage_key)}"

    @classmethod
    def _known_lineage_query_id(cls) -> str:
        return f"known_{uuid.uuid4()}"

    @classmethod
    def _view_fallback_query_id(cls, lineage_key: str) -> str:
        # "known_" prefix: can_generate_query() skips it, so no placeholder Query entity
        # is emitted (as add_known_lineage_mapping); hashed on the key for determinism.
        return f"known_{generate_hash(lineage_key)}"

    @classmethod
    def _is_known_lineage_query_id(cls, query_id: QueryId) -> bool:
        # Our query fingerprints are hex and won't have underscores, so this will
        # never conflict with a real query fingerprint.
        return query_id.startswith("known_")

    def _gen_remaining_queries(
        self, queries_generated: Set[QueryId]
    ) -> Iterable[MetadataChangeProposalWrapper]:
        if not self.generate_queries or not self.generate_query_usage_statistics:
            return

        assert self._query_usage_counts is not None
        for query_id in self._query_usage_counts:
            if query_id in queries_generated:
                continue
            queries_generated.add(query_id)

            yield from self._gen_query(self._query_map[query_id])

    def can_generate_query(self, query_id: QueryId) -> bool:
        return self.generate_queries and not self._is_known_lineage_query_id(query_id)

    def _query_urn_if_emitted(self, query: QueryMetadata) -> Optional[str]:
        """Return the Query URN when a Query entity will be emitted for this
        query, or ``None`` otherwise.

        This is the single point of truth for the invariant "if we won't
        emit a Query entity for X, we must not reference X's Query URN
        anywhere else". A Query entity is suppressed when either:

        - :meth:`can_generate_query` is false — the aggregator has
          Query-entity generation disabled, or ``query.query_id`` is a
          known-lineage sentinel; or
        - ``query.redacted_query_text`` is true — the query is tracked purely for
          table-level lineage/usage but its SQL text isn't meaningful
          (e.g. Databricks masks it to ``"<REDACTED>"`` for
          non-account-admins outside ``databricks_pii_access``), so
          emitting the entity would only pollute the catalog with a
          placeholder.

        Every emission path that populates a per-Query URN on another
        aspect (:attr:`UpstreamClass.query`,
        :attr:`FineGrainedLineageClass.query`,
        :attr:`OperationClass.queries`) MUST go through this helper
        rather than calling :meth:`_query_urn` directly, so a new
        emission path can't create a dangling URN by remembering only
        one of the two checks.

        Note: we take a ``QueryMetadata`` (not just a ``QueryId``) because
        composite queries synthesised in
        :meth:`_resolve_query_with_temp_tables` don't live in
        ``self._query_map`` — they exist only in the per-downstream
        ``queries_map`` local. Passing the metadata explicitly keeps
        those paths working while still centralising the policy.
        """
        if not self.can_generate_query(query.query_id):
            return None
        if query.redacted_query_text:
            return None
        return self._query_urn(query.query_id)

    def _gen_query(
        self, query: QueryMetadata, downstream_urn: Optional[str] = None
    ) -> Iterable[MetadataChangeProposalWrapper]:
        query_id = query.query_id
        # Single source of truth for "is this query emittable?" — the same
        # helper that gates per-Query URN references on other aspects. A
        # count-only query (e.g. Databricks "<REDACTED>") is tracked purely
        # to bump table-level lineage/usage; no Query entity or per-Query
        # usage counter is emitted because the SQL text isn't meaningful.
        if self._query_urn_if_emitted(query) is None:
            return

        # If a query doesn't involve any allowed tables, skip it.
        if (
            downstream_urn is None or not self.is_allowed_table(downstream_urn)
        ) and not any(self.is_allowed_table(urn) for urn in query.upstreams):
            self.report.num_queries_skipped_due_to_filters += 1
            return

        yield from MetadataChangeProposalWrapper.construct_many(
            entityUrn=self._query_urn(query_id),
            aspects=[
                query.make_query_properties(),
                make_query_subjects(
                    query.get_subjects(
                        downstream_urn=downstream_urn,
                        include_fields=self.generate_query_subject_fields,
                    )
                ),
                models.DataPlatformInstanceClass(
                    platform=self.platform.urn(),
                ),
            ],
        )
        self.report.num_queries_entities_generated += 1

        if self._query_usage_counts is not None:
            assert self.usage_config is not None

            # This is slightly lossy, since we only store one unique
            # user per query instead of tracking all of them.
            # We also lose information because we don't keep track
            # of users / lastExecutedAt timestamps per bucket.
            user = query.actor

            query_counter = self._query_usage_counts.get(query.usage_query_id)
            if not query_counter:
                return

            all_buckets = self.usage_config.buckets()

            for bucket, count in query_counter.items():
                if bucket not in all_buckets:
                    # What happens if we get a query with a timestamp that's outside our configured window?
                    # Theoretically this should never happen, since the audit logs are also fetched
                    # for the window. However, it's useful to have reporting for it, just in case.
                    self.report.num_query_usage_stats_outside_window += 1
                    continue

                yield MetadataChangeProposalWrapper(
                    entityUrn=self._query_urn(query_id),
                    aspect=models.QueryUsageStatisticsClass(
                        timestampMillis=make_ts_millis(bucket),
                        eventGranularity=models.TimeWindowSizeClass(
                            unit=self.usage_config.bucket_duration, multiple=1
                        ),
                        queryCount=count,
                        uniqueUserCount=1,
                        userCounts=(
                            [
                                models.DatasetUserUsageCountsClass(
                                    user=user.urn(),
                                    count=count,
                                )
                            ]
                            if user
                            else None
                        ),
                    ),
                )

                self.report.num_query_usage_stats_generated += 1

    def _resolve_query_with_temp_tables(
        self,
        base_query: QueryMetadata,
    ) -> QueryMetadata:
        # TODO: Add special handling for COPY operations, which should mirror the schema
        # of the thing being copied in order to generate CLL.

        session_id = base_query.session_id
        session_temp_lineage = self._temp_lineage_map.get(session_id, {})

        composed_of_queries = OrderedSet[QueryId]()

        @dataclasses.dataclass
        class QueryLineageInfo:
            upstreams: OrderedSet[
                UrnStr
            ]  # this is direct upstreams, with *no temp tables*
            column_lineage: OrderedSet[ColumnLineageInfo]
            confidence_score: float

            def _merge_lineage_from(self, other_query: "QueryLineageInfo") -> None:
                self.upstreams.update(other_query.upstreams)
                self.column_lineage.update(other_query.column_lineage)
                self.confidence_score = min(
                    self.confidence_score, other_query.confidence_score
                )

        cache: Dict[str, QueryLineageInfo] = {}

        def _recurse_into_query(
            query: QueryMetadata, recursion_path: List[QueryId]
        ) -> QueryLineageInfo:
            if query.query_id in recursion_path:
                # This is a cycle, so we just return the query as-is.
                return QueryLineageInfo(
                    upstreams=OrderedSet(query.upstreams),
                    column_lineage=OrderedSet(query.column_lineage),
                    confidence_score=query.confidence_score,
                )
            if query.query_id in cache:
                return cache[query.query_id]
            recursion_path = [*recursion_path, query.query_id]
            composed_of_queries.add(query.query_id)

            # Find all the temp tables that this query depends on.
            temp_upstream_queries: Dict[UrnStr, QueryLineageInfo] = {}
            for upstream in query.upstreams:
                upstream_query_ids = session_temp_lineage.get(upstream)
                if upstream_query_ids:
                    for upstream_query_id in upstream_query_ids:
                        upstream_query = self._query_map.get(upstream_query_id)
                        if (
                            upstream_query
                            and upstream_query.query_id not in recursion_path
                        ):
                            temp_query_lineage_info = _recurse_into_query(
                                upstream_query, recursion_path
                            )
                            if upstream in temp_upstream_queries:
                                temp_upstream_queries[upstream]._merge_lineage_from(
                                    temp_query_lineage_info
                                )
                            else:
                                temp_upstream_queries[upstream] = (
                                    temp_query_lineage_info
                                )

            # Compute merged upstreams.
            new_upstreams = OrderedSet[UrnStr]()
            for upstream in query.upstreams:
                if upstream in temp_upstream_queries:
                    new_upstreams.update(temp_upstream_queries[upstream].upstreams)
                else:
                    new_upstreams.add(upstream)

            # Compute merged column lineage.
            new_cll = self._resolve_temp_column_lineage(
                query.column_lineage,
                {
                    temp_table: temp_lineage.column_lineage
                    for temp_table, temp_lineage in temp_upstream_queries.items()
                },
            )

            # Compute merged confidence score.
            new_confidence_score = min(
                [
                    query.confidence_score,
                    *[
                        temp_upstream_query.confidence_score
                        for temp_upstream_query in temp_upstream_queries.values()
                    ],
                ]
            )

            ret = QueryLineageInfo(
                upstreams=new_upstreams,
                column_lineage=OrderedSet(new_cll),
                confidence_score=new_confidence_score,
            )
            cache[query.query_id] = ret

            return ret

        resolved_lineage_info = _recurse_into_query(base_query, [])

        # Fast path if there were no temp tables.
        if len(composed_of_queries) == 1:
            return base_query

        # If this query does actually depend on temp tables:
        # - Clone the query into a new object
        # - Generate a new composite fingerprint
        # - Update the lineage info
        # - Update the query text to combine the queries

        ordered_queries = [
            self._query_map[query_id] for query_id in reversed(composed_of_queries)
        ]
        if all(q.latest_timestamp for q in ordered_queries):
            ordered_queries = sorted(
                ordered_queries,
                key=lambda query: make_ts_millis(query.latest_timestamp) or 0,
            )
        composite_query_id = self._composite_query_id(
            [q.query_id for q in ordered_queries]
        )
        composed_of_queries_truncated: LossyList[str] = LossyList(
            max_elements=get_report_info_sample_size()
        )
        for query_id in composed_of_queries:
            composed_of_queries_truncated.append(query_id)
        self.report.queries_with_temp_upstreams[composite_query_id] = (
            composed_of_queries_truncated
        )

        merged_query_text = ";\n\n".join(
            deduplicate_list([q.formatted_query_string for q in ordered_queries])
        )

        # Preserve the raw component statements so query usage can be attributed
        # back to them. The base statement (the real downstream writer) carries the
        # usage counts that reflect how often the pipeline executed.
        composed_of = QueryComposition(
            base=base_query.query_id,
            others=[
                q.query_id for q in ordered_queries if q.query_id != base_query.query_id
            ],
        )

        return dataclasses.replace(
            base_query,
            query_id=composite_query_id,
            formatted_query_string=merged_query_text,
            upstreams=list(resolved_lineage_info.upstreams),
            column_lineage=list(resolved_lineage_info.column_lineage),
            confidence_score=resolved_lineage_info.confidence_score,
            composed_of=composed_of,
        )

    @staticmethod
    def _resolve_temp_column_lineage(
        column_lineage: List[ColumnLineageInfo],
        temp_column_lineage: Dict[UrnStr, Iterable[ColumnLineageInfo]],
    ) -> List[ColumnLineageInfo]:
        """Replaces each upstream column of a temp table with that temp column's
        upstreams. Each column's upstreams keep first-occurrence order, without
        duplicates."""
        temp_column_upstreams: Dict[UrnStr, Dict[str, OrderedSet[ColumnRef]]] = {}
        for temp_table, temp_lineage in temp_column_lineage.items():
            by_column: Dict[str, OrderedSet[ColumnRef]] = defaultdict(OrderedSet)
            for temp_lineage_info in temp_lineage:
                by_column[temp_lineage_info.downstream.column].update(
                    temp_lineage_info.upstreams
                )
            temp_column_upstreams[temp_table] = by_column

        new_cll = []
        for lineage_info in column_lineage:
            new_column_upstreams = OrderedSet[ColumnRef]()
            for existing_col_upstream in lineage_info.upstreams:
                temp_columns = temp_column_upstreams.get(existing_col_upstream.table)
                if temp_columns is not None:
                    new_column_upstreams.update(
                        temp_columns.get(existing_col_upstream.column, ())
                    )
                else:
                    new_column_upstreams.add(existing_col_upstream)

            new_cll.append(
                ColumnLineageInfo(
                    downstream=lineage_info.downstream,
                    upstreams=list(new_column_upstreams),
                )
            )
        return new_cll

    def _track_downstream_resolution_time(
        self,
        downstream_urn: UrnStr,
        num_queries: int,
        composed_queries: Set[QueryId],
        seconds: float,
        slowest: TopKDict[UrnStr, float],
    ) -> None:
        if seconds > _SLOW_DOWNSTREAM_WARNING_SECONDS:
            self.report.num_slow_downstreams += 1
            logger.warning(
                f"Resolving temp tables for {downstream_urn} took {seconds:.1f}s: "
                f"{num_queries} queries, composed of {len(composed_queries)} queries"
            )

        if downstream_urn in slowest:
            seconds = max(seconds, slowest[downstream_urn])
        elif len(slowest) >= _SLOWEST_DOWNSTREAMS_TRACKED:
            fastest = min(slowest, key=slowest.__getitem__)
            if slowest[fastest] >= seconds:
                return
            del slowest[fastest]
        slowest[downstream_urn] = seconds
        ranked = sorted(slowest.items(), key=lambda item: item[1], reverse=True)
        slowest.clear()
        slowest.update(ranked)

    @staticmethod
    def _compute_upstream_fields(
        column_lineage: Optional[List[ColumnLineageInfo]],
    ) -> Dict[UrnStr, Set[UrnStr]]:
        upstream_fields: Dict[UrnStr, Set[UrnStr]] = defaultdict(set)
        for cl in column_lineage or []:
            for upstream in cl.upstreams:
                upstream_fields[upstream.table].add(upstream.column)
        return upstream_fields

    def _gen_usage_statistics_mcps(self) -> Iterable[MetadataChangeProposalWrapper]:
        if not self._usage_aggregator:
            return

        for wu in self._usage_aggregator.generate_workunits(
            resource_urn_builder=lambda urn: urn,
            user_urn_builder=lambda urn: urn,
        ):
            # TODO: We should change the usage aggregator to return MCPWs directly.
            yield cast(MetadataChangeProposalWrapper, wu.metadata)

    def _gen_operation_mcps(
        self, queries_generated: Set[QueryId]
    ) -> Iterable[MetadataChangeProposalWrapper]:
        if not self.generate_operations:
            return

        for downstream_urn, query_ids in self._lineage_map.items():
            # Sums resolution time only; queries are resolved and emitted one at a time.
            resolution_seconds = 0.0
            composed_queries: Set[QueryId] = set()
            for query_id in query_ids:
                # Resolve temp tables so operations reference the same (possibly
                # composite) Query entity that lineage does - otherwise the raw
                # component id is referenced but never emitted (it's subsumed by
                # the composite), leaving a dangling query reference.
                start = time.perf_counter()
                query = self._resolve_query_with_temp_tables(self._query_map[query_id])
                resolution_seconds += time.perf_counter() - start
                if query.composed_of:
                    composed_queries.update(query.composed_of.all_queries)
                yield from self._gen_operation_for_downstream(downstream_urn, query)

                # Avoid generating the same query twice. A composite subsumes its
                # raw component statements, so mark those generated too.
                gen_id = query.query_id
                if gen_id in queries_generated:
                    continue
                queries_generated.add(gen_id)
                if query.composed_of:
                    queries_generated.update(query.composed_of.all_queries)
                yield from self._gen_query(query, downstream_urn)

            self._track_downstream_resolution_time(
                downstream_urn,
                len(query_ids),
                composed_queries,
                resolution_seconds,
                self.report.slowest_downstreams_operations_seconds,
            )

    def _gen_operation_for_downstream(
        self, downstream_urn: UrnStr, query: QueryMetadata
    ) -> Iterable[MetadataChangeProposalWrapper]:
        if query.latest_timestamp is None:
            return

        operation_type = query.query_type.to_operation_type()
        if operation_type is None:
            # We don't generate operations for SELECTs.
            return

        if not self.is_allowed_table(downstream_urn):
            self.report.num_operations_skipped_due_to_filters += 1
            return

        self.report.num_operations_generated += 1
        query_urn = self._query_urn_if_emitted(query)
        aspect = models.OperationClass(
            timestampMillis=make_ts_millis(datetime.now(tz=timezone.utc)),
            operationType=operation_type,
            lastUpdatedTimestamp=make_ts_millis(query.latest_timestamp),
            actor=query.actor.urn() if query.actor else None,
            sourceType=models.OperationSourceTypeClass.DATA_PLATFORM,
            queries=[query_urn] if query_urn else None,
        )
        yield MetadataChangeProposalWrapper(entityUrn=downstream_urn, aspect=aspect)
