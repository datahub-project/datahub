import contextlib
import dataclasses
import functools
import json
import logging
import pathlib
import re
import tempfile
from dataclasses import dataclass
from datetime import datetime, timezone
from functools import cached_property
from typing import Any, Dict, Iterable, List, Optional, Set, Tuple, Union

import pydantic
from typing_extensions import Self

from datahub.configuration.common import (
    AllowDenyPattern,
    ConfigModel,
    ConfigurationError,
    HiddenFromDocs,
)
from datahub.configuration.time_window_config import (
    BaseTimeWindowConfig,
    BucketDuration,
    get_time_bucket,
)
from datahub.ingestion.api.closeable import Closeable
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.decorators import (
    SupportStatus,
    capability,
    config_class,
    support_status,
)
from datahub.ingestion.api.report import Report
from datahub.ingestion.api.source import Source, SourceCapability, SourceReport
from datahub.ingestion.api.source_helpers import auto_workunit
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.graph.client import DataHubGraph
from datahub.ingestion.source.snowflake.constants import (
    INTERACTIVE_TABLE_CREATE_RE,
    SnowflakeObjectDomain,
    has_target_lag_property,
    rewrite_interactive_table_create,
)
from datahub.ingestion.source.snowflake.snowflake_config import (
    DEFAULT_TEMP_TABLES_PATTERNS,
    QueryDedupStrategyType,
    SnowflakeFilterConfig,
    SnowflakeIdentifierConfig,
)
from datahub.ingestion.source.snowflake.snowflake_connection import (
    SnowflakeConnection,
    SnowflakeConnectionConfig,
)
from datahub.ingestion.source.snowflake.snowflake_lineage_v2 import (
    SnowflakeLineageExtractor,
)
from datahub.ingestion.source.snowflake.snowflake_query import SnowflakeQuery
from datahub.ingestion.source.snowflake.snowflake_utils import (
    SnowflakeFilter,
    SnowflakeIdentifierBuilder,
    SnowflakeStructuredReportMixin,
)
from datahub.ingestion.source.state.redundant_run_skip_handler import (
    RedundantQueriesRunSkipHandler,
)
from datahub.ingestion.source.usage.usage_common import BaseUsageConfig
from datahub.metadata.urns import CorpUserUrn
from datahub.sql_parsing.schema_resolver import SchemaResolver
from datahub.sql_parsing.sql_parsing_aggregator import (
    KnownLineageMapping,
    ObservedQuery,
    PreparsedQuery,
    SqlAggregatorReport,
    SqlParsingAggregator,
    TableRename,
    TableSwap,
    UrnStr,
)
from datahub.sql_parsing.sql_parsing_common import QueryType
from datahub.sql_parsing.sqlglot_lineage import (
    ColumnLineageInfo,
    ColumnRef,
    DownstreamColumnRef,
)
from datahub.sql_parsing.sqlglot_utils import get_query_fingerprint
from datahub.utilities.file_backed_collections import (
    ConnectionWrapper,
    DeserializationError,
    FileBackedDict,
    FileBackedList,
)
from datahub.utilities.lossy_collections import LossyList
from datahub.utilities.ordered_set import OrderedSet
from datahub.utilities.perf_timer import PerfTimer

logger = logging.getLogger(__name__)

# What one query-log row turns into.
QueryLogEntry = Union[PreparsedQuery, TableRename, TableSwap, ObservedQuery]

_SYS_VIEW_PLACEHOLDER_PREFIX = "$SYS_VIEW_"

# Snowflake's per-refresh bookkeeping statement for a dynamic table
# (`alter dynamic table /* NAME */ identifier(<id>) refresh at <ts>`), as tagged in QUERY_HISTORY.
REFRESH_DYNAMIC_TABLE_QUERY_TYPE = "REFRESH_DYNAMIC_TABLE_AT_REFRESH_VERSION"
CREATE_TABLE_AS_SELECT_QUERY_TYPE = "CREATE_TABLE_AS_SELECT"

# Comment the Snowflake Python connector puts in the COPY that write_pandas() runs.
# Snowpark's create_dataframe(<pandas DataFrame>) goes through it too.
_WRITE_PANDAS_MARKER = "snowflake.connector.pandas_tools.write_pandas()"

# IDENTIFIER('db.schema.table') names a table through a string, variable or bind.
_IDENTIFIER_FUNCTION_RE = re.compile(r"\bIDENTIFIER\s*\(", re.IGNORECASE)


@dataclass(frozen=True)
class _AuditLogObjectClassification:
    """Summary of name anomalies found in one audit-log object list."""

    has_placeholder: bool  # any $SYS_VIEW_* name; blocks fast path
    n_missing_name: int  # None/""/whitespace-only objectNames; metrics only
    n_unknown_dollar: int  # non-$SYS_VIEW_ dollar prefix; blocks fast path

    @property
    def has_unknown_dollar_prefix(self) -> bool:
        return self.n_unknown_dollar > 0


@dataclass(frozen=True)
class _DownstreamTarget:
    """One downstream entry from a Snowflake audit log row.

    downstream and column_lineage are both None for usage-only queries
    (e.g. SELECTs), and both non-None for queries with a downstream table.
    """

    downstream: Optional[UrnStr]
    column_lineage: Optional[List[ColumnLineageInfo]]
    secondary_id: Optional[str]
    has_unusable_column_lineage: bool = False

    def __post_init__(self) -> None:
        if (self.downstream is None) != (self.column_lineage is None):
            raise ValueError(
                "downstream and column_lineage must be both None or both non-None"
            )


# Define a type alias
UserName = str
UserEmail = str
UsersMapping = Dict[UserName, UserEmail]


class SnowflakeQueriesExtractorConfig(ConfigModel):
    # TODO: Support stateful ingestion for the time windows.
    window: BaseTimeWindowConfig = BaseTimeWindowConfig()

    pushdown_deny_usernames: List[str] = pydantic.Field(
        default=[],
        description="List of snowflake usernames (SQL LIKE patterns, e.g., 'SERVICE_%', '%_PROD', 'TEST_USER') which will NOT be considered for lineage/usage/queries extraction. "
        "This is primarily useful for improving performance by filtering out users with extremely high query volumes.",
    )

    pushdown_allow_usernames: List[str] = pydantic.Field(
        default=[],
        description="List of snowflake usernames (SQL LIKE patterns, e.g., 'ANALYST_%', '%_USER', 'MAIN_ACCOUNT') which WILL be considered for lineage/usage/queries extraction. "
        "This is primarily useful for improving performance by filtering in only specific users. "
        "If not specified, all users not in deny list are included.",
    )

    user_email_pattern: AllowDenyPattern = pydantic.Field(
        default=AllowDenyPattern.allow_all(),
        description="Regex patterns for user emails to filter in usage.",
    )

    temporary_tables_pattern: List[str] = pydantic.Field(
        default=DEFAULT_TEMP_TABLES_PATTERNS,
        description="[Advanced] Regex patterns for temporary tables to filter in lineage ingestion. Specify regex to "
        "match the entire table name in database.schema.table format. Defaults are to set in such a way "
        "to ignore the temporary staging tables created by known ETL tools.",
    )

    local_temp_path: HiddenFromDocs[Optional[pathlib.Path]] = pydantic.Field(
        # TODO: For now, this is simply an advanced config to make local testing easier.
        # Eventually, we will want to store date-specific files in the directory and use it as a cache.
        default=None,
        description="Local path to store the audit log.",
    )

    include_lineage: bool = True
    include_queries: bool = True
    include_usage_statistics: bool = True
    include_query_usage_statistics: bool = True
    include_operations: bool = True

    push_down_database_pattern_access_history: bool = pydantic.Field(
        default=False,
        description="If enabled, pushes down database pattern filtering to the access_history table for improved performance. "
        "This filters on the accessed objects in access_history.",
    )

    additional_database_names_allowlist: List[str] = pydantic.Field(
        default=[],
        description="Additional database names (no pattern matching) to be included in the access_history filter. "
        "Only applies if push_down_database_pattern_access_history=True. "
        "These databases will be included in the filter being pushed down regardless of database_pattern settings."
        "This may be required in the case of _eg_ temporary tables being created in a different database than the ones in the database_name patterns.",
    )

    query_dedup_strategy: QueryDedupStrategyType = QueryDedupStrategyType.STANDARD

    @cached_property
    def _compiled_temporary_tables_pattern(self) -> "List[re.Pattern[str]]":
        return [
            re.compile(pattern, re.IGNORECASE)
            for pattern in self.temporary_tables_pattern
        ]


class SnowflakeQueriesSourceConfig(
    SnowflakeQueriesExtractorConfig, SnowflakeIdentifierConfig, SnowflakeFilterConfig
):
    connection: SnowflakeConnectionConfig


@dataclass
class SnowflakeQueriesExtractorReport(Report):
    copy_history_fetch_timer: PerfTimer = dataclasses.field(default_factory=PerfTimer)
    query_log_fetch_timer: PerfTimer = dataclasses.field(default_factory=PerfTimer)
    users_fetch_timer: PerfTimer = dataclasses.field(default_factory=PerfTimer)

    audit_log_load_timer: PerfTimer = dataclasses.field(default_factory=PerfTimer)
    aggregator_generate_timer: PerfTimer = dataclasses.field(default_factory=PerfTimer)

    # Best-effort path (the intended one, not confirmed) for a cleanup-failure
    # warning to cite. Recorded here, not read from local_temp_path in the
    # finally, which mkdtemps on access and would leave a stray dir on error.
    audit_log_path: Optional[str] = None

    sql_aggregator: Optional[SqlAggregatorReport] = None

    num_ddl_queries_dropped: int = 0
    # Counts CALL rows as they are fetched; a run that replays a cached audit log
    # fetches nothing, so it reports 0.
    num_stored_proc_calls: int = 0
    num_stored_proc_pandas_writes_linked: int = 0
    num_dynamic_table_refresh_stmts_filtered: int = 0
    num_dynamic_table_write_stmts_filtered: int = 0
    num_stream_queries_observed: int = 0
    num_stream_queries_clean_fast_path: int = 0
    num_stream_bypass_by_query_type: Dict[str, int] = dataclasses.field(
        default_factory=dict
    )
    num_create_temp_view_queries_observed: int = 0
    num_interactive_table_ctas_observed: int = 0
    num_audit_rows_missing_object_name: int = 0
    num_audit_rows_unknown_dollar_prefix: int = 0
    num_query_type_counts: Dict[str, int] = dataclasses.field(default_factory=dict)
    num_users: int = 0
    num_queries_with_empty_column_name: int = 0
    queries_with_empty_column_name: LossyList[str] = dataclasses.field(
        default_factory=LossyList
    )


@dataclass
class SnowflakeQueriesSourceReport(SourceReport):
    window: Optional[BaseTimeWindowConfig] = None
    queries_extractor: Optional[SnowflakeQueriesExtractorReport] = None


class SnowflakeQueriesExtractor(SnowflakeStructuredReportMixin, Closeable):
    def __init__(
        self,
        connection: SnowflakeConnection,
        config: SnowflakeQueriesExtractorConfig,
        structured_report: SourceReport,
        filters: SnowflakeFilter,
        identifiers: SnowflakeIdentifierBuilder,
        redundant_run_skip_handler: Optional[RedundantQueriesRunSkipHandler] = None,
        graph: Optional[DataHubGraph] = None,
        schema_resolver: Optional[SchemaResolver] = None,
        discovered_tables: Optional[List[str]] = None,
        dynamic_table_identifiers: Optional[Set[str]] = None,
    ):
        self.connection = connection

        self.config = config
        self.report = SnowflakeQueriesExtractorReport()
        self.filters = filters
        self.identifiers = identifiers
        self.discovered_tables = set(discovered_tables) if discovered_tables else None
        # Dynamic tables whose query-log rows are suppressed (see _row_modifies_dynamic_table). Held
        # by reference to schema-gen's set, not copied, so construction order vs discovery is moot.
        self.dynamic_table_identifiers = (
            dynamic_table_identifiers
            if dynamic_table_identifiers is not None
            else set()
        )
        self.redundant_run_skip_handler = redundant_run_skip_handler

        self._structured_report = structured_report

        # Adjust time window based on stateful ingestion state
        self.start_time, self.end_time = self._get_time_window()

        # The exit stack helps ensure that we close all the resources we open.
        self._exit_stack = contextlib.ExitStack()

        self.aggregator: SqlParsingAggregator = self._exit_stack.enter_context(
            SqlParsingAggregator(
                platform=self.identifiers.platform,
                platform_instance=self.identifiers.identifier_config.platform_instance,
                env=self.identifiers.identifier_config.env,
                schema_resolver=schema_resolver,
                graph=graph,
                eager_graph_load=False,
                generate_lineage=self.config.include_lineage,
                generate_queries=self.config.include_queries,
                generate_usage_statistics=self.config.include_usage_statistics,
                generate_query_usage_statistics=self.config.include_query_usage_statistics,
                usage_config=BaseUsageConfig(
                    bucket_duration=self.config.window.bucket_duration,
                    start_time=self.start_time,
                    end_time=self.end_time,
                    user_email_pattern=self.config.user_email_pattern,
                    # TODO make the rest of the fields configurable
                ),
                generate_operations=self.config.include_operations,
                is_temp_table=self.is_temp_table,
                is_allowed_table=self.is_allowed_table,
                format_queries=False,
            )
        )
        self.report.sql_aggregator = self.aggregator.report

    @property
    def structured_reporter(self) -> SourceReport:
        return self._structured_report

    def _get_time_window(self) -> tuple[datetime, datetime]:
        if self.redundant_run_skip_handler:
            start_time, end_time = (
                self.redundant_run_skip_handler.suggest_run_time_window(
                    self.config.window.start_time,
                    self.config.window.end_time,
                )
            )
        else:
            start_time = self.config.window.start_time
            end_time = self.config.window.end_time

        # Usage statistics are aggregated per bucket (typically per day).
        # To ensure accurate aggregated metrics, we need to align the start_time
        # to the beginning of a bucket so that we include complete bucket periods.
        if self.config.include_usage_statistics:
            start_time = get_time_bucket(start_time, self.config.window.bucket_duration)

        return start_time, end_time

    def _update_state(self) -> None:
        if self.redundant_run_skip_handler:
            self.redundant_run_skip_handler.update_state(
                self.config.window.start_time,
                self.config.window.end_time,
                self.config.window.bucket_duration,
            )

    @functools.cached_property
    def local_temp_path(self) -> pathlib.Path:
        if self.config.local_temp_path:
            assert self.config.local_temp_path.is_dir()
            return self.config.local_temp_path

        path = pathlib.Path(tempfile.mkdtemp())
        path.mkdir(parents=True, exist_ok=True)
        logger.info(f"Using local temp path: {path}")
        return path

    def is_temp_table(self, name: str) -> bool:
        if any(
            pattern.match(name)
            for pattern in self.config._compiled_temporary_tables_pattern
        ):
            return True

        # This is also a temp table if
        #   1. this name would be allowed by the dataset patterns, and
        #   2. we have a list of discovered tables, and
        #   3. it's not in the discovered tables list
        if (
            self.filters.is_dataset_pattern_allowed(name, SnowflakeObjectDomain.TABLE)
            and self.discovered_tables
            and name not in self.discovered_tables
        ):
            return True

        return False

    def is_allowed_table(self, name: str) -> bool:
        if self.discovered_tables and name not in self.discovered_tables:
            return False

        return self.filters.is_dataset_pattern_allowed(
            name, SnowflakeObjectDomain.TABLE
        )

    def _row_modifies_dynamic_table(self, row: Dict[str, Any]) -> bool:
        """True if a query-log row writes a known dynamic table. Those rows are the table's own
        refresh; their derived lineage is spurious (self-loops, phantom column lineage), so the caller
        drops them and lets the definition/INPUTS path be authoritative for dynamic-table lineage.

        Scope is intentionally the schema-discovered dynamic tables (the ones that also receive
        definition/INPUTS lineage). DTs only the standalone queries source or allowlist-only DBs
        surface are left unsuppressed: they have no replacement lineage."""
        if not self.dynamic_table_identifiers:
            return False
        objects_modified = row.get("OBJECTS_MODIFIED")
        if isinstance(objects_modified, str):
            try:
                objects_modified = json.loads(objects_modified)
            except json.JSONDecodeError:
                return False
            # Reuse this parse downstream; OBJECTS_MODIFIED is the largest column in the row.
            row["OBJECTS_MODIFIED"] = objects_modified
        # Runs outside the per-row try/except, so an unexpected non-list shape must return, not raise:
        # a raise here would abort the whole query-log stage rather than skip one row.
        if not isinstance(objects_modified, list):
            return False
        for obj in objects_modified:
            if not isinstance(obj, dict):
                continue
            name = obj.get("objectName")
            if not isinstance(name, str) or not name:
                continue
            identifier = self.identifiers.get_dataset_identifier_from_qualified_name(
                name
            )
            if identifier in self.dynamic_table_identifiers:
                return True
        return False

    def get_workunits_internal(
        self,
    ) -> Iterable[MetadataWorkUnit]:
        with self.report.users_fetch_timer:
            users = self.fetch_users()

        # TODO: A cached audit log is reused without checking that it covers the
        # configured time window or is complete. Unreadable rows are reported.
        audit_log_file = self.local_temp_path / "audit_log.sqlite"
        self.report.audit_log_path = str(audit_log_file)
        use_cached_audit_log = audit_log_file.exists()

        if self.config.local_temp_path is None:
            self._exit_stack.callback(lambda: audit_log_file.unlink(missing_ok=True))

        shared_connection = self._exit_stack.enter_context(
            ConnectionWrapper(audit_log_file)
        )
        queries: FileBackedList[Union[KnownLineageMapping, QueryLogEntry]] = (
            self._exit_stack.enter_context(FileBackedList(shared_connection))
        )

        if use_cached_audit_log:
            logger.info(f"Using cached audit log at {audit_log_file}")
        else:
            # Check if any query-based features are enabled before fetching
            needs_query_data = any(
                [
                    self.config.include_lineage,
                    self.config.include_queries,
                    self.config.include_usage_statistics,
                    self.config.include_query_usage_statistics,
                    self.config.include_operations,
                ]
            )

            if not needs_query_data:
                logger.info(
                    "All query-based features are disabled. Skipping expensive query log fetch."
                )
            else:
                logger.info(f"Fetching audit log into {audit_log_file}")

                with self.report.copy_history_fetch_timer:
                    for copy_entry in self.fetch_copy_history():
                        queries.append(copy_entry)

                with self.report.query_log_fetch_timer:
                    for entry in self.fetch_query_log(users):
                        queries.append(entry)

        # root_query_id -> tables that procedure execution has read into its own code.
        procedure_reads: FileBackedDict[OrderedSet[UrnStr]] = (
            self._exit_stack.enter_context(FileBackedDict())
        )

        with self.report.audit_log_load_timer:
            try:
                for i, query in enumerate(queries):
                    if i % 1000 == 0:
                        logger.info(f"Added {i} query log entries to SQL aggregator")

                    self.aggregator.add(query)
                    if isinstance(query, PreparsedQuery):
                        self._link_procedure_pandas_write(query, procedure_reads)
            except DeserializationError as e:
                # A file written in this run can't be from another DataHub version.
                if not use_cached_audit_log:
                    raise
                raise ConfigurationError(
                    f"Failed to load the cached Snowflake audit log at {audit_log_file}. "
                    "It was probably written by a different version of DataHub, or is corrupted. "
                    "Delete this file, or set local_temp_path to an empty directory, "
                    "and re-run ingestion."
                ) from e

        with self.report.aggregator_generate_timer:
            yield from auto_workunit(self.aggregator.gen_metadata())

        # Update the stateful ingestion state after successful extraction
        self._update_state()

    def _link_procedure_pandas_write(
        self,
        query: PreparsedQuery,
        procedure_reads: FileBackedDict[OrderedSet[UrnStr]],
    ) -> None:
        """Give a pandas write inside a procedure the tables that execution read.

        A stopgap until procedure lineage lives on the DataJob (see
        generate_procedure_lineage). A procedure that calls to_pandas() and writes the
        result back leaves no statement linking the two tables, only SELECTs and a COPY
        from a stage. The write_pandas() marker shows the data came from the procedure's
        code, so the tables read so far are its likely sources. Other round trips
        through code, such as INSERT ... VALUES, look the same as writes unrelated to
        what was read, so they get no upstreams.
        """
        root_query_id = (query.extra_info or {}).get("snowflake_root_query_id")
        if not root_query_id:
            return

        if query.downstream is None:
            if query.upstreams:
                procedure_reads.for_mutation(root_query_id, OrderedSet()).update(
                    query.upstreams
                )
        elif (
            not query.upstreams
            # The TRUNCATE that write_pandas(overwrite=True) runs has the marker too.
            and (query.extra_info or {}).get("snowflake_query_type") == "COPY"
            and _WRITE_PANDAS_MARKER in query.query_text
        ):
            read_tables = procedure_reads.get(root_query_id)
            if read_tables:
                # Restates the COPY already added, now with upstreams. Without a
                # timestamp the aggregator records no usage for it: the SELECTs were
                # already counted as the reads of these tables.
                self.aggregator.add(
                    dataclasses.replace(
                        query, upstreams=list(read_tables), timestamp=None
                    )
                )
                self.report.num_stored_proc_pandas_writes_linked += 1

    def fetch_users(self) -> UsersMapping:
        users: UsersMapping = dict()
        with self.structured_reporter.report_exc("Error fetching users from Snowflake"):
            logger.info("Fetching users from Snowflake")
            query = SnowflakeQuery.get_all_users()
            resp = self.connection.query(query)

            for row in resp:
                try:
                    users[row["NAME"]] = row["EMAIL"]
                    self.report.num_users += 1
                except Exception as e:
                    # The exception text can quote row values, so only DEBUG gets it.
                    logger.debug("Error parsing user row", exc_info=True)
                    self.structured_reporter.warning(
                        "Error parsing user row",
                        context=type(e).__name__,
                    )
        return users

    def fetch_copy_history(self) -> Iterable[KnownLineageMapping]:
        # Derived from _populate_external_lineage_from_copy_history.

        query: str = SnowflakeQuery.copy_lineage_history(
            start_time_millis=int(self.start_time.timestamp() * 1000),
            end_time_millis=int(self.end_time.timestamp() * 1000),
            downstreams_deny_pattern=self.config.temporary_tables_pattern,
        )

        with self.structured_reporter.report_exc(
            "Error fetching copy history from Snowflake"
        ):
            logger.info("Fetching copy history from Snowflake")
            resp = self.connection.query(query)

            for row in resp:
                try:
                    result = (
                        SnowflakeLineageExtractor._process_external_lineage_result_row(
                            row,
                            discovered_tables=self.discovered_tables,
                            identifiers=self.identifiers,
                        )
                    )
                except Exception as e:
                    logger.debug("Error parsing copy history row", exc_info=True)
                    self.structured_reporter.warning(
                        "Error parsing copy history row",
                        context=(
                            f"downstream table {row.get('DOWNSTREAM_TABLE_NAME')}: "
                            f"{type(e).__name__}"
                        ),
                    )
                else:
                    if result:
                        yield result

    def fetch_query_log(self, users: UsersMapping) -> Iterable[QueryLogEntry]:
        query_log_query = QueryLogQueryBuilder(
            start_time=self.start_time,
            end_time=self.end_time,
            bucket_duration=self.config.window.bucket_duration,
            deny_usernames=self.config.pushdown_deny_usernames,
            allow_usernames=self.config.pushdown_allow_usernames,
            dedup_strategy=self.config.query_dedup_strategy,
            database_pattern=self.filters.filter_config.database_pattern
            if self.config.push_down_database_pattern_access_history
            else None,
            additional_database_names=self.config.additional_database_names_allowlist
            if self.config.push_down_database_pattern_access_history
            else None,
        ).build_enriched_query_log_query()

        with self.structured_reporter.report_exc(
            "Error fetching query log from Snowflake"
        ):
            logger.info("Fetching query log from Snowflake")
            resp = self.connection.query(query_log_query)

            for i, row in enumerate(resp):
                if i > 0 and i % 1000 == 0:
                    logger.info(f"Processed {i} query log rows so far")

                assert isinstance(row, dict)

                # Every dynamic-table refresh normalizes to the same DataHub query fingerprint, so
                # keeping them cross-attributes one table's upstreams onto others. Dropped for every
                # config (unlike the DT-scoped OBJECTS_MODIFIED check below). Skipping the whole row
                # also drops its usage/operation signal, which is intended: a refresh is
                # Snowflake-internal, not user activity, so it should not count as usage of the sources.
                if row.get("QUERY_TYPE") == REFRESH_DYNAMIC_TABLE_QUERY_TYPE:
                    self.report.num_dynamic_table_refresh_stmts_filtered += 1
                    continue

                # A statement that writes a dynamic table names it in OBJECTS_MODIFIED.
                if self._row_modifies_dynamic_table(row):
                    self.report.num_dynamic_table_write_stmts_filtered += 1
                    continue

                try:
                    yield from self._parse_audit_log_row(row, users)
                except Exception as e:
                    logger.debug("Error parsing query log row", exc_info=True)
                    self.structured_reporter.warning(
                        "Error parsing query log row",
                        context=f"query {row.get('QUERY_ID')}: {type(e).__name__}",
                    )

    @classmethod
    def _has_temp_keyword(cls, query_text: str) -> bool:
        return (
            re.search(r"\bTEMP\b", query_text, re.IGNORECASE) is not None
            or re.search(r"\bTEMPORARY\b", query_text, re.IGNORECASE) is not None
        )

    def _interactive_table_ctas_query(
        self,
        snowflake_query_type: str,
        objects_modified: List[Dict[str, Any]],
        query_text: str,
    ) -> Optional[str]:
        """Parseable text for a CTAS into an interactive table, else None.

        ACCESS_HISTORY leaves objects_modified empty for CREATE INTERACTIVE TABLE ... AS SELECT
        (observed live), so the target is only recoverable by parsing the query text. A
        TARGET_LAG create is skipped: that table's lineage comes from its definition, and the
        dynamic-table refresh suppression cannot match a row with no objects_modified.
        """
        if (
            snowflake_query_type != CREATE_TABLE_AS_SELECT_QUERY_TYPE
            or objects_modified
            or INTERACTIVE_TABLE_CREATE_RE.search(query_text) is None
            or has_target_lag_property(query_text)
        ):
            return None
        self.report.num_interactive_table_ctas_observed += 1
        return rewrite_interactive_table_create(query_text)

    @staticmethod
    def _classify_audit_log_objects(
        audit_log_objects: List[Dict[str, Any]],
    ) -> _AuditLogObjectClassification:
        """Scan an audit-log object list for name anomalies that force the stream bypass.

        Snowflake injects undocumented placeholder names (e.g. "$SYS_VIEW_<id>")
        into direct_objects_accessed and objects_modified for some stream-driven
        queries.  URNs built from those names are unusable, so any row containing
        them must fall back to sqlglot parsing via ObservedQuery (the bypass path
        introduced in PR #12318).

        We check only the *unqualified* (last dot-segment) name because the database
        and schema parts are normal for placeholder rows; the anomaly is always in
        the object name itself.

        Two separate canaries are tracked so downstream code can distinguish a known
        Snowflake behaviour ($SYS_VIEW_*) from a future undocumented shape ($-prefix
        that isn't $SYS_VIEW_) — the latter increments a drift counter so operators
        can detect if Snowflake introduces a new placeholder format.
        """
        has_placeholder = False
        n_missing_name = 0
        n_unknown_dollar = 0
        for obj in audit_log_objects:
            name = obj.get("objectName")
            if not name or not name.strip():
                n_missing_name += 1
                continue
            unqualified = name.rsplit(".", 1)[-1]
            if unqualified.startswith(_SYS_VIEW_PLACEHOLDER_PREFIX):
                has_placeholder = True
            elif unqualified.startswith("$"):
                n_unknown_dollar += 1
        return _AuditLogObjectClassification(
            has_placeholder=has_placeholder,
            n_missing_name=n_missing_name,
            n_unknown_dollar=n_unknown_dollar,
        )

    def _parse_audit_log_row(
        self, row: Dict[str, Any], users: UsersMapping
    ) -> Iterable[QueryLogEntry]:
        json_fields = {
            "DIRECT_OBJECTS_ACCESSED",
            "OBJECTS_MODIFIED",
            "OBJECT_MODIFIED_BY_DDL",
        }

        res = {}
        for key, value in row.items():
            if key in json_fields and isinstance(value, str) and value:
                value = json.loads(value)
            key = key.lower()
            res[key] = value

        timestamp: datetime = res["query_start_time"]
        timestamp = timestamp.astimezone(timezone.utc)

        # TODO need to map snowflake query types to ours
        query_text: str = res["query_text"]
        snowflake_query_type: str = res["query_type"]
        query_type: QueryType = SNOWFLAKE_QUERY_TYPE_MAPPING.get(
            snowflake_query_type, QueryType.UNKNOWN
        )

        self.report.num_query_type_counts[snowflake_query_type] = (
            self.report.num_query_type_counts.get(snowflake_query_type, 0) + 1
        )

        direct_objects_accessed = res["direct_objects_accessed"] or []
        objects_modified = res["objects_modified"] or []
        object_modified_by_ddl = res["object_modified_by_ddl"]

        if (
            object_modified_by_ddl
            and not isinstance(object_modified_by_ddl, dict)
            and not objects_modified
        ):
            self.report.num_ddl_queries_dropped += 1
            if direct_objects_accessed:
                pass  # Fall through to normal query processing for usage tracking
            else:
                return

        if (
            isinstance(object_modified_by_ddl, dict)
            and object_modified_by_ddl
            and not objects_modified
        ):
            known_ddl_entry: Optional[Union[TableRename, TableSwap]] = None
            with self.structured_reporter.report_exc(
                "Error fetching ddl lineage from Snowflake"
            ):
                known_ddl_entry = self.parse_ddl_query(
                    query_text,
                    res["session_id"],
                    timestamp,
                    object_modified_by_ddl,
                    snowflake_query_type,
                )
            if known_ddl_entry:
                yield known_ddl_entry
                return
            elif direct_objects_accessed:
                # Unknown ddl relevant for usage. We want to continue execution here
                pass
            else:
                return

        user = CorpUserUrn(
            self.identifiers.get_user_identifier(
                res["user_name"], users.get(res["user_name"])
            )
        )
        extra_info = {
            "snowflake_query_id": res["query_id"],
            "snowflake_root_query_id": res["root_query_id"],
            "snowflake_query_type": res["query_type"],
            "snowflake_role_name": res["role_name"],
            "query_duration": res["query_duration"],
            "rows_inserted": res["rows_inserted"],
            "rows_updated": res["rows_updated"],
            "rows_deleted": res["rows_deleted"],
        }

        direct_cls = self._classify_audit_log_objects(direct_objects_accessed)
        modified_cls = self._classify_audit_log_objects(objects_modified)
        self.report.num_audit_rows_missing_object_name += (
            direct_cls.n_missing_name + modified_cls.n_missing_name
        )
        self.report.num_audit_rows_unknown_dollar_prefix += (
            direct_cls.n_unknown_dollar + modified_cls.n_unknown_dollar
        )

        has_stream_objects: bool = any(
            obj.get("objectDomain") == "Stream" for obj in direct_objects_accessed
        )
        has_corrupt_object_names: bool = (
            direct_cls.has_placeholder or modified_cls.has_placeholder
        )
        has_unknown_dollar_prefix: bool = (
            direct_cls.has_unknown_dollar_prefix
            or modified_cls.has_unknown_dollar_prefix
        )
        is_multi_target: bool = len(objects_modified) > 1
        is_create_view = query_type == QueryType.CREATE_VIEW
        is_create_temp_view = is_create_view and self._has_temp_keyword(query_text)
        interactive_ctas_query = self._interactive_table_ctas_query(
            snowflake_query_type, objects_modified, query_text
        )
        query_text = interactive_ctas_query or query_text

        stream_clean: bool = (
            has_stream_objects
            and not has_corrupt_object_names
            and not has_unknown_dollar_prefix
        )

        # Stream-bypass: Snowflake leaks $SYS_VIEW_<id> placeholder names into the
        # audit log for some stream-driven queries (undocumented; observed empirically).
        # URNs built from those names are unusable, so we fall back to sqlglot parsing
        # via ObservedQuery.  Clean stream queries (no placeholders, no unknown $-prefix)
        # proceed to the PreparsedQuery path to preserve native CLL from directSources.
        # CREATE TEMPORARY VIEW takes the bypass regardless of stream presence because
        # sqlglot resolves temp-view references correctly without audit-log metadata.
        if (
            (has_stream_objects and not stream_clean)
            or is_create_temp_view
            or interactive_ctas_query is not None
        ):
            if has_stream_objects:
                self.report.num_stream_queries_observed += 1
                self.report.num_stream_bypass_by_query_type[snowflake_query_type] = (
                    self.report.num_stream_bypass_by_query_type.get(
                        snowflake_query_type, 0
                    )
                    + 1
                )
                logger.debug(
                    "Snowflake stream-bypass fired for query_id=%s "
                    "(query_type=%s, corrupt=%s, unknown_dollar=%s, multi_target=%s)",
                    res["query_id"],
                    snowflake_query_type,
                    has_corrupt_object_names,
                    has_unknown_dollar_prefix,
                    is_multi_target,
                )
            elif is_create_temp_view:
                self.report.num_create_temp_view_queries_observed += 1

            yield ObservedQuery(
                query=query_text,
                session_id=res["session_id"],
                timestamp=timestamp,
                user=user,
                default_db=res["default_db"],
                default_schema=res["default_schema"],
                query_hash=get_query_fingerprint(
                    query_text, self.identifiers.platform, fast=True
                ),
                extra_info=extra_info,
                source_query_id=res["query_id"],
            )
            return

        if snowflake_query_type == "CALL":
            # The statements a procedure runs are logged as their own rows, with
            # root_query_id set to the outermost CALL (also for nested calls), and
            # reach the aggregator as ordinary queries. CALL rows, top-level or
            # nested, carry no table lineage of their own.
            # TODO: Attach procedure-to-table lineage, including tables the procedure
            # only reads (e.g. control tables), to a per-execution DataProcessInstance
            # of the procedure's DataJob, grouping statements by root_query_id. Why
            # there, and why not in this connector alone: generate_procedure_lineage
            # (sql/stored_procedures/base.py). It needs a CALL to resolve to the
            # DataJob URN, whose job id hashes the argument signature to tell overloads
            # apart. Anything written to the DataJob's dataJobInputOutput must be
            # merged with, not overwrite, the lineage include_procedures already parses
            # from the procedure definition (sql/stored_procedures/lineage.py).
            self.report.num_stored_proc_calls += 1
            return

        upstreams = []
        column_usage = {}

        for obj in direct_objects_accessed:
            obj_name = obj.get("objectName")
            if not obj_name or not obj_name.strip():
                logger.debug(
                    "Skipping direct_objects_accessed entry with missing objectName "
                    "for query_id=%s",
                    res["query_id"],
                )
                continue
            dataset = self.identifiers.gen_dataset_urn(
                self.identifiers.get_dataset_identifier_from_qualified_name(obj_name)
            )

            columns = set()
            for modified_column in obj.get("columns") or []:
                column_name = modified_column.get("columnName")
                # An empty or missing column name in the audit log would cause an error when creating column URNs.
                # To avoid this and still extract lineage, the raw query text is parsed as a fallback.
                if not column_name or not column_name.strip():
                    query_id = res["query_id"]
                    self.report.num_queries_with_empty_column_name += 1
                    self.report.queries_with_empty_column_name.append(query_id)
                    logger.info(f"Query {query_id} has empty column name in audit log.")

                    yield ObservedQuery(
                        query=query_text,
                        session_id=res["session_id"],
                        timestamp=timestamp,
                        user=user,
                        default_db=res["default_db"],
                        default_schema=res["default_schema"],
                        usage_multiplier=res["query_count"],
                        query_hash=get_query_fingerprint(
                            query_text, self.identifiers.platform, fast=True
                        ),
                        extra_info=extra_info,
                        source_query_id=res["query_id"],
                    )
                    return
                columns.add(self.identifiers.snowflake_column_identifier(column_name))

            upstreams.append(dataset)
            column_usage[dataset] = columns

        if not upstreams and direct_objects_accessed:
            # Every upstream entry was dropped (missing objectName). Falling back
            # to sqlglot is safer than emitting a PreparsedQuery with upstreams=[]
            # — same-fingerprint rows would overwrite previously-correct lineage
            # in SqlParsingAggregator's query map.
            self.structured_reporter.warning(
                "All direct_objects_accessed entries had missing objectName; "
                "falling back to SQL-based lineage",
                context=f"query_id={res['query_id']}, "
                f"num_objects={len(direct_objects_accessed)}, "
                f"n_missing={direct_cls.n_missing_name}",
            )
            yield ObservedQuery(
                query=query_text,
                session_id=res["session_id"],
                timestamp=timestamp,
                user=user,
                default_db=res["default_db"],
                default_schema=res["default_schema"],
                usage_multiplier=res["query_count"],
                query_hash=get_query_fingerprint(
                    query_text, self.identifiers.platform, fast=True
                ),
                extra_info=extra_info,
                source_query_id=res["query_id"],
            )
            return

        targets = self._build_downstream_targets(
            objects_modified,
            res["query_secondary_fingerprint"],
            is_multi_target,
            query_id=res["query_id"],
        )

        if self._should_fallback_downstream_targets(
            objects_modified,
            targets,
            is_multi_target,
            query_id=res["query_id"],
        ):
            yield ObservedQuery(
                query=query_text,
                session_id=res["session_id"],
                timestamp=timestamp,
                user=user,
                default_db=res["default_db"],
                default_schema=res["default_schema"],
                usage_multiplier=res["query_count"],
                query_hash=get_query_fingerprint(
                    query_text, self.identifiers.platform, fast=True
                ),
                extra_info=extra_info,
                source_query_id=res["query_id"],
            )
            return

        if stream_clean:
            self.report.num_stream_queries_clean_fast_path += 1
            logger.debug(
                "Stream query preserved on PreparsedQuery path: "
                "query_id=%s, query_type=%s, cll_sources=%d, downstreams=%s",
                res["query_id"],
                snowflake_query_type,
                sum(
                    len(col.upstreams)
                    for target in targets
                    for col in target.column_lineage or []
                ),
                [target.downstream for target in targets if target.downstream],
            )

        for i, target in enumerate(targets):
            # Only the first entry carries query_count; subsequent entries get 0
            # to avoid double-counting upstream reads when multiple targets are yielded.
            entry_query_count = res["query_count"] if i == 0 else 0

            yield PreparsedQuery(
                # Use DataHub's own fingerprint instead of Snowflake's opaque
                # QUERY_SECONDARY_FINGERPRINT. fast=True uses regex-based
                # normalization instead of full sqlglot parsing.
                query_id=self._get_write_query_id(
                    query_text,
                    upstreams=upstreams,
                    downstream=target.downstream,
                    secondary_id=target.secondary_id,
                ),
                query_text=query_text,
                upstreams=list(upstreams),
                downstream=target.downstream,
                column_lineage=target.column_lineage,
                column_usage=dict(column_usage),
                inferred_schema=None,
                confidence_score=1.0,
                query_count=entry_query_count,
                user=user,
                timestamp=timestamp,
                session_id=res["session_id"],
                query_type=query_type,
                extra_info=extra_info,
            )

    def _get_write_query_id(
        self,
        query_text: str,
        upstreams: Iterable[UrnStr],
        downstream: Optional[UrnStr],
        secondary_id: Optional[str] = None,
    ) -> str:
        """Fingerprint of a query, made specific to its tables when the text is not.

        The aggregator keeps one lineage per fingerprint, but fingerprinting blanks out
        string literals. Writes through IDENTIFIER('...') to different tables would
        share one id, and the last one's upstreams would replace the others'.
        """
        if downstream and _IDENTIFIER_FUNCTION_RE.search(query_text):
            secondary_id = "|".join(
                [secondary_id or "", downstream, *sorted(set(upstreams))]
            )
        return get_query_fingerprint(
            query_text,
            self.identifiers.platform,
            fast=True,
            secondary_id=secondary_id,
        )

    def _build_downstream_targets(
        self,
        objects_modified: List[Dict[str, Any]],
        query_secondary_fingerprint: Optional[str],
        is_multi_target: bool,
        query_id: str,
    ) -> List[_DownstreamTarget]:
        """Build one _DownstreamTarget per modified object in an audit log row.

        For multi-target INSERTs (INSERT ALL / INSERT FIRST) this returns N entries;
        for normal queries it returns one. Each object is isolated so a bad entry
        doesn't discard siblings. For queries with no objects_modified (e.g. SELECT
        statements), returns a single entry with downstream=None to preserve
        upstream usage tracking. If all objects fail to process (e.g. malformed
        audit log entries), returns an empty list; the caller falls back to
        SQL-based lineage.
        """
        targets: List[_DownstreamTarget] = []

        if not objects_modified:
            targets.append(
                _DownstreamTarget(
                    downstream=None,
                    column_lineage=None,
                    secondary_id=query_secondary_fingerprint,
                )
            )
        else:
            for obj in objects_modified:
                try:
                    object_name = obj["objectName"]
                    obj_downstream = self.identifiers.gen_dataset_urn(
                        self.identifiers.get_dataset_identifier_from_qualified_name(
                            object_name
                        )
                    )
                except (KeyError, TypeError, ValueError) as e:
                    self.structured_reporter.warning(
                        "Failed to process downstream object",
                        context=f"query_id={query_id}, "
                        f"object={obj.get('objectName') or '<unknown>'}",
                        exc=e,
                    )
                    continue

                # Multi-target INSERTs need a unique query_id per downstream table
                # so SqlParsingAggregator treats each as a distinct lineage entry.
                secondary_id = query_secondary_fingerprint
                if is_multi_target:
                    secondary_id = f"{secondary_id or ''}_{object_name}"

                column_lineage, has_unusable_column_lineage = (
                    self._build_downstream_column_lineage(
                        obj.get("columns"),
                        obj_downstream,
                        context=f"query_id={query_id}, object={object_name}",
                    )
                )
                targets.append(
                    _DownstreamTarget(
                        downstream=obj_downstream,
                        column_lineage=column_lineage,
                        secondary_id=secondary_id,
                        has_unusable_column_lineage=has_unusable_column_lineage,
                    )
                )

        return targets

    def _should_fallback_downstream_targets(
        self,
        objects_modified: List[Dict[str, Any]],
        targets: List[_DownstreamTarget],
        is_multi_target: bool,
        query_id: str,
    ) -> bool:
        if objects_modified and not targets:
            self.structured_reporter.warning(
                "All downstream objects failed; falling back to SQL-based lineage",
                context=f"query_id={query_id}, num_objects={len(objects_modified)}",
            )
            return True
        return (
            not is_multi_target
            and len(targets) == 1
            and targets[0].has_unusable_column_lineage
            and not any(col.upstreams for col in targets[0].column_lineage or [])
        )

    def _build_downstream_column_lineage(
        self, columns: Any, downstream: UrnStr, context: str
    ) -> Tuple[List[ColumnLineageInfo], bool]:
        if not isinstance(columns, list):
            self.structured_reporter.warning(
                "Invalid downstream columns in audit log", context=context
            )
            return [], True

        lineage: List[ColumnLineageInfo] = []
        has_unusable_column_lineage = False
        for i, modified_column in enumerate(columns):
            try:
                if not isinstance(modified_column, dict):
                    raise TypeError("Expected a column object")
                column_name = modified_column["columnName"]
                if not isinstance(column_name, str) or not column_name.strip():
                    raise ValueError("Expected a non-empty column name")
                sources = modified_column.get("directSources")
                if sources is None:
                    has_unusable_column_lineage = True
                    continue
                if not isinstance(sources, list):
                    raise TypeError("Expected a list of direct sources")
                lineage.append(
                    ColumnLineageInfo(
                        downstream=DownstreamColumnRef(
                            table=downstream,
                            column=self.identifiers.snowflake_column_identifier(
                                column_name
                            ),
                        ),
                        upstreams=[
                            ColumnRef(
                                table=self.identifiers.gen_dataset_urn(
                                    self.identifiers.get_dataset_identifier_from_qualified_name(
                                        upstream["objectName"]
                                    )
                                ),
                                column=self.identifiers.snowflake_column_identifier(
                                    upstream["columnName"]
                                ),
                            )
                            for upstream in sources
                            if upstream["objectDomain"]
                            in SnowflakeQuery.ACCESS_HISTORY_TABLE_VIEW_DOMAINS
                        ],
                    )
                )
            except (AttributeError, KeyError, TypeError, ValueError) as e:
                has_unusable_column_lineage = True
                self.structured_reporter.warning(
                    "Failed to process downstream column",
                    context=f"{context}, column_index={i}",
                    exc=e,
                )
        return lineage, has_unusable_column_lineage

    @staticmethod
    def _get_ddl_property(properties: dict, key: str) -> str:
        """Extract a property value from object_modified_by_ddl properties,
        handling both pre-2026_01 BCR ({"key": {"value": "..."}}) and
        post-2026_01 BCR ({"key": "..."}) formats.

        Callers must ensure properties[key] exists and is truthy before calling."""
        val = properties[key]
        if isinstance(val, dict):
            return val["value"]
        return val

    def parse_ddl_query(
        self,
        query: str,
        session_id: str,
        timestamp: datetime,
        object_modified_by_ddl: object,
        query_type: str,
    ) -> Optional[Union[TableRename, TableSwap]]:
        if not isinstance(object_modified_by_ddl, dict):
            self.report.num_ddl_queries_dropped += 1
            return None
        if (
            object_modified_by_ddl["operationType"] == "ALTER"
            and query_type == "RENAME_TABLE"
            and object_modified_by_ddl["properties"].get("objectName")
        ):
            original_un = self.identifiers.gen_dataset_urn(
                self.identifiers.get_dataset_identifier_from_qualified_name(
                    object_modified_by_ddl["objectName"]
                )
            )

            new_urn = self.identifiers.gen_dataset_urn(
                self.identifiers.get_dataset_identifier_from_qualified_name(
                    self._get_ddl_property(
                        object_modified_by_ddl["properties"], "objectName"
                    )
                )
            )
            return TableRename(
                original_un,
                new_urn,
                query,
                session_id,
                timestamp,
                query_id=self._get_write_query_id(
                    query, upstreams=[original_un], downstream=new_urn
                )
                if _IDENTIFIER_FUNCTION_RE.search(query)
                else None,
            )
        elif object_modified_by_ddl[
            "operationType"
        ] == "ALTER" and object_modified_by_ddl["properties"].get("swapTargetName"):
            urn1 = self.identifiers.gen_dataset_urn(
                self.identifiers.get_dataset_identifier_from_qualified_name(
                    object_modified_by_ddl["objectName"]
                )
            )

            urn2 = self.identifiers.gen_dataset_urn(
                self.identifiers.get_dataset_identifier_from_qualified_name(
                    self._get_ddl_property(
                        object_modified_by_ddl["properties"], "swapTargetName"
                    )
                )
            )

            return TableSwap(urn1, urn2, query, session_id, timestamp)
        else:
            self.report.num_ddl_queries_dropped += 1
            return None

    def close(self) -> None:
        self._exit_stack.close()


@support_status(SupportStatus.GA)
@config_class(SnowflakeQueriesSourceConfig)
@capability(SourceCapability.PLATFORM_INSTANCE, "Enabled by default")
class SnowflakeQueriesSource(Source):
    def __init__(self, ctx: PipelineContext, config: SnowflakeQueriesSourceConfig):
        self.ctx = ctx
        self.config = config
        self.report = SnowflakeQueriesSourceReport()

        self.filters = SnowflakeFilter(
            filter_config=self.config,
            structured_reporter=self.report,
        )
        self.identifiers = SnowflakeIdentifierBuilder(
            identifier_config=self.config,
            structured_reporter=self.report,
        )

        self.connection = self.config.connection.get_connection()

        self.queries_extractor = SnowflakeQueriesExtractor(
            connection=self.connection,
            config=self.config,
            structured_report=self.report,
            filters=self.filters,
            identifiers=self.identifiers,
            graph=self.ctx.graph,
        )
        self.report.queries_extractor = self.queries_extractor.report

    @classmethod
    def create(cls, config_dict: dict, ctx: PipelineContext) -> Self:
        config = SnowflakeQueriesSourceConfig.model_validate(config_dict)
        return cls(ctx, config)

    def get_workunits_internal(self) -> Iterable[MetadataWorkUnit]:
        self.report.window = self.config.window

        # TODO: Disable auto status processor?
        return self.queries_extractor.get_workunits_internal()

    def get_report(self) -> SnowflakeQueriesSourceReport:
        return self.report

    def close(self) -> None:
        self.connection.close()
        self.queries_extractor.close()
        super().close()


class QueryLogQueryBuilder:
    def __init__(
        self,
        start_time: datetime,
        end_time: datetime,
        bucket_duration: BucketDuration,
        deny_usernames: Optional[List[str]] = None,
        allow_usernames: Optional[List[str]] = None,
        max_tables_per_query: int = 20,
        dedup_strategy: QueryDedupStrategyType = QueryDedupStrategyType.STANDARD,
        database_pattern: Optional[AllowDenyPattern] = None,
        additional_database_names: Optional[List[str]] = None,
    ):
        self.start_time = start_time
        self.end_time = end_time
        self.start_time_millis = int(start_time.timestamp() * 1000)
        self.end_time_millis = int(end_time.timestamp() * 1000)
        self.max_tables_per_query = max_tables_per_query
        self.dedup_strategy = dedup_strategy

        self.users_filter = self._build_user_filter(deny_usernames, allow_usernames)

        self.access_history_database_filter = (
            self._build_access_history_database_filter_condition(
                database_pattern, additional_database_names
            )
        )

        self.time_bucket_size = bucket_duration.value
        assert self.time_bucket_size in ("HOUR", "DAY", "MONTH")

    def _build_user_filter(
        self,
        deny_usernames: Optional[List[str]] = None,
        allow_usernames: Optional[List[str]] = None,
    ) -> str:
        """
        Build user filter SQL condition based on deny and allow username patterns.

        Args:
            deny_usernames: List of username patterns to exclude (SQL LIKE patterns)
            allow_usernames: List of username patterns to include (SQL LIKE patterns)

        Returns:
            SQL WHERE condition string for filtering users
        """
        user_filters = []

        if deny_usernames:
            deny_conditions = []
            for pattern in deny_usernames:
                # Escape single quotes for SQL safety
                escaped_pattern = pattern.replace("'", "''")
                deny_conditions.append(f"user_name NOT ILIKE '{escaped_pattern}'")
            if deny_conditions:
                user_filters.append(f"({' AND '.join(deny_conditions)})")

        if allow_usernames:
            allow_conditions = []
            for pattern in allow_usernames:
                # Escape single quotes for SQL safety
                escaped_pattern = pattern.replace("'", "''")
                allow_conditions.append(f"user_name ILIKE '{escaped_pattern}'")
            if allow_conditions:
                user_filters.append(f"({' OR '.join(allow_conditions)})")

        return " AND ".join(user_filters) if user_filters else "TRUE"

    def _build_access_history_database_filter_condition(
        self,
        database_pattern: Optional[AllowDenyPattern],
        additional_database_names: Optional[List[str]] = None,
    ) -> str:
        """
        Build a SQL WHERE condition for database filtering in access_history based on AllowDenyPattern.

        IMPORTANT: This function handles the fundamental difference between DML and DDL operations in Snowflake's
        access_history table:

        - DML Operations (SELECT, INSERT, UPDATE, DELETE, etc.): Store accessed/modified objects in the
          `direct_objects_accessed` and `objects_modified` arrays
        - DDL Operations (CREATE, ALTER, DROP, RENAME, etc.): Store modified objects in the
          `object_modified_by_ddl` field (single object, not an array)

        Without checking `object_modified_by_ddl`, DDL operations like "ALTER TABLE person_info RENAME TO person_info_final"
        would be incorrectly filtered out because they don't populate the DML arrays, causing missing lineage
        and operational metadata.

        Filtering Logic:
        A query is included if it matches:
        - Any database name in additional_database_names (exact match), OR
        - Any database pattern in database_pattern.allow AND NOT any pattern in database_pattern.deny

        Args:
            database_pattern: The AllowDenyPattern configuration for database filtering
            additional_database_names: Additional database names to always include (no pattern matching)

        Returns:
            A SQL WHERE condition string, or "TRUE" if no filtering should be applied
        """
        if not database_pattern and not additional_database_names:
            return "TRUE"

        # Build the database filter conditions
        # Logic: Allow if (matches additional_database_names_allowlist) OR (matches database_pattern.allow AND NOT matches database_pattern.deny)
        # Note: Using UPPER() + RLIKE for case-insensitive matching is more performant than REGEXP_LIKE with 'i' flag

        # Build additional database names condition (exact matches) - these always get included
        additional_db_condition = None
        if additional_database_names:
            additional_db_conditions = []
            for db_name in additional_database_names:
                # Escape single quotes
                escaped_db_name = db_name.replace("'", "''")
                additional_db_conditions.append(
                    f"SPLIT_PART(UPPER(o:objectName), '.', 1) = '{escaped_db_name.upper()}'"
                )
            if additional_db_conditions:
                additional_db_condition = " OR ".join(additional_db_conditions)

        # Build database pattern condition (allow AND NOT deny)
        database_pattern_condition = None
        if database_pattern:
            allow_patterns = database_pattern.allow
            deny_patterns = database_pattern.deny

            pattern_parts = []

            # Add allow patterns (if not the default "allow all")
            if allow_patterns and allow_patterns != [".*"]:
                allow_conditions = []
                for pattern in allow_patterns:
                    # Escape single quotes that might be present in the regex pattern
                    escaped_pattern = pattern.replace("'", "''")
                    allow_conditions.append(
                        f"SPLIT_PART(UPPER(o:objectName), '.', 1) RLIKE '{escaped_pattern}'"
                    )
                if allow_conditions:
                    pattern_parts.append(
                        allow_conditions[0]
                        if len(allow_conditions) == 1
                        else f"({' OR '.join(allow_conditions)})"
                    )

            # Add deny patterns
            if deny_patterns:
                deny_conditions = []
                for pattern in deny_patterns:
                    # Escape single quotes that might be present in the regex pattern
                    escaped_pattern = pattern.replace("'", "''")
                    deny_conditions.append(
                        f"SPLIT_PART(UPPER(o:objectName), '.', 1) NOT RLIKE '{escaped_pattern}'"
                    )
                if deny_conditions:
                    pattern_parts.append(
                        deny_conditions[0]
                        if len(deny_conditions) == 1
                        else f"({' AND '.join(deny_conditions)})"
                    )

            if pattern_parts:
                database_pattern_condition = " AND ".join(pattern_parts)

        # Combine conditions: additional_database_names OR database_pattern
        filter_conditions = []
        if additional_db_condition:
            filter_conditions.append(
                f"({additional_db_condition})"
                if len(additional_db_condition.split(" OR ")) > 1
                else additional_db_condition
            )
        if database_pattern_condition:
            filter_conditions.append(
                f"({database_pattern_condition})"
                if len(database_pattern_condition.split(" AND ")) > 1
                else database_pattern_condition
            )

        if filter_conditions:
            database_filter_condition = (
                filter_conditions[0]
                if len(filter_conditions) == 1
                else " OR ".join(filter_conditions)
            )

            # Build a condition that checks if any objects in the arrays match the database pattern
            # This implements "at least one" matching behavior: queries are allowed if they touch
            # at least one database that matches the pattern, even if they also touch other databases
            # Use ARRAY_SIZE with FILTER which is more compatible with Snowflake
            direct_objects_condition = f"ARRAY_SIZE(FILTER(direct_objects_accessed, o -> {database_filter_condition})) > 0"
            objects_modified_condition = f"ARRAY_SIZE(FILTER(objects_modified, o -> {database_filter_condition})) > 0"

            # CRITICAL: Handle DDL operations by checking object_modified_by_ddl field
            # DDL operations like ALTER TABLE RENAME store their data here instead of in the arrays
            # We need to adapt the filter condition for a single object rather than an array
            ddl_filter_condition = database_filter_condition.replace(
                "o:objectName", "object_modified_by_ddl:objectName"
            )
            object_modified_by_ddl_condition = f"({ddl_filter_condition})"

            return f"({direct_objects_condition} OR {objects_modified_condition} OR {object_modified_by_ddl_condition})"
        else:
            return "TRUE"

    def _query_fingerprinted_queries(self):
        if self.dedup_strategy == QueryDedupStrategyType.STANDARD:
            secondary_fingerprint_sql = """
    CASE 
        WHEN CONTAINS(query_history.query_text, '-- Hex query metadata:')
        -- Extract project id and hash it
        THEN CAST(HASH(
            REGEXP_SUBSTR(query_history.query_text, '"project_id"\\\\s*:\\\\s*"([^"]+)"', 1, 1, 'e', 1),
            REGEXP_SUBSTR(query_history.query_text, '"context"\\\\s*:\\\\s*"([^"]+)"', 1, 1, 'e', 1)
        ) AS VARCHAR)
        ELSE NULL 
    END"""
        elif self.dedup_strategy == QueryDedupStrategyType.NONE:
            secondary_fingerprint_sql = "NULL"
        else:
            raise NotImplementedError(
                f"Strategy {self.dedup_strategy} is not implemented by the QueryLogQueryBuilder"
            )
        return f"""
SELECT *,
    -- TODO: Generate better fingerprints for each query by pushing down regex logic.
    query_history.query_parameterized_hash as query_fingerprint,
    -- Optional and additional hash to be used for query deduplication and final query identity
    {secondary_fingerprint_sql} as query_secondary_fingerprint
FROM
    snowflake.account_usage.query_history
WHERE
    query_history.start_time >= to_timestamp_ltz({self.start_time_millis}, 3) -- {self.start_time.isoformat()}
    AND query_history.start_time < to_timestamp_ltz({self.end_time_millis}, 3) -- {self.end_time.isoformat()}
    AND execution_status = 'SUCCESS'
    AND {self.users_filter}"""

    def _query_deduplicated_queries(self):
        if self.dedup_strategy == QueryDedupStrategyType.STANDARD:
            return f"""
SELECT
    *,
    DATE_TRUNC(
        {self.time_bucket_size},
        CONVERT_TIMEZONE('UTC', start_time)
    ) AS bucket_start_time,
    COUNT(*) OVER (PARTITION BY bucket_start_time, query_fingerprint, query_secondary_fingerprint) AS query_count,
FROM
    fingerprinted_queries
QUALIFY
    ROW_NUMBER() OVER (PARTITION BY bucket_start_time, query_fingerprint, query_secondary_fingerprint ORDER BY start_time DESC) = 1"""
        elif self.dedup_strategy == QueryDedupStrategyType.NONE:
            return f"""
SELECT
    *,
    DATE_TRUNC(
        {self.time_bucket_size},
        CONVERT_TIMEZONE('UTC', start_time)
    ) AS bucket_start_time,
    1 AS query_count,
FROM
            fingerprinted_queries"""
        else:
            raise NotImplementedError(
                f"Strategy {self.dedup_strategy} is not implemented by the QueryLogQueryBuilder"
            )

    def build_enriched_query_log_query(self) -> str:
        return f"""\
WITH
fingerprinted_queries as (
{self._query_fingerprinted_queries()}
)
, deduplicated_queries as (
{self._query_deduplicated_queries()}
)
, raw_access_history AS (
    SELECT
        query_id,
        root_query_id,
        query_start_time,
        user_name,
        direct_objects_accessed,
        objects_modified,
        object_modified_by_ddl
    FROM
        snowflake.account_usage.access_history
    WHERE
        query_start_time >= to_timestamp_ltz({self.start_time_millis}, 3) -- {self.start_time.isoformat()}
        AND query_start_time < to_timestamp_ltz({self.end_time_millis}, 3) -- {self.end_time.isoformat()}
        AND {self.users_filter}
        AND query_id IN (
            SELECT query_id FROM deduplicated_queries
        )
        AND {self.access_history_database_filter}
)
, filtered_access_history AS (
    -- TODO: Add table filter clause.
    SELECT
        query_id,
        root_query_id,
        query_start_time,
        ARRAY_SLICE(
            FILTER(direct_objects_accessed, o -> o:objectDomain IN {SnowflakeQuery.ACCESS_HISTORY_TABLE_VIEW_DOMAINS_FILTER}),
            0, {self.max_tables_per_query}
        ) as direct_objects_accessed,
        -- TODO: Drop the columns.baseSources subfield.
        FILTER(objects_modified, o -> o:objectDomain IN {SnowflakeQuery.ACCESS_HISTORY_TABLE_VIEW_DOMAINS_FILTER}) as objects_modified,
        case when object_modified_by_ddl:objectDomain IN {SnowflakeQuery.ACCESS_HISTORY_TABLE_VIEW_DOMAINS_FILTER} then object_modified_by_ddl else null end as object_modified_by_ddl
    FROM raw_access_history
    WHERE ( array_size(direct_objects_accessed) > 0 or array_size(objects_modified) > 0 or object_modified_by_ddl is not null )
)
, query_access_history AS (
    SELECT
        q.bucket_start_time,
        q.query_id,
        q.query_fingerprint,
        q.query_secondary_fingerprint,
        q.query_count,
        q.session_id AS "SESSION_ID",
        q.start_time AS "QUERY_START_TIME",
        q.total_elapsed_time AS "QUERY_DURATION",
        q.query_text AS "QUERY_TEXT",
        q.query_type AS "QUERY_TYPE",
        q.database_name as "DEFAULT_DB",
        q.schema_name as "DEFAULT_SCHEMA",
        q.rows_inserted AS "ROWS_INSERTED",
        q.rows_updated AS "ROWS_UPDATED",
        q.rows_deleted AS "ROWS_DELETED",
        q.user_name AS "USER_NAME",
        q.role_name AS "ROLE_NAME",
        a.root_query_id,
        a.direct_objects_accessed,
        a.objects_modified,
        a.object_modified_by_ddl
    FROM deduplicated_queries q
    JOIN filtered_access_history a USING (query_id)
)
SELECT * FROM query_access_history
-- Our query aggregator expects the queries to be added in chronological order.
-- It's easier for us to push down the sorting to Snowflake/SQL instead of doing it in Python.
ORDER BY QUERY_START_TIME ASC
"""


SNOWFLAKE_QUERY_TYPE_MAPPING = {
    "INSERT": QueryType.INSERT,
    "UPDATE": QueryType.UPDATE,
    "DELETE": QueryType.DELETE,
    "CREATE": QueryType.CREATE_OTHER,
    "CREATE_TABLE": QueryType.CREATE_DDL,
    "CREATE_VIEW": QueryType.CREATE_VIEW,
    "CREATE_TABLE_AS_SELECT": QueryType.CREATE_TABLE_AS_SELECT,
    "MERGE": QueryType.MERGE,
    "COPY": QueryType.INSERT,
    "TRUNCATE_TABLE": QueryType.UNKNOWN,
}
