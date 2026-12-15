import collections
import dataclasses
import json
import logging
import re
from datetime import datetime, timezone
from email.utils import parseaddr
from typing import Any, Dict, Iterable, List, Mapping, Optional

from dateutil import parser
from pydantic import PositiveInt, field_validator, model_validator
from pydantic.fields import Field
from pydantic.main import BaseModel
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

import datahub.emitter.mce_builder as builder
from datahub.configuration.common import AllowDenyPattern
from datahub.configuration.time_window_config import get_time_bucket
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.decorators import (
    SourceCapability,
    SupportStatus,
    capability,
    config_class,
    platform_name,
    support_status,
)
from datahub.ingestion.api.incremental_lineage_helper import (
    convert_upstream_lineage_to_patch,
)
from datahub.ingestion.api.source import Source, SourceReport
from datahub.ingestion.api.source_helpers import auto_workunit
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.sql.trino import TrinoConfig
from datahub.ingestion.source.usage.usage_common import (
    BaseUsageConfig,
    GenericAggregatedDataset,
    default_user_urn_builder,
)
from datahub.metadata.schema_classes import UpstreamLineageClass
from datahub.metadata.urns import CorpUserUrn
from datahub.sql_parsing.schema_resolver import SchemaResolver
from datahub.sql_parsing.sql_parsing_aggregator import (
    ObservedQuery,
    SqlAggregatorReport,
    SqlParsingAggregator,
)

logger = logging.getLogger(__name__)

trino_datetime_format = "%Y-%m-%d %H:%M:%S.%f %Z"

# Querying the Starburst Enterprise completed_queries table, written by the backend
# service (formerly the query logger).
# https://docs.starburst.io/latest/admin/backend-service.html
trino_usage_sql_comment = """
SELECT DISTINCT usr,
        query,
        "catalog",
        "schema",
        query_type,
        accessed_metadata,
        create_time,
        end_time
FROM {audit_catalog}.{audit_schema}.completed_queries
WHERE 1 = 1
AND query_type  = 'SELECT'
AND create_time >= timestamp '{start_time}'
AND end_time < timestamp '{end_time}'
AND query_state  = 'FINISHED'
ORDER BY end_time desc
""".strip()

# Every statement of the query history window, fed to the SqlParsingAggregator for
# Query entities, query-derived lineage and query usage. catalog and schema are the
# session defaults that unqualified table names resolve against. The window is on
# end_time alone, so a statement that runs across a window boundary is read exactly
# once, by the run whose window holds its end.
# Security: catalog/schema are validated identifiers (STARBURST_IDENTIFIER_PATTERN),
# query types are checked against STARBURST_QUERY_TYPES, times are rendered by
# strftime and the limit is a validated positive int, so nothing user-supplied reaches
# the SQL unchecked.
STARBURST_QUERY_HISTORY_SQL = """
SELECT query_id,
        query,
        usr,
        "catalog",
        "schema",
        query_type,
        end_time
FROM "{query_log_catalog}"."{query_log_schema}".completed_queries
WHERE query_state = 'FINISHED'
AND query_type IN ({query_types})
AND end_time >= timestamp '{start_time}'
AND end_time < timestamp '{end_time}'
""".strip()

# Values of completed_queries.query_type: the queryType values of resource group
# selectors. https://docs.starburst.io/latest/admin/resource-groups.html
STARBURST_QUERY_TYPES = frozenset(
    {
        "SELECT",
        "EXPLAIN",
        "DESCRIBE",
        "INSERT",
        "UPDATE",
        "MERGE",
        "DELETE",
        "ANALYZE",
        "DATA_DEFINITION",
        "ALTER_TABLE_EXECUTE",
    }
)
# INSERT also covers CREATE TABLE AS SELECT and REFRESH MATERIALIZED VIEW.
DEFAULT_QUERY_HISTORY_QUERY_TYPES = ["SELECT", "INSERT", "MERGE", "UPDATE", "DELETE"]

# Catalog and schema names are interpolated into the SQL as quoted identifiers, which
# cannot be bound as query parameters; restricting them to these characters is what
# prevents SQL injection through those config values.
STARBURST_IDENTIFIER_PATTERN = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9_-]*$")

TrinoTableRef = str


@dataclasses.dataclass(frozen=True)
class StarburstQueryHistoryRow:
    query_id: Optional[str]
    query: Optional[str]
    usr: Optional[str]
    catalog: Optional[str]
    schema_name: Optional[str]
    end_time: Optional[datetime]

    @classmethod
    def from_mapping(cls, row: Mapping[str, Any]) -> "StarburstQueryHistoryRow":
        query_id = row.get("query_id")
        return cls(
            query_id=str(query_id) if query_id else None,
            query=_strip_or_none(row.get("query")),
            usr=_strip_or_none(row.get("usr")),
            catalog=_strip_or_none(row.get("catalog")),
            schema_name=_strip_or_none(row.get("schema")),
            end_time=_to_utc_datetime(row.get("end_time")),
        )


def _strip_or_none(value: Any) -> Optional[str]:
    if isinstance(value, str) and value.strip():
        return value.strip()
    return None


def _to_utc_datetime(value: Any) -> Optional[datetime]:
    if isinstance(value, str):
        value = parser.parse(value)
    if not isinstance(value, datetime):
        return None
    # A naive value from the backend database is a UTC instant; tag it rather than
    # astimezone(), which would read it as the host's local time.
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


AggregatedDataset = GenericAggregatedDataset[TrinoTableRef]


class TrinoConnectorInfo(BaseModel):
    partitionIds: List[str]
    truncated: Optional[bool] = None


class TrinoAccessedMetadata(BaseModel):
    catalog_name: Optional[str] = Field(None, alias="catalogName")
    schema_name: Optional[str] = Field(None, alias="schema")
    table: Optional[str] = None
    columns: List[str]
    connector_info: Optional[TrinoConnectorInfo] = Field(None, alias="connectorInfo")


class TrinoJoinedAccessEvent(BaseModel):
    usr: Optional[str] = None
    query: Optional[str] = None
    catalog: Optional[str] = None
    schema_name: Optional[str] = Field(None, alias="schema")
    query_type: Optional[str] = None
    table: Optional[str] = None
    accessed_metadata: List[TrinoAccessedMetadata]
    starttime: datetime = Field(alias="create_time")
    endtime: Optional[datetime] = Field(None, alias="end_time")


class EnvBasedSourceBaseConfig:
    pass


class TrinoUsageConfig(TrinoConfig, BaseUsageConfig, EnvBasedSourceBaseConfig):
    email_domain: str = Field(
        description="The email domain which will be appended to the users "
    )
    audit_catalog: str = Field(
        description="The catalog name where the audit table can be found "
    )
    audit_schema: str = Field(
        description="The schema name where the audit table can be found"
    )
    options: dict = Field(default={}, description="")
    database: str = Field(description="The name of the catalog from getting the usage")

    include_query_history: bool = Field(
        default=False,
        description="Read the query history from the Starburst Enterprise "
        "completed_queries table and emit Query entities, query usage statistics and, "
        "with include_query_lineage, lineage from INSERT, CREATE TABLE AS and MERGE "
        "statements. Dataset usage statistics keep coming from the existing usage "
        "extraction, so enabling this does not double-count usage.",
    )
    query_log_catalog: Optional[str] = Field(
        default=None,
        description="The catalog that exposes the Starburst backend service database "
        "holding the completed_queries table. Defaults to audit_catalog.",
    )
    query_log_schema: Optional[str] = Field(
        default=None,
        description="The schema of the completed_queries table in query_log_catalog. "
        "Defaults to audit_schema.",
    )
    query_history_query_types: List[str] = Field(
        default=DEFAULT_QUERY_HISTORY_QUERY_TYPES,
        description="The completed_queries.query_type values to read when "
        "include_query_history is enabled. INSERT also covers CREATE TABLE AS SELECT. "
        f"Allowed values: {', '.join(sorted(STARBURST_QUERY_TYPES))}.",
    )
    query_history_catalog_pattern: Optional[AllowDenyPattern] = Field(
        default=None,
        description="Regex patterns for the catalogs whose tables the query history "
        "covers. A query is kept when it reads or writes at least one table of an "
        "allowed catalog. When unset, only the catalog set in database is allowed.",
    )
    include_query_lineage: bool = Field(
        default=True,
        description="When include_query_history is enabled, emit table and column "
        "lineage parsed from INSERT, CREATE TABLE AS and MERGE statements.",
    )
    include_operations: bool = Field(
        default=False,
        description="When include_query_history is enabled, emit operation aspects "
        "for the tables that statements write to.",
    )
    max_query_history_rows: Optional[PositiveInt] = Field(
        default=None,
        description="The maximum number of completed_queries rows to read, newest "
        "first. When unset, every row in the time window is read.",
    )

    @field_validator("query_history_query_types", mode="after")
    @classmethod
    def validate_query_history_query_types(cls, v: List[str]) -> List[str]:
        query_types = [query_type.strip().upper() for query_type in v]
        if not query_types:
            raise ValueError("query_history_query_types must not be empty")
        unknown = sorted(set(query_types) - STARBURST_QUERY_TYPES)
        if unknown:
            raise ValueError(
                f"Unknown query_history_query_types {unknown}; allowed values are "
                f"{sorted(STARBURST_QUERY_TYPES)}"
            )
        return query_types

    @model_validator(mode="after")
    def validate_query_log_location(self) -> "TrinoUsageConfig":
        # Only checked when the feature is on, so existing recipes are untouched.
        if self.include_query_history:
            for field_name, value in (
                ("query_log_catalog", self.get_query_log_catalog()),
                ("query_log_schema", self.get_query_log_schema()),
            ):
                if not STARBURST_IDENTIFIER_PATTERN.fullmatch(value):
                    raise ValueError(
                        f"{field_name} {value!r} must contain only letters, digits, "
                        "underscores and hyphens"
                    )
        return self

    def get_query_log_catalog(self) -> str:
        return self.query_log_catalog or self.audit_catalog

    def get_query_log_schema(self) -> str:
        return self.query_log_schema or self.audit_schema

    @classmethod
    def probe_provider_class(cls) -> Optional[type]:
        # A usage-only source: it ingests query history, which the inherited
        # SQL provider doesn't list. Probe the `trino` source instead.
        return None

    def get_sql_alchemy_url(
        self, uri_opts: Optional[Dict[str, Any]] = None, database: Optional[str] = None
    ) -> str:
        return super().get_sql_alchemy_url(uri_opts=uri_opts, database=database)


@dataclasses.dataclass
class TrinoUsageReport(SourceReport):
    num_joined_access_events_skipped: int = 0
    num_query_history_rows: int = 0
    num_query_history_rows_skipped_no_query: int = 0
    num_query_history_rows_skipped_no_user: int = 0
    num_query_history_rows_skipped_user_filter: int = 0
    sql_aggregator: Optional[SqlAggregatorReport] = None


@platform_name("Trino", id="trino")
@config_class(TrinoUsageConfig)
@support_status(SupportStatus.GA)
@capability(SourceCapability.USAGE_STATS, "Enabled by default to get usage stats")
@capability(SourceCapability.PLATFORM_INSTANCE, "Enabled by default")
@capability(
    SourceCapability.LINEAGE_COARSE,
    "Optionally enabled via `include_query_history` (from INSERT, CREATE TABLE AS and MERGE statements)",
)
@capability(
    SourceCapability.LINEAGE_FINE,
    "Optionally enabled via `include_query_history`",
)
class TrinoUsageSource(Source):
    """
    Source that extracts usage statistics, and optionally query history, from the
    Starburst Enterprise backend service (formerly query logger) tables.

    Implementation notes:
    - Queries the completed_queries table through a catalog over the backend database
    - Parses accessed_metadata JSON to extract table and column access
    - Aggregates usage by time bucket using BaseUsageConfig
    - Only processes SELECT queries with FINISHED state for dataset usage
    - With include_query_history, feeds FINISHED statements of the configured query
      types into a SqlParsingAggregator for Query entities, query usage and lineage
    """

    config: TrinoUsageConfig
    report: TrinoUsageReport

    def __init__(self, ctx: PipelineContext, config: TrinoUsageConfig) -> None:
        super().__init__(ctx)
        self.config = config
        self.report = TrinoUsageReport()
        self.aggregator: Optional[SqlParsingAggregator] = None
        self.schema_resolver: Optional[SchemaResolver] = None
        if self.config.include_query_history:
            # keep_platform_instance_case: the trino source and the usage path keep
            # the platform instance's case in dataset URNs; only the table name is
            # lowercased.
            self.schema_resolver = SchemaResolver(
                platform="trino",
                platform_instance=self.config.platform_instance,
                env=self.config.env,
                graph=ctx.graph,
                keep_platform_instance_case=True,
            )
            self.aggregator = SqlParsingAggregator(
                platform="trino",
                platform_instance=self.config.platform_instance,
                env=self.config.env,
                schema_resolver=self.schema_resolver,
                graph=ctx.graph,
                eager_graph_load=False,
                generate_lineage=self.config.include_query_lineage,
                generate_queries=True,
                # Dataset usage statistics come from accessed_metadata in the
                # existing usage path; generating them here would double-count.
                generate_usage_statistics=False,
                generate_query_usage_statistics=True,
                generate_operations=self.config.include_operations,
                usage_config=self.config,
                is_allowed_table=self._is_allowed_query_history_table,
                format_queries=self.config.format_sql_queries,
            )
            self.report.sql_aggregator = self.aggregator.report

    @classmethod
    def create(cls, config_dict, ctx):
        config = TrinoUsageConfig.model_validate(config_dict)
        return cls(ctx, config)

    def get_workunits_internal(self) -> Iterable[MetadataWorkUnit]:
        yield from self._get_usage_workunits()
        if self.aggregator is not None:
            yield from self._get_query_history_workunits(self.aggregator)

    def _get_usage_workunits(self) -> Iterable[MetadataWorkUnit]:
        access_events = self._get_trino_history()
        # If the query results is empty, we don't want to proceed
        if not access_events:
            return

        joined_access_event = self._get_joined_access_event(access_events)
        aggregated_info = self._aggregate_access_events(joined_access_event)

        for time_bucket in aggregated_info.values():
            for aggregate in time_bucket.values():
                yield self._make_usage_stat(aggregate)

    def _get_query_history_workunits(
        self, aggregator: SqlParsingAggregator
    ) -> Iterable[MetadataWorkUnit]:
        with self.report.new_stage("Query history extraction"):
            for observed_query in self._get_observed_queries():
                aggregator.add(observed_query)
            for wu in auto_workunit(aggregator.gen_metadata()):
                yield self._as_lineage_patch(wu)

    @staticmethod
    def _as_lineage_patch(wu: MetadataWorkUnit) -> MetadataWorkUnit:
        # The trino source writes upstreamLineage (to connector datasets) on the
        # same dataset URNs. Query lineage is emitted as a patch so that neither
        # source overwrites the other's upstreams.
        if isinstance(wu.metadata, MetadataChangeProposalWrapper) and isinstance(
            wu.metadata.aspect, UpstreamLineageClass
        ):
            return convert_upstream_lineage_to_patch(
                wu.get_urn(), wu.metadata.aspect, wu.metadata.systemMetadata
            )
        return wu

    def _is_allowed_query_history_table(self, name: str) -> bool:
        # name is the dataset URN name without the platform instance:
        # catalog.schema.table, lowercased as the trino source does.
        catalog = name.split(".", 1)[0]
        if self.config.query_history_catalog_pattern is not None:
            return self.config.query_history_catalog_pattern.allowed(catalog)
        return catalog.lower() == self.config.database.lower()

    def _make_query_history_query(self) -> str:
        sql = STARBURST_QUERY_HISTORY_SQL.format(
            query_log_catalog=self.config.get_query_log_catalog(),
            query_log_schema=self.config.get_query_log_schema(),
            query_types=", ".join(
                f"'{query_type}'"
                for query_type in self.config.query_history_query_types
            ),
            start_time=self.config.start_time.strftime(trino_datetime_format),
            end_time=self.config.end_time.strftime(trino_datetime_format),
        )
        if self.config.max_query_history_rows is not None:
            # Sorting is only needed to keep the newest rows under a limit. One
            # extra row tells a truncated window apart from one that holds exactly
            # max_query_history_rows rows.
            limit = int(self.config.max_query_history_rows) + 1
            sql += f"\nORDER BY end_time DESC\nLIMIT {limit}"
        return sql

    def _get_query_history_rows(self) -> Iterable[Mapping[str, Any]]:
        # Iterate the result instead of fetchall(): the Trino DBAPI cursor pages
        # rows from the coordinator as they are read, and a long time window can
        # hold many large statements.
        engine = self._make_sql_engine()
        try:
            with engine.connect() as conn:
                result = conn.execute(text(self._make_query_history_query()))
                for row in result:
                    yield dict(row._mapping)
        finally:
            engine.dispose()

    def _get_observed_queries(self) -> Iterable[ObservedQuery]:
        max_rows = self.config.max_query_history_rows
        for raw_row in self._get_query_history_rows():
            if max_rows is not None and self.report.num_query_history_rows >= max_rows:
                # The SQL asks for one row more than the limit, to detect this.
                self.report.warning(
                    title="Query history truncated",
                    message="The completed_queries rows in the time window exceed "
                    "max_query_history_rows; only the newest rows were read.",
                    context=f"max_query_history_rows={max_rows}",
                )
                break
            self.report.num_query_history_rows += 1
            row = StarburstQueryHistoryRow.from_mapping(raw_row)
            if not row.query:
                self.report.num_query_history_rows_skipped_no_query += 1
                continue
            if not row.usr:
                # Same as the usage path, which skips rows without a user rather
                # than attributing them to a made-up user.
                self.report.num_query_history_rows_skipped_no_user += 1
                continue

            user_email = self._make_user_email(row.usr)
            if not self.config.user_email_pattern.allowed(user_email):
                self.report.num_query_history_rows_skipped_user_filter += 1
                continue

            yield ObservedQuery(
                query=row.query,
                timestamp=row.end_time,
                # Same user URN as the dataset usage statistics of the usage path.
                user=CorpUserUrn.from_string(default_user_urn_builder(user_email)),
                default_db=row.catalog,
                default_schema=row.schema_name,
                source_query_id=row.query_id,
            )

    def _make_user_email(self, usr: Optional[str]) -> str:
        # add @<email_domain> to usernames that are not emails:
        # current limitation in user stats UI, we need to provide email to show users
        if usr and "@" in parseaddr(usr)[1]:
            return usr
        return f"{usr if usr else 'unknown'}@{self.config.email_domain}"

    def _make_usage_query(self) -> str:
        return trino_usage_sql_comment.format(
            audit_catalog=self.config.audit_catalog,
            audit_schema=self.config.audit_schema,
            start_time=self.config.start_time.strftime(trino_datetime_format),
            end_time=self.config.end_time.strftime(trino_datetime_format),
        )

    def _make_sql_engine(self) -> Engine:
        url = self.config.get_sql_alchemy_url()
        logger.debug(f"sql_alchemy_url = {url}")
        engine = create_engine(url, **self.config.options)
        return engine

    def _get_trino_history(self):
        query = self._make_usage_query()
        engine = self._make_sql_engine()
        events = []
        # Iterate the result rather than fetchall(): only the converted event
        # dicts are kept, not a second full copy of the result set as Row objects.
        try:
            with engine.connect() as conn:
                result = conn.execute(text(query))
                for row in result:
                    event_dict = row._asdict()

                    # stripping extra spaces caused by above _asdict() conversion
                    for k, v in event_dict.items():
                        if isinstance(v, str):
                            event_dict[k] = v.strip()

                    if event_dict.get("starttime", None):
                        event_dict["starttime"] = event_dict.get("starttime").__str__()
                    if event_dict.get("endtime", None):
                        event_dict["endtime"] = event_dict.get("endtime").__str__()

                    logger.debug(f"event_dict: {event_dict}")
                    events.append(event_dict)
        finally:
            engine.dispose()

        if events:
            return events

        # SQL results can be empty. If results is empty, the SQL connection closes.
        # Then, we don't want to proceed ingestion.
        logging.info("SQL Result is empty")
        return None

    def _convert_str_to_datetime(self, v):
        if isinstance(v, str):
            isodate = parser.parse(v)  # compatible with Python 3.6+
            return isodate
        if isinstance(v, datetime):
            return v

    def _get_joined_access_event(self, events):
        joined_access_events = []
        for event_dict in events:
            if event_dict.get("create_time"):
                event_dict["create_time"] = self._convert_str_to_datetime(
                    event_dict["create_time"]
                )
            else:
                self.report.num_joined_access_events_skipped += 1
                logging.info("The create_time parameter is missing. Skipping ....")
                continue

            event_dict["end_time"] = self._convert_str_to_datetime(
                event_dict.get("end_time")
            )

            if not event_dict["accessed_metadata"]:
                self.report.num_joined_access_events_skipped += 1
                logging.info("Field accessed_metadata is empty. Skipping ....")
                continue

            event_dict["accessed_metadata"] = json.loads(
                event_dict["accessed_metadata"]
            )

            if not event_dict.get("usr"):
                self.report.num_joined_access_events_skipped += 1
                logging.info("The username parameter is missing. Skipping ....")
                continue

            try:
                joined_access_events.append(TrinoJoinedAccessEvent(**event_dict))
            except Exception as e:
                self.report.num_joined_access_events_skipped += 1
                logger.info(f"Error while parsing TrinoJoinedAccessEvent: {e}")

        return joined_access_events

    def _aggregate_access_events(
        self, events: List[TrinoJoinedAccessEvent]
    ) -> Dict[datetime, Dict[TrinoTableRef, AggregatedDataset]]:
        datasets: Dict[datetime, Dict[TrinoTableRef, AggregatedDataset]] = (
            collections.defaultdict(dict)
        )

        for event in events:
            floored_ts = get_time_bucket(event.starttime, self.config.bucket_duration)
            for metadata in event.accessed_metadata:
                # Skipping queries starting with $system@
                if metadata.catalog_name and metadata.catalog_name.startswith(
                    "$system@"
                ):
                    logging.debug(
                        f"Skipping system query for {metadata.catalog_name}..."
                    )
                    continue

                # Filtering down queries to the selected catalog
                if metadata.catalog_name != self.config.database:
                    continue

                resource = (
                    f"{metadata.catalog_name}.{metadata.schema_name}.{metadata.table}"
                )

                agg_bucket = datasets[floored_ts].setdefault(
                    resource,
                    AggregatedDataset(
                        bucket_start_time=floored_ts,
                        resource=resource,
                    ),
                )

                agg_bucket.add_read_entry(
                    self._make_user_email(event.usr),
                    event.query,
                    metadata.columns,
                    user_email_pattern=self.config.user_email_pattern,
                )
        return datasets

    def _make_usage_stat(self, agg: AggregatedDataset) -> MetadataWorkUnit:
        return agg.make_usage_workunit(
            self.config.bucket_duration,
            lambda resource: builder.make_dataset_urn_with_platform_instance(
                "trino",
                resource.lower(),
                self.config.platform_instance,
                self.config.env,
            ),
            self.config.top_n_queries,
            self.config.format_sql_queries,
            self.config.include_top_n_queries,
            self.config.queries_character_limit,
        )

    def get_report(self) -> SourceReport:
        return self.report

    def close(self) -> None:
        if self.aggregator is not None:
            self.aggregator.close()
        if self.schema_resolver is not None:
            self.schema_resolver.close()
        super().close()
