import json
import re
import textwrap
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from functools import cached_property, lru_cache
from typing import (
    Any,
    Dict,
    Generic,
    Iterable,
    List,
    NamedTuple,
    Optional,
    Set,
    Tuple,
    TypeVar,
    Union,
)

import clickhouse_driver
import clickhouse_sqlalchemy.types as custom_types
import pydantic
import sqlglot
from clickhouse_sqlalchemy.drivers import base
from clickhouse_sqlalchemy.drivers.base import ClickHouseDialect
from pydantic import field_validator, model_validator
from pydantic.fields import Field
from sqlalchemy import create_engine, text
from sqlalchemy.engine import RowMapping, reflection
from sqlalchemy.engine.reflection import Inspector
from sqlalchemy.engine.url import make_url
from sqlalchemy.sql import sqltypes
from sqlalchemy.types import BOOLEAN, DATE, DATETIME, INTEGER, TypeEngine

import datahub.emitter.mce_builder as builder
from datahub.configuration.common import HiddenFromDocs, LaxStr
from datahub.configuration.source_common import DatasetLineageProviderConfigBase
from datahub.configuration.time_window_config import (
    BaseTimeWindowConfig,
    get_time_bucket,
)
from datahub.configuration.validate_field_deprecation import pydantic_field_deprecated
from datahub.emitter import mce_builder
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.agent.sql_gate import (
    CatalogScope,
)
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.decorators import (
    SourceCapability,
    SupportStatus,
    capability,
    config_class,
    platform_name,
    support_status,
)
from datahub.ingestion.api.source_helpers import auto_workunit
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.common.data_reader import DataReader
from datahub.ingestion.source.common.subtypes import (
    DatasetSubTypes,
    SourceCapabilityModifier,
)
from datahub.ingestion.source.sql.clickhouse_connection import with_client_identity
from datahub.ingestion.source.sql.sql_common import (
    SQLSourceReport,
    get_column_type,
    get_schema_metadata,
    logger,
    register_custom_type,
)
from datahub.ingestion.source.sql.sql_config import SQLCommonConfig
from datahub.ingestion.source.sql.sql_utils import get_domain_wu
from datahub.ingestion.source.sql.two_tier_sql_source import (
    TwoTierSQLAlchemyConfig,
    TwoTierSQLAlchemySource,
)
from datahub.ingestion.source.usage.usage_common import BaseUsageConfig
from datahub.metadata.com.linkedin.pegasus2avro.dataset import UpstreamLineage
from datahub.metadata.com.linkedin.pegasus2avro.schema import (
    ArrayTypeClass,
    MapTypeClass,
    NumberTypeClass,
    StringTypeClass,
    UnionTypeClass,
)
from datahub.metadata.schema_classes import (
    DatasetLineageTypeClass,
    SchemaFieldClass,
    UpstreamClass,
)
from datahub.metadata.urns import CorpGroupUrn, CorpUserUrn
from datahub.sdk.dataset import Dataset
from datahub.sql_parsing.sql_parsing_aggregator import (
    ObservedQuery,
    PreparsedQuery,
    SqlAggregatorReport,
    SqlParsingAggregator,
)
from datahub.sql_parsing.sql_parsing_common import QueryType
from datahub.sql_parsing.sqlglot_lineage import clickhouse_extract_to_tables
from datahub.sql_parsing.sqlglot_utils import get_dialect, parse_statement
from datahub.utilities.sentinels import unset

assert clickhouse_driver

# query_kind comes from the statement's AST root: INSERT INTO ... SELECT is
# "Insert", CREATE TABLE ... AS SELECT is "Create", only a bare read is "Select".
_SELECT_QUERY_KIND = "Select"

_MIN_TIMESTAMP = datetime.min.replace(tzinfo=timezone.utc)

# Newlines are legal only in backtick-quoted identifiers. Splitting such names
# produces fragments, but query-log references are later restricted to datasets
# accepted during schema discovery, so those fragments are discarded.
_ARRAY_SEP = "\n"
_ARRAY_SEP_SQL = "\\n"

# Pseudo-tables ClickHouse reports in system.query_log.tables that are not user
# data. The fetch drops rows that contain no table outside these namespaces;
# schema-discovery membership filters individual tables during usage fan-out.
_NON_USER_TABLE_PREFIXES = (
    "system.",
    "_table_function.",
    "_temporary_and_external_tables.",
    "information_schema.",
    "INFORMATION_SCHEMA.",
)

# ClickHouseDictionarySource::toString() emits "ClickHouse: db.table", plus
# ", where: <condition>" when the source has a WHERE clause. Names are unquoted.
# db is empty when the source omits <db>, which ClickHouse resolves to default.
_CLICKHOUSE_DICT_SOURCE_TABLE_RE = re.compile(
    r"^ClickHouse:\s*([^\s.,]*)\.([^\s,]+)",
    re.IGNORECASE,
)

# A ClickHouse table identifier is at most `database.table`; restrict to characters
# valid in an (optionally qualified) identifier. query_log_table is interpolated into
# the fetch SQL as an identifier (identifiers cannot be bound as query parameters), so
# validating it here is what prevents SQL injection through that config value.
_QUERY_LOG_TABLE_PATTERN = re.compile(r"^[A-Za-z0-9_]+(\.[A-Za-z0-9_]+)?$")

# adding extra types not handled by clickhouse-sqlalchemy 0.1.8
base.ischema_names["DateTime64(0)"] = DATETIME
base.ischema_names["DateTime64(1)"] = DATETIME
base.ischema_names["DateTime64(2)"] = DATETIME
base.ischema_names["DateTime64(3)"] = DATETIME
base.ischema_names["DateTime64(4)"] = DATETIME
base.ischema_names["DateTime64(5)"] = DATETIME
base.ischema_names["DateTime64(6)"] = DATETIME
base.ischema_names["DateTime64(7)"] = DATETIME
base.ischema_names["DateTime64(8)"] = DATETIME
base.ischema_names["DateTime64(9)"] = DATETIME
base.ischema_names["Date32"] = DATE
base.ischema_names["Bool"] = BOOLEAN
base.ischema_names["Nothing"] = sqltypes.NullType
base.ischema_names["Int128"] = INTEGER
base.ischema_names["Int256"] = INTEGER
base.ischema_names["UInt128"] = INTEGER
base.ischema_names["UInt256"] = INTEGER
# This is needed for clickhouse-sqlalchemy 0.2.3
base.ischema_names["DateTime"] = DATETIME
base.ischema_names["DateTime64"] = DATETIME

register_custom_type(custom_types.common.Array, ArrayTypeClass)
register_custom_type(custom_types.ip.IPv4, NumberTypeClass)
register_custom_type(custom_types.ip.IPv6, StringTypeClass)
register_custom_type(custom_types.common.Map, MapTypeClass)
register_custom_type(custom_types.common.Tuple, UnionTypeClass)


def _split_joined(value: Optional[str]) -> List[str]:
    return [part for part in (value or "").split(_ARRAY_SEP) if part]


@lru_cache(maxsize=10_000)
def _normalize_query_log_identifier(value: str) -> str:
    """Canonicalize a ClickHouse identifier using the query parser's dialect."""
    try:
        table = sqlglot.to_table(value, dialect="clickhouse")
    except (sqlglot.errors.SqlglotError, TypeError, ValueError):
        return value
    return ".".join(part.name for part in table.parts)


def _as_utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _is_valid_username(value: str) -> bool:
    """Check if value is a safe username (alphanumeric, underscores, hyphens)."""
    if not value:
        return False
    allowed_chars = set(
        "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-"
    )
    return all(c in allowed_chars for c in value)


class LineageCollectorType(Enum):
    TABLE = "table"
    VIEW = "view"
    MATERIALIZED_VIEW = "materialized_view"


class LineageDatasetPlatform(Enum):
    CLICKHOUSE = "clickhouse"


@dataclass(frozen=True, eq=True)
class LineageDataset:
    platform: LineageDatasetPlatform
    path: str


@dataclass
class LineageItem:
    dataset: LineageDataset
    upstreams: Set[LineageDataset]
    collector_type: LineageCollectorType
    dataset_lineage_type: str = field(init=False)

    def __post_init__(self):
        if self.collector_type == LineageCollectorType.TABLE:
            self.dataset_lineage_type = DatasetLineageTypeClass.COPY
        elif self.collector_type in [
            LineageCollectorType.VIEW,
        ]:
            self.dataset_lineage_type = DatasetLineageTypeClass.VIEW
        else:
            self.dataset_lineage_type = DatasetLineageTypeClass.TRANSFORMED


class _QueryKey(NamedTuple):
    """Rows sharing this parse to the same lineage, so one parse covers all.

    The database is here for correctness: normalized_query_hash comes from the
    statement text alone, so the same unqualified SQL run against two databases
    shares a hash while resolving to different tables.
    """

    # Optional only to mirror ObservedQuery; _parse_query_log_row always sets it.
    query_hash: Optional[str]
    database: str


class _UsageKey(NamedTuple):
    """The dimensions datasetUsageStatistics is reported along.

    userCounts is per user and the aspect is a timeseries per bucket, so counts
    from different users or buckets must not be added together.
    """

    user: str
    bucket: Optional[datetime]


# Both query-log paths hand the aggregator one of these.
_Query = TypeVar("_Query", ObservedQuery, PreparsedQuery)


@dataclass
class _CountedQuery(Generic[_Query]):
    """A query, and the number of executions it stands for."""

    query: _Query
    execution_count: int = 1


class _DeduplicatedQueries(Generic[_Query]):
    """Query-log rows reduced to one entry per query, user and time bucket.

    A repeated statement is separate rows but identical work downstream, so
    this turns a per-execution cost into a per-query one.
    """

    def __init__(self) -> None:
        self._by_query: Dict[_QueryKey, Dict[_UsageKey, _CountedQuery[_Query]]] = {}

    @property
    def num_queries(self) -> int:
        return len(self._by_query)

    @property
    def num_records(self) -> int:
        return sum(len(records) for records in self._by_query.values())

    def add(self, keys: Tuple[_QueryKey, _UsageKey], query: _Query) -> None:
        query_key, usage_key = keys
        records = self._by_query.setdefault(query_key, {})
        counted = records.get(usage_key)
        if counted is None:
            records[usage_key] = _CountedQuery(query=query)
        else:
            counted.execution_count += 1
            # The newest execution is the one QueryProperties.lastModified and
            # Operation.lastUpdatedTimestamp should report.
            counted.query.timestamp = query.timestamp

    def grouped_by_query(self) -> Iterable[List[_CountedQuery[_Query]]]:
        """Each query's records together, ordered for authoritative metadata.

        Keeping each group contiguous preserves the parser cache. Groups sharing
        a hash are ordered by their latest execution because the aggregator uses
        the hash without the database and treats the last add as authoritative.
        """
        ordered_groups = sorted(
            self._by_query.items(),
            key=lambda item: (
                item[0].query_hash or "",
                max(
                    record.query.timestamp or _MIN_TIMESTAMP
                    for record in item[1].values()
                ),
                item[0].database,
            ),
        )
        for _, records in ordered_groups:
            yield sorted(
                records.values(),
                key=lambda counted: counted.query.timestamp or _MIN_TIMESTAMP,
            )


@dataclass(frozen=True)
class _XmlDictionary:
    """A dictionary defined in server config files rather than with DDL."""

    # Set only when the config declares <database>; otherwise the dictionary is global.
    database: Optional[str]
    name: str
    key_names: List[str]
    key_types: List[str]
    attribute_names: List[str]
    attribute_types: List[str]
    source: str
    origin: str
    comment: str
    status: str
    dict_type: str
    shares_table_name: bool

    @property
    def dataset_name(self) -> str:
        return f"{self.database}.{self.name}" if self.database else self.name


def _json_str_list(value: object) -> List[str]:
    if not value:
        return []
    return [str(item) for item in json.loads(str(value))]


def _dictionary_source_table(source: str) -> Optional[str]:
    """Return ``db.table`` from a ``ClickHouse: db.table`` dictionary source."""
    match = _CLICKHOUSE_DICT_SOURCE_TABLE_RE.match(source.strip())
    if not match:
        return None
    return f"{match.group(1) or 'default'}.{match.group(2)}"


def _xml_dictionary_from_row(row: RowMapping) -> _XmlDictionary:
    return _XmlDictionary(
        database=str(row["database"] or "") or None,
        name=str(row["name"]),
        key_names=_json_str_list(row["key_names"]),
        key_types=_json_str_list(row["key_types"]),
        attribute_names=_json_str_list(row["attribute_names"]),
        attribute_types=_json_str_list(row["attribute_types"]),
        source=str(row["source"] or ""),
        origin=str(row["origin"] or ""),
        comment=str(row["comment"] or ""),
        status=str(row["status"] or ""),
        dict_type=str(row["type"] or ""),
        shares_table_name=bool(int(row["shares_table_name"])),
    )


class ClickHouseConfig(
    TwoTierSQLAlchemyConfig, BaseTimeWindowConfig, DatasetLineageProviderConfigBase
):
    # defaults
    host_port: str = Field(default="localhost:8123", description="ClickHouse host URL.")
    scheme: HiddenFromDocs[str] = Field(default="clickhouse")
    password: pydantic.SecretStr = Field(
        default=pydantic.SecretStr(""), description="password"
    )
    secure: Optional[bool] = Field(
        default=None, description="[deprecated] Use uri_opts instead."
    )
    protocol: Optional[str] = Field(
        default=None, description="[deprecated] Use uri_opts instead."
    )
    _deprecate_secure = pydantic_field_deprecated("secure")
    _deprecate_protocol = pydantic_field_deprecated("protocol")

    uri_opts: Dict[str, LaxStr] = Field(
        default={},
        description="The part of the URI and it's used to provide additional configuration options or parameters for the database connection.",
    )
    include_table_lineage: Optional[bool] = Field(
        default=True, description="Whether table lineage should be ingested."
    )
    include_materialized_views: Optional[bool] = Field(default=True, description="")
    include_config_file_dictionaries: bool = Field(
        default=False,
        description="Whether to ingest dictionaries defined in server config files (XML or YAML) "
        "as datasets. Requires include_tables, SELECT ON system.dictionaries and SHOW DICTIONARIES ON *.*.",
    )

    # Query log extraction options
    include_query_log_lineage: bool = Field(
        default=False,
        description="Whether to extract lineage from query_log (INSERT/CREATE queries). "
        "This complements the definition-based lineage from views/materialized views.",
    )
    include_usage_statistics: bool = Field(
        default=False,
        description="Whether to extract usage statistics from query_log. "
        "Tracks which tables and columns are queried by SELECT statements.",
    )
    include_query_log_operations: bool = Field(
        default=False,
        description="Whether to show recent write activity on datasets. "
        "Displays INSERT, UPDATE, DELETE history in the dataset's activity tab.",
    )
    query_log_table: str = Field(
        default="system.query_log",
        description="Table or view to read the query log from, as `table` or `database.table`. "
        "`system.query_log` holds only the queries of the server the source connects to, so on a "
        "cluster point this at a view over `clusterAllReplicas('<cluster>', system.query_log)`. "
        "The view must keep the columns the source reads: `query_id`, `query`, `query_kind`, `user`, "
        "`event_time`, `current_database`, `normalized_query_hash`, `tables`, `columns`, `type` "
        "and `is_initial_query`.",
    )
    query_log_deny_usernames: List[str] = Field(
        default=[],
        description="List of ClickHouse usernames to exclude from query log extraction.",
    )
    temporary_tables_pattern: List[str] = Field(
        default=[
            r"^_.*",  # Tables starting with underscore
            r".*\.tmp_.*",  # Tables with tmp_ prefix
            r".*\.temp_.*",  # Tables with temp_ prefix
            r".*\._inner.*",  # Inner tables for materialized views
        ],
        description="Regex patterns for temporary tables to filter from lineage.",
    )
    top_n_queries: pydantic.PositiveInt = Field(
        default=10,
        description="Number of top queries to save to each table for usage statistics.",
    )

    @field_validator("query_log_table")
    @classmethod
    def validate_query_log_table(cls, v: str) -> str:
        """Validate the query log table identifier to prevent SQL injection."""
        if not _QUERY_LOG_TABLE_PATTERN.match(v):
            raise ValueError(
                f"Invalid query_log_table '{v}'. It must be an (optionally "
                "database-qualified) identifier containing only alphanumeric "
                "characters and underscores, e.g. 'system.query_log'."
            )
        return v

    @field_validator("query_log_deny_usernames")
    @classmethod
    def validate_query_log_deny_usernames(cls, v: List[str]) -> List[str]:
        """Validate usernames to prevent SQL injection."""
        for username in v:
            if not _is_valid_username(username):
                raise ValueError(
                    f"Invalid username '{username}' in query_log_deny_usernames. "
                    "Usernames must contain only alphanumeric characters, "
                    "underscores, and hyphens."
                )
        return v

    @cached_property
    def _compiled_temporary_tables_pattern(self) -> List[re.Pattern[str]]:
        return [
            re.compile(pattern, re.IGNORECASE)
            for pattern in self.temporary_tables_pattern
        ]

    def is_temp_table(self, name: str) -> bool:
        """Check if a table name matches temporary table patterns."""
        for pattern in self._compiled_temporary_tables_pattern:
            if pattern.match(name):
                return True
        return False

    def get_sql_alchemy_url(
        self,
        uri_opts: Optional[Dict[str, Any]] = None,
        current_db: Optional[str] = None,
    ) -> str:
        url = make_url(
            super().get_sql_alchemy_url(uri_opts=self.uri_opts, current_db=current_db)
        )
        if url.drivername == "clickhouse+native" and url.query.get("protocol"):
            logger.debug(f"driver = {url.drivername}, query = {url.query}")
            raise Exception(
                "You cannot use a schema clickhouse+native and clickhouse+http at the same time"
            )

        # We can setup clickhouse ingestion in sqlalchemy_uri form and config form.
        # Why we need to update database in uri at all?
        # Because we get database from sqlalchemy inspector and inspector we form from url inherited from
        # TwoTierSQLAlchemySource and SQLAlchemySource
        if self.sqlalchemy_uri and current_db:
            url = url.set(database=current_db)

        url = with_client_identity(url)
        # render_as_string(hide_password=False): str(URL) masks the password as "***"
        # on SQLAlchemy 2.0, which would break the create_engine() connection.
        return url.render_as_string(hide_password=False)

    # pre = True because we want to take some decision before pydantic initialize the configuration to default values
    @model_validator(mode="before")
    @classmethod
    def projects_backward_compatibility(cls, values: Dict) -> Dict:
        secure = values.get("secure")
        protocol = values.get("protocol")
        uri_opts = values.get("uri_opts")
        if (secure or protocol) and not uri_opts:
            logger.warning(
                "uri_opts is not set but protocol or secure option is set."
                " secure and  protocol options is deprecated, please use "
                "uri_opts instead."
            )
            logger.info(
                "Initializing uri_opts from deprecated secure or protocol options"
            )
            values["uri_opts"] = {}
            if secure is not None:
                values["uri_opts"]["secure"] = str(secure)
            if protocol is not None:
                values["uri_opts"]["protocol"] = protocol
            logger.debug(f"uri_opts: {uri_opts}")
        elif (secure or protocol) and uri_opts:
            raise ValueError(
                "secure and protocol options is deprecated. Please use uri_opts only."
            )

        return values

    @classmethod
    def probe_catalog_scope(cls) -> CatalogScope:
        # ClickHouse has information_schema, and its idiomatic catalog is the
        # `system` database. Not allowed wholesale: system.query_log holds executed
        # SQL -- our own usage extraction reads it -- and the *_log family generally
        # carries statement text.
        return CatalogScope(
            relations=frozenset(
                {
                    "system.tables",
                    "system.columns",
                    "system.databases",
                    "system.dictionaries",
                }
            ),
        )


PROPERTIES_COLUMNS = (
    "engine, partition_key, sorting_key, primary_key, sampling_key, storage_policy, "
    + "metadata_modification_time, total_rows, total_bytes, data_paths, metadata_path"
)


# reflection.cache uses eval and other magic to partially rewrite the function.
# mypy can't handle it, so we ignore it for now.
@reflection.cache  # type: ignore
def _get_all_table_comments_and_properties(self, connection, **kw):
    properties_clause = (
        "formatRow('JSONEachRow', {properties_columns})".format(
            properties_columns=PROPERTIES_COLUMNS
        )
        if PROPERTIES_COLUMNS
        else "null"
    )
    comment_sql = textwrap.dedent(
        """\
        SELECT database
             , name                AS table_name
             , comment
             , {properties_clause} AS properties
          FROM system.tables
         WHERE name NOT LIKE '.inner%'""".format(properties_clause=properties_clause)
    )

    all_table_comments: Dict[Tuple[str, str], Dict[str, Any]] = {}

    result = connection.execute(text(comment_sql))
    for table in result:
        all_table_comments[(table.database, table.table_name)] = {
            "text": table.comment,
            "properties": (
                {k: str(v) for k, v in json.loads(table.properties).items()}
                if table.properties
                else {}
            ),
        }
    return all_table_comments


@reflection.cache  # type: ignore
def get_table_comment(self, connection, table_name, schema=None, **kw):
    all_table_comments = self._get_all_table_comments_and_properties(connection, **kw)
    return all_table_comments.get((schema, table_name), {"text": None})


@reflection.cache  # type: ignore
def _get_all_relation_info(self, connection, **kw):
    result = connection.execute(
        text(
            textwrap.dedent(
                """\
        SELECT database
             , if(engine LIKE '%View', 'v', 'r') AS relkind
             , name                              AS relname
          FROM system.tables
         WHERE name NOT LIKE '.inner%'"""
            )
        )
    )
    relations = {}
    for rel in result:
        relations[(rel.database, rel.relname)] = rel
    return relations


def _get_table_or_view_names(self, relkind, connection, schema=None, **kw):
    info_cache = kw.get("info_cache")
    all_relations = self._get_all_relation_info(connection, info_cache=info_cache)
    relation_names = []
    for _, relation in all_relations.items():
        if relation.database == schema and relation.relkind == relkind:
            relation_names.append(relation.relname)
    return relation_names


@reflection.cache  # type: ignore
def get_table_names(self, connection, schema=None, **kw):
    return self._get_table_or_view_names("r", connection, schema, **kw)


@reflection.cache  # type: ignore
def get_view_names(self, connection, schema=None, **kw):
    return self._get_table_or_view_names("v", connection, schema, **kw)


# We fetch column info an entire schema at a time to improve performance
# when reflecting schema for multiple tables at once.
@reflection.cache  # type: ignore
def _get_schema_column_info(self, connection, schema=None, **kw):
    all_columns = defaultdict(list)

    where_clause = "WHERE database = :schema" if schema else ""
    params = {"schema": schema} if schema else {}

    query = text(f"""
        SELECT database
             , table AS table_name
             , name
             , type
             , comment
          FROM system.columns
         {where_clause}
         ORDER BY database, table, position
    """)
    result = connection.execute(query, params)

    for col in result:
        key = (col.database, col.table_name)
        all_columns[key].append(col)
    return dict(all_columns)


def _get_clickhouse_columns(self, connection, table_name, schema=None, **kw):
    info_cache = kw.get("info_cache")
    all_schema_columns = self._get_schema_column_info(
        connection, schema, info_cache=info_cache
    )
    key = (schema, table_name)
    return all_schema_columns.get(key, [])


def _get_column_info(self, name, format_type, comment):
    try:
        col_type = self._get_column_type(name, format_type)
    except TypeError as e:
        # clickhouse_sqlalchemy can fail on complex types like Map with nested types
        # that it doesn't fully support (e.g., Map(String, String) parsing issues).
        # Fall back to NullType to allow schema discovery to continue.
        logger.warning(
            f"Failed to parse column type for '{name}' with type '{format_type}': {e}. "
            "Using NullType as fallback."
        )
        col_type = sqltypes.NullType()

    nullable = False

    # extract nested_type from LowCardinality type
    if isinstance(col_type, custom_types.common.LowCardinality):
        col_type = col_type.nested_type

    # extract nested_type from Nullable type
    if isinstance(col_type, custom_types.common.Nullable):
        col_type = col_type.nested_type
        nullable = True

    result = {
        "name": name,
        "type": col_type,
        "nullable": nullable,
        "comment": comment,
        "full_type": format_type,
    }
    return result


@reflection.cache  # type: ignore
def get_columns(self, connection, table_name, schema=None, **kw):
    if not schema:
        query = f"DESCRIBE TABLE {self._quote_table_name(table_name)}"
        cols = self._execute(connection, query)
    else:
        cols = self._get_clickhouse_columns(connection, table_name, schema, **kw)

    return [
        self._get_column_info(name=col.name, format_type=col.type, comment=col.comment)
        for col in cols
    ]


@reflection.cache  # type: ignore
def get_view_definition(self, connection, view_name, schema=None, **kw):
    """Extract view definition from ClickHouse system tables.

    ClickHouse stores the full CREATE statement in system.tables.create_table_query.
    We return the full statement and let the SQL parser extract the SELECT portion.
    """
    schema_clause = "AND database = :schema" if schema else ""
    params = (
        {"view_name": view_name, "schema": schema}
        if schema
        else {"view_name": view_name}
    )

    query = text(f"""
        SELECT create_table_query
          FROM system.tables
         WHERE name = :view_name
           AND engine LIKE '%View'
           {schema_clause}
    """)
    result = connection.execute(query, params).fetchone()

    if result and result[0]:
        return result[0]
    return ""


# This monkey-patching enables us to batch fetch the table descriptions, rather than
# fetching them one at a time.
ClickHouseDialect._get_all_table_comments_and_properties = (
    _get_all_table_comments_and_properties
)
ClickHouseDialect.get_table_comment = get_table_comment
ClickHouseDialect._get_all_relation_info = _get_all_relation_info
ClickHouseDialect._get_table_or_view_names = _get_table_or_view_names
ClickHouseDialect.get_table_names = get_table_names
ClickHouseDialect.get_view_names = get_view_names
ClickHouseDialect._get_schema_column_info = _get_schema_column_info
ClickHouseDialect._get_clickhouse_columns = _get_clickhouse_columns
ClickHouseDialect._get_column_info = _get_column_info
ClickHouseDialect.get_columns = get_columns
ClickHouseDialect.get_view_definition = get_view_definition

clickhouse_datetime_format = "%Y-%m-%d %H:%M:%S"


@dataclass
class ClickHouseSourceReport(SQLSourceReport):
    # The base SQLSourceReport.sql_aggregator holds the view-lineage aggregator;
    # the query-log path runs a second one of its own.
    query_log_aggregator: Optional[SqlAggregatorReport] = None
    query_log_usage_reads: int = 0
    query_log_usage_records: int = 0
    query_log_usage_tables_skipped_due_to_filters: int = 0
    query_log_lineage_rows: int = 0
    query_log_queries_parsed: int = 0
    num_mv_to_target_parse_errors: int = 0


@platform_name("ClickHouse")
@config_class(ClickHouseConfig)
@support_status(SupportStatus.GA)
@capability(
    SourceCapability.DELETION_DETECTION, "Enabled by default via stateful ingestion"
)
@capability(SourceCapability.DATA_PROFILING, "Optionally enabled via configuration")
@capability(
    SourceCapability.LINEAGE_COARSE,
    "Enabled by default to get lineage for views via `include_view_lineage`",
    subtype_modifier=[
        SourceCapabilityModifier.VIEW,
        SourceCapabilityModifier.TABLE,
    ],
)
@capability(
    SourceCapability.LINEAGE_FINE,
    "Enabled by default via `include_view_column_lineage`",
)
@capability(
    SourceCapability.USAGE_STATS,
    "Optionally enabled via `include_usage_statistics`",
)
@capability(
    SourceCapability.OPERATION_CAPTURE,
    "Optionally enabled via `include_query_log_operations`",
)
@capability(
    SourceCapability.PROBE,
    "Check what a recipe would ingest before running it, with `datahub recipe probe`",
)
@capability(SourceCapability.PLATFORM_INSTANCE, "Enabled by default")
class ClickHouseSource(TwoTierSQLAlchemySource):
    """
    Source that extracts tables, views, and dictionaries from ClickHouse via SQLAlchemy.

    Implementation notes:
    - Extends TwoTierSQLAlchemySource (database.table hierarchy)
    - Optionally parses system.query_log for usage and lineage
    - Supports ClickHouse-specific objects (dictionaries, materialized views)
    - Some column types not fully supported (*AggregateFunction, DateTime with timezone)
    """

    config: ClickHouseConfig

    def __init__(self, config: ClickHouseConfig, ctx: PipelineContext):
        super().__init__(config, ctx, "clickhouse")
        self.report: ClickHouseSourceReport = ClickHouseSourceReport()
        # The base class wired both of these to the report it created in
        # super().__init__(), so re-point them at ours or their stats land on a
        # discarded object.
        self.classification_handler.report = self.report
        self.report.sql_aggregator = self.aggregator.report
        self._lineage_map: Optional[Dict[str, LineageItem]] = None
        self._all_tables_set: Optional[Set[str]] = None
        self._query_log_aggregator: Optional[SqlParsingAggregator] = None

        # Initialize query log aggregator if needed
        if self._should_extract_query_log():
            self._init_query_log_aggregator()

    @classmethod
    def create(cls, config_dict, ctx):
        config = ClickHouseConfig.model_validate(config_dict)
        return cls(config, ctx)

    def _add_view_to_aggregator(
        self,
        view_urn: str,
        view_definition: str,
        default_db: Optional[str],
        default_schema: Optional[str],
    ) -> None:
        """Override to handle ClickHouse materialized views with TO clause.

        ClickHouse materialized views can specify a separate target table using the
        TO clause: CREATE MATERIALIZED VIEW view_name TO target_table AS SELECT ...
        The target table stores the actual data, while the materialized view is just a trigger.

        For MVs with TO clause, we generate CLL for:
        - SRC → MV: Source tables → materialized view (with column-level lineage)
        - SRC → TO: Source tables → target table (with column-level lineage)
        """
        # Two-tier source: the view's database arrives as default_schema.
        target_table_urn = self._extract_to_table_urn(
            view_urn, view_definition, default_db or default_schema
        )
        if target_table_urn:
            # Register CLL: SRC → MV (source tables → materialized view)
            self.aggregator.add_view_definition(
                view_urn=view_urn,
                view_definition=view_definition,
                default_db=default_db,
                default_schema=default_schema,
            )
            # Register CLL: SRC → TO (source tables → target table)
            self.aggregator.add_view_definition(
                view_urn=target_table_urn,
                view_definition=view_definition,
                default_db=default_db,
                default_schema=default_schema,
                defining_urn=view_urn,
            )
        else:
            super()._add_view_to_aggregator(
                view_urn=view_urn,
                view_definition=view_definition,
                default_db=default_db,
                default_schema=default_schema,
            )

    def _extract_to_table_urn(
        self,
        view_urn: str,
        view_definition: str,
        default_db: Optional[str],
    ) -> Optional[str]:
        """Extract the TO table URN from a ClickHouse materialized view definition."""
        dialect = get_dialect("clickhouse")
        try:
            statement = parse_statement(view_definition, dialect)
        except Exception:
            # The aggregator parses this SQL again under the view and reports that failure.
            self.report.num_mv_to_target_parse_errors += 1
            return None
        target = next(iter(clickhouse_extract_to_tables(statement, dialect)), None)
        if target is None:
            return None

        # Two-tier: sqlglot puts the ClickHouse database in db_schema.
        database = target.db_schema or default_db
        return self._dataset_urn(
            f"{database}.{target.table}" if database else target.table
        )

    def _should_extract_query_log(self) -> bool:
        """Check if any query log extraction feature is enabled."""
        return (
            self.config.include_query_log_lineage
            or self.config.include_usage_statistics
            or self.config.include_query_log_operations
        )

    def _save_schema_to_resolver(self) -> bool:
        return super()._save_schema_to_resolver() or self._should_extract_query_log()

    def _is_allowed_query_log_table(self, name: str) -> bool:
        return name in self.discovered_datasets

    def _init_query_log_aggregator(self) -> None:
        """Initialize the SQL parsing aggregator for query log extraction."""
        start_time, end_time = self._get_query_log_time_window()

        self._query_log_aggregator = SqlParsingAggregator(
            platform="clickhouse",
            platform_instance=self.config.platform_instance,
            env=self.config.env,
            schema_resolver=self.get_schema_resolver(),
            graph=self.ctx.graph,
            eager_graph_load=False,
            generate_lineage=self.config.include_query_log_lineage,
            generate_queries=self.config.include_query_log_lineage,
            generate_usage_statistics=self.config.include_usage_statistics,
            generate_query_usage_statistics=self.config.include_usage_statistics,
            usage_config=BaseUsageConfig(
                bucket_duration=self.config.bucket_duration,
                start_time=start_time,
                end_time=end_time,
                top_n_queries=self.config.top_n_queries,
            ),
            generate_operations=self.config.include_query_log_operations,
            is_temp_table=self.config.is_temp_table,
            is_allowed_table=self._is_allowed_query_log_table,
            format_queries=False,
        )
        self.report.query_log_aggregator = self._query_log_aggregator.report

    def _get_query_log_time_window(self) -> Tuple[datetime, datetime]:
        """Get the time window for query log extraction."""
        start_time = self.config.start_time
        end_time = self.config.end_time

        # Align to bucket boundaries for accurate aggregation
        if self.config.include_usage_statistics:
            start_time = get_time_bucket(start_time, self.config.bucket_duration)

        return start_time, end_time

    def _build_query_log_query(self) -> str:
        """Build SQL query to fetch relevant entries from query_log."""
        start_time, end_time = self._get_query_log_time_window()
        start_time_str = start_time.strftime(clickhouse_datetime_format)
        end_time_str = end_time.strftime(clickhouse_datetime_format)

        # Build user exclusion filter
        user_filters = []
        for username in self.config.query_log_deny_usernames:
            user_filters.append(f"user != '{username}'")
        user_filter_clause = " AND ".join(user_filters) if user_filters else "1=1"

        # Only a write can produce lineage or an operation, so with usage off a
        # Select would be fetched and parsed to produce nothing.
        query_kinds = ["'Insert'", "'Create'"]
        if self.config.include_usage_statistics:
            query_kinds.append(f"'{_SELECT_QUERY_KIND}'")
        query_kinds_clause = ", ".join(query_kinds)

        # Only the usage path reads these, so do not ship them otherwise. Joined
        # server-side because the HTTP driver hands arrays back as their printed
        # form ("['db.t']") rather than a list, and under a different alias
        # because a projection named `tables` shadows the real column in WHERE.
        usage_columns = (
            f",\n    arrayStringConcat(tables, '{_ARRAY_SEP_SQL}')  AS tables_joined"
            f",\n    arrayStringConcat(columns, '{_ARRAY_SEP_SQL}') AS columns_joined"
            if self.config.include_usage_statistics
            else ""
        )

        non_user_table_filter = "\n              AND ".join(
            f"NOT startsWith(t, '{prefix}')" for prefix in _NON_USER_TABLE_PREFIXES
        )

        # Security: usernames are validated by Pydantic field validator
        # (validate_query_log_deny_usernames) to only allow safe characters [a-zA-Z0-9_-],
        # and query_log_table is validated to a plain identifier by
        # validate_query_log_table, preventing SQL injection.
        return f"""
SELECT
    query_id,
    query,
    query_kind,
    user,
    event_time,
    current_database,
    normalized_query_hash{usage_columns}
FROM {self.config.query_log_table}
WHERE type = 'QueryFinish'
  AND is_initial_query = 1
  AND event_time >= '{start_time_str}'
  AND event_time < '{end_time_str}'
  AND query_kind IN ({query_kinds_clause})
  AND {user_filter_clause}

  -- Keep queries that accessed at least one non-system table. ClickHouse resolves
  -- this itself, so a pool's SELECT 1 (system.one), SELECT * FROM numbers(10)
  -- (_table_function.numbers) and CREATE DATABASE (no tables at all) drop out
  -- without any guessing from the query text. One real table is enough to keep the
  -- row, so INSERT INTO db.t SELECT * FROM s3(...) still contributes db.t, and a
  -- query over a view is kept because ClickHouse lists the view and its table both.
  AND arrayExists(
      t ->
          {non_user_table_filter},
      tables
  )

ORDER BY event_time ASC
"""

    def _extract_query_log(self) -> Iterable[MetadataWorkUnit]:
        """Extract lineage and usage from query_log and yield workunits."""
        if not self._query_log_aggregator:
            return

        url = self.config.get_sql_alchemy_url()
        engine = create_engine(url, **self.config.options)

        query = self._build_query_log_query()
        logger.info("Fetching query log from ClickHouse")

        lineage_queries: _DeduplicatedQueries[ObservedQuery] = _DeduplicatedQueries()
        usage_queries: _DeduplicatedQueries[PreparsedQuery] = _DeduplicatedQueries()
        num_lineage = 0
        num_usage = 0
        try:
            connection = engine.connect()
        except Exception as e:
            self.report.failure(
                title="Query log fetch failed",
                message="Failed to fetch query log",
                context="query_log_extraction",
                exc=e,
            )
            return

        with connection as conn:
            try:
                result = conn.execute(text(query))
            except Exception as e:
                self.report.failure(
                    title="Query log fetch failed",
                    message="Failed to fetch query log",
                    context="query_log_extraction",
                    exc=e,
                )
                return

            # Rows are streamed, not materialized, so the fetch is still in flight
            # here: a timeout or dropped connection can surface on cursor advance.
            rows = iter(result)
            while True:
                try:
                    row = next(rows)
                except StopIteration:
                    break
                except Exception as e:
                    self.report.failure(
                        title="Query log fetch failed",
                        message="Failed to fetch query log",
                        context="query_log_extraction",
                        exc=e,
                    )
                    return

                row_dict = dict(row._mapping)

                # A Select can only produce usage, and ClickHouse already resolved
                # the tables and columns it read, so it never needs the parser.
                if row_dict.get("query_kind") == _SELECT_QUERY_KIND:
                    preparsed = self._usage_row_to_preparsed(row_dict)
                    if preparsed:
                        num_usage += 1
                        usage_queries.add(
                            self._group_keys(
                                query_hash=preparsed.query_id,
                                # Not on the PreparsedQuery: its query_id is the hash
                                # of the statement text alone, so the database that
                                # resolved its tables has to come off the row.
                                database=row_dict.get("current_database"),
                                user=preparsed.user,
                                timestamp=preparsed.timestamp,
                            ),
                            preparsed,
                        )
                    continue

                observed = self._parse_query_log_row(row_dict)
                if not observed:
                    continue

                num_lineage += 1
                lineage_queries.add(
                    self._group_keys(
                        query_hash=observed.query_hash,
                        database=observed.default_schema,
                        user=observed.user,
                        timestamp=observed.timestamp,
                    ),
                    observed,
                )

        for usage_group in usage_queries.grouped_by_query():
            for usage_record in usage_group:
                usage_record.query.query_count = usage_record.execution_count
                self._query_log_aggregator.add(usage_record.query)

        for lineage_group in lineage_queries.grouped_by_query():
            # Give every split of a query the same SQL text so the parser's cache
            # answers all but the first: their literals differ, but the lineage
            # they produce cannot.
            shared_sql = lineage_group[0].query.query
            for lineage_record in lineage_group:
                observed_query = lineage_record.query
                observed_query.query = shared_sql
                # The aggregator counts this execution usage_multiplier times, so
                # the totals match what a row-by-row loop would have produced.
                observed_query.usage_multiplier = lineage_record.execution_count
                self._query_log_aggregator.add(observed_query)

        self.report.query_log_usage_reads += num_usage
        self.report.query_log_usage_records += usage_queries.num_records
        self.report.query_log_lineage_rows += num_lineage
        self.report.query_log_queries_parsed += lineage_queries.num_queries
        logger.info(
            f"Query log processing complete: {num_usage} usage reads -> "
            f"{usage_queries.num_records} recorded, "
            f"{num_lineage} lineage rows -> {lineage_queries.num_queries} parsed"
        )

        yield from auto_workunit(self._query_log_aggregator.gen_metadata())

    def _group_keys(
        self,
        *,
        query_hash: Optional[str],
        database: Optional[str],
        user: Optional[Union[CorpUserUrn, CorpGroupUrn]],
        timestamp: Optional[datetime],
    ) -> Tuple[_QueryKey, _UsageKey]:
        """Which shape this row is, and which usage numbers its count belongs to."""
        return (
            _QueryKey(query_hash=query_hash, database=database or ""),
            _UsageKey(
                user=str(user or ""),
                bucket=(
                    get_time_bucket(timestamp, self.config.bucket_duration)
                    if timestamp
                    else None
                ),
            ),
        )

    def _dataset_urn(self, dataset_name: str) -> str:
        return builder.make_dataset_urn_with_platform_instance(
            platform=self.platform,
            name=dataset_name,
            platform_instance=self.config.platform_instance,
            env=self.config.env,
        )

    def _usage_row_to_preparsed(self, row: Dict[str, Any]) -> Optional[PreparsedQuery]:
        """Turn a Select row into a read of the tables ClickHouse resolved for it."""
        try:
            event_time = row["event_time"]
            if isinstance(event_time, datetime):
                event_time = _as_utc(event_time)

            # Query-log identifiers may backtick individual parts. Normalize them
            # to the unquoted names used by schema discovery.
            dataset_names: List[Tuple[str, str]] = []
            for raw_name in _split_joined(row.get("tables_joined")):
                dataset_name = _normalize_query_log_identifier(raw_name)
                if self._is_allowed_query_log_table(dataset_name):
                    dataset_names.append((raw_name, dataset_name))
                else:
                    self.report.query_log_usage_tables_skipped_due_to_filters += 1

            urn_by_dataset_name = {
                dataset_name: self._dataset_urn(dataset_name)
                for _, dataset_name in dataset_names
            }
            if not urn_by_dataset_name:
                return None

            # And columns as db.table.column - but a Nested or Map subcolumn is
            # itself dotted and backtick-quoted (db.t.`n.a`), so split on the
            # table names we already have rather than on the last dot.
            column_usage: Dict[str, Set[str]] = defaultdict(set)
            dataset_names_by_length = sorted(
                dataset_names, key=lambda names: len(names[0]), reverse=True
            )
            for qualified_column in _split_joined(row.get("columns_joined")):
                for raw_name, dataset_name in dataset_names_by_length:
                    if qualified_column.startswith(f"{raw_name}."):
                        column = qualified_column[len(raw_name) + 1 :]
                        urn = urn_by_dataset_name.get(dataset_name)
                        if urn:
                            column_usage[urn].add(
                                _normalize_query_log_identifier(column)
                            )
                        break

            user = row.get("user", "")
            return PreparsedQuery(
                # Same id the parsed path uses, so the Query URN does not depend
                # on which path recorded it.
                query_id=str(row["normalized_query_hash"]),
                query_text=row["query"],
                upstreams=list(urn_by_dataset_name.values()),
                downstream=None,
                column_usage=dict(column_usage),
                user=CorpUserUrn(user) if user else None,
                timestamp=event_time,
                query_type=QueryType.SELECT,
            )
        except Exception as e:
            self.report.warning(
                title="Failed to read query log row",
                message="Failed to read usage from query log row",
                context=f"query_id={row.get('query_id', 'unknown')}",
                exc=e,
            )
            return None

    def _parse_query_log_row(self, row: Dict[str, Any]) -> Optional[ObservedQuery]:
        """Parse a query_log row into an ObservedQuery."""
        try:
            event_time = row["event_time"]
            if isinstance(event_time, datetime):
                event_time = _as_utc(event_time)

            query = row["query"]
            user = row.get("user", "")

            return ObservedQuery(
                query=query,
                session_id=row.get("query_id"),
                timestamp=event_time,
                user=CorpUserUrn(user) if user else None,
                # ClickHouse is 2-level: the database goes in the schema slot (as in
                # TwoTierSQLAlchemySource.get_db_schema); default_db would fill the
                # unused catalog slot, over-qualifying to "default.my_db.table".
                default_db=None,
                default_schema=row.get("current_database") or None,
                # Required, not optional: system.query_log.normalized_query_hash is
                # a non-nullable UInt64. A missing key means our own SELECT lost the
                # column, which the except below reports rather than quietly
                # collapsing every row into one group.
                query_hash=str(row["normalized_query_hash"]),
            )
        except Exception as e:
            self.report.warning(
                title="Failed to parse query log row",
                message="Failed to parse query log row",
                context=f"query_id={row.get('query_id', 'unknown')}",
                exc=e,
            )
            return None

    def get_workunits_internal(self) -> Iterable[MetadataWorkUnit]:
        # Config-file dictionaries are not in system.tables, so the base scan never
        # emits them. They go first so their schemas are registered before
        # gen_metadata() parses view and materialized view SQL at the end of the
        # base scan.
        if self.config.include_tables and self.config.include_config_file_dictionaries:
            yield from self._emit_xml_dictionaries()
        if (
            self.config.include_table_lineage
            and (self.config.include_tables or self.config.include_views)
            and self._lineage_map is None
        ):
            # Outside loop_tables/loop_views, so a _get_all_tables error fails the run
            # instead of becoming a dataset warning.
            self._populate_lineage()
        yield from super().get_workunits_internal()

        # Emit query log based lineage and usage workunits
        if self._should_extract_query_log():
            yield from self._extract_query_log()

    def _process_table(
        self,
        dataset_name: str,
        inspector: Inspector,
        schema: str,
        table: str,
        sql_config: SQLCommonConfig,
        data_reader: Optional[DataReader],
    ) -> Iterable[MetadataWorkUnit]:
        yield from super()._process_table(
            dataset_name, inspector, schema, table, sql_config, data_reader
        )
        yield from self._gen_definition_lineage_workunits(dataset_name)

    def _process_view(
        self,
        dataset_name: str,
        inspector: Inspector,
        schema: str,
        view: str,
        sql_config: SQLCommonConfig,
    ) -> Iterable[MetadataWorkUnit]:
        yield from super()._process_view(
            dataset_name, inspector, schema, view, sql_config
        )
        yield from self._gen_definition_lineage_workunits(dataset_name)

    def _gen_definition_lineage_workunits(
        self, dataset_name: str
    ) -> Iterable[MetadataWorkUnit]:
        # Emitted during the scan, so a view's SQL-parsed lineage (with column lineage),
        # written at the end of the scan, stays the last write.
        if not self.config.include_table_lineage:
            return
        lineage_mcp = self.get_lineage_mcp(self._dataset_urn(dataset_name))
        if lineage_mcp is not None:
            yield lineage_mcp.as_workunit()

    def _fetch_xml_dictionaries(self) -> List[_XmlDictionary]:
        # Skips DDL dictionaries, whose origin is their UUID or "db.name" rather than
        # a file path. toJSONString: the HTTP driver returns arrays as text.
        query = textwrap.dedent(
            """\
            SELECT database
                 , name
                 , toJSONString(`key.names`) AS key_names
                 , toJSONString(`key.types`) AS key_types
                 , toJSONString(`attribute.names`) AS attribute_names
                 , toJSONString(`attribute.types`) AS attribute_types
                 , source
                 , origin
                 , comment
                 , toString(status) AS status
                 , type
                 , if(database = '', name, concat(database, '.', name))
                   IN (SELECT concat(database, '.', name) FROM system.tables)
                   AS shares_table_name
              FROM system.dictionaries
             WHERE origin != toString(uuid)
               AND origin != concat(database, '.', name)"""
        )

        url = self.config.get_sql_alchemy_url()
        engine = create_engine(url, **self.config.options)
        with engine.connect() as conn:
            return [
                _xml_dictionary_from_row(row)
                for row in conn.execute(text(query)).mappings()
            ]

    def _xml_dictionary_columns(
        self, dictionary: _XmlDictionary
    ) -> List[Dict[str, Any]]:
        dialect = ClickHouseDialect()
        columns = [
            dialect._get_column_info(name=name, format_type=type_name, comment="")
            for name, type_name in zip(
                dictionary.key_names + dictionary.attribute_names,
                dictionary.key_types + dictionary.attribute_types,
                strict=False,
            )
        ]
        # Simple types come back as classes and enums as factories; Inspector.get_columns
        # instantiates them too.
        for column in columns:
            if not isinstance(column["type"], TypeEngine):
                column["type"] = column["type"]()
        return columns

    def _emit_xml_dictionaries(self) -> Iterable[MetadataWorkUnit]:
        try:
            dictionaries = self._fetch_xml_dictionaries()
        except Exception as e:
            self.report.failure(
                title="Config-file dictionary fetch failed",
                message="Failed to fetch config-file dictionaries. If access was denied, grant SELECT ON system.dictionaries to the DataHub user",
                exc=e,
            )
            return

        if self.config.include_table_lineage and self._all_tables_set is None:
            self._all_tables_set = self._get_all_tables()

        for dictionary in dictionaries:
            dataset_name = dictionary.dataset_name
            self.report.report_entity_scanned(dataset_name, ent_type="table")
            # `database` keeps only dictionaries declared in it, so global ones are
            # dropped. database_pattern applies to the declared database; a global
            # dictionary has none, so database_pattern does not filter it.
            if (
                (self.config.database and dictionary.database != self.config.database)
                or (
                    dictionary.database
                    and not self.config.database_pattern.allowed(dictionary.database)
                )
                or not self.config.table_pattern.allowed(dataset_name)
            ):
                self.report.report_dropped(dataset_name)
                continue
            if dictionary.shares_table_name:
                self.report.warning(
                    title="Config-file dictionary shares a table's name",
                    message="Skipped, so dictGet lineage to it points at the table",
                    context=dataset_name,
                )
                continue

            try:
                yield from self._emit_xml_dictionary(dictionary)
            except Exception as e:
                self.report.warning(
                    title="Failed to process config-file dictionary",
                    message="Error while processing a config-file dictionary",
                    context=dataset_name,
                    exc=e,
                )

    def _emit_xml_dictionary(
        self, dictionary: _XmlDictionary
    ) -> Iterable[MetadataWorkUnit]:
        dataset_name = dictionary.dataset_name
        columns = self._xml_dictionary_columns(dictionary)
        if not columns:
            # ClickHouse reports no structure when the dictionary's <structure>
            # fails to parse. Emitting an empty schema would overwrite the last good one.
            self.report.warning(
                title="Config-file dictionary has no columns",
                message="ClickHouse reported no structure for the dictionary, so its schema was not updated",
                context=f"{dataset_name} (status: {dictionary.status})",
            )
        schema_fields = [
            SchemaFieldClass(
                fieldPath=column["name"],
                type=get_column_type(self.report, dataset_name, column["type"]),
                nativeDataType=column.get("full_type") or str(column["type"]),
                description=column.get("comment") or None,
                nullable=bool(column.get("nullable")),
                recursive=False,
                isPartOfKey=column["name"] in dictionary.key_names,
            )
            for column in columns
        ]
        schema_metadata = (
            get_schema_metadata(
                self.report,
                dataset_name,
                self.platform,
                columns,
                canonical_schema=schema_fields,
            )
            if columns
            else None
        )

        custom_properties = {
            "engine": "Dictionary",
            "origin": dictionary.origin,
            "status": dictionary.status,
        }
        # type and source are empty until ClickHouse loads the dictionary.
        if dictionary.dict_type:
            custom_properties["type"] = dictionary.dict_type
        if dictionary.source:
            custom_properties["source"] = dictionary.source

        dataset = Dataset(
            platform=self.platform,
            # Dataset skips make_dataset_urn_with_platform_instance, which every
            # reference to this dictionary goes through.
            name=dataset_name.lower() if builder.DATASET_URN_TO_LOWER else dataset_name,
            platform_instance=self.config.platform_instance,
            env=self.config.env,
            display_name=dictionary.name,
            description=dictionary.comment or None,
            custom_properties=custom_properties,
            subtype=DatasetSubTypes.TABLE,
            schema=schema_metadata,
            parent_container=(
                self.get_database_container_key(
                    dictionary.database, dictionary.database
                )
                if dictionary.database
                else unset
            ),
        )
        dataset_urn = str(dataset.urn)

        if self.config.include_table_lineage and self._all_tables_set is not None:
            source_path = _dictionary_source_table(dictionary.source)
            if source_path is not None:
                if source_path in self._all_tables_set:
                    dataset.set_upstreams(
                        [
                            UpstreamClass(
                                dataset=self._dataset_urn(source_path),
                                type=DatasetLineageTypeClass.COPY,
                            )
                        ]
                    )
                else:
                    self.report.warning(
                        title="Config-file dictionary source table not visible",
                        message="Skipped upstream lineage because the source table is not among the tables visible to the DataHub user",
                        context=f"{dataset_name}: {source_path}",
                    )

        if self._save_schema_to_resolver():
            if schema_metadata is not None:
                self.aggregator.register_schema(dataset_urn, schema_metadata)
            self.discovered_datasets.add(dataset_name)

        yield from dataset.as_workunits()

        if self.config.domain and self.domain_registry:
            yield from get_domain_wu(
                dataset_name=dataset_name,
                entity_urn=dataset_urn,
                domain_config=self.config.domain,
                domain_registry=self.domain_registry,
            )

    def _get_all_tables(self) -> Set[str]:
        all_tables_query: str = textwrap.dedent(
            """\
        SELECT database, name AS table_name
          FROM system.tables
         WHERE name NOT LIKE '.inner%'"""
        )

        all_tables_set = set()

        url = self.config.get_sql_alchemy_url()
        logger.debug(f"sql_alchemy_url={url}")
        engine = create_engine(url, **self.config.options)
        with engine.connect() as conn:
            for db_row in conn.execute(text(all_tables_query)).mappings():
                all_tables_set.add(f"{db_row['database']}.{db_row['table_name']}")

        return all_tables_set

    def _populate_lineage_map(
        self, query: str, lineage_type: LineageCollectorType
    ) -> None:
        """
        This method generate table level lineage based with the given query.
        The query should return the following columns: target_schema, target_table, source_table, source_schema

        :param query: The query to run to extract lineage.
        :type query: str
        :param lineage_type: The way the lineage should be processed
        :type lineage_type: LineageType
        return: The method does not return with anything as it directly modify the self._lineage_map property.
        :rtype: None
        """
        assert self._lineage_map is not None

        if self._all_tables_set is None:
            self._all_tables_set = self._get_all_tables()

        url = self.config.get_sql_alchemy_url()
        logger.debug(f"sql_alchemy_url={url}")
        engine = create_engine(url, **self.config.options)

        try:
            with engine.connect() as conn:
                rows = conn.execute(text(query)).mappings().fetchall()
            for db_row in rows:
                dataset_name = f"{db_row['target_schema']}.{db_row['target_table']}"
                if not self.config.database_pattern.allowed(
                    db_row["target_schema"]
                ) or not self.config.table_pattern.allowed(dataset_name):
                    self.report.report_dropped(dataset_name)
                    continue

                # Target
                target_path = (
                    f"{self.config.platform_instance + '.' if self.config.platform_instance else ''}"
                    f"{dataset_name}"
                )
                target = LineageItem(
                    dataset=LineageDataset(
                        platform=LineageDatasetPlatform.CLICKHOUSE, path=target_path
                    ),
                    upstreams=set(),
                    collector_type=lineage_type,
                )

                # Source
                platform = LineageDatasetPlatform.CLICKHOUSE
                path = f"{db_row['source_schema']}.{db_row['source_table']}"

                sources = [
                    LineageDataset(
                        platform=platform,
                        path=path,
                    )
                ]

                for source in sources:
                    # Filtering out tables which does not exist in ClickHouse
                    # It was deleted in the meantime
                    if (
                        source.platform == LineageDatasetPlatform.CLICKHOUSE
                        and source.path not in self._all_tables_set
                    ):
                        logger.warning(f"{source.path} missing table")
                        continue

                    target.upstreams.add(source)

                # Merging downstreams if dataset already exists and has downstreams
                if target.dataset.path in self._lineage_map:
                    self._lineage_map[
                        target.dataset.path
                    ].upstreams = self._lineage_map[
                        target.dataset.path
                    ].upstreams.union(target.upstreams)

                else:
                    self._lineage_map[target.dataset.path] = target

                logger.info(
                    f"Lineage[{target}]:{self._lineage_map[target.dataset.path]}"
                )

        except Exception as e:
            logger.warning(
                f"Extracting {lineage_type.name} lineage from ClickHouse failed."
                f"Continuing...\nError was {e}."
            )

    def _populate_lineage(self) -> None:
        # only dictionaries with clickhouse as a source are supported
        table_lineage_query = textwrap.dedent(
            """\
        SELECT extractAll(engine_full, '''(.*?)''')[2] AS source_schema
             , extractAll(engine_full, '''(.*?)''')[3] AS source_table
             , database                                AS target_schema
             , name                                    AS target_table
          FROM system.tables
         WHERE engine IN ('Distributed')
        UNION ALL
        SELECT extract(create_table_query, 'DB ''(.*?)''')    AS source_schema
             , extract(create_table_query, 'TABLE ''(.*?)''') AS source_table
             , database                                       AS target_schema
             , name                                           AS target_table
          FROM system.tables
         WHERE engine IN ('Dictionary')
           AND create_table_query LIKE '%SOURCE(CLICKHOUSE(%'
         ORDER BY target_schema, target_table, source_schema, source_table"""
        )

        view_lineage_query = textwrap.dedent(
            """\
          WITH
              (SELECT groupUniqArray(concat(database, '.', name))
                 FROM system.tables
              ) AS tables
        SELECT substring(source, 1, position(source, '.') - 1) AS source_schema
             , substring(source, position(source, '.') + 1)    AS source_table
             , database                                        AS target_schema
             , name                                            AS target_table
          FROM system.tables
         ARRAY JOIN arrayIntersect(splitByRegexp('[\\s()'']+', create_table_query), tables) AS source
         WHERE engine IN ('View')
           AND NOT (source_schema = target_schema AND source_table = target_table)
         ORDER BY target_schema, target_table, source_schema, source_table"""
        )

        # get materialized view downstream and upstream
        # This query generates 2 types of lineage for materialized views with TO clause:
        # 1. SRC → MV: Source tables referenced in SELECT → materialized view
        # 2. SRC → TO: Source tables → target table (direct lineage)
        materialized_view_lineage_query = textwrap.dedent(
            """\
        SELECT source_schema, source_table, target_schema, target_table
          FROM (
                  WITH
                      (SELECT groupUniqArray(concat(database, '.', name))
                         FROM system.tables
                      ) AS tables
                -- Part 1: SRC → MV (source tables → materialized view)
                SELECT substring(source, 1, position(source, '.') - 1) AS source_schema
                     , substring(source, position(source, '.') + 1)    AS source_table
                     , database                                        AS target_schema
                     , name                                            AS target_table
                     , extract(create_table_query, 'TO (\\S+)')     AS extract_to
                  FROM system.tables
                 ARRAY JOIN arrayIntersect(splitByRegexp('[\\s()'']+', create_table_query), tables) AS source
                 WHERE engine IN ('MaterializedView')
                   AND NOT (source_schema = target_schema AND source_table = target_table)
                   AND source <> extract_to
                 UNION ALL
                -- Part 2: SRC → TO (source tables → target table, direct lineage)
                SELECT substring(source, 1, position(source, '.') - 1) AS source_schema
                     , substring(source, position(source, '.') + 1)    AS source_table
                     , substring(extract_to, 1, position(extract_to, '.') - 1) AS target_schema
                     , substring(extract_to, position(extract_to, '.') + 1)    AS target_table
                     , extract(create_table_query, 'TO (\\S+)')     AS extract_to
                  FROM system.tables
                 ARRAY JOIN arrayIntersect(splitByRegexp('[\\s()'']+', create_table_query), tables) AS source
                 WHERE engine IN ('MaterializedView')
                   AND NOT (source_schema = target_schema AND source_table = target_table)
                   AND source <> extract_to
                   AND source <> concat(database, '.', name)
                   AND extract_to <> '')
         ORDER BY target_schema, target_table, source_schema, source_table"""
        )

        if not self._lineage_map:
            self._lineage_map = defaultdict()

        if self.config.include_tables:
            # Populate table level lineage for dictionaries and distributed tables
            self._populate_lineage_map(
                query=table_lineage_query, lineage_type=LineageCollectorType.TABLE
            )

        if self.config.include_views:
            # Populate table level lineage for views
            self._populate_lineage_map(
                query=view_lineage_query, lineage_type=LineageCollectorType.VIEW
            )

        if self.config.include_materialized_views:
            # Populate table level lineage for materialized_views
            self._populate_lineage_map(
                query=materialized_view_lineage_query,
                lineage_type=LineageCollectorType.MATERIALIZED_VIEW,
            )

    def get_lineage_mcp(
        self, dataset_urn: str
    ) -> Optional[MetadataChangeProposalWrapper]:
        dataset_key = mce_builder.dataset_urn_to_key(dataset_urn)
        if dataset_key is None:
            return None

        if self._lineage_map is None:
            self._populate_lineage()
        assert self._lineage_map is not None

        upstream_lineage: List[UpstreamClass] = []

        if dataset_key.name in self._lineage_map:
            item = self._lineage_map[dataset_key.name]
            for upstream in item.upstreams:
                upstream_table = UpstreamClass(
                    dataset=builder.make_dataset_urn_with_platform_instance(
                        upstream.platform.value,
                        upstream.path,
                        self.config.platform_instance,
                        self.config.env,
                    ),
                    type=item.dataset_lineage_type,
                )
                upstream_lineage.append(upstream_table)

        if not upstream_lineage:
            return None

        mcp = MetadataChangeProposalWrapper(
            entityUrn=dataset_urn,
            aspect=UpstreamLineage(upstreams=upstream_lineage),
        )

        return mcp

    def close(self) -> None:
        if self._query_log_aggregator:
            self._query_log_aggregator.close()
        super().close()
