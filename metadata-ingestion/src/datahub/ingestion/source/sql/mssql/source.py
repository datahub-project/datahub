import logging
import re
import urllib.parse
from typing import (
    TYPE_CHECKING,
    Annotated,
    Any,
    Callable,
    Dict,
    FrozenSet,
    Iterable,
    Iterator,
    List,
    Mapping,
    Optional,
    Sequence,
    Set,
    Tuple,
    Union,
)

import sqlalchemy.dialects.mssql
from pydantic import PrivateAttr, ValidationInfo, field_validator, model_validator
from pydantic.fields import Field
from sqlalchemy import create_engine, event, inspect, text
from sqlalchemy.engine import URL, make_url
from sqlalchemy.engine.base import Connection, Engine
from sqlalchemy.engine.reflection import Inspector
from sqlalchemy.exc import (
    DatabaseError,
    DBAPIError,
    InterfaceError,
    OperationalError,
    ProgrammingError,
    ResourceClosedError,
)
from sqlalchemy.sql import quoted_name

import datahub.metadata.schema_classes as models
from datahub.configuration.common import (
    AllowDenyPattern,
    Enables,
    Filters,
    HiddenFromDocs,
)
from datahub.configuration.pattern_utils import UUID_REGEX
from datahub.configuration.validate_field_removal import pydantic_removed_field
from datahub.emitter.mce_builder import (
    make_dataset_urn_with_platform_instance,
)
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.agent.sql_gate import (
    CatalogScope,
)
from datahub.ingestion.agent.verdicts import (
    ClassifyContext,
    Verdict,
    VerdictContext,
    parent_required,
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
from datahub.ingestion.api.incremental_lineage_helper import (
    convert_datajob_input_output_to_patch,
    datajob_lineage_is_empty,
)
from datahub.ingestion.api.source import (
    MetadataWorkUnitProcessor,
    StructuredLogLevel,
)
from datahub.ingestion.api.source_helpers import auto_workunit
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.common.subtypes import (
    DatasetContainerSubTypes,
    JobContainerSubTypes,
    SourceCapabilityModifier,
)
from datahub.ingestion.source.sql.mssql.alias_filter import MSSQLAliasFilter
from datahub.ingestion.source.sql.mssql.job_models import (
    JobStep,
    MSSQLDataFlow,
    MSSQLDataJob,
    MSSQLJob,
    MSSQLProceduresContainer,
    ProcedureDependencies,
    ProcedureDependency,
    ProcedureLineageStream,
    ProcedureParameter,
    StoredProcedure,
)
from datahub.ingestion.source.sql.mssql.query import (
    MSSQL_SYSTEM_DATABASES,
    MSSQLQuery,
    QueryHistorySource,
    is_mssql_system_object,
)
from datahub.ingestion.source.sql.mssql.query_lineage_extractor import (
    MSSQLLineageExtractor,
    QueryLogCache,
)
from datahub.ingestion.source.sql.sql_common import (
    SQLAlchemySource,
    register_custom_type,
)
from datahub.ingestion.source.sql.sql_config import (
    BasicSQLAlchemyConfig,
    ProbeEngineSettings,
    sql_structural_verdict,
)
from datahub.ingestion.source.sql.sql_report import SQLSourceReport
from datahub.ingestion.source.sql.sqlalchemy_uri import make_sqlalchemy_uri
from datahub.ingestion.source.sql.stored_procedures.base import (
    generate_procedure_lineage,
)
from datahub.ingestion.source.usage.usage_common import BaseUsageConfig
from datahub.metadata.schema_classes import (
    DataJobInputOutputClass,
    ForeignKeyConstraintClass,
    MetadataChangeProposalClass,
    SchemaFieldClass,
)
from datahub.sql_parsing.sql_parsing_aggregator import SqlParsingAggregator
from datahub.utilities.file_backed_collections import FileBackedList

if TYPE_CHECKING:
    from datahub.ingestion.agent.sql_passthrough import QueryBudget
    from datahub.ingestion.source.sqlalchemy_profiler.sqlalchemy_profiler import (
        SQLAlchemyProfiler,
    )

logger: logging.Logger = logging.getLogger(__name__)

# MSSQL uses 3-part naming: database.schema.table
MSSQL_QUALIFIED_NAME_PARTS = 3


def _validate_int_range(
    value: int, field_name: str, min_val: int, max_val: Optional[int] = None
) -> int:
    """
    Helper to validate integer is within acceptable range.

    Raises ValueError with descriptive message if validation fails.
    """
    if value < min_val:
        min_desc = (
            "positive"
            if min_val == 1
            else "non-negative"
            if min_val == 0
            else f">= {min_val}"
        )
        raise ValueError(
            f"{field_name} must be {min_desc}. Please set it to a value >= {min_val}."
        )

    if max_val is not None and value > max_val:
        raise ValueError(
            f"{field_name} must be <= {max_val} to avoid memory issues. "
            f"Please reduce the value to {max_val} or less."
        )

    return value


def _validate_string_list_limits(
    value: Optional[List[str]],
    field_name: str,
    max_count: int,
    max_item_length: int,
) -> Optional[List[str]]:
    """
    Helper to validate list of strings has reasonable limits.

    Raises ValueError with descriptive message if validation fails.
    """
    if value is None:
        return value

    if len(value) > max_count:
        raise ValueError(
            f"{field_name} cannot exceed {max_count} patterns (got {len(value)})"
        )

    for i, item in enumerate(value):
        if not item or not item.strip():
            raise ValueError(
                f"{field_name}: Pattern at index {i} is empty or whitespace-only"
            )

        if len(item) > max_item_length:
            raise ValueError(
                f"{field_name}: Pattern at index {i} exceeds {max_item_length} characters (got {len(item)})"
            )

    return value


register_custom_type(sqlalchemy.dialects.mssql.BIT, models.BooleanTypeClass)
register_custom_type(sqlalchemy.dialects.mssql.MONEY, models.NumberTypeClass)
register_custom_type(sqlalchemy.dialects.mssql.SMALLMONEY, models.NumberTypeClass)
register_custom_type(sqlalchemy.dialects.mssql.SQL_VARIANT, models.UnionTypeClass)
register_custom_type(sqlalchemy.dialects.mssql.UNIQUEIDENTIFIER, models.StringTypeClass)

# Patterns copied from Snowflake source
DEFAULT_TEMP_TABLES_PATTERNS = [
    r".*\.FIVETRAN_.*_STAGING\..*",  # fivetran
    r".*__DBT_TMP$",  # dbt (for databases without native temp tables; MSSQL uses #temp instead)
    rf".*\.SEGMENT_{UUID_REGEX}",  # segment
    rf".*\.STAGING_.*_{UUID_REGEX}",  # stitch
    r".*\.(GE_TMP_|GE_TEMP_|GX_TEMP_)[0-9A-F]{8}",  # great expectations
]

# A denial applies to the whole database, so it is worth remembering; every other
# SQL Server error is per-statement and must not be.
_PERMISSION_DENIED_ERROR_NUMBERS = frozenset({229, 230, 262, 297, 300})
# pyodbc and pymssql leave the error number only in the message text, as "(229)" and
# "(229, b'...')". Requiring the bracket or comma avoids matching row counts.
_BRACKETED_NUMBER = re.compile(r"\((\d+)[,)]")


def _is_permission_denied(exc: DBAPIError) -> bool:
    """Whether the server refused the statement for lack of permission.

    pytds records the number on the wrapped exception; other drivers do not.
    """
    orig = getattr(exc, "orig", None)
    number = getattr(orig, "msg_no", None) or getattr(orig, "number", None)
    if isinstance(number, int) and number:
        return number in _PERMISSION_DENIED_ERROR_NUMBERS
    return any(
        int(found) in _PERMISSION_DENIED_ERROR_NUMBERS
        for found in _BRACKETED_NUMBER.findall(str(orig or exc))
    )


def database_name_from_url(url: URL) -> str:
    """What ingestion calls the database an engine is on (get_db_name).

    The URL's database, or DATABASE= inside an ODBC connect string; "" when
    neither names one, in which case the login's default database is used and
    ingestion qualifies nothing with it.
    """
    if url.database:
        return str(url.database).strip('"')
    query = url.query
    if "odbc_connect" in query:
        # According to the ODBC connection keywords: https://learn.microsoft.com/en-us/sql/connect/odbc/dsn-connection-string-attribute?view=sql-server-ver17#supported-dsnconnection-string-keywords-and-connection-attributes
        database = re.search(
            r"DATABASE=([^;]*);",
            urllib.parse.unquote_plus(str(query["odbc_connect"])),
            flags=re.IGNORECASE,
        )
        if database and database.group(1):
            return database.group(1)
    return ""


def _handle_sql_variant_as_string(value: bytes) -> str:
    try:
        return value.decode("utf-16le")
    except UnicodeDecodeError:
        return value.decode("Windows-1251")


def add_sql_variant_converter(dbapi_connection: Any) -> None:
    """Teach a pyodbc connection to read sql_variant (ODBC type -150).

    sys.extended_properties.value is sql_variant, so without this every
    description read over ODBC raises.
    """
    # see https://stackoverflow.com/questions/45677374/pandas-pyodbc-odbc-sql-type-150-is-not-yet-supported
    # and https://stackoverflow.com/questions/11671170/adding-output-converter-to-pyodbc-connection-in-sqlalchemy
    try:
        dbapi_connection.add_output_converter(-150, _handle_sql_variant_as_string)
    except AttributeError as e:
        logger.debug(
            "Failed to mount output converter for MSSQL data type -150 due to %s",
            e,
        )


def _read_sql_variant_on_each_connection(engine: Engine) -> None:
    """_add_output_converters for the probe's engine, which never runs
    SQLServerSource.__init__, where ingestion installs it. pyodbc only: the
    converter is an ODBC hook."""
    if engine.dialect.driver != "pyodbc":
        return

    def _on_connect(dbapi_connection: Any, _record: Any) -> None:
        add_sql_variant_converter(dbapi_connection)

    event.listen(engine, "connect", _on_connect)


def procedure_full_name(database: str, schema: str, procedure: str) -> str:
    """The name procedure_pattern is matched against, never lowercased."""
    return f"{database}.{schema}.{procedure}"


def qualified_identifier(
    config: "SQLServerConfig",
    current_database: Optional[str],
    schema: str,
    entity: str,
) -> str:
    """SQLServerSource.get_identifier, given the database ingestion is
    walking (None for a recipe that reads one database)."""
    regular = f"{schema}.{entity}"
    qualified_table_name = regular
    if config.database:
        qualified_table_name = f"{config.database}.{regular}"
    if current_database:
        qualified_table_name = f"{current_database}.{regular}"
    return (
        qualified_table_name.lower()
        if config.convert_urns_to_lowercase
        else qualified_table_name
    )


class SQLServerConfig(BasicSQLAlchemyConfig, BaseUsageConfig):
    host_port: str = Field(default="localhost:1433", description="MSSQL host URL.")
    scheme: HiddenFromDocs[str] = Field(default="mssql+pytds")

    # TODO: rename to include_procedures ?
    # SQLAlchemySource.get_schema_level_workunits reaches
    # loop_stored_procedures only when this is set.
    include_stored_procedures: Annotated[
        bool, Enables(JobContainerSubTypes.STORED_PROCEDURE)
    ] = Field(
        default=True,
        description="Include ingest of stored procedures. Requires access to the 'sys' schema.",
    )
    include_stored_procedures_code: bool = Field(
        default=True, description="Include information about object code."
    )
    procedure_pattern: Annotated[
        AllowDenyPattern, Filters(JobContainerSubTypes.STORED_PROCEDURE)
    ] = Field(
        default=AllowDenyPattern.allow_all(),
        description="Regex patterns for stored procedures to filter in ingestion."
        "Specify regex to match the entire procedure name in database.schema.procedure_name format. e.g. to match all procedures starting with customer in Customer database and public schema, use the regex 'Customer.public.customer.*'",
    )
    include_jobs: bool = Field(
        default=True,
        description="Include ingest of MSSQL Jobs. Requires access to the 'msdb' and 'sys' schema.",
    )
    include_descriptions: bool = Field(
        default=True, description="Include table descriptions information."
    )
    _use_odbc_removed = pydantic_removed_field("use_odbc", month="January", year=2026)
    uri_args: Dict[str, str] = Field(
        default={},
        description="Arguments to URL-encode when connecting. See https://docs.microsoft.com/en-us/sql/connect/odbc/dsn-connection-string-attribute?view=sql-server-ver15.",
    )
    database_pattern: Annotated[
        AllowDenyPattern, Filters(DatasetContainerSubTypes.DATABASE)
    ] = Field(
        default=AllowDenyPattern.allow_all(),
        description="Regex patterns for databases to filter in ingestion.",
    )
    database: Optional[str] = Field(
        default=None,
        description="database (catalog). If set to Null, all databases will be considered for ingestion.",
    )
    convert_urns_to_lowercase: bool = Field(
        default=False,
        description="Enable to convert the SQL Server assets urns to lowercase",
    )
    convert_column_urns_to_lowercase: bool = Field(
        default=False,
        description="When enabled, converts column URNs to lowercase to ensure cross-platform compatibility.",
    )
    include_lineage: bool = Field(
        default=True,
        description="Enable lineage extraction for stored procedures",
    )
    include_containers_for_pipelines: bool = Field(
        default=False,
        description="Enable the container aspects ingestion for both pipelines and tasks. Note that this feature requires the corresponding model support in the backend, which was introduced in version 0.15.0.1.",
    )
    temporary_tables_pattern: List[str] = Field(
        default=DEFAULT_TEMP_TABLES_PATTERNS,
        description="[Advanced] Regex patterns for temporary tables to filter in lineage ingestion. Specify regex to "
        "match the entire table name in database.schema.table format. Defaults are to set in such a way "
        "to ignore the temporary staging tables created by known ETL tools.",
    )
    quote_schemas: bool = Field(
        default=False,
        description="Represent a schema identifiers combined with quoting preferences. See [sqlalchemy quoted_name docs](https://docs.sqlalchemy.org/en/20/core/sqlelement.html#sqlalchemy.sql.expression.quoted_name).",
    )
    _is_odbc: bool = PrivateAttr(default=False)
    is_aws_rds: Optional[bool] = Field(
        default=None,
        description="Indicates if the SQL Server instance is running on AWS RDS. When None (default), automatic detection will be attempted using server name analysis.",
    )

    include_query_lineage: bool = Field(
        default=False,
        description=(
            "Enable query-based lineage extraction from Query Store or DMVs. "
            "Query Store is preferred (SQL Server 2016+) and must be enabled on the database. "
            "Falls back to DMV-based extraction (sys.dm_exec_cached_plans) for older versions. "
            "Requires VIEW SERVER STATE permission. See documentation for setup instructions."
        ),
    )

    query_history_source: QueryHistorySource = Field(
        default=QueryHistorySource.QUERY_STORE,
        description=(
            "Where include_query_lineage reads query history from. `query_store` "
            "(default) uses Query Store, falling back to plan-cache DMVs, and has no "
            "user attribution. `audit_log` reads a SQL Server Audit / Azure SQL "
            "Auditing log capturing BATCH_COMPLETED_GROUP, and `extended_events` "
            "reads an Extended Events event_file capturing sql_batch_completed / "
            "rpc_completed; both record the login that ran each query, so usage "
            "statistics include users."
        ),
    )

    query_history_path: Optional[str] = Field(
        default=None,
        description=(
            "Location of the audit or Extended Events files for `audit_log` / "
            "`extended_events`: a file pattern such as `/var/opt/mssql/audit/MyAudit*.sqlaudit` "
            "or `D:\\XE\\queries*.xel`, or an Azure Blob Storage URL prefix such as "
            "`https://<account>.blob.core.windows.net/sqldbauditlogs/<server>/`. When "
            "omitted, the connector looks for a started file audit or running event "
            "session; Azure SQL Database audits must be configured explicitly."
        ),
    )

    email_domain: Optional[str] = Field(
        default=None,
        description=(
            "Appended to SQL Server logins that are not already emails when mapping "
            "query authors to DataHub users, e.g. `example.com` maps `CORP\\jdoe` to "
            "`jdoe@example.com`. Only used with `audit_log` / `extended_events`."
        ),
    )

    max_queries_to_extract: int = Field(
        default=1000,
        description=(
            "Maximum number of queries to extract for lineage analysis. "
            "Queries are prioritized by execution time and frequency."
        ),
    )

    min_query_calls: int = Field(
        default=1,
        description=(
            "Minimum number of executions required for a query to be included. "
            "Set higher to focus on frequently-used queries."
        ),
    )

    query_exclude_patterns: Optional[List[str]] = Field(
        default=None,
        description=(
            "SQL LIKE patterns to exclude from query extraction. "
            "Example: ['%sys.%', '%temp_%'] to exclude system and temp tables."
        ),
    )

    include_query_usage_statistics: bool = Field(
        default=True,
        description=(
            "Emit a Query entity for every extracted query executed in the "
            "start_time/end_time window, including read-only queries that produce no "
            "lineage, with per-query execution counts. Queries appear on each table's Queries tab. Only applies when "
            "include_query_lineage is enabled. Query Store and DMVs do not record the "
            "executing user, so queries have no user attribution."
        ),
    )

    include_usage_statistics: bool = Field(
        default=False,
        description=(
            "Generate usage statistics from query history. Requires include_query_lineage to be enabled. "
            "Collects metrics like unique user counts, query frequencies, and column access patterns. "
            "Statistics appear in DataHub UI under the Dataset Profile > Usage tab."
        ),
    )

    @field_validator("uri_args", mode="after")
    @classmethod
    def validate_uri_args(
        cls, v: Dict[str, Any], info: ValidationInfo, **kwargs: Any
    ) -> Dict[str, Any]:
        is_odbc = info.context.get("is_odbc", False) if info.context else False
        if is_odbc and not info.data["sqlalchemy_uri"] and "driver" not in v:
            raise ValueError(
                "uri_args must contain a 'driver' option when using mssql-odbc source type"
            )
        elif not is_odbc and v:
            raise ValueError(
                "uri_args is not supported for source type 'mssql'. Use source type 'mssql-odbc' instead."
            )
        return v

    @classmethod
    def probe_validation_context(cls, source_type: str) -> Optional[Dict[str, object]]:
        # SQLServerSource.create validates through this too: the registered
        # name is the only thing that tells an ODBC recipe from a pytds one,
        # and validate_uri_args reads it from the context.
        return {"is_odbc": source_type == "mssql-odbc"}

    @model_validator(mode="after")
    def _record_odbc(self, info: ValidationInfo) -> "SQLServerConfig":
        # Only when validated with a context: validate_assignment reruns this
        # without one, and must not forget the driver.
        if info.context and "is_odbc" in info.context:
            self._is_odbc = bool(info.context["is_odbc"])
        return self

    def uses_odbc(self) -> bool:
        """Whether this recipe connects through pyodbc: the source type it
        was validated for (probe_validation_context)."""
        return self._is_odbc

    def database_url(self, database: Optional[str] = None) -> str:
        """The URL ingestion opens `database` with; the recipe's own when
        None. get_inspectors and the probe both dial this."""
        return self.get_sql_alchemy_url(current_db=database, is_odbc=self.uses_odbc())

    def probe_sql_alchemy_url(self) -> str:
        return self.database_url()

    def schema_argument(self, schema: str) -> Union[str, quoted_name]:
        """`schema` as get_allowed_schemas hands it to the dialect, which reads
        an unquoted `a.b` as database `a`, owner `b`."""
        return quoted_name(schema, True) if self.quote_schemas else schema

    def is_single_database_recipe(self) -> bool:
        # The condition get_inspectors branches on: one inspector, no
        # enumeration, no database_pattern, no system-database exclusion.
        return bool(self.database) or bool(self.sqlalchemy_uri)

    def pinned_database_name(self) -> str:
        """What get_db_name reports for a single-database recipe's inspector.

        "" when the connection names no database, so the login's default one
        is read and its name is not knowable without connecting.
        """
        # Not cached: validate_assignment can change the fields it reads, and
        # parsing the URL is cheap next to the verdicts that ask for it.
        return database_name_from_url(make_url(self.database_url()))

    def probe_engine_settings(self, budget: "QueryBudget") -> ProbeEngineSettings:
        return (
            super()
            .probe_engine_settings(budget)
            .followed_by(_read_sql_variant_on_each_connection)
        )

    @classmethod
    def probe_sqlglot_dialect(cls) -> Optional[str]:
        # sqlglot's name for T-SQL, pinned rather than resolved through the
        # "mssql" platform alias so the grammar cannot change under the gate.
        return "tsql"

    @field_validator("max_queries_to_extract")
    @classmethod
    def validate_max_queries_to_extract(cls, value: int) -> int:
        """Validate max_queries_to_extract is within reasonable range."""
        return _validate_int_range(
            value, "max_queries_to_extract", min_val=1, max_val=10000
        )

    @field_validator("min_query_calls")
    @classmethod
    def validate_min_query_calls(cls, value: int) -> int:
        """Validate min_query_calls is non-negative."""
        return _validate_int_range(value, "min_query_calls", min_val=0)

    @field_validator("query_exclude_patterns")
    @classmethod
    def validate_query_exclude_patterns(
        cls, value: Optional[List[str]]
    ) -> Optional[List[str]]:
        """Validate query_exclude_patterns has reasonable limits."""
        return _validate_string_list_limits(
            value, "query_exclude_patterns", max_count=100, max_item_length=500
        )

    @model_validator(mode="after")
    def warn_query_usage_statistics_without_query_lineage(self) -> "SQLServerConfig":
        # Defaults to True, so only warn when the user set it explicitly.
        if (
            "include_query_usage_statistics" in self.model_fields_set
            and self.include_query_usage_statistics
            and not self.include_query_lineage
        ):
            logger.warning(
                "include_query_usage_statistics has no effect unless include_query_lineage is enabled."
            )
        return self

    @model_validator(mode="after")
    def validate_query_history_source(self) -> "SQLServerConfig":
        if self.query_history_source == QueryHistorySource.QUERY_STORE:
            ignored = [
                name
                for name in ("query_history_path", "email_domain")
                if getattr(self, name) is not None
            ]
            if ignored:
                raise ValueError(
                    f"{', '.join(ignored)} only apply to query_history_source: "
                    "audit_log or extended_events."
                )
        elif not self.include_query_lineage:
            raise ValueError(
                f"query_history_source: {self.query_history_source.value} requires "
                "include_query_lineage: true."
            )
        return self

    @model_validator(mode="after")
    def validate_usage_statistics_dependency(self) -> "SQLServerConfig":
        """Validate that include_usage_statistics requires include_query_lineage."""
        if self.include_usage_statistics and not self.include_query_lineage:
            raise ValueError(
                "include_usage_statistics requires include_query_lineage to be enabled. "
                "Please add 'include_query_lineage: true' to your configuration."
            )
        return self

    # --- Agent probe contract (see datahub.ingestion.agent.probe_methods) ---
    def list_databases(self, conn: Connection) -> List[str]:
        # Raw database listing shared by get_inspectors() and the probe's
        # `databases` command (SqlServerMetadataProbe) -- no database_pattern
        # applied here; get_inspectors() applies it, and the probe leaves it to
        # `probe filter`, so the two read the exact same rows instead of each
        # re-deriving the listing SQL.
        return MSSQLQuery.list_databases(conn)

    @classmethod
    def default_databases(cls) -> FrozenSet[str]:
        # Databases this source drops regardless of database_pattern -- SQL
        # Server's own system databases plus the reporting services pair.
        # Same shape as SQLCommonConfig.default_schemas() one level down: lets
        # `probe filter --kind Database` report one of these as
        # excluded_by: "default_database" instead of it silently never
        # appearing. Reuses MSSQLQuery's own exclusion list so the probe and
        # the query it mirrors cannot drift apart.
        return frozenset(MSSQL_SYSTEM_DATABASES)

    def get_sql_alchemy_url(
        self,
        uri_opts: Optional[Dict[str, Any]] = None,
        current_db: Optional[str] = None,
        is_odbc: bool = False,
    ) -> str:
        current_db = current_db or self.database

        scheme = self.scheme
        if is_odbc:
            scheme = "mssql+pyodbc"

            # ODBC requires a database name, otherwise it will interpret host_port
            # as a pre-defined ODBC connection name.
            current_db = current_db or "master"

        uri: str = self.sqlalchemy_uri or make_sqlalchemy_uri(
            scheme,  # type: ignore
            self.username,
            self.password.get_secret_value() if self.password else None,
            self.host_port,  # type: ignore
            current_db,
            uri_opts=uri_opts,
        )
        if is_odbc:
            final_uri_args = self.uri_args.copy()
            if final_uri_args and current_db:
                final_uri_args.update({"database": current_db})

            uri = (
                f"{uri}?{urllib.parse.urlencode(final_uri_args)}"
                if final_uri_args
                else uri
            )
        return uri

    @property
    def db(self):
        return self.database

    def probe_match_target(self, ctx: ClassifyContext) -> Optional[str]:
        if ctx.kind != JobContainerSubTypes.STORED_PROCEDURE:
            return super().probe_match_target(ctx)
        # loop_stored_procedures: f"{db_name}.{schema}.{name}", by hand and
        # never lowercased -- get_identifier (the default route) would
        # lowercase it under convert_urns_to_lowercase, a string ingestion
        # never matches.
        if parent_required(ctx):
            return None
        schema = ctx.parent_path[-1]
        if self.is_single_database_recipe():
            # get_db_name of the one inspector, whatever --parent says; a
            # --parent naming another database is excluded by the Database
            # verdict above it.
            database = self.pinned_database_name()
        else:
            database = ctx.parent_path[-2] if len(ctx.parent_path) > 1 else ""
        if database:
            return procedure_full_name(database, schema, ctx.name)
        if self.is_single_database_recipe():
            # No target to get right: ingestion emits no procedure here, and
            # probe_verdict_override says so and why.
            return None
        ctx.warn(
            "no database given, so procedures were judged on their bare "
            "names; procedure_pattern matches database.schema.procedure, so "
            "pass the database and the schema as --parent"
        )
        return None

    def probe_ancestor_kinds(self, kind: str) -> Optional[Sequence[str]]:
        # loop_stored_procedures runs inside the allowed-schema loop of each
        # allowed database (SQLAlchemySource.get_schema_level_workunits).
        if kind == JobContainerSubTypes.STORED_PROCEDURE:
            return (DatasetContainerSubTypes.DATABASE, DatasetContainerSubTypes.SCHEMA)
        return super().probe_ancestor_kinds(kind)

    def probe_verdict_override(self, ctx: VerdictContext) -> Optional[Verdict]:
        # get_inspectors' single-inspector branch: the pin is read whatever
        # database_pattern and MSSQL_SYSTEM_DATABASES say, and nothing else
        # is. So a pinned recipe's databases skip sql_structural_verdict on
        # purpose: a pinned `master` is read.
        if ctx.kind == JobContainerSubTypes.STORED_PROCEDURE:
            unpinned = self._unpinned_procedure_verdict(ctx)
            if unpinned is not None:
                return unpinned
            return sql_structural_verdict(self, ctx)
        if (
            ctx.kind != DatasetContainerSubTypes.DATABASE
            or not self.is_single_database_recipe()
        ):
            return sql_structural_verdict(self, ctx)
        pinned = self.pinned_database_name()
        if not pinned:
            # The login's default database -- often `master` -- whose name is
            # not knowable offline. Included rather than left to the default
            # rules: the single branch consults neither database_pattern nor the
            # system list, so either excluding it would be a verdict ingestion
            # never makes, and one inherited by every table under it.
            ctx.warn(
                "this recipe's connection names no database, so ingestion reads "
                "only the login's default one, whatever database_pattern and "
                "the system-database list say; a database named here is read "
                "only if it is that default, which cannot be told without "
                "connecting"
            )
            return Verdict.include()
        if ctx.name.casefold() == pinned.casefold():
            return Verdict.include()
        return Verdict.exclude("sqlalchemy_uri" if self.sqlalchemy_uri else "database")

    def _unpinned_procedure_verdict(self, ctx: VerdictContext) -> Optional[Verdict]:
        # loop_stored_procedures reads `[{get_db_name}].[sys].[procedures]`;
        # with no database in the connection that is `[]`, which SQL Server
        # rejects as an empty identifier, so the schema's procedures are
        # reported as a failure and none is emitted, whatever
        # procedure_pattern says.
        if ctx.structural is not None:
            return None
        if not self.is_single_database_recipe() or self.pinned_database_name():
            return None
        ctx.warn(
            "this recipe's connection names no database, so ingestion's "
            "procedure listing has no database to read and emits no "
            "procedures; name the database in sqlalchemy_uri (a `database` "
            "field beside it does not reach that query)"
        )
        return Verdict.exclude("sqlalchemy_uri")

    def probe_filter_target(
        self,
        schema: str,
        entity: str,
        warn: Callable[[str], None],
        database: Optional[str] = None,
    ) -> Optional[str]:
        # get_identifier qualifies with current_database, which ingestion sets
        # to each database as it walks them (the node's Database ancestor).
        if self.is_single_database_recipe():
            # get_inspectors' single branch never sets it, so a --parent
            # database must not reach get_identifier: it would prefix a
            # database a sqlalchemy_uri recipe never names, or the caller's
            # spelling of a `database` one. A --parent naming another
            # database is excluded by the Database verdict above, so the
            # target only has to be right for the pin.
            database = None
        elif database is None:
            # Without it get_identifier builds `schema.table`, which
            # ingestion -- always carrying current_database on this kind of
            # recipe -- never matches. Reported, then handed back: None lets
            # sql_probe apply the shared rule with the field it resolved for
            # this kind, so a pattern that filters refuses rather than
            # inverting its verdict on a two-part name.
            warn(
                "this recipe sets no `database`, so ingestion qualifies each "
                "table with the database it was found in; pass that database "
                "as the first --parent, or the name is judged on 'schema.table', "
                "which ingestion never matches"
            )
            return None
        return qualified_identifier(self, database, schema, entity)

    @classmethod
    def probe_provider_class(cls) -> type:
        # lazy: the provider imports this module
        from datahub.ingestion.source.sql.mssql.mssql_probe import (
            SqlServerMetadataProbe,
        )

        return SqlServerMetadataProbe

    @classmethod
    def probe_catalog_scope(cls) -> CatalogScope:
        # `sys` is NOT allowed wholesale: it holds sql_modules (procedure source),
        # syscomments (the same, legacy) and the dm_exec_* dynamic views, which
        # carry executed SQL and cached plans -- our own source reads
        # sys.dm_exec_cached_plans, so this is not hypothetical. Relations are named
        # individually: the ones ingestion reads, plus the structural counterparts
        # an agent would reach for.
        return CatalogScope(
            relations=frozenset(
                {
                    "sys.tables",
                    "sys.views",
                    "sys.columns",
                    "sys.all_columns",
                    "sys.objects",
                    "sys.schemas",
                    "sys.types",
                    "sys.indexes",
                    "sys.index_columns",
                    "sys.foreign_keys",
                    "sys.foreign_key_columns",
                    "sys.key_constraints",
                    "sys.procedures",
                    "sys.parameters",
                    "sys.extended_properties",
                    "sys.databases",
                    # Read by ingestion and omitted at first: the dependency
                    # view drives lineage (source.py), and query_store_options
                    # is Query Store *configuration* -- capture mode and
                    # retention, not captured text. sys.query_store_query_text
                    # is the one that carries statements, and stays out.
                    "sys.sql_expression_dependencies",
                    "sys.database_query_store_options",
                }
            ),
        )


def _is_user_object(name: str) -> bool:
    return not is_mssql_system_object(name)


@platform_name("Microsoft SQL Server", id="mssql")
@config_class(SQLServerConfig)
@support_status(SupportStatus.GA)
@capability(SourceCapability.PLATFORM_INSTANCE, "Enabled by default")
@capability(SourceCapability.DOMAINS, "Supported via the `domain` config field")
@capability(SourceCapability.DATA_PROFILING, "Optionally enabled via configuration")
@capability(SourceCapability.DESCRIPTIONS, "Enabled by default")
@capability(
    SourceCapability.LINEAGE_COARSE,
    "Enabled by default to get lineage for stored procedures via `include_lineage` and for views via `include_view_lineage`",
    subtype_modifier=[
        SourceCapabilityModifier.STORED_PROCEDURE,
        SourceCapabilityModifier.VIEW,
    ],
)
@capability(
    SourceCapability.LINEAGE_FINE,
    "Enabled by default to get lineage for stored procedures via `include_lineage` and for views via `include_view_column_lineage`",
    subtype_modifier=[
        SourceCapabilityModifier.STORED_PROCEDURE,
        SourceCapabilityModifier.VIEW,
    ],
)
@capability(
    SourceCapability.USAGE_STATS,
    "Optionally enabled via `include_query_lineage` with `include_query_usage_statistics` (per-query) and `include_usage_statistics` (per-table); users are attributed with `query_history_source: audit_log` or `extended_events`",
)
@capability(
    SourceCapability.PROBE,
    "Check what a recipe would ingest before running it, with `datahub recipe probe`",
)
class SQLServerSource(SQLAlchemySource):
    """
    Source that extracts metadata from Microsoft SQL Server via SQLAlchemy.

    Implementation notes:
    - Supports both python-tds (mssql) and pyodbc (mssql-odbc) backends
    - Uses MSSQLLineageExtractor for extracting stored procedure and view lineage via T-SQL parsing
    - Implements SqlParsingAggregator for query-based lineage from Query Store or DMVs
    - Fetches extended properties for table and column descriptions
    - Uses three-part naming (database.schema.table) for URN generation
    """

    report: SQLSourceReport
    # Class-level so the probe's config-only shim -- built with __new__, so no
    # __init__ runs -- can call get_identifier before any database is walked.
    # Without it the shim raised, the probe fell back to the bare fqn, and the
    # reported target lost the lowercasing convert_urns_to_lowercase applies:
    # `--parent DBO --name Orders` came back `DBO.Orders` rather than
    # `dbo.orders`, which is the string ingestion matches.
    current_database: Optional[str] = None

    def __init__(
        self,
        config: SQLServerConfig,
        ctx: PipelineContext,
        is_odbc: Optional[bool] = None,
    ):
        if is_odbc is not None and is_odbc != config.uses_odbc():
            # For a config validated without the source type's context. A
            # copy, so the caller's config keeps its own flag.
            config = config.model_copy()
            config._is_odbc = is_odbc
        super().__init__(config, ctx, "mssql")
        self.config: SQLServerConfig = config
        self.current_database: Optional[str] = None
        self.table_descriptions: Dict[str, str] = {}
        self.column_descriptions: Dict[str, str] = {}
        self.stored_procedures: FileBackedList[StoredProcedure] = FileBackedList()
        self.tsql_alias_cleaner: Optional[MSSQLAliasFilter] = None
        self._discovered_table_cache: Dict[str, bool] = {}
        self._discovered_procedure_urns: Optional[Set[str]] = None
        # Databases whose sys.sql_expression_dependencies reads have already failed.
        self._dependency_reads_denied: Set[str] = set()

        self.report = SQLSourceReport()
        if self.config.include_lineage and not self.config.convert_urns_to_lowercase:
            self.report.warning(
                title="Potential issue with lineage",
                message="Lineage may not resolve accurately because 'convert_urns_to_lowercase' is False. To ensure correct lineage, set 'convert_urns_to_lowercase' to True.",
            )
        if (
            self.config.include_lineage
            and not self.config.convert_column_urns_to_lowercase
        ):
            self.report.warning(
                title="Potential issue with column-level lineage",
                message="Lineage may not resolve accurately because 'convert_column_urns_to_lowercase' is False. To ensure correct lineage, set 'convert_column_urns_to_lowercase' to True.",
            )

        if self.config.include_query_lineage:
            if self.config.include_usage_statistics and self.ctx.graph is None:
                raise ValueError(
                    "Usage statistics generation requires a DataHub graph connection (ctx.graph). "
                    "You have enabled 'include_usage_statistics: true' but no graph connection is available. "
                    "Please provide a graph connection in your pipeline configuration or disable usage statistics."
                )
            logger.info("Query-based lineage enabled for mssql source")

        if self.config.include_descriptions:
            for inspector in self.get_inspectors():
                db_name: str = self.get_db_name(inspector)
                with inspector.engine.connect() as conn:
                    if self.config.uses_odbc():
                        self._add_output_converters(conn)
                    self._populate_table_descriptions(conn, db_name)
                    self._populate_column_descriptions(conn, db_name)

    def _create_aggregator(self) -> SqlParsingAggregator:
        if self.config.include_query_lineage:
            return SqlParsingAggregator(
                platform=self.platform,
                platform_instance=self.config.platform_instance,
                env=self.config.env,
                graph=self.ctx.graph,
                # Always True here: query lineage requires lineage generation regardless
                # of the stored-procedure include_lineage flag on the parent class.
                generate_lineage=True,
                generate_queries=True,
                generate_usage_statistics=self.config.include_usage_statistics,
                generate_query_usage_statistics=self.config.include_query_usage_statistics,
                usage_config=self.config,
                eager_graph_load=False,
                is_allowed_table=_is_user_object,
                # Same predicate the stored-procedure path uses: `#temp` names,
                # temporary_tables_pattern matches and anything outside the
                # database/schema/table patterns that wasn't ingested. Those
                # never become Query subjects, usage or lineage targets. Temp
                # tables resolve through to real upstreams only within one
                # session_key: a DMV batch or query-log session, but a single
                # Query Store statement.
                # Only called during gen_metadata(), after discovery.
                is_temp_table=lambda name: not self.is_discovered_table(name),
            )
        return super()._create_aggregator()

    @staticmethod
    def _add_output_converters(conn: Connection) -> None:
        add_sql_variant_converter(conn.connection)

    def _populate_table_descriptions(self, conn: Connection, db_name: str) -> None:
        table_metadata = conn.execute(text(MSSQLQuery.TABLE_DESCRIPTIONS)).mappings()
        for row in table_metadata:
            self.table_descriptions[
                f"{db_name}.{row['schema_name']}.{row['table_name']}"
            ] = row["table_description"]

    def _populate_column_descriptions(self, conn: Connection, db_name: str) -> None:
        column_metadata = conn.execute(
            text(
                """
            SELECT
              SCHEMA_NAME(T.SCHEMA_ID) AS schema_name,
              T.NAME AS table_name,
              C.NAME AS column_name ,
              EP.VALUE AS column_description
            FROM sys.tables AS T
            INNER JOIN sys.all_columns AS C
              ON C.OBJECT_ID = T.[OBJECT_ID]
            INNER JOIN sys.extended_properties AS EP
              ON EP.MAJOR_ID = T.[OBJECT_ID]
              AND EP.MINOR_ID = C.COLUMN_ID
              AND EP.NAME = 'MS_Description'
              AND EP.CLASS = 1
            """
            )
        ).mappings()
        for row in column_metadata:
            self.column_descriptions[
                f"{db_name}.{row['schema_name']}.{row['table_name']}.{row['column_name']}"
            ] = row["column_description"]

    @classmethod
    def create(cls, config_dict: Dict, ctx: PipelineContext) -> "SQLServerSource":
        # Determine ODBC mode based on source type.
        # Use 'mssql-odbc' for ODBC connections, 'mssql' for non-ODBC (pytds) connections.
        source_type = getattr(
            getattr(ctx.pipeline_config, "source", None), "type", None
        )
        # The same hook `probe filter` validates with, so the two cannot
        # disagree about which recipes are ODBC ones.
        context = (
            SQLServerConfig.probe_validation_context(source_type=source_type or "")
            or {}
        )
        config = SQLServerConfig.model_validate(config_dict, context=context)
        return cls(config, ctx)

    def get_table_properties(
        self, inspector: Inspector, schema: str, table: str
    ) -> Tuple[Optional[str], Dict[str, str], Optional[str]]:
        description, properties, location_urn = super().get_table_properties(
            inspector, schema, table
        )
        db_name: str = self.get_db_name(inspector)
        description = self.table_descriptions.get(
            f"{db_name}.{schema}.{table}", description
        )
        return description, properties, location_urn

    def _get_columns(
        self, dataset_name: str, inspector: Inspector, schema: str, table: str
    ) -> List[Dict]:
        # Copy each column: the reflected dicts are the Inspector's cached
        # objects, so attaching descriptions in place would leak into the cache.
        columns: List[Dict] = [
            dict(column)
            for column in super()._get_columns(dataset_name, inspector, schema, table)
        ]
        db_name: str = self.get_db_name(inspector)
        for column in columns:
            description: Optional[str] = self.column_descriptions.get(
                f"{db_name}.{schema}.{table}.{column['name']}",
            )
            if description:
                column["comment"] = description
        return columns

    def get_schema_fields(
        self,
        dataset_name: str,
        columns: Sequence[Mapping[str, Any]],
        inspector: Inspector,
        pk_constraints: Optional[Mapping[str, Any]] = None,
        partition_keys: Optional[List[str]] = None,
        tags: Optional[Dict[str, List[str]]] = None,
    ) -> List[SchemaFieldClass]:
        schema_fields = super().get_schema_fields(
            dataset_name, columns, inspector, pk_constraints, partition_keys, tags
        )
        if self.config.convert_column_urns_to_lowercase:
            for field in schema_fields:
                field.fieldPath = field.fieldPath.lower()
        return schema_fields

    def get_profiler_instance(self, inspector: Inspector) -> "SQLAlchemyProfiler":
        from datahub.ingestion.source.sqlalchemy_profiler.sqlalchemy_profiler import (
            SQLAlchemyProfiler,
        )

        # Profiles attach to schemaMetadata by exact fieldPath match. The schema
        # is lowercased in get_schema_fields when convert_column_urns_to_lowercase
        # is on, so the profiler must emit the same casing or every column
        # profile (and any assertion evaluated against it) fails to resolve.
        field_path_transform: Optional[Callable[[str], str]] = (
            str.lower if self.config.convert_column_urns_to_lowercase else None
        )

        logger.info(
            f"Using SQLAlchemyProfiler for profiling (platform: {self.platform})"
        )
        return SQLAlchemyProfiler(
            conn=inspector.bind,
            report=self.report,
            config=self.config.profiling,
            platform=self.platform,
            env=self.config.env,
            field_path_transform=field_path_transform,
        )

    def get_database_level_workunits(
        self,
        inspector: Inspector,
        database: str,
    ) -> Iterable[MetadataWorkUnit]:
        yield from super().get_database_level_workunits(
            inspector=inspector,
            database=database,
        )
        if self.config.include_jobs:
            try:
                yield from self.loop_jobs(inspector, self.config)
            except Exception as e:
                self.report.failure(
                    message="Failed to list jobs",
                    title="SQL Server Jobs Extraction",
                    context="Error occurred during database-level job extraction",
                    exc=e,
                )

    def _detect_rds_environment(self, conn: Connection) -> bool:
        """
        Detect if running on AWS RDS vs on-premises SQL Server.

        RDS restricts msdb table access; on-prem allows faster direct queries.
        Detection errors fall back to on-prem mode with automatic retry logic.

        IMPORTANT: For production use, set is_aws_rds explicitly in config to avoid
        heuristic detection failures. This method uses best-effort pattern matching.
        """
        if self.config.is_aws_rds is not None:
            logger.info(
                "Using explicit is_aws_rds configuration: %s", self.config.is_aws_rds
            )
            return self.config.is_aws_rds

        try:
            result = conn.execute(text("SELECT @@servername AS server_name")).mappings()
            server_name_row = result.fetchone()
            if server_name_row:
                server_name = server_name_row["server_name"].lower()

                # Primary patterns: Official RDS/AWS domain suffixes (high confidence)
                high_confidence_patterns = [
                    ".rds.amazonaws.com",  # Official RDS endpoint: mydb.abc123.us-east-1.rds.amazonaws.com
                    ".rds.amazonaws.com.cn",  # China region RDS
                ]

                # Secondary patterns: Common AWS naming (medium confidence)
                medium_confidence_patterns = [
                    "-rds-",  # Custom names with RDS marker: mycompany-rds-prod
                    ".ec2-",  # EC2 instance pattern: ip-10-0-0-1.ec2-internal
                ]

                # Tertiary patterns: Prefix-based (low confidence, only match at start)
                # Uses startswith() to avoid false positives like "amazing_server"
                prefix_patterns = [
                    "amazon-",  # Amazon-prefixed: amazon-rds-prod (NOT "amazing")
                    "amzn-",  # AWS standard prefix: amzn-sqlserver-001
                    "aws-",  # AWS-prefixed: aws-rds-db
                ]

                # Check in order of confidence
                is_rds = any(
                    pattern in server_name for pattern in high_confidence_patterns
                )

                if not is_rds:
                    is_rds = any(
                        pattern in server_name for pattern in medium_confidence_patterns
                    )

                if not is_rds:
                    is_rds = any(
                        server_name.startswith(pattern) for pattern in prefix_patterns
                    )

                if is_rds:
                    logger.info(
                        "AWS RDS detected based on server name pattern: %s", server_name
                    )
                else:
                    logger.info(
                        "Non-RDS environment detected (server name: %s). "
                        "If this is incorrect, set 'is_aws_rds: true' in config.",
                        server_name,
                    )

                return is_rds
            else:
                logger.warning(
                    "Could not retrieve server name, assuming non-RDS. "
                    "Set 'is_aws_rds' explicitly in config if needed."
                )
                return False

        except Exception as e:
            logger.warning(
                "Failed to detect RDS environment (error: %s), assuming non-RDS. "
                "Set 'is_aws_rds' explicitly in config to avoid detection issues.",
                e,
            )
            return False

    def _get_jobs(self, conn: Connection, db_name: str) -> Dict[str, Dict[str, Any]]:
        """
        Get job information with environment detection to choose optimal method first.
        """
        is_rds = self._detect_rds_environment(conn)
        methods = (
            [self._get_jobs_via_stored_procedures, self._get_jobs_via_direct_query]
            if is_rds
            else [self._get_jobs_via_direct_query, self._get_jobs_via_stored_procedures]
        )

        return self._get_jobs_with_fallback(conn, db_name, methods, is_rds)

    def _get_jobs_with_fallback(
        self,
        conn: Connection,
        db_name: str,
        methods: List[Callable],
        is_rds: bool,
    ) -> Dict[str, Dict[str, Any]]:
        """Try each method in order, handle all exception types once."""
        context_suffix = "managed" if is_rds else "on_prem"
        env_desc = "managed environment" if is_rds else "on-premises environment"
        last_exception: Optional[Exception] = None

        for method in methods:
            method_name = getattr(
                method, "__name__", getattr(method, "_mock_name", str(method))
            )
            try:
                jobs = method(conn, db_name)
                logger.info("Retrieved jobs using %s (%s)", method_name, env_desc)
                return jobs
            except (DatabaseError, OperationalError, ProgrammingError) as e:
                logger.warning("%s failed: %s", method_name, e)
                last_exception = e
            except (KeyError, TypeError) as e:
                logger.error("Job structure error %s: %s", method_name, e)
                last_exception = e
                self.report.failure(
                    message="Job structure error",
                    title="SQL Server Jobs Extraction",
                    context=f"job_structure_error_{context_suffix}",
                    exc=e,
                )
            except Exception as e:
                logger.error("Unexpected error %s: %s", method_name, e, exc_info=True)
                last_exception = e
                self.report.failure(
                    message="Unexpected error during job extraction",
                    title="SQL Server Jobs Extraction",
                    context=f"job_extraction_error_{context_suffix}",
                    exc=e,
                )

        if is_rds:
            self.report.failure(
                message="Failed to retrieve jobs in managed environment (both stored procedures and direct query). "
                "This is expected on AWS RDS and some managed SQL instances that restrict msdb access. "
                "Jobs extraction will be skipped.",
                title="SQL Server Jobs Extraction",
                context="managed_environment_msdb_restricted",
                exc=last_exception,
            )
        else:
            self.report.failure(
                message="Failed to retrieve jobs in on-premises environment (both direct query and stored procedures). "
                "Verify the DataHub user has SELECT permissions on msdb.dbo.sysjobs and msdb.dbo.sysjobsteps, "
                "or EXECUTE permissions on sp_help_job and sp_help_jobstep.",
                title="SQL Server Jobs Extraction",
                context="on_prem_msdb_permission_denied",
                exc=last_exception,
            )

        logger.error(
            "All job retrieval methods failed for %s",
            "RDS/managed" if is_rds else "on-premises",
        )
        return {}

    def _get_jobs_via_stored_procedures(
        self, conn: Connection, db_name: str
    ) -> Dict[str, Dict[str, Any]]:
        jobs: Dict[str, Dict[str, Any]] = {}

        jobs_result = conn.execute(text("EXEC msdb.dbo.sp_help_job"))
        jobs_data = {}

        for row in jobs_result.mappings():
            job_id = str(row["job_id"])
            jobs_data[job_id] = {
                "job_id": job_id,
                "name": row["name"],
                "description": row.get("description", ""),
                "date_created": row.get("date_created"),
                "date_modified": row.get("date_modified"),
                "enabled": row.get("enabled", 1),
            }

        for job_id, job_info in jobs_data.items():
            try:
                # job_id from sp_help_job output (database metadata)
                steps_result = conn.execute(
                    text("EXEC msdb.dbo.sp_help_jobstep @job_id = :job_id"),
                    {"job_id": job_id},
                )

                job_steps = {}
                for step_row in steps_result.mappings():
                    step_database = step_row.get("database_name", "")
                    if step_database.lower() == db_name.lower() or not step_database:
                        step_data = {
                            "job_id": job_id,
                            "job_name": job_info["name"],
                            "description": job_info["description"],
                            "date_created": job_info["date_created"],
                            "date_modified": job_info["date_modified"],
                            "step_id": step_row["step_id"],
                            "step_name": step_row["step_name"],
                            "subsystem": step_row.get("subsystem", ""),
                            "command": step_row.get("command", ""),
                            "database_name": step_database,
                        }
                        job_steps[step_row["step_id"]] = step_data

                if job_steps:
                    jobs[job_info["name"]] = job_steps

            except (DatabaseError, OperationalError, ProgrammingError) as step_error:
                logger.warning(
                    "Database error retrieving steps for job %s (job may be inaccessible or deleted): %s",
                    job_info["name"],
                    step_error,
                )
                continue
            except (KeyError, TypeError, AttributeError) as struct_error:
                logger.warning(
                    "Data structure error processing steps for job %s: %s. Job will be skipped.",
                    job_info["name"],
                    struct_error,
                )
                continue
            except Exception as unexpected_error:
                logger.error(
                    "Unexpected error retrieving steps for job %s: %s (%s). Job will be skipped.",
                    job_info["name"],
                    unexpected_error,
                    type(unexpected_error).__name__,
                    exc_info=True,
                )
                continue

        return jobs

    def _get_jobs_via_direct_query(
        self, conn: Connection, db_name: str
    ) -> Dict[str, Dict[str, Any]]:
        """
        Original method using direct table access for on-premises SQL Server.
        """
        jobs_data = conn.execute(
            text(
                f"""
            SELECT
                job.job_id,
                job.name,
                job.description,
                job.date_created,
                job.date_modified,
                steps.step_id,
                steps.step_name,
                steps.subsystem,
                steps.command,
                steps.database_name
            FROM
                msdb.dbo.sysjobs job
            INNER JOIN
                msdb.dbo.sysjobsteps steps
            ON
                job.job_id = steps.job_id
            where database_name = '{db_name}'
            """
            )
        ).mappings()

        jobs: Dict[str, Dict[str, Any]] = {}
        for row in jobs_data:
            step_data = dict(
                job_id=row["job_id"],
                job_name=row["name"],
                description=row["description"],
                date_created=row["date_created"],
                date_modified=row["date_modified"],
                step_id=row["step_id"],
                step_name=row["step_name"],
                subsystem=row["subsystem"],
                command=row["command"],
                database_name=row["database_name"],
            )
            if row["name"] in jobs:
                jobs[row["name"]][row["step_id"]] = step_data
            else:
                jobs[row["name"]] = {row["step_id"]: step_data}

        return jobs

    def loop_jobs(
        self,
        inspector: Inspector,
        sql_config: SQLServerConfig,
    ) -> Iterable[MetadataWorkUnit]:
        """
        Loop MS SQL jobs as dataFlow-s.
        Now supports both managed and on-premises SQL Server.
        """
        db_name = self.get_db_name(inspector)

        try:
            with inspector.engine.connect() as conn:
                jobs = self._get_jobs(conn, db_name)

                if not jobs:
                    logger.info("No jobs found for database: %s", db_name)
                    return

                logger.info("Found %d jobs for database: %s", len(jobs), db_name)

                for job_name, job_steps in jobs.items():
                    try:
                        job = MSSQLJob(
                            name=job_name,
                            env=sql_config.env,
                            db=db_name,
                            platform_instance=sql_config.platform_instance,
                        )
                        data_flow = MSSQLDataFlow(entity=job)
                        yield from self.construct_flow_workunits(data_flow=data_flow)
                        yield from self.loop_job_steps(job, job_steps)

                    except Exception as job_error:
                        logger.warning(
                            "Failed to process job %s: %s", job_name, job_error
                        )
                        self.report.warning(
                            message="Failed to process job",
                            title="SQL Server Jobs Extraction",
                            context=job_name,
                            exc=job_error,
                        )
                        continue

        except Exception as e:
            error_message = f"Failed to retrieve jobs for database {db_name}: {e}"
            logger.error(error_message)

            # Provide specific guidance for permission issues
            if "permission" in str(e).lower() or "denied" in str(e).lower():
                permission_guidance = (
                    "For managed SQL Server services, ensure the following permissions are granted:\n"
                    "GRANT EXECUTE ON msdb.dbo.sp_help_job TO datahub_read;\n"
                    "GRANT EXECUTE ON msdb.dbo.sp_help_jobstep TO datahub_read;\n"
                    "For on-premises SQL Server, you may also need:\n"
                    "GRANT SELECT ON msdb.dbo.sysjobs TO datahub_read;\n"
                    "GRANT SELECT ON msdb.dbo.sysjobsteps TO datahub_read;"
                )
                logger.info(permission_guidance)

            raise e

    def loop_job_steps(
        self, job: MSSQLJob, job_steps: Dict[str, Any]
    ) -> Iterable[MetadataWorkUnit]:
        for _step_id, step_data in job_steps.items():
            step = JobStep(
                job_name=job.formatted_name,
                step_name=step_data["step_name"],
                flow=job,
            )
            data_job = MSSQLDataJob(entity=step)
            for data_name, data_value in step_data.items():
                data_job.add_property(name=data_name, value=str(data_value))
            yield from self.construct_job_workunits(data_job)

    def loop_stored_procedures(
        self,
        inspector: Inspector,
        schema: str,
        sql_config: SQLServerConfig,  # type: ignore
    ) -> Iterable[MetadataWorkUnit]:
        """
        Loop schema data for get stored procedures as dataJob-s.
        """
        db_name = self.get_db_name(inspector)
        procedure_flow_name = f"{db_name}.{schema}.stored_procedures"
        mssql_default_job = MSSQLProceduresContainer(
            name=procedure_flow_name,
            env=sql_config.env,
            db=db_name,
            platform_instance=sql_config.platform_instance,
        )
        data_flow = MSSQLDataFlow(entity=mssql_default_job)
        with inspector.engine.connect() as conn:
            procedures_data_list = self._get_stored_procedures(conn, db_name, schema)
            procedures: List[StoredProcedure] = []
            for procedure_data in procedures_data_list:
                full_name = procedure_full_name(db_name, schema, procedure_data["name"])
                if not self.config.procedure_pattern.allowed(full_name):
                    self.report.report_dropped(full_name)
                    continue
                procedures.append(
                    StoredProcedure(flow=mssql_default_job, **procedure_data)
                )

            if procedures:
                yield from self.construct_flow_workunits(data_flow=data_flow)
            for procedure in procedures:
                # Only a schema-level handler exists above, so anything escaping here
                # drops every remaining procedure.
                try:
                    yield from self._process_stored_procedure(conn, procedure)
                except DBAPIError as e:
                    # A dead connection fails every remaining procedure the same way,
                    # so stop instead. pytds often leaves connection_invalidated False
                    # on a disconnect, hence the InterfaceError check.
                    if e.connection_invalidated or isinstance(e, InterfaceError):
                        raise
                    self._report_unprocessed_procedure(procedure, e)
                # pytds raises socket failures as bare OSErrors. ConnectionError is the
                # dead socket; a plain OSError is not (a query timeout is one, and it
                # leaves the connection usable).
                except ConnectionError:
                    raise
                except Exception as e:
                    self._report_unprocessed_procedure(procedure, e)

    def _report_unprocessed_procedure(
        self, procedure: StoredProcedure, exc: Exception
    ) -> None:
        # A failure, not a warning: StaleEntityRemovalHandler suppresses soft-deletion
        # only on a reported failure, and a procedure we skipped must not be deleted.
        self.report.failure(
            title="Failed to process stored procedure",
            message=(
                "The procedure was skipped and its metadata is not up to date. "
                "Stale-entity removal is suppressed for this run so it is not "
                "soft-deleted."
            ),
            context=procedure.full_name,
            exc=exc,
        )

    def _process_stored_procedure(
        self, conn: Connection, procedure: StoredProcedure
    ) -> Iterable[MetadataWorkUnit]:
        data_job = MSSQLDataJob(
            entity=procedure,
        )
        # TODO: because of this upstream and downstream are more dependencies,
        #  can't be used as DataJobInputOutput.
        #  Should be reorganized into lineage.
        dependencies = self._get_procedure_dependencies(conn, procedure)
        if dependencies.upstream is not None:
            data_job.add_property(
                "procedure_depends_on", str(dependencies.upstream.as_property)
            )
        if dependencies.downstream is not None:
            data_job.add_property(
                "depending_on_procedure", str(dependencies.downstream.as_property)
            )
        procedure_definition, procedure_code = self._get_procedure_code(conn, procedure)
        procedure.code = procedure_code
        if procedure_definition:
            data_job.add_property("definition", procedure_definition)
        if procedure_code and self.config.include_stored_procedures_code:
            data_job.add_property("code", procedure_code)
        procedure_inputs = self._get_procedure_inputs(conn, procedure)
        properties = self._get_procedure_properties(conn, procedure)
        data_job.add_property(
            "input parameters", str([param.name for param in procedure_inputs])
        )
        for param in procedure_inputs:
            data_job.add_property(f"parameter {param.name}", str(param.properties))
        for property_name, property_value in properties.items():
            data_job.add_property(property_name, str(property_value))
        if self.config.include_lineage:
            self.stored_procedures.append(procedure)
        yield from self.construct_job_workunits(
            data_job,
            include_lineage=False,
        )

    def _get_procedure_dependencies(
        self, conn: Connection, procedure: StoredProcedure
    ) -> ProcedureDependencies:
        """Read the procedure's catalogue dependencies, each direction independently.

        These queries need VIEW DEFINITION plus SELECT on
        sys.sql_expression_dependencies, granted to db_owner only by default. Reading
        the directions separately keeps one denial from discarding the other's result
        or reporting it as empty. A denial is database-wide, so the first one
        short-circuits the rest of that database.

        Only a missing SELECT raises. SELECT without VIEW DEFINITION silently filters
        the rows instead, which is indistinguishable from having no dependencies.
        """
        if procedure.db in self._dependency_reads_denied:
            return ProcedureDependencies(upstream=None, downstream=None)

        upstream = self._read_dependency_stream(
            lambda: self._get_procedure_upstream(conn, procedure), procedure
        )
        # Re-checked between the reads: a denial on the first applies to the second.
        if procedure.db in self._dependency_reads_denied:
            return ProcedureDependencies(upstream=upstream, downstream=None)

        return ProcedureDependencies(
            upstream=upstream,
            downstream=self._read_dependency_stream(
                lambda: self._get_procedure_downstream(conn, procedure), procedure
            ),
        )

    def _read_dependency_stream(
        self,
        read: Callable[[], ProcedureLineageStream],
        procedure: StoredProcedure,
    ) -> Optional[ProcedureLineageStream]:
        try:
            return read()
        except DBAPIError as e:
            # A dropped connection is an OperationalError too, so it would otherwise
            # read as a permissions problem. pytds reports a disconnect as
            # ClosedConnectionError (an InterfaceError) without setting
            # connection_invalidated, so that needs its own check; a permission denial
            # is never an InterfaceError, so re-raising it is safe.
            if e.connection_invalidated or isinstance(e, InterfaceError):
                raise
            # Only a denial is database-wide. A deadlock or lock timeout on the
            # catalogue views is an OperationalError too, and caching on that would
            # drop dependency properties for the whole database over one blip.
            if _is_permission_denied(e):
                self._dependency_reads_denied.add(procedure.db)
                self.report.warning(
                    title="Permission denied reading stored procedure dependencies",
                    message=(
                        "Grant VIEW DEFINITION on the database and SELECT on "
                        "sys.sql_expression_dependencies to the ingestion principal. "
                        "Dependency properties are omitted for this database and the "
                        "queries are skipped for its remaining procedures."
                    ),
                    context=procedure.full_name,
                    exc=e,
                )
            else:
                self._warn_dependency_read_failed(procedure, e)
            return None
        # A pytds query timeout is the builtin TimeoutError -- an OSError, not a
        # pytds.Error -- so SQLAlchemy never wraps it and the handler above cannot see
        # it. Handled here it costs the dependency properties, like a deadlock on the
        # same query; left to the per-procedure guard it would cost the procedure.
        except ConnectionError:
            raise  # The socket is gone; let the caller stop the schema.
        except OSError as e:
            self._warn_dependency_read_failed(procedure, e)
            return None

    def _warn_dependency_read_failed(
        self, procedure: StoredProcedure, exc: Exception
    ) -> None:
        self.report.warning(
            title="Unable to read stored procedure dependencies",
            message=(
                "Could not query sys.sql_expression_dependencies, so this "
                "procedure's dependency properties are omitted. Other "
                "procedures are unaffected."
            ),
            context=procedure.full_name,
            exc=exc,
        )

    @staticmethod
    def _get_procedure_downstream(
        conn: Connection, procedure: StoredProcedure
    ) -> ProcedureLineageStream:
        downstream_data = conn.execute(
            text(
                f"""
            SELECT DISTINCT OBJECT_SCHEMA_NAME ( referencing_id ) AS [schema],
                OBJECT_NAME(referencing_id) AS [name],
                o.type_desc AS [type]
            FROM sys.sql_expression_dependencies AS sed
            INNER JOIN sys.objects AS o ON sed.referencing_id = o.object_id
            left join sys.objects o1 on sed.referenced_id = o1.object_id
            WHERE referenced_id = OBJECT_ID(N'{procedure.escape_full_name}')
                AND o.type_desc in ('TABLE_TYPE', 'VIEW', 'USER_TABLE')
            """
            )
        ).mappings()
        downstream_dependencies = []
        for row in downstream_data:
            downstream_dependencies.append(
                ProcedureDependency(
                    db=procedure.db,
                    schema=row["schema"],
                    name=row["name"],
                    type=row["type"],
                    env=procedure.flow.env,
                    server=procedure.flow.platform_instance,
                )
            )
        return ProcedureLineageStream(dependencies=downstream_dependencies)

    @staticmethod
    def _get_procedure_upstream(
        conn: Connection, procedure: StoredProcedure
    ) -> ProcedureLineageStream:
        upstream_data = conn.execute(
            text(
                f"""
            SELECT DISTINCT
                coalesce(lower(referenced_database_name), db_name()) AS db,
                referenced_schema_name AS [schema],
                referenced_entity_name AS [name],
                o1.type_desc AS [type]
            FROM sys.sql_expression_dependencies AS sed
            INNER JOIN sys.objects AS o ON sed.referencing_id = o.object_id
            left join sys.objects o1 on sed.referenced_id = o1.object_id
            WHERE referencing_id = OBJECT_ID(N'{procedure.escape_full_name}')
                AND referenced_schema_name is not null
                AND o1.type_desc in ('TABLE_TYPE', 'VIEW', 'SQL_STORED_PROCEDURE', 'USER_TABLE')
            """
            )
        ).mappings()
        upstream_dependencies = []
        for row in upstream_data:
            upstream_dependencies.append(
                ProcedureDependency(
                    db=row["db"],
                    schema=row["schema"],
                    name=row["name"],
                    type=row["type"],
                    env=procedure.flow.env,
                    server=procedure.flow.platform_instance,
                )
            )
        return ProcedureLineageStream(dependencies=upstream_dependencies)

    @staticmethod
    def _get_procedure_inputs(
        conn: Connection, procedure: StoredProcedure
    ) -> List[ProcedureParameter]:
        inputs_data = conn.execute(
            text(
                f"""
            SELECT
                name,
                type_name(user_type_id) AS 'type'
            FROM sys.parameters
            WHERE object_id = object_id('{procedure.escape_full_name}')
            """
            )
        ).mappings()
        inputs_list = []
        for row in inputs_data:
            inputs_list.append(ProcedureParameter(name=row["name"], type=row["type"]))
        return inputs_list

    @staticmethod
    def _get_procedure_code(
        conn: Connection, procedure: StoredProcedure
    ) -> Tuple[Optional[str], Optional[str]]:
        # procedure.db and escape_full_name from sys.procedures (database metadata)
        query = (
            "EXEC ["
            + procedure.db
            + "].dbo.sp_helptext '"
            + procedure.escape_full_name
            + "'"
        )
        try:
            code_data = conn.execute(text(query)).mappings()
        except ProgrammingError:
            logger.warning(
                "Denied permission for read text from procedure '%s'",
                procedure.full_name,
            )
            return None, None
        code_list = []
        code_slice_index = 0
        code_slice_text = "create procedure"
        try:
            for index, row in enumerate(code_data):
                code_list.append(row["Text"])
                if code_slice_text in re.sub(" +", " ", row["Text"].lower()).strip():
                    code_slice_index = index
            definition = "".join(code_list[:code_slice_index])
            code = "".join(code_list[code_slice_index:])

        except ResourceClosedError:
            logger.warning(
                "Connection was closed from procedure '%s'",
                procedure.full_name,
            )
            return None, None
        return definition, code

    @staticmethod
    def _get_procedure_properties(
        conn: Connection, procedure: StoredProcedure
    ) -> Dict[str, Any]:
        properties_data = conn.execute(
            text(
                f"""
            SELECT
                create_date as date_created,
                modify_date as date_modified
            FROM sys.procedures
            WHERE object_id = object_id('{procedure.escape_full_name}')
            """
            )
        ).mappings()
        properties = {}
        for row in properties_data:
            properties = dict(
                date_created=row["date_created"], date_modified=row["date_modified"]
            )
        return properties

    @staticmethod
    def _get_stored_procedures(
        conn: Connection, db_name: str, schema: str
    ) -> List[Dict[str, str]]:
        # The schema is bound and the database bracket-quoted (with `]`
        # doubled), so a name holding a quote or a bracket reads its own
        # procedures instead of breaking -- or rewriting -- the statement.
        database = db_name.replace("]", "]]")
        stored_procedures_data = conn.execute(
            text(
                f"""
            SELECT
                pr.name as procedure_name,
                s.name as schema_name
            FROM
                [{database}].[sys].[procedures] pr
            INNER JOIN
                [{database}].[sys].[schemas] s ON pr.schema_id = s.schema_id
            where s.name = :schema
            """
            ),
            {"schema": str(schema)},
        ).mappings()
        procedures_list = []
        for row in stored_procedures_data:
            procedures_list.append(
                dict(db=db_name, schema=row["schema_name"], name=row["procedure_name"])
            )
        return procedures_list

    def construct_job_workunits(
        self,
        data_job: MSSQLDataJob,
        include_lineage: bool = True,
    ) -> Iterable[MetadataWorkUnit]:
        yield MetadataChangeProposalWrapper(
            entityUrn=data_job.urn,
            aspect=data_job.as_datajob_info_aspect,
        ).as_workunit()

        yield MetadataChangeProposalWrapper(
            entityUrn=data_job.urn,
            aspect=data_job.as_subtypes_aspect,
        ).as_workunit()

        data_platform_instance_aspect = data_job.as_maybe_platform_instance_aspect
        if data_platform_instance_aspect:
            yield MetadataChangeProposalWrapper(
                entityUrn=data_job.urn,
                aspect=data_platform_instance_aspect,
            ).as_workunit()

        if self.config.include_containers_for_pipelines:
            yield MetadataChangeProposalWrapper(
                entityUrn=data_job.urn,
                aspect=data_job.as_container_aspect,
            ).as_workunit()

        if include_lineage:
            yield MetadataChangeProposalWrapper(
                entityUrn=data_job.urn,
                aspect=data_job.as_datajob_input_output_aspect,
            ).as_workunit()

        if (
            self.config.include_stored_procedures_code
            and isinstance(data_job.entity, StoredProcedure)
            and data_job.entity.code is not None
        ):
            yield MetadataChangeProposalWrapper(
                entityUrn=data_job.urn,
                aspect=models.DataTransformLogicClass(
                    transforms=[
                        models.DataTransformClass(
                            queryStatement=models.QueryStatementClass(
                                value=data_job.entity.code,
                                language=models.QueryLanguageClass.SQL,
                            ),
                        )
                    ]
                ),
            ).as_workunit()

    def construct_flow_workunits(
        self,
        data_flow: MSSQLDataFlow,
    ) -> Iterable[MetadataWorkUnit]:
        yield MetadataChangeProposalWrapper(
            entityUrn=data_flow.urn,
            aspect=data_flow.as_dataflow_info_aspect,
        ).as_workunit()

        yield MetadataChangeProposalWrapper(
            entityUrn=data_flow.urn,
            aspect=data_flow.as_subtypes_aspect,
        ).as_workunit()

        data_platform_instance_aspect = data_flow.as_maybe_platform_instance_aspect
        if data_platform_instance_aspect:
            yield MetadataChangeProposalWrapper(
                entityUrn=data_flow.urn,
                aspect=data_platform_instance_aspect,
            ).as_workunit()

        if self.config.include_containers_for_pipelines:
            yield MetadataChangeProposalWrapper(
                entityUrn=data_flow.urn,
                aspect=data_flow.as_container_aspect,
            ).as_workunit()

    def get_foreign_key_metadata(
        self,
        dataset_urn: str,
        schema: str,
        fk_dict: Mapping[str, Any],
        inspector: Inspector,
    ) -> ForeignKeyConstraintClass:
        if self.config.convert_column_urns_to_lowercase:
            fk_dict = {
                **fk_dict,
                "constrained_columns": [
                    f.lower() for f in fk_dict["constrained_columns"]
                ],
                "referred_columns": [f.lower() for f in fk_dict["referred_columns"]],
            }
        return super().get_foreign_key_metadata(dataset_urn, schema, fk_dict, inspector)

    def get_connection_claim_scope(self) -> Optional[str]:
        # A single-database recipe reads only that database, and dataset names start
        # with it. "" means the login's default database, whose name is not known.
        if not self.config.is_single_database_recipe():
            return None
        return self.config.pinned_database_name() or None

    def get_inspectors(self) -> Iterable[Inspector]:
        # This method can be overridden in the case that you want to dynamically
        # run on multiple databases.
        url = self.config.database_url()
        logger.debug("sql_alchemy_url=%s", url)
        engine = create_engine(url, **self.config.options)

        if self.config.is_single_database_recipe():
            inspector = inspect(engine)
            yield inspector
        else:
            with engine.begin() as conn:
                databases = self.config.list_databases(conn)

            for db_name in databases:
                if self.config.database_pattern.allowed(db_name):
                    url = self.config.database_url(db_name)
                    try:
                        engine = create_engine(url, **self.config.options)
                        inspector = inspect(engine)
                    except OperationalError as e:
                        if re.search(r"(?i)login failed", str(e)):
                            logger.warning(
                                f"Error logging in to database {db_name}: {e}"
                            )
                            self.report.warning(
                                message="Error logging in to database",
                                context=db_name,
                                exc=e,
                                log=False,
                            )
                            continue
                        raise
                    self.current_database = db_name
                    yield inspector

    def get_identifier(
        self, *, schema: str, entity: str, inspector: Inspector, **kwargs: Any
    ) -> str:
        return qualified_identifier(self.config, self.current_database, schema, entity)

    def _is_discovered_procedure(self, urn: str) -> bool:
        """True if this run emitted a dataJob for the procedure that URN names.

        Safe to ask here: lineage runs at the end of `get_workunits_internal`, after
        every schema has been walked, so `stored_procedures` is complete. The call
        site composes its URN the same way the procedure's own dataJob does, platform
        instance included, so plain membership is enough.

        Known cost: a genuine call into a database excluded by `database_pattern` is
        dropped with the rest. A dangling edge is worse than a missing one -- nothing
        removes it later, and under `incremental_lineage` a patch never removes.
        """
        if self._discovered_procedure_urns is None:
            self._discovered_procedure_urns = {
                MSSQLDataJob(entity=procedure).urn
                for procedure in self.stored_procedures
            }
        return urn in self._discovered_procedure_urns

    def _filter_procedure_lineage(
        self,
        mcps: Iterable[MetadataChangeProposalWrapper],
        procedure_name: Optional[str] = None,
    ) -> Iterator[MetadataChangeProposalWrapper]:
        """
        Filter out unqualified table URNs from stored procedure lineage.

        Delegates to MSSQLAliasFilter to handle TSQL-specific alias quirks.
        See alias_filter.py module docstring for detailed explanation.
        """
        if self.tsql_alias_cleaner is None:
            platform_instance = self.get_schema_resolver().platform_instance
            self.tsql_alias_cleaner = MSSQLAliasFilter(
                is_discovered_table=self.is_discovered_table,
                platform_instance=platform_instance,
                is_discovered_procedure=self._is_discovered_procedure,
            )

        yield from self.tsql_alias_cleaner.filter_procedure_lineage(
            mcps, procedure_name
        )

    def _populate_aggregator_with_query_history(self) -> None:
        """Populate the shared aggregator with query-history lineage.

        Feeds query-history entries into self.aggregator so they merge with
        view-DDL lineage. MCPs are emitted later by the parent's single
        _generate_aggregator_workunits pass. Keeping all lineage in one
        aggregator prevents double-emit of upstreamLineage (the bug introduced
        by #16084, where a second aggregator SET-overwrote v0 with a partial payload).
        """
        logger.info(
            "Starting query-based lineage extraction from SQL Server query history"
        )

        query_log_found = False
        # One read of a server audit / server-scoped event session serves every
        # database's extractor.
        query_log_cache: QueryLogCache = {}
        for inspector in self.get_inspectors():
            db_name = self.get_db_name(inspector)
            with inspector.engine.connect() as connection:
                lineage_extractor = MSSQLLineageExtractor(
                    config=self.config,
                    connection=connection,
                    report=self.report,
                    sql_aggregator=self.aggregator,
                    default_schema="dbo",
                    query_log_cache=query_log_cache,
                )

                try:
                    lineage_extractor.populate_lineage_from_queries()
                    query_log_found = (
                        query_log_found or lineage_extractor.query_log_found
                    )
                except Exception as e:
                    logger.error(
                        "Unexpected error during query lineage extraction for database '%s': %s. "
                        "Continuing with other lineage sources.",
                        db_name,
                        e,
                    )
                    self.report.failure(
                        message=(
                            "Query lineage extraction failed. "
                            "Check that Query Store is enabled or VIEW SERVER STATE permission is granted. "
                            "See documentation for setup instructions: "
                            "https://datahubproject.io/docs/generated/ingestion/sources/mssql"
                        ),
                        context=db_name,
                        exc=e,
                    )

        if (
            self.config.query_history_source != QueryHistorySource.QUERY_STORE
            and not query_log_found
        ):
            self.report.failure(
                title="No query log available",
                message=(
                    f"query_history_source is {self.config.query_history_source.value} "
                    "but no audit or Extended Events log could be read for any "
                    "database, so no query history was extracted. See the per-database "
                    "warnings."
                ),
            )

    def _generate_aggregator_workunits(self) -> Iterable[MetadataWorkUnit]:
        if self.config.include_query_lineage:
            # Populate shared aggregator with query history before generating MCPs
            # so view lineage (from view definitions) and query lineage merge into
            # a single upstreamLineage MCP per downstream URN.
            self._populate_aggregator_with_query_history()
        yield from super()._generate_aggregator_workunits()

    def get_workunits_internal(self) -> Iterable[MetadataWorkUnit]:
        yield from super().get_workunits_internal()

        # This is done at the end so that we will have access to tables
        # from all databases in schema_resolver and discovered_tables
        if self.stored_procedures:
            logger.info(
                "Processing %d stored procedure(s) for lineage extraction",
                len(self.stored_procedures),
            )

            for procedure in self.stored_procedures:
                with self.report.report_exc(
                    message="Failed to parse stored procedure lineage",
                    context=procedure.full_name,
                    level=StructuredLogLevel.WARN,
                ):
                    for workunit in auto_workunit(
                        self._filter_procedure_lineage(
                            generate_procedure_lineage(
                                schema_resolver=self.get_schema_resolver(),
                                procedure=procedure.to_base_procedure(),
                                procedure_job_urn=MSSQLDataJob(entity=procedure).urn,
                                is_temp_table=lambda name: (
                                    not self.is_discovered_table(name)
                                ),
                                default_db=procedure.db,
                                default_schema=procedure.schema,
                                report_failure=lambda name: (
                                    self._report_procedure_failure(name)
                                ),
                            ),
                            procedure_name=procedure.name,
                        )
                    ):
                        yield workunit

    def get_workunit_processors(self) -> List[Optional[MetadataWorkUnitProcessor]]:
        # Must run after AutoLowercaseUrns and AutoResolveLineageUrns, which need the
        # typed upsert aspect, and appending is a source's only insertion point. So
        # the report counts the pre-patch upsert; AutoSystemMetadata.stamp is appended
        # later still, so patches are stamped.
        #
        # The natural home is AutoIncrementalLineageProcessor, which is gated on this
        # same flag and does exactly this for UpstreamLineageClass. Kept here to bound
        # the blast radius: moving it would change dataJob lineage for every source
        # with the flag on.
        return [
            *super().get_workunit_processors(),
            self._convert_procedure_lineage_to_patch
            if self.config.incremental_lineage
            else None,
        ]

    def _convert_procedure_lineage_to_patch(
        self, stream: Iterable[MetadataWorkUnit]
    ) -> Iterable[MetadataWorkUnit]:
        """Re-emit dataJobInputOutput as a patch when `incremental_lineage` is enabled.

        A full upsert replaces the aspect, dropping the `*Edges` fields that hold
        manually added lineage; a patch only adds the parsed edges. Opt-in because a
        patch never removes, so lineage to a dropped table persists.

        Only registered when the flag is on, so reaching here means it is.
        """
        for workunit in stream:
            aspect = workunit.get_aspect_of_type(DataJobInputOutputClass)
            urn = workunit.get_urn()
            if not (
                aspect
                and urn
                # An MCE can carry other aspects alongside lineage, so converting it
                # would drop them. Both MCP forms hold one aspect and convert safely;
                # MSSQL emits wrappers today, but a raw one slipping through would
                # reinstate the overwrite this exists to prevent. A raw MCP is an
                # upsert by the time it gets here -- `try_from_mcpc` deserializes
                # nothing else -- while a wrapper's aspect is read whatever its change
                # type, so this converts every wrapper MSSQL emits, all of them
                # upserts today.
                and isinstance(
                    workunit.metadata,
                    (MetadataChangeProposalWrapper, MetadataChangeProposalClass),
                )
            ):
                yield workunit
                continue

            if datajob_lineage_is_empty(aspect):
                # Job steps always emit one of these; an empty upsert would wipe
                # manual edges, so dropping it is both correct and unremarkable.
                logger.debug("Skipping empty lineage aspect for %s", urn)
                continue

            try:
                patch = convert_datajob_input_output_to_patch(
                    urn, aspect, workunit.metadata.systemMetadata
                )
            except Exception as e:
                # A workunit processor wraps the whole stream, so anything the
                # converter does not handle per edge would abort the run. The aspect
                # is dropped rather than sent as an upsert: an upsert here would wipe
                # the manual edges this processor exists to keep.
                self.report.failure(
                    title="Failed to convert dataJob lineage to a patch",
                    message="The lineage aspect was dropped for this dataJob.",
                    context=urn,
                    exc=e,
                )
                continue

            if patch.workunits:
                yield from patch.workunits
                if patch.skipped:
                    # The rest converted, so the aspect is still emitted and the run
                    # looks clean. Without this the partial loss is log-only.
                    self.report.warning(
                        title="Dropped part of a dataJob's lineage",
                        message=(
                            "Some edges could not be expressed as a patch and were "
                            "omitted. The rest of the aspect was emitted."
                        ),
                        context=f"{urn}: {', '.join(patch.skipped)}",
                    )
            else:
                self.report.warning(
                    title="Dropped dataJob lineage",
                    message="No part of the lineage aspect could be expressed as a patch.",
                    context=urn,
                )

    def _report_procedure_failure(self, procedure_name: str) -> None:
        """Report a stored procedure lineage extraction failure to the aggregator."""
        if hasattr(self, "aggregator") and self.aggregator is not None:
            self.aggregator.report.num_procedures_failed += 1
            self.aggregator.report.procedure_parse_failures.append(procedure_name)

    def is_discovered_table(self, name: str) -> bool:
        """
        Check if a table name refers to a discovered/real table in the schema.

        Returns True if the table exists in discovered schemas, False if it's
        a temp table, alias, or undiscovered table that should be filtered out.

        Note: Uses instance-level caching to improve performance for repeated calls.
        """
        if name in self._discovered_table_cache:
            return self._discovered_table_cache[name]

        result = self._compute_is_discovered_table(name)
        self._discovered_table_cache[name] = result
        return result

    def _compute_is_discovered_table(self, name: str) -> bool:
        """Branch logic without caching; the caller caches the result."""
        if any(
            re.match(pattern, name, flags=re.IGNORECASE)
            for pattern in self.config.temporary_tables_pattern
        ):
            return False

        try:
            parts = name.split(".")
            table_name = parts[-1]

            if table_name.startswith("#"):
                return False

            standardized_name = self.standardize_identifier_case(name)

            if hasattr(self, "aggregator") and self.aggregator is not None:
                schema_resolver = self.get_schema_resolver()

                urn = make_dataset_urn_with_platform_instance(
                    platform=self.platform,
                    name=standardized_name,
                    env=self.config.env,
                    platform_instance=self.config.platform_instance,
                )

                if schema_resolver.has_urn(urn):
                    return True

            if len(parts) >= MSSQL_QUALIFIED_NAME_PARTS:
                schema_name = parts[-2]
                db_name = parts[-3]

                if (
                    self.config.database_pattern.allowed(db_name)
                    and self.config.schema_pattern.allowed(schema_name)
                    and self.config.table_pattern.allowed(name)
                ):
                    return standardized_name in self.discovered_datasets
                return False

            # TSQL procedures reference tables as `schema.table` even though
            # discovery records them as `db.schema.table`; match on the
            # trailing `.schema.table` so these don't get dropped as temp.
            # Cross-DB collisions are intentional (first-match-wins): this is
            # a keep/drop gate for lineage, not a precise resolver. No pattern
            # filtering needed here since discovered_datasets already passed it.
            if len(parts) == 2:
                for discovered_name in self.discovered_datasets:
                    # Leading "." requires a db-qualified match on a segment
                    # boundary (so "dbo" won't match schema "xdbo").
                    if discovered_name.endswith(f".{standardized_name}"):
                        return True

            # For names with fewer than MSSQL_QUALIFIED_NAME_PARTS,
            # treat as undiscovered since we can't verify
            return False

        except Exception as e:
            logger.warning("Error parsing table name %s: %s", name, e)
            return False

    def standardize_identifier_case(self, table_ref_str: str) -> str:
        return (
            table_ref_str.lower()
            if self.config.convert_urns_to_lowercase
            else table_ref_str
        )

    def get_allowed_schemas(self, inspector: Inspector, db_name: str) -> Iterable[str]:
        for schema in super().get_allowed_schemas(inspector, db_name):
            yield self.config.schema_argument(schema)

    def get_db_name(self, inspector: Inspector) -> str:
        engine = inspector.engine

        try:
            if engine and hasattr(engine, "url"):
                return database_name_from_url(engine.url)
            return ""

        except Exception as e:
            raise RuntimeError(
                "Unable to get database name from Sqlalchemy inspector"
            ) from e

    def close(self) -> None:
        self.aggregator.close()
        super().close()
