import ctypes
import datetime
import glob
import logging
import os
import platform
import re
import sys
from collections import defaultdict
from dataclasses import dataclass
from typing import (
    Any,
    Callable,
    Dict,
    Iterable,
    List,
    Mapping,
    NoReturn,
    Optional,
    Tuple,
    Type,
    TypeVar,
    Union,
    cast,
)
from unittest.mock import patch

import oracledb
import sqlalchemy.engine
from pydantic import BaseModel, Field, ValidationInfo, field_validator, model_validator
from sqlalchemy import create_engine, event, sql
from sqlalchemy.dialects.oracle.base import ischema_names
from sqlalchemy.engine import RowMapping
from sqlalchemy.engine.reflection import Inspector
from sqlalchemy.sql import sqltypes
from sqlalchemy.types import FLOAT, INTEGER, TIMESTAMP

import datahub.metadata.schema_classes as models
from datahub.configuration.common import AllowDenyPattern, ConfigurationError
from datahub.emitter.mce_builder import (
    DEFAULT_ENV,
    make_data_job_urn,
    make_dataset_urn_with_platform_instance,
)
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.mcp_builder import DatabaseKey, SchemaKey
from datahub.ingestion.agent.sql_gate import (
    CatalogScope,
)
from datahub.ingestion.api.decorators import (
    SourceCapability,
    SupportStatus,
    capability,
    config_class,
    platform_name,
    support_status,
)
from datahub.ingestion.api.source import TestConnectionReport
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.connection_registry.config import (
    PlatformInstanceRegistryProducerConfigMixin,
)
from datahub.ingestion.source.common.subtypes import (
    DatasetSubTypes,
    JobContainerSubTypes,
    SourceCapabilityModifier,
)
from datahub.ingestion.source.sql.sql_common import (
    SQLAlchemySource,
    SQLCommonConfig,
    get_schema_metadata,
    make_sqlalchemy_type,
    register_custom_type,
)
from datahub.ingestion.source.sql.sql_config import (
    BasicSQLAlchemyConfig,
)
from datahub.ingestion.source.sql.sql_connection_claims import FingerprintQuery
from datahub.ingestion.source.sql.sql_report import SQLSourceReport
from datahub.ingestion.source.sql.sql_utils import (
    gen_database_key,
    gen_schema_key,
    get_domain_wu,
)
from datahub.ingestion.source.sql.stored_procedures.base import (
    generate_procedure_workunits,
)
from datahub.ingestion.source.sql.stored_procedures.models import (
    BaseProcedure,
    get_procedure_flow_name,
)
from datahub.ingestion.source.usage.usage_common import BaseUsageConfig
from datahub.ingestion.source_report.ingestion_stage import (
    LINEAGE_EXTRACTION,
    METADATA_EXTRACTION,
    QUERIES_EXTRACTION,
)
from datahub.metadata.schema_classes import (
    QueryLanguageClass,
    SubTypesClass,
    ViewPropertiesClass,
)
from datahub.sql_parsing.sql_parsing_aggregator import (
    ObservedQuery,
    SqlParsingAggregator,
)
from datahub.utilities.str_enum import StrEnum

logger = logging.getLogger(__name__)

_T = TypeVar("_T")

# Pre-compiled regex pattern for extracting Oracle error codes
_ORACLE_ERROR_CODE_PATTERN = re.compile(r"ORA-(\d{5})")


def _extract_oracle_error_code(exception: Exception) -> Optional[int]:
    """Extract Oracle error code from exception.

    Oracle error messages follow the format "ORA-XXXXX: message text"
    where XXXXX is a 5-digit error code.

    Args:
        exception: Exception that may contain an Oracle error

    Returns:
        The numeric error code (e.g., 942 for ORA-00942), or None if not found
    """
    error_str = str(exception)
    match = _ORACLE_ERROR_CODE_PATTERN.search(error_str)
    if match:
        return int(match.group(1))
    return None


class DataDictionaryMode(StrEnum):
    """Oracle data dictionary access modes."""

    ALL = "ALL"
    DBA = "DBA"


class OracleObjectType(StrEnum):
    """Oracle database object types.

    Also used to build the SQL IN-lists below via ``_sql_type_list``, so the
    query text can't drift from the Python-side comparisons.
    """

    TABLE = "TABLE"
    VIEW = "VIEW"
    MATERIALIZED_VIEW = "MATERIALIZED VIEW"
    PROCEDURE = "PROCEDURE"
    FUNCTION = "FUNCTION"
    PACKAGE = "PACKAGE"
    PACKAGE_BODY = "PACKAGE BODY"
    SYNONYM = "SYNONYM"


class VSqlPrerequisiteCheckResult(BaseModel):
    """Result of checking V$SQL view accessibility."""

    is_accessible: bool
    message: str


class OracleErrorCode:
    """Official Oracle error codes for structured error handling.

    Reference: https://docs.oracle.com/en/database/oracle/oracle-database/19/errmg/
    """

    TABLE_OR_VIEW_NOT_EXIST = 942  # ORA-00942: table or view does not exist
    INSUFFICIENT_PRIVILEGES = 1031  # ORA-01031: insufficient privileges


class OracleSQLCommandType:
    """Oracle V$SQL COMMAND_TYPE values for DML operations.

    Reference: V$SQL.COMMAND_TYPE documentation
    https://docs.oracle.com/en/database/oracle/oracle-database/19/refrn/V-SQL.html
    """

    INSERT = 2
    SELECT = 3
    UPDATE = 6
    DELETE = 7
    MERGE = 189


class ProcedureDependencies(BaseModel):
    """Structure for stored procedure dependencies.

    All fields are optional since they may not be present depending on the procedure.
    """

    upstream: Optional[List[str]] = None
    downstream: Optional[List[str]] = None


# Oracle system schemas to exclude from ingestion
# These contain internal Oracle objects that should not be ingested
ORACLE_SYSTEM_SCHEMAS = (
    "SYS",
    "SYSTEM",
    "DBSNMP",
    "WMSYS",
    "CTXSYS",
    "XDB",
    "MDSYS",
    "ORDSYS",
    "OUTLN",
    "ORDDATA",
)

# Format system schemas for SQL IN clause
_SYSTEM_SCHEMAS_SQL = ", ".join(f"'{schema}'" for schema in ORACLE_SYSTEM_SCHEMAS)


def _sql_type_list(*types: OracleObjectType) -> str:
    """Render OracleObjectType members as a SQL IN-list, e.g. "'TABLE', 'VIEW'"."""
    return ", ".join(f"'{t.value}'" for t in types)


# Object types that PROCEDURES_QUERY yields and that the enrichment queries
# key their results by. Other IN-lists below extend this base set instead of
# repeating its members.
PROCEDURE_LIKE_TYPES = (
    OracleObjectType.PROCEDURE,
    OracleObjectType.FUNCTION,
    OracleObjectType.PACKAGE,
)
TABLE_LIKE_TYPES = (
    OracleObjectType.TABLE,
    OracleObjectType.VIEW,
    OracleObjectType.MATERIALIZED_VIEW,
)

_PROCEDURE_LIKE_TYPES_SQL = _sql_type_list(*PROCEDURE_LIKE_TYPES)
# ALL_SOURCE/DBA_SOURCE splits packages into a spec ('PACKAGE') and a body
# ('PACKAGE BODY') row; both are merged under 'PACKAGE' in
# _get_procedure_source_codes_for_schema.
_PROCEDURE_SOURCE_TYPES_SQL = _sql_type_list(
    *PROCEDURE_LIKE_TYPES, OracleObjectType.PACKAGE_BODY
)
_DEPENDENT_OBJECT_TYPES_SQL = _sql_type_list(*TABLE_LIKE_TYPES, *PROCEDURE_LIKE_TYPES)
_UPSTREAM_REFERENCED_TYPES_SQL = _sql_type_list(
    *TABLE_LIKE_TYPES, *PROCEDURE_LIKE_TYPES, OracleObjectType.SYNONYM
)

# SQL Query Constants
# Note: System schemas are explicitly excluded to prevent ingesting internal Oracle objects,
# even if they match the user's schema_pattern. This is a defense-in-depth measure.
PROCEDURES_QUERY = (
    """
    SELECT
        o.object_name as name,
        o.object_type as type,
        o.created,
        o.last_ddl_time,
        o.status
    FROM {tables_prefix}_OBJECTS o
    WHERE o.owner = :schema
        AND o.object_type IN ("""
    + _PROCEDURE_LIKE_TYPES_SQL
    + """)
        AND o.status = 'VALID'
        AND o.owner NOT IN ("""
    + _SYSTEM_SCHEMAS_SQL
    + """)
    ORDER BY o.last_ddl_time
"""
)

# Schema-scoped enrichment queries.
#
# Earlier versions of this source ran three queries per procedure to hydrate
# source body, argument signature, and dependency graph. On schemas with
# hundreds of procedures those round-trips dominated ingestion time. The
# queries below fetch the same data for every procedure in the schema in one
# round-trip each; per-procedure dicts are then built in Python.
PROCEDURE_SOURCES_FOR_SCHEMA_QUERY = (
    """
    SELECT name, type, line, text
    FROM {tables_prefix}_SOURCE
    WHERE owner = :schema
        AND type IN ("""
    + _PROCEDURE_SOURCE_TYPES_SQL
    + """)
    ORDER BY name, type, line
"""
)

PROCEDURE_ARGUMENTS_FOR_SCHEMA_QUERY = """
    SELECT
        object_name,
        argument_name,
        data_type,
        in_out,
        position
    FROM {tables_prefix}_ARGUMENTS
    WHERE owner = :schema
        AND argument_name IS NOT NULL
    ORDER BY object_name, position
"""

PROCEDURE_UPSTREAM_DEPENDENCIES_FOR_SCHEMA_QUERY = (
    """
    SELECT DISTINCT 
        name,
        referenced_owner,
        referenced_name,
        referenced_type
    FROM {tables_prefix}_DEPENDENCIES
    WHERE owner = :schema
        AND type IN ("""
    + _PROCEDURE_LIKE_TYPES_SQL
    + """)
        AND referenced_type IN ("""
    + _UPSTREAM_REFERENCED_TYPES_SQL
    + """)
"""
)

PROCEDURE_DOWNSTREAM_DEPENDENCIES_FOR_SCHEMA_QUERY = (
    """
    SELECT DISTINCT 
        referenced_name,
        owner,
        name,
        type
    FROM {tables_prefix}_DEPENDENCIES
    WHERE referenced_owner = :schema
        AND referenced_type IN ("""
    + _PROCEDURE_LIKE_TYPES_SQL
    + """)
        AND type IN ("""
    + _DEPENDENT_OBJECT_TYPES_SQL
    + """)
"""
)

MATERIALIZED_VIEWS_QUERY = (
    """
    SELECT mview_name, last_refresh_date 
    FROM {tables_prefix}_MVIEWS 
    WHERE owner = :owner
        AND owner NOT IN ("""
    + _SYSTEM_SCHEMAS_SQL
    + """)
    ORDER BY COALESCE(last_refresh_date, TO_DATE('1900-01-01', 'YYYY-MM-DD'))
"""
)

MATERIALIZED_VIEW_DEFINITION_QUERY = """
    SELECT query FROM {tables_prefix}_MVIEWS WHERE mview_name=:mview_name
"""

# DBA-specific queries for OracleInspectorObjectWrapper
DBA_VIEWS_QUERY = """
    SELECT view_name FROM dba_views WHERE owner = :owner
"""

DBA_MVIEWS_QUERY = (
    """
    SELECT mview_name, last_refresh_date 
    FROM dba_mviews 
    WHERE owner = :owner
        AND owner NOT IN ("""
    + _SYSTEM_SCHEMAS_SQL
    + """)
    ORDER BY COALESCE(last_refresh_date, TO_DATE('1900-01-01', 'YYYY-MM-DD'))
"""
)

DBA_MVIEW_DEFINITION_QUERY = """
    SELECT query FROM dba_mviews WHERE mview_name=:mview_name
"""

PROFILE_CANDIDATES_QUERY = """
    SELECT
        t.OWNER,
        t.TABLE_NAME,
        t.NUM_ROWS,
        t.LAST_ANALYZED,
        COALESCE(t.NUM_ROWS * t.AVG_ROW_LEN, 0) / (1024 * 1024 * 1024) AS SIZE_GB
    FROM {tables_table_name} t
    WHERE t.OWNER = :owner
    AND (:table_row_limit IS NULL OR t.NUM_ROWS IS NULL OR t.NUM_ROWS < :table_row_limit)
    AND (:table_size_limit IS NULL OR COALESCE(t.NUM_ROWS * t.AVG_ROW_LEN, 0) / (1024 * 1024 * 1024) < :table_size_limit)
"""

VSQL_PREREQUISITES_QUERY = "SELECT COUNT(*) FROM V$SQL WHERE ROWNUM = 1"

# DML command types to extract from V$SQL for lineage and usage analysis
VSQL_DML_COMMAND_TYPES = (
    OracleSQLCommandType.INSERT,
    OracleSQLCommandType.SELECT,
    OracleSQLCommandType.UPDATE,
    OracleSQLCommandType.DELETE,
    OracleSQLCommandType.MERGE,
)

# sql_text is VARCHAR2(1000) and cuts long statements mid-token; sql_fulltext is the
# CLOB holding the complete statement. The cheap VARCHAR2 column still drives the
# V$SQL self-filter below.
VSQL_USAGE_QUERY = (
    """
    SELECT * FROM (
        SELECT
            sql_id,
            sql_text,
            sql_fulltext,
            parsing_schema_name,
            executions,
            elapsed_time/1000000 as elapsed_seconds,
            first_load_time
        FROM V$SQL
        WHERE parsing_schema_name IS NOT NULL
            AND parsing_schema_name NOT IN ("""
    + _SYSTEM_SCHEMAS_SQL
    + """)
            AND command_type IN """
    + str(VSQL_DML_COMMAND_TYPES)
    + """
            AND sql_text NOT LIKE '%V$SQL%'
            AND elapsed_time IS NOT NULL
            AND executions IS NOT NULL
        ORDER BY first_load_time DESC, sql_id ASC
    )
    WHERE ROWNUM <= :max_queries
"""
)

# sqlglot's Oracle dialect fails on an empty optimizer hint ("Failed to parse ' '
# into Hint"), which ETL tools emit routinely. A hint is only meaningful right
# after the statement verb, so only that position is matched and string literals
# elsewhere in the statement are left alone.
# Oracle also accepts the hint with no whitespace after the verb (INSERT/*+ */),
# so the whitespace on both sides is optional and replaced by a single space.
_EMPTY_HINT_PATTERN = re.compile(
    r"\b(SELECT|INSERT|UPDATE|DELETE|MERGE)\s*/\*\+\s*\*/\s*", re.IGNORECASE
)


def normalize_db_name(name: str) -> str:
    """Replicate Oracle's normalize_name: ALL_UPPERCASE identifiers are lowercased.

    Oracle stores unquoted identifiers in uppercase; SQLAlchemy's normalize_name
    converts them to lowercase for consistency. We apply the same rule wherever
    we use urn_db_name without access to the dialect (e.g. in OracleConfig methods).
    """
    return name.lower() if name.isupper() else name


DB_NAME_QUERY = """
    SELECT
        CASE
            WHEN sys_context('USERENV', 'CON_NAME') NOT IN (
                'CDB$ROOT',
                sys_context('USERENV', 'DB_NAME')
            )
            THEN sys_context('USERENV', 'CON_NAME')
            ELSE sys_context('USERENV', 'DB_NAME')
        END
    FROM dual
"""


# Oracle Instant Client shared libs in the order they should be preloaded.
# libclntsh is last because it has DT_NEEDED entries on the others; loading
# the deps first by absolute path puts them in the process namespace by SONAME
# so the linker reuses them when libclntsh is opened.
_ORACLE_PRELOAD_PATTERNS = (
    "libnnz*.so*",
    "libclntshcore.so*",
    "libons.so*",
    "libipc1.so*",
    "libmql1.so*",
    "libociei.so*",
    "libclntsh.so*",
)


def _preload_oracle_client_libs(lib_dir: str) -> None:
    """Preload Oracle Instant Client libs from ``lib_dir`` so that
    ``oracledb.init_oracle_client()`` succeeds on Linux without needing
    ``LD_LIBRARY_PATH`` or ``ldconfig`` to be configured.

    Background: on Linux, Oracle ships ``libclntsh.so`` without
    ``RUNPATH=$ORIGIN``. Even when python-oracledb / ODPI-C dlopens
    ``libclntsh.so`` via an absolute path (which is what ``lib_dir`` does),
    the dynamic linker still has to resolve its DT_NEEDED dependencies
    (``libnnz*.so``, ``libclntshcore.so``, ``libons.so``, ...) through the
    normal ``LD_LIBRARY_PATH`` / ``ld.so.cache`` rules. With neither
    configured, the load fails with DPI-1047.

    Setting ``LD_LIBRARY_PATH`` from Python doesn't help: glibc's loader
    reads it once at process startup. Loading each ``.so`` by absolute path
    with ``RTLD_GLOBAL`` does work — once an object is mapped, the linker
    looks it up by SONAME for subsequent ``dlopen()`` calls and finds it.

    See https://github.com/oracle/python-oracledb/issues/578 for the upstream
    discussion confirming this can only be fixed by preloading from the client
    side or by patching ``RUNPATH=$ORIGIN`` into ``libclntsh.so`` itself.
    """
    if not os.path.isdir(lib_dir):
        raise ConfigurationError(
            f"thick_mode_lib_dir={lib_dir!r} does not exist or is not a directory"
        )

    loaded_any = False
    for pattern in _ORACLE_PRELOAD_PATTERNS:
        for path in sorted(glob.glob(os.path.join(lib_dir, pattern))):
            try:
                ctypes.CDLL(path, mode=ctypes.RTLD_GLOBAL)
                loaded_any = True
                logger.debug("Preloaded Oracle client lib: %s", path)
            except OSError as e:
                # Non-fatal: a missing satellite lib (e.g. libipc1 in older
                # client releases) is fine as long as libclntsh and its actual
                # deps load. Keep going so we surface a useful error from
                # init_oracle_client() if anything critical is missing.
                logger.debug("Skipping %s while preloading: %s", path, e)

    if not loaded_any:
        raise ConfigurationError(
            f"No Oracle Instant Client libraries found in {lib_dir!r}. "
            "Verify the path points to an unpacked Instant Client (it should "
            "contain libclntsh.so* and libnnz*.so*)."
        )


def _setup_oracle_compatibility() -> None:
    """
    Set up Oracle compatibility for SQLAlchemy.

    SQLAlchemy's Oracle dialect expects cx_Oracle, but we use oracledb (the newer replacement).
    This function ensures compatibility by making oracledb appear as cx_Oracle.
    """
    sys.modules["cx_Oracle"] = oracledb
    oracledb.version = "8.3.0"  # type: ignore[assignment]
    oracledb.__version__ = "8.3.0"  # type: ignore[assignment]


# Set up compatibility immediately when module is imported
_setup_oracle_compatibility()

extra_oracle_types = {
    make_sqlalchemy_type("SDO_GEOMETRY"),
    make_sqlalchemy_type("SDO_POINT_TYPE"),
    make_sqlalchemy_type("SDO_ELEM_INFO_ARRAY"),
    make_sqlalchemy_type("SDO_ORDINATE_ARRAY"),
    make_sqlalchemy_type("XMLTYPE"),
}
assert ischema_names

# These types are only known to SQLAlchemy through the ischema_names patch in
# get_workunits. Without a mapping, every such column logs "Unable to map column
# types" and is emitted with an empty parsed type. XMLTYPE is stored and rendered
# as text, matching the xml mapping in sql_types; the spatial object types are
# structured, so they map to a record.
for _oracle_type in extra_oracle_types:
    register_custom_type(
        _oracle_type,
        models.StringTypeClass
        if _oracle_type.__name__ == "XMLTYPE"
        else models.RecordTypeClass,
    )


def _raise_err(exc: Exception) -> NoReturn:
    raise exc


def _inspector_connection(inspector: Inspector) -> sqlalchemy.engine.Connection:
    """Return the Connection backing an Inspector.

    Inspector.bind is typed Engine | Connection, but the inspectors used here
    are always created from a live Connection (see SQLAlchemySource.get_inspectors,
    which does inspect(conn)). SQLAlchemy 2.0 removed Engine.execute, so narrow
    the type to Connection for both mypy and to guarantee an executable bind.

    Use cast rather than an isinstance assert so duck-typed connections (e.g. the
    MagicMock-backed inspectors in the unit-style tests) are still accepted.
    """
    return cast(sqlalchemy.engine.Connection, inspector.bind)


def output_type_handler(cursor, name, defaultType, size, precision, scale):
    """Add CLOB and BLOB support to Oracle connection."""

    if defaultType == oracledb.CLOB:
        return cursor.var(oracledb.DB_TYPE_LONG, arraysize=cursor.arraysize)
    elif defaultType == oracledb.BLOB:
        return cursor.var(oracledb.DB_TYPE_LONG_RAW, arraysize=cursor.arraysize)


def before_cursor_execute(conn, cursor, statement, parameters, context, executemany):
    cursor.outputtypehandler = output_type_handler


class OracleConfig(
    BasicSQLAlchemyConfig, BaseUsageConfig, PlatformInstanceRegistryProducerConfigMixin
):
    # TODO: Change scheme to oracle+oracledb when sqlalchemy>=2 is supported
    scheme: str = Field(
        default="oracle", description="Will be set automatically to default value."
    )
    service_name: Optional[str] = Field(
        default=None,
        description="Oracle service name. If using, omit `database`.",
    )
    database: Optional[str] = Field(
        default=None,
        description="If using, omit `service_name`.",
    )
    urn_db_name: Optional[str] = Field(
        default=None,
        description=(
            "Override the database name used in URN construction. "
            "Only relevant when add_database_name_to_urn is true and service_name is used "
            "(i.e. database is not set). "
            "The connector auto-detects the name by querying sys_context('USERENV','CON_NAME') "
            "(the PDB name in multitenant setups) with a fallback to DB_NAME. "
            "Set this explicitly if auto-detection returns the wrong value — for example "
            "if your service_name does not route directly to the target PDB. "
            "Do not set this alongside database; only one should be used."
        ),
    )
    add_database_name_to_urn: Optional[bool] = Field(
        default=False,
        description=(
            "Include database name in URNs. Default is False (schema.table format). "
            "Set to True for database.schema.table format when ingesting from multiple Oracle databases."
        ),
    )
    # custom
    data_dictionary_mode: DataDictionaryMode = Field(
        default=DataDictionaryMode.ALL,
        description="The data dictionary views mode, to extract information about schema objects "
        "('ALL' and 'DBA' views are supported). (https://docs.oracle.com/cd/E11882_01/nav/catalog_views.htm)",
    )
    # oracledb settings to enable thick mode and client library location
    enable_thick_mode: Optional[bool] = Field(
        default=False,
        description="Connection defaults to thin mode. Set to True to enable thick mode.",
    )
    thick_mode_lib_dir: Optional[str] = Field(
        default=None,
        description="Path to the directory containing the Oracle Instant Client libraries. "
        "Required on Windows and Mac when enable_thick_mode is true. "
        "Optional on Linux: when set, the connector preloads the client libraries "
        "from this directory before initializing python-oracledb, which makes "
        "thick mode work without needing ldconfig or LD_LIBRARY_PATH to be set "
        "(see https://github.com/oracle/python-oracledb/issues/578). When unset "
        "on Linux, the standard ldconfig / LD_LIBRARY_PATH search is used.",
    )
    # Stored procedures configuration
    include_stored_procedures: bool = Field(
        default=True,
        description="Include ingest of stored procedures, functions, and packages. Requires access to DBA_PROCEDURES or ALL_PROCEDURES.",
    )
    procedure_pattern: AllowDenyPattern = Field(
        default=AllowDenyPattern.allow_all(),
        description="Regex patterns for stored procedures to filter in ingestion. "
        "Specify regex to match the entire procedure name in database.schema.procedure_name format. "
        "e.g. to match all procedures starting with customer in HR schema, use the regex 'ORCL.HR.CUSTOMER.*'",
    )
    include_lineage: bool = Field(
        default=True,
        description="Enable lineage extraction for stored procedures. "
        "When enabled, SQL code in procedures/functions is parsed to extract table dependencies.",
    )
    include_materialized_views: bool = Field(
        default=True,
        description="Include materialized views in ingestion. Requires access to DBA_MVIEWS or ALL_MVIEWS. "
        "If permission errors occur, you can disable this feature or grant the required permissions.",
    )

    include_usage_stats: bool = Field(
        default=False,
        description="Generate usage statistics via SQL aggregator. Requires observed queries to be processed.",
    )

    include_operational_stats: bool = Field(
        default=False,
        description="Generate operation statistics from audit trail data (CREATE, INSERT, UPDATE, DELETE operations).",
    )

    lazy_schema_resolver: bool = Field(
        default=False,
        description="If enabled, skips the upfront bulk fetch of all known schemas from DataHub "
        "when resolving lineage. Useful on large DataHub instances where the bulk fetch "
        "causes memory or performance issues.",
    )

    # Query extraction configuration for usage statistics
    include_query_usage: bool = Field(
        default=False,
        description="Extract actual query usage from V$SQL for usage statistics. "
        "Requires SELECT privilege on V$SQL (or SELECT_CATALOG_ROLE). "
        "When enabled, usage statistics will be based on actual queries executed in Oracle.",
    )

    max_queries_to_extract: int = Field(
        default=1000,
        description="Maximum number of queries to extract from V$SQL for usage statistics. "
        "Queries are ordered by recency (most recent first).",
    )

    query_exclude_patterns: Optional[List[str]] = Field(
        default=None,
        description="Regex patterns for SQL statements to exclude from usage statistics. "
        "e.g., ['^SELECT.*FROM SYS\\..*', '^BEGIN.*END;'] to exclude system queries and PL/SQL blocks.",
    )

    @field_validator("max_queries_to_extract")
    @classmethod
    def validate_max_queries_to_extract(cls, value: int) -> int:
        """Validate max_queries_to_extract is within reasonable range."""
        if value <= 0:
            raise ValueError(
                "max_queries_to_extract must be positive. "
                "Please set it to a value >= 1 (e.g., 1000)."
            )
        if value > 10000:
            raise ValueError(
                "max_queries_to_extract must be <= 10000 to avoid memory issues. "
                "Please reduce the value to 10000 or less."
            )
        return value

    @field_validator("query_exclude_patterns")
    @classmethod
    def validate_query_exclude_patterns(
        cls, value: Optional[List[str]]
    ) -> Optional[List[str]]:
        """Validate query_exclude_patterns has reasonable limits."""
        if value is None:
            return value

        if len(value) > 100:
            raise ValueError(
                "query_exclude_patterns must have <= 100 patterns to avoid performance issues. "
                f"Please reduce from {len(value)} to 100 or fewer patterns."
            )
        return value

    @field_validator("service_name", mode="after")
    @classmethod
    def check_service_name(
        cls, v: Optional[str], info: ValidationInfo
    ) -> Optional[str]:
        if info.data.get("database") and v:
            raise ValueError(
                "specify one of 'database' and 'service_name', but not both"
            )
        return v

    @field_validator("data_dictionary_mode", mode="before")
    @classmethod
    def check_data_dictionary_mode(cls, value):
        if isinstance(value, str) and value not in ("ALL", "DBA"):
            raise ValueError("Specify one of data dictionary views mode: 'ALL', 'DBA'.")
        return value

    @model_validator(mode="after")
    def check_database_and_urn_db_name_mutually_exclusive(self):
        if self.database and self.urn_db_name:
            raise ValueError(
                "Only one of 'database' or 'urn_db_name' may be set. "
                "'urn_db_name' is only for service_name connections where 'database' is not set."
            )
        return self

    @model_validator(mode="after")
    def check_thick_mode_lib_dir(self):
        if (
            self.thick_mode_lib_dir is None
            and self.enable_thick_mode
            and (platform.system() == "Darwin" or platform.system() == "Windows")
        ):
            raise ValueError(
                "Specify 'thick_mode_lib_dir' on Mac/Windows when enable_thick_mode is true"
            )
        return self

    def get_sql_alchemy_url(
        self, uri_opts: Optional[Dict[str, Any]] = None, database: Optional[str] = None
    ) -> str:
        url = super().get_sql_alchemy_url(uri_opts=uri_opts, database=database)

        if self.service_name:
            assert not self.database
            url = f"{url}/?service_name={self.service_name}"

        return url

    def urn_database_name(self) -> Optional[str]:
        """Database component of entity URNs, or None when URNs are two-part.

        Single source of truth for everything that must agree with the crawl's
        URNs: get_identifier, get_db_schema and the default_db handed to the SQL
        parser. Note this is the recipe's value, not the name looked up in
        Oracle (get_db_name); with service_name and no urn_db_name, URNs stay
        two-part even though a database name could be detected.
        """
        if not self.add_database_name_to_urn:
            return None
        if self.database:
            return self.database
        if self.urn_db_name:
            # get_db_name normalises via the dialect; replicate that here so
            # entity URNs and lineage URNs share the same db casing.
            return normalize_db_name(self.urn_db_name)
        return None

    def get_identifier(self, schema: str, table: str) -> str:
        regular = f"{schema}.{table}"
        db = self.urn_database_name()
        if db:
            return f"{db}.{regular}"
        return regular

    @classmethod
    def probe_catalog_scope(cls) -> CatalogScope:
        # Oracle has no information_schema. Its data dictionary is exposed as public
        # synonyms, so the idiomatic read is unqualified -- these are listed without
        # a schema for that reason, and the gate permits an unqualified name only
        # when the scope lists it.
        #
        # Deliberately absent: ALL_SOURCE / DBA_SOURCE (PL/SQL body text) and the
        # whole V$ family (V$SQL, V$SQLTEXT hold executed SQL). Qualifying with
        # `sys.` is refused too, since permitting the SYS schema would reach both.
        return CatalogScope(
            unquoted_case="upper",
            schemas=frozenset(),
            relations=frozenset(
                {
                    "all_tables",
                    "all_views",
                    "all_tab_columns",
                    "all_tab_comments",
                    "all_col_comments",
                    "all_constraints",
                    "all_cons_columns",
                    "all_indexes",
                    "all_ind_columns",
                    "all_mviews",
                    # all_users is deliberately absent: it is user identity, not
                    # schema shape, and Oracle's ingestion never reads it. Every
                    # other dialect here already withholds its equivalent --
                    # Redshift's pg_user/svv_user_info, Snowflake's
                    # account_usage.users, Postgres's pg_user/pg_roles,
                    # ClickHouse's system.users, DBC.UsersV, sys.sql_logins --
                    # so permitting it made Oracle the one inconsistent dialect.
                    "dba_tables",
                    "dba_views",
                    "dba_tab_columns",
                    "dba_tab_cols",
                    "dba_tab_comments",
                    "dba_col_comments",
                    "dba_constraints",
                    "dba_cons_columns",
                    "dba_indexes",
                    "dba_mviews",
                    "user_tables",
                    "user_views",
                    "user_tab_columns",
                }
            ),
        )


class OracleInspectorObjectWrapper:
    """
    Inspector class wrapper, which queries DBA_TABLES instead of ALL_TABLES
    """

    def __init__(self, inspector_instance: Inspector, report: SQLSourceReport):
        self._inspector_instance = inspector_instance
        self.report = report
        self.log = logging.getLogger(__name__)
        # tables that we don't want to ingest into the DataHub
        self.exclude_tablespaces: Tuple[str, str] = ("SYSTEM", "SYSAUX")

    def get_db_name(self) -> str:
        db_name = None
        try:
            db_name = (
                _inspector_connection(self._inspector_instance)
                .execute(sql.text(DB_NAME_QUERY))
                .scalar()
            )
            return str(db_name)
        except sqlalchemy.exc.DatabaseError as e:
            self.report.failure(
                title="Error fetching database name using sys_context.",
                message="database_fetch_error",
                context=db_name,
                exc=e,
            )
            return ""

    def get_schema_names(self) -> List[str]:
        cursor = _inspector_connection(self._inspector_instance).execute(
            sql.text("SELECT username FROM dba_users")
        )

        return [
            self._inspector_instance.dialect.normalize_name(row[0])
            or _raise_err(ValueError(f"Invalid schema name: {row[0]}"))
            for row in cursor
        ]

    def get_table_names(self, schema: Optional[str] = None) -> List[str]:
        schema = self._inspector_instance.dialect.denormalize_name(
            schema or self.default_schema_name
        )

        if schema is None:
            schema = self._inspector_instance.dialect.default_schema_name

        sql_str = "SELECT table_name FROM dba_tables WHERE "
        if self.exclude_tablespaces:
            tablespace_str = ", ".join([f"'{ts}'" for ts in self.exclude_tablespaces])
            sql_str += (
                f"nvl(tablespace_name, 'no tablespace') NOT IN ({tablespace_str}) AND "
            )

        sql_str += "OWNER = :owner AND IOT_NAME IS NULL "

        cursor = _inspector_connection(self._inspector_instance).execute(
            sql.text(sql_str), dict(owner=schema)
        )

        return [
            self._inspector_instance.dialect.normalize_name(row[0])
            or _raise_err(ValueError(f"Invalid table name: {row[0]}"))
            for row in cursor
        ]

    def get_view_names(self, schema: Optional[str] = None) -> List[str]:
        schema = self._inspector_instance.dialect.denormalize_name(
            schema or self.default_schema_name
        )

        if schema is None:
            schema = self._inspector_instance.dialect.default_schema_name

        cursor = _inspector_connection(self._inspector_instance).execute(
            sql.text(DBA_VIEWS_QUERY),
            dict(owner=self._inspector_instance.dialect.denormalize_name(schema)),
        )

        return [
            self._inspector_instance.dialect.normalize_name(row[0])
            or _raise_err(ValueError(f"Invalid table name: {row[0]}"))
            for row in cursor
        ]

    def get_materialized_view_names(self, schema: Optional[str] = None) -> List[str]:
        """Get materialized view names for the given schema."""
        schema = self._inspector_instance.dialect.denormalize_name(
            schema or self.default_schema_name
        )

        if schema is None:
            schema = self._inspector_instance.dialect.default_schema_name

        cursor = _inspector_connection(self._inspector_instance).execute(
            sql.text(DBA_MVIEWS_QUERY),
            dict(owner=self._inspector_instance.dialect.denormalize_name(schema)),
        )

        return [
            self._inspector_instance.dialect.normalize_name(row[0])
            or _raise_err(ValueError(f"Invalid materialized view name: {row[0]}"))
            for row in cursor
        ]

    def get_materialized_view_definition(
        self, mview_name: str, schema: Optional[str] = None
    ) -> Union[str, None]:
        """Get materialized view definition."""
        denormalized_mview_name = self._inspector_instance.dialect.denormalize_name(
            mview_name
        )
        if not denormalized_mview_name:
            logger.warning(
                f"Could not denormalize materialized view name: {mview_name}"
            )
            return None

        schema = self._inspector_instance.dialect.denormalize_name(
            schema or self.default_schema_name
        )

        if schema is None:
            schema = self._inspector_instance.dialect.default_schema_name

        params = {"mview_name": denormalized_mview_name}
        text = DBA_MVIEW_DEFINITION_QUERY.strip()

        if schema is not None:
            params["owner"] = schema
            text += "\nAND owner = :owner"

        rp = (
            _inspector_connection(self._inspector_instance)
            .execute(sql.text(text), params)
            .scalar()
        )

        return rp

    def get_columns(
        self, table_name: str, schema: Optional[str] = None, dblink: str = ""
    ) -> List[dict]:
        denormalized_table_name = self._inspector_instance.dialect.denormalize_name(
            table_name
        )
        assert denormalized_table_name

        schema = self._inspector_instance.dialect.denormalize_name(
            schema or self.default_schema_name
        )

        if schema is None:
            schema = self._inspector_instance.dialect.default_schema_name

        columns = []
        if not (
            self._inspector_instance.dialect.server_version_info
            and self._inspector_instance.dialect.server_version_info < (9,)
        ):
            # _supports_char_length --> not self._is_oracle_8
            char_length_col = "char_length"
        else:
            char_length_col = "data_length"

        if (
            self._inspector_instance.dialect.server_version_info
            and self._inspector_instance.dialect.server_version_info >= (12,)
        ):
            identity_cols = """\
                col.default_on_null,
                (
                    SELECT id.generation_type || ',' || id.IDENTITY_OPTIONS
                    FROM DBA_TAB_IDENTITY_COLS{dblink} id
                    WHERE col.table_name = id.table_name
                    AND col.column_name = id.column_name
                    AND col.owner = id.owner
                ) AS identity_options""".format(dblink=dblink)
        else:
            identity_cols = "NULL as default_on_null, NULL as identity_options"

        params = {"table_name": denormalized_table_name}

        text = """
            SELECT
                col.column_name,
                col.data_type,
                col.%(char_length_col)s,
                col.data_precision,
                col.data_scale,
                col.nullable,
                col.data_default,
                com.comments,
                col.virtual_column,
                %(identity_cols)s
            FROM dba_tab_cols%(dblink)s col
            LEFT JOIN dba_col_comments%(dblink)s com
            ON col.table_name = com.table_name
            AND col.column_name = com.column_name
            AND col.owner = com.owner
            WHERE col.table_name = CAST(:table_name AS VARCHAR2(128))
            AND col.hidden_column = 'NO'
        """
        if schema is not None:
            params["owner"] = schema
            text += " AND col.owner = :owner "
        text += " ORDER BY col.column_id"
        text = text % {
            "dblink": dblink,
            "char_length_col": char_length_col,
            "identity_cols": identity_cols,
        }

        c = _inspector_connection(self._inspector_instance).execute(
            sql.text(text), params
        )

        for row in c:
            colname = self._inspector_instance.dialect.normalize_name(row[0])
            orig_colname = row[0]
            coltype = row[1]
            length = row[2]
            precision = row[3]
            scale = row[4]
            nullable = row[5] == "Y"
            default = row[6]
            comment = row[7]
            generated = row[8]
            default_on_nul = row[9]
            identity_options = row[10]

            if coltype == "NUMBER":
                if precision is None and scale == 0:
                    coltype = INTEGER()
                else:
                    coltype = ischema_names[coltype](precision, scale)
            elif coltype == "FLOAT":
                # TODO: support "precision" here as "binary_precision"
                coltype = FLOAT()
            elif coltype in ("VARCHAR2", "NVARCHAR2", "CHAR", "NCHAR"):
                coltype = ischema_names[coltype](length)
            elif "WITH TIME ZONE" in coltype:
                coltype = TIMESTAMP(timezone=True)
            else:
                coltype = re.sub(r"\(\d+\)", "", coltype)
                try:
                    coltype = ischema_names[coltype]()
                except KeyError:
                    logger.info(
                        f"Unrecognized column datatype {coltype} of column {colname}"
                    )
                    coltype = sqltypes.NULLTYPE

            if generated == "YES":
                computed = dict(sqltext=default)
                default = None
            else:
                computed = None

            if identity_options is not None:
                identity = self._inspector_instance.dialect._parse_identity_options(  # type: ignore
                    identity_options, default_on_nul
                )
                default = None
            else:
                identity = None

            cdict = {
                "name": colname,
                "type": coltype,
                "nullable": nullable,
                "default": default,
                "autoincrement": "auto",
                "comment": comment,
            }
            if orig_colname.lower() == orig_colname:
                cdict["quote"] = True
            if computed is not None:
                cdict["computed"] = computed
            if identity is not None:
                cdict["identity"] = identity

            columns.append(cdict)
        return columns

    def get_table_comment(self, table_name: str, schema: Optional[str] = None) -> Dict:
        denormalized_table_name = self._inspector_instance.dialect.denormalize_name(
            table_name
        )
        assert denormalized_table_name

        schema = self._inspector_instance.dialect.denormalize_name(
            schema or self.default_schema_name
        )

        if schema is None:
            schema = self._inspector_instance.dialect.default_schema_name

        COMMENT_SQL = """
            SELECT comments
            FROM dba_tab_comments
            WHERE table_name = :table_name
            AND owner = :schema_name
        """

        c = _inspector_connection(self._inspector_instance).execute(
            sql.text(COMMENT_SQL),
            dict(table_name=denormalized_table_name, schema_name=schema),
        )

        return {"text": c.scalar()}

    def _get_constraint_data(
        self, table_name: str, schema: Optional[str] = None, dblink: str = ""
    ) -> List[sqlalchemy.engine.Row]:
        params = {"table_name": table_name}

        text = (
            "SELECT"
            "\nac.constraint_name,"
            "\nac.constraint_type,"
            "\nacc.column_name AS local_column,"
            "\nNULL AS remote_table,"
            "\nNULL AS remote_column,"
            "\nNULL AS remote_owner,"
            "\nacc.position AS loc_pos,"
            "\nNULL AS rem_pos,"
            "\nac.search_condition,"
            "\nac.delete_rule"
            "\nFROM dba_constraints ac"
            "\nJOIN dba_cons_columns acc"
            "\nON ac.owner = acc.owner"
            "\nAND ac.constraint_name = acc.constraint_name"
            "\nAND ac.table_name = acc.table_name"
            "\nWHERE ac.table_name = :table_name"
            "\nAND ac.constraint_type IN ('P', 'U', 'C')"
        )

        if schema is not None:
            params["owner"] = schema
            text += "\nAND ac.owner = :owner"

        # Splitting into queries with UNION ALL for execution efficiency
        text += (
            "\nUNION ALL"
            "\nSELECT"
            "\nac.constraint_name,"
            "\nac.constraint_type,"
            "\nacc.column_name AS local_column,"
            "\nac.table_name AS remote_table,"
            "\nrcc.column_name AS remote_column,"
            "\nac.r_owner AS remote_owner,"
            "\nacc.position AS loc_pos,"
            "\nrcc.position AS rem_pos,"
            "\nac.search_condition,"
            "\nac.delete_rule"
            "\nFROM dba_constraints ac"
            "\nJOIN dba_cons_columns acc"
            "\nON ac.owner = acc.owner"
            "\nAND ac.constraint_name = acc.constraint_name"
            "\nAND ac.table_name = acc.table_name"
            "\nLEFT JOIN dba_cons_columns rcc"
            "\nON ac.r_owner = rcc.owner"
            "\nAND ac.r_constraint_name = rcc.constraint_name"
            "\nAND acc.position = rcc.position"
            "\nWHERE ac.table_name = :table_name"
            "\nAND ac.constraint_type = 'R'"
        )

        if schema is not None:
            text += "\nAND ac.owner = :owner"

        text += "\nORDER BY constraint_name, loc_pos"

        rp = _inspector_connection(self._inspector_instance).execute(
            sql.text(text), params
        )
        return list(rp.fetchall())

    def get_pk_constraint(
        self, table_name: str, schema: Optional[str] = None, dblink: str = ""
    ) -> Dict:
        # Denormalize table name for querying Oracle data dictionary
        denormalized_table_name = self._inspector_instance.dialect.denormalize_name(
            table_name
        )
        assert denormalized_table_name

        # Denormalize schema name for querying Oracle data dictionary
        denormalized_schema = self._inspector_instance.dialect.denormalize_name(
            schema or self.default_schema_name
        )

        if denormalized_schema is None:
            denormalized_schema = self._inspector_instance.dialect.default_schema_name

        pkeys = []
        constraint_name = None

        try:
            for row in self._get_constraint_data(
                denormalized_table_name, denormalized_schema, dblink
            ):
                if row[1] == "P":  # constraint_type is 'P' for primary key
                    if constraint_name is None:
                        constraint_name = (
                            self._inspector_instance.dialect.normalize_name(row[0])
                        )
                    col_name = self._inspector_instance.dialect.normalize_name(
                        row[2]
                    )  # local_column
                    pkeys.append(col_name)
        except Exception as e:
            self.report.warning(
                title="Failed to Process Primary Keys",
                message=(
                    "Unable to process primary key constraints. "
                    "Ensure SELECT access on DBA_CONSTRAINTS and DBA_CONS_COLUMNS."
                ),
                context=f"{schema}.{table_name}",
                exc=e,
            )
            # Return empty constraint if we can't process it
            return {"constrained_columns": [], "name": None}

        return {"constrained_columns": pkeys, "name": constraint_name}

    def get_foreign_keys(
        self, table_name: str, schema: Optional[str] = None, dblink: str = ""
    ) -> List:
        denormalized_table_name = self._inspector_instance.dialect.denormalize_name(
            table_name
        )
        assert denormalized_table_name

        schema = self._inspector_instance.dialect.denormalize_name(
            schema or self.default_schema_name
        )

        if schema is None:
            schema = self._inspector_instance.dialect.default_schema_name

        requested_schema = schema  # to check later on

        constraint_data = self._get_constraint_data(
            denormalized_table_name, schema, dblink
        )

        def fkey_rec():
            return {
                "name": None,
                "constrained_columns": [],
                "referred_schema": None,
                "referred_table": None,
                "referred_columns": [],
                "options": {},
            }

        fkeys = defaultdict(fkey_rec)  # type: defaultdict

        for row in constraint_data:
            (
                cons_name,
                cons_type,
                local_column,
                remote_table,
                remote_column,
                remote_owner,
            ) = tuple(row[0:2]) + tuple(
                [self._inspector_instance.dialect.normalize_name(x) for x in row[2:6]]
            )

            cons_name = self._inspector_instance.dialect.normalize_name(cons_name)

            if cons_type == "R":
                if remote_table is None:
                    logger.warning(
                        "Got 'None' querying 'table_name' from "
                        f"dba_cons_columns{dblink} - does the user have "
                        "proper rights to the table?"
                    )
                    self.report.warning(
                        title="Missing Table Permissions",
                        message=(
                            "Unable to query table_name from dba_cons_columns. "
                            "This usually indicates insufficient permissions on the target table. "
                            "Foreign key relationships will not be detected. "
                            "Please ensure the user has SELECT privileges on dba_cons_columns."
                        ),
                        context=f"{schema}.{table_name} (dblink={dblink})",
                    )

                rec = fkeys[cons_name]
                rec["name"] = cons_name
                local_cols, remote_cols = (
                    rec["constrained_columns"],
                    rec["referred_columns"],
                )

                if not rec["referred_table"]:
                    rec["referred_table"] = remote_table
                    if (
                        requested_schema is not None
                        or self._inspector_instance.dialect.denormalize_name(
                            remote_owner
                        )
                        != schema
                    ):
                        rec["referred_schema"] = remote_owner

                    if row[9] != "NO ACTION":
                        rec["options"]["ondelete"] = row[9]

                local_cols.append(local_column)
                remote_cols.append(remote_column)

        return list(fkeys.values())

    def get_view_definition(
        self, view_name: str, schema: Optional[str] = None
    ) -> Union[str, None]:
        denormalized_view_name = self._inspector_instance.dialect.denormalize_name(
            view_name
        )
        assert denormalized_view_name

        schema = self._inspector_instance.dialect.denormalize_name(
            schema or self.default_schema_name
        )

        if schema is None:
            schema = self._inspector_instance.dialect.default_schema_name

        params = {"view_name": denormalized_view_name}
        text = "SELECT text FROM dba_views WHERE view_name=:view_name"

        if schema is not None:
            params["owner"] = schema
            text += "\nAND owner = :owner"

        rp = (
            _inspector_connection(self._inspector_instance)
            .execute(sql.text(text), params)
            .scalar()
        )

        return rp

    def __getattr__(self, item: str) -> Any:
        if item in self.__dict__:
            return getattr(self, item)
        return getattr(self._inspector_instance, item)


# Oracle usage and lineage are handled by the SQL aggregator
# when parsing stored procedures and materialized views, similar to SQL Server


def _parse_oracle_procedure_dependencies(
    dependencies_str: str,
    database_key: DatabaseKey,
    schema_key: Optional[SchemaKey],
    procedure_registry: Optional[Dict[str, str]] = None,
) -> List[str]:
    """
    Parse Oracle ALL_DEPENDENCIES string to DataJob URNs for procedure-to-procedure dependencies.

    Format: "SCHEMA.NAME (TYPE)" where TYPE is PROCEDURE, FUNCTION, or PACKAGE.

    Note: Only extracts procedure/function/package dependencies. Table/view dependencies
    are handled separately by the SQL parser analyzing the procedure code.

    Returns:
        List of DataJob URNs for procedure dependencies. Empty list if no procedure
        dependencies found (e.g., procedure only depends on tables/views).
    """
    if not dependencies_str.strip():
        return []

    input_jobs = []
    deps = [d.strip() for d in dependencies_str.split(",") if d.strip()]

    if not deps:
        return []

    for dep in deps:
        match = re.match(r"^([^(]+)\s*\(\s*(PROCEDURE|FUNCTION|PACKAGE)\s*\)$", dep)
        if not match:
            continue

        full_name = match.group(1).strip()
        parts = full_name.split(".")

        if len(parts) != 2:
            continue

        dep_schema, dep_name = parts

        # Normalize to lowercase for case-insensitive matching (Oracle default behavior)
        registry_key = f"{dep_schema.lower()}.{dep_name.lower()}"
        job_id = dep_name.lower()

        if procedure_registry and registry_key in procedure_registry:
            job_id = procedure_registry[registry_key]

        dep_job_urn = make_data_job_urn(
            orchestrator=database_key.platform,
            flow_id=get_procedure_flow_name(
                database_key,
                SchemaKey(
                    database=database_key.database,
                    schema=dep_schema.lower(),
                    platform=database_key.platform,
                    instance=database_key.instance,
                    env=database_key.env,
                    backcompat_env_as_instance=database_key.backcompat_env_as_instance,
                ),
            ),
            job_id=job_id,
            cluster=database_key.env or DEFAULT_ENV,
            platform_instance=database_key.instance,
        )

        input_jobs.append(dep_job_urn)

    return input_jobs


@dataclass
class OracleSourceReport(SQLSourceReport):
    """Report for the Oracle source, tracking stored-procedure enrichment health."""

    # Incremented once per batched enrichment query (source code, arguments, or
    # dependencies) that fails, per schema — not per affected procedure, since a
    # single failed query drops enrichment for every procedure in that schema.
    # Affected procedures are still emitted, just without that enrichment.
    # Should be 0 on a clean run.
    procedure_enrichment_query_failures: int = 0


@platform_name("Oracle")
@config_class(OracleConfig)
@support_status(SupportStatus.GA)
@capability(SourceCapability.DOMAINS, "Enabled by default")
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
    "Optionally enabled via `include_query_usage` to extract from V$SQL, or via `include_usage_stats` for view/procedure lineage",
)
@capability(
    SourceCapability.OPERATION_CAPTURE,
    "Optionally enabled via `include_query_usage` and `include_operational_stats`",
)
@capability(
    SourceCapability.PROBE,
    "Check what a recipe would ingest before running it, with `datahub recipe probe`",
)
@capability(SourceCapability.PLATFORM_INSTANCE, "Enabled by default")
class OracleSource(SQLAlchemySource):
    """
    This plugin extracts the following:

    - Metadata for databases, schemas, and tables
    - Column types associated with each table
    - Table, row, and column statistics via optional SQL profiling
    - Stored procedures, functions, and packages with dependency tracking
    - Materialized views with proper lineage
    - Lineage, usage statistics, and operations via SQL aggregator (similar to BigQuery/Snowflake/Teradata)

    Lineage is automatically generated when parsing:
    - Stored procedure definitions (via SQL aggregator)
    - Materialized view definitions (via SQL aggregator)
    - View definitions (via SQL aggregator)

    Usage statistics can be generated from:
    - Actual queries executed in Oracle (via V$SQL) when `include_query_usage` is enabled
    - View and procedure definitions when `include_usage_stats` is enabled

    Query extraction from V$SQL requires SELECT privilege on V$SQL or SELECT_CATALOG_ROLE.
    This provides real usage patterns showing which tables are queried, by which schemas,
    and how frequently.

    Using the Oracle source requires that you've also installed the correct drivers; see the [oracledb docs](https://python-oracledb.readthedocs.io/). The easiest approach is to use the thin mode (default) which requires no additional Oracle client installation.
    """

    config: OracleConfig

    def __init__(self, config, ctx):
        super().__init__(config, ctx, "oracle")

        self.report: OracleSourceReport = OracleSourceReport()
        # The base class built classification_handler against the report it
        # created in super().__init__(); re-point it at our subclass report so
        # classification warnings/counters land on the report we actually use.
        self.classification_handler.report = self.report

        # if connecting to oracle with enable_thick_mode, it must be initialized before calling
        # create_engine, which is called in get_inspectors()
        # https://python-oracledb.readthedocs.io/en/latest/user_guide/initialization.html#enabling-python-oracledb-thick-mode
        if self.config.enable_thick_mode:
            if platform.system() in ("Darwin", "Windows"):
                # Mac/Windows: lib_dir is required and is enough; the platform's
                # loader handles the dependent libs.
                oracledb.init_oracle_client(lib_dir=self.config.thick_mode_lib_dir)
            elif self.config.thick_mode_lib_dir:
                # Linux: passing lib_dir to init_oracle_client() locates
                # libclntsh.so itself but the loader still falls back to
                # LD_LIBRARY_PATH / ld.so.cache for its DT_NEEDED deps, which
                # fails on hosts that don't have ldconfig set up. Preload every
                # .so in lib_dir by absolute path with RTLD_GLOBAL so the deps
                # are resolved by SONAME from the process namespace.
                _preload_oracle_client_libs(self.config.thick_mode_lib_dir)
                oracledb.init_oracle_client()
            else:
                # Linux without thick_mode_lib_dir: rely on ldconfig / LD_LIBRARY_PATH.
                oracledb.init_oracle_client()

        # Pre-fetch schemas from DataHub when not ingesting all tables/views so that
        # V$SQL queries and view definitions can resolve lineage against tables outside
        # the current run. lazy_schema_resolver lets large instances opt out.
        self.aggregator = SqlParsingAggregator(
            platform=self.platform,
            platform_instance=self.config.platform_instance,
            env=self.config.env,
            graph=self.ctx.graph,
            generate_lineage=self.include_lineage,
            generate_usage_statistics=self.config.include_usage_stats,
            generate_operations=self.config.include_operational_stats,
            usage_config=self.config if self.config.include_usage_stats else None,
            eager_graph_load=(
                not (self.config.include_tables and self.config.include_views)
                and not self.config.lazy_schema_resolver
            ),
            is_allowed_table=self._is_allowed_table,
        )
        self.report.sql_aggregator = self.aggregator.report

    def _is_allowed_table(self, name: str) -> bool:
        """Apply the recipe's schema/table filters to tables referenced by parsed SQL.

        The aggregator calls this for every table the SQL parser resolves from
        V$SQL statements and view definitions (procedure lineage has its own
        parser and does not pass through here). Without this gate it emits
        usage, operations and query subjects for tables the schema crawl never
        visited, creating container-less datasets outside schema_pattern /
        table_pattern. V$SQL's SQL-level system-schema exclusion only covers the
        parsing schema, not the tables a statement references.

        `name` is the URN name without platform instance, in the same shape
        get_identifier produces, so get_db_schema is reused to split it rather
        than re-implementing the add_database_name_to_urn branching.

        Only the recipe patterns decide. Oracle system schemas are not rejected
        here: the crawl ingests them when schema_pattern allows it, and lineage
        on those entities must follow. Because the parser cannot tell tables
        from views, a name passes when either table_pattern or view_pattern
        allows it; a table denied by table_pattern is let back in by a
        permissive view_pattern.
        """
        if "." not in name:
            return False
        _, schema = self.get_db_schema(name)
        if not self.config.schema_pattern.allowed(schema):
            return False
        return self.config.table_pattern.allowed(
            name
        ) or self.config.view_pattern.allowed(name)

    @classmethod
    def create(cls, config_dict, ctx):
        config = OracleConfig.model_validate(config_dict)
        return cls(config, ctx)

    @classmethod
    def test_connection(cls, config_dict: dict) -> TestConnectionReport:
        """Test Oracle connection."""
        # Force thin mode in test environments to avoid Oracle Client issues
        os.environ["ORACLE_CLIENT_LIBRARY_DIR"] = ""
        os.environ["TNS_ADMIN"] = ""

        # Ensure oracledb stays in thin mode
        if hasattr(oracledb, "defaults"):
            oracledb.defaults.config_dir = ""

        return super().test_connection(config_dict)

    def get_connection_fingerprint_query(self) -> Optional[FingerprintQuery]:
        return FingerprintQuery(
            kind="oracle:dbid",
            sql="SELECT dbid FROM v$database",
            hint="Grant SELECT on V_$DATABASE (or SELECT_CATALOG_ROLE) to record it.",
        )

    def get_db_name(self, inspector: Inspector) -> str:
        """
        Overrides the default implementation to support service_name connections,
        where the database name is not in the connection URL and must be queried
        from Oracle directly.
        """

        if self.config.urn_db_name:
            normalized = inspector.dialect.normalize_name(self.config.urn_db_name)
            return normalized or self.config.urn_db_name

        db_name = super().get_db_name(inspector)

        if db_name == "":
            # Query Oracle for database name when using service_name
            if isinstance(inspector, OracleInspectorObjectWrapper):
                # Use the wrapper's method when using DBA mode
                db_name = inspector.get_db_name()
            else:
                # For ALL mode (regular inspector), query directly
                try:
                    db_name_result = (
                        _inspector_connection(inspector)
                        .execute(sql.text(DB_NAME_QUERY))
                        .scalar()
                    )
                    if db_name_result:
                        db_name = str(db_name_result)
                except sqlalchemy.exc.DatabaseError as e:
                    logger.warning(
                        f"Error fetching database name using sys_context: {e}",
                        exc_info=True,
                    )

            # Normalize database name to match Oracle dialect behavior
            # Oracle returns names in uppercase, but SQLAlchemy's normalize_name
            # converts them to lowercase for consistency with schema/table names
            if db_name:
                normalized = inspector.dialect.normalize_name(db_name)
                if normalized:
                    db_name = normalized

        return db_name

    def get_inspectors(self) -> Iterable[Inspector]:
        for inspector in super().get_inspectors():
            event.listen(
                inspector.engine, "before_cursor_execute", before_cursor_execute
            )
            logger.info(
                f'Data dictionary mode is: "{self.config.data_dictionary_mode}".'
            )

            # SQLAlchemy inspector uses ALL_* tables; OracleInspectorObjectWrapper uses DBA_* tables
            if self.config.data_dictionary_mode != DataDictionaryMode.ALL:
                # OracleInspectorObjectWrapper uses __getattr__ to proxy to Inspector
                yield cast(
                    Inspector, OracleInspectorObjectWrapper(inspector, self.report)
                )
            else:
                yield inspector

    def get_db_schema(self, dataset_identifier: str) -> Tuple[Optional[str], str]:
        try:
            # dataset_identifier is either "db.schema.table" or "schema.table"
            # depending on add_database_name_to_urn. parts[-3], parts[-2], parts[-1]
            # are db, schema, table respectively.
            parts = dataset_identifier.split(".")
            if self.config.add_database_name_to_urn:
                if len(parts) >= 3:
                    return parts[-3], parts[-2]  # db, schema
                elif len(parts) >= 2:
                    # Identifier is missing the db component — fall back to the
                    # recipe's database so view-lineage default_db matches entity
                    # URN db components (None rather than "None.schema.table").
                    return self.config.urn_database_name(), parts[-2]
            else:
                if len(parts) >= 2:
                    return None, parts[-2]  # schema only; no db in URNs
        except Exception as e:
            logger.warning(
                f"Error extracting schema from identifier {dataset_identifier}: {e}"
            )

        # Reached only on a malformed identifier (e.g. no dots) or an exception above.
        return super().get_db_schema(dataset_identifier)

    @property
    def include_lineage(self) -> bool:
        """Enable lineage extraction for stored procedures and views."""
        return self.config.include_lineage or self.config.include_view_lineage

    def get_schema_level_workunits(
        self,
        inspector: Inspector,
        schema: str,
        database: str,
    ) -> Iterable[MetadataWorkUnit]:
        yield from super().get_schema_level_workunits(inspector, schema, database)

        # Process materialized views if enabled
        if self.config.include_materialized_views:
            if not self.recover_lost_connection(
                inspector, context=f"{database}.{schema}"
            ):
                return
            try:
                yield from self.loop_materialized_views(inspector, schema, self.config)
            except Exception as e:
                self.report.warning(
                    title="Failed to Ingest Materialized Views",
                    message="Missing permissions to access MVIEWS. Grant SELECT on this view or set 'include_materialized_views: false' to disable.",
                    context=f"schema={schema}, table={self.config.data_dictionary_mode}_MVIEWS",
                    exc=e,
                )

    def _validate_tables_prefix(self, tables_prefix: str) -> None:
        """Validate tables_prefix to prevent SQL injection."""
        if tables_prefix not in (
            DataDictionaryMode.ALL.value,
            DataDictionaryMode.DBA.value,
        ):
            raise ValueError(f"Invalid tables_prefix: {tables_prefix}")

    def loop_stored_procedures(
        self,
        inspector: Inspector,
        schema: str,
        config: Union[SQLCommonConfig, Type[SQLCommonConfig]],
    ) -> Iterable[MetadataWorkUnit]:
        """
        Override parent to ensure stored procedure URNs match table URNs.

        For Oracle, we always pass the actual database name to _process_procedures
        for correct container hierarchy, but BaseProcedure.default_db controls
        whether the database appears in the procedure's URN.
        """
        actual_db_name = self.get_db_name(inspector)

        procedures = self.fetch_procedures_for_schema(inspector, schema, actual_db_name)
        if procedures:
            yield from self._process_procedures(procedures, actual_db_name, schema)

    def _process_procedure(
        self,
        procedure: BaseProcedure,
        schema: str,
        db_name: str,
        procedure_registry: Optional[Dict[str, str]] = None,
    ) -> Iterable[MetadataWorkUnit]:
        additional_input_jobs: Optional[List[str]] = None
        if procedure.extra_properties and procedure_registry:
            upstream_deps = procedure.extra_properties.get("upstream_dependencies", "")
            if upstream_deps:
                try:
                    database_key = gen_database_key(
                        database=db_name,
                        platform=self.platform,
                        platform_instance=self.config.platform_instance,
                        env=self.config.env,
                    )
                    schema_key = gen_schema_key(
                        db_name=db_name,
                        schema=schema,
                        platform=self.platform,
                        platform_instance=self.config.platform_instance,
                        env=self.config.env,
                    )
                    additional_input_jobs = _parse_oracle_procedure_dependencies(
                        upstream_deps, database_key, schema_key, procedure_registry
                    )
                except (ValueError, KeyError, AttributeError) as e:
                    logger.warning(
                        f"Failed to parse Oracle procedure dependencies for {procedure.name}: {e}. "
                        f"Dependencies string: {upstream_deps[:200]}"
                    )
                    additional_input_jobs = None

        try:
            yield from generate_procedure_workunits(
                procedure=procedure,
                database_key=gen_database_key(
                    database=db_name,
                    platform=self.platform,
                    platform_instance=self.config.platform_instance,
                    env=self.config.env,
                ),
                schema_key=gen_schema_key(
                    db_name=db_name,
                    schema=schema,
                    platform=self.platform,
                    platform_instance=self.config.platform_instance,
                    env=self.config.env,
                ),
                schema_resolver=self.get_schema_resolver(),
                additional_input_jobs=additional_input_jobs,
            )
        except Exception as e:
            self.report.warning(
                title="Failed to emit stored procedure",
                message="Failed to process stored procedure",
                context=f"{db_name}.{schema}.{procedure.name}",
                exc=e,
            )

    def _get_procedure_default_db(self) -> Optional[str]:
        """
        Determine the default_db value for procedure lineage URN generation.

        Returns one of three values to control how database names appear in lineage URNs:
        - None: Fallback to database_key.database (inherits from connection)
        - "": Explicitly exclude database from URNs (two-tier: schema.table)
        - str: Use specific database name in URNs (three-tier: database.schema.table)

        This ensures procedure lineage URNs match the URN format of tables/views,
        including the urn_db_name case, by deriving the database the same way
        get_identifier does.
        """
        return self.config.urn_database_name() or ""

    def get_procedures_for_schema(
        self, inspector: Inspector, schema: str, db_name: str
    ) -> List[BaseProcedure]:
        base_procedures = []
        tables_prefix = self.config.data_dictionary_mode.value

        # Oracle stores schema names in uppercase, so normalize the schema name
        normalized_schema = inspector.dialect.denormalize_name(schema) or schema.upper()

        with inspector.engine.connect() as conn:
            try:
                self._validate_tables_prefix(tables_prefix)
                procedures_query = PROCEDURES_QUERY.format(tables_prefix=tables_prefix)
                procedures = list(
                    conn.execute(
                        sql.text(procedures_query), dict(schema=normalized_schema)
                    )
                )

                # Fetch enrichment data for every procedure in the schema in a single
                # round-trip each, rather than three queries per procedure. On schemas
                # with hundreds of procedures this turns O(N) queries into O(1).
                source_codes = self._get_procedure_source_codes_for_schema(
                    conn=conn,
                    schema=normalized_schema,
                    tables_prefix=tables_prefix,
                )
                argument_signatures = self._get_procedure_arguments_for_schema(
                    conn=conn,
                    schema=normalized_schema,
                    tables_prefix=tables_prefix,
                )
                dependencies_by_name = self._get_procedure_dependencies_for_schema(
                    conn=conn,
                    schema=normalized_schema,
                    tables_prefix=tables_prefix,
                )

                default_db = self._get_procedure_default_db()

                for row in procedures:
                    source_code = source_codes.get((row.name, row.type))
                    arguments = argument_signatures.get(row.name)
                    dependencies = dependencies_by_name.get(row.name)

                    extra_props = {"object_type": row.type, "status": row.status}

                    if dependencies:
                        if dependencies.upstream:
                            # sort for deterministic test output
                            extra_props["upstream_dependencies"] = ", ".join(
                                sorted(dependencies.upstream)
                            )
                        if dependencies.downstream:
                            extra_props["downstream_dependencies"] = ", ".join(
                                sorted(dependencies.downstream)
                            )

                    subtype = (
                        JobContainerSubTypes.FUNCTION
                        if row.type == "FUNCTION"
                        else JobContainerSubTypes.STORED_PROCEDURE
                    )

                    base_procedures.append(
                        BaseProcedure(
                            name=row.name,
                            language=QueryLanguageClass.SQL,
                            argument_signature=arguments,
                            return_type=None,
                            procedure_definition=source_code,
                            created=row.created,
                            last_altered=row.last_ddl_time,
                            comment=None,
                            extra_properties=extra_props,
                            default_db=default_db,
                            default_schema=normalized_schema,
                            subtype=subtype,
                        )
                    )

            except Exception as e:
                logger.warning(
                    f"Failed to get stored procedures for schema {schema}: {e}"
                )

                self.report.warning(
                    title="Failed to Ingest Stored Procedures",
                    message="Missing permissions to access OBJECTS/SOURCE/ARGUMENTS/DEPENDENCIES. Grant SELECT on these views or set 'include_stored_procedures: false' to disable.",
                    context=f"schema={schema}, table={self.config.data_dictionary_mode}_OBJECTS/SOURCE/ARGUMENTS/DEPENDENCIES",
                    exc=e,
                )

        return base_procedures

    def _run_schema_enrichment_query(
        self,
        operation: str,
        schema: str,
        tables_prefix: str,
        fetch: Callable[[], _T],
        default: _T,
    ) -> _T:
        """Shared validate -> execute -> handle-failure skeleton for the
        per-schema stored procedure enrichment helpers below.

        A single query failure here now drops enrichment for every procedure
        in the schema (batching traded per-procedure blast radius for speed),
        so failures are routed through ``self.report`` rather than a bare
        ``logger.warning`` to keep them visible to operators.
        """
        try:
            self._validate_tables_prefix(tables_prefix)
            return fetch()
        except Exception as e:
            # ``fetch`` runs both the query and the in-memory shaping
            # (e.g. PACKAGE/PACKAGE BODY merge), so this isn't necessarily a
            # permissions problem — keep the grant hint but defer to the
            # attached exception rather than asserting the cause.
            self.report.warning(
                title="Failed to Fetch Stored Procedure Enrichment",
                message=(
                    f"Failed to {operation}. Affected procedures in this schema "
                    "will be emitted without this enrichment. Often caused by "
                    f"missing SELECT on {tables_prefix}_SOURCE/ARGUMENTS/DEPENDENCIES "
                    "(grant it or set 'include_stored_procedures: false' to "
                    "disable); see the attached error for the actual cause."
                ),
                context=f"schema={schema}",
                exc=e,
            )
            self.report.procedure_enrichment_query_failures += 1
            return default

    def _get_procedure_source_codes_for_schema(
        self,
        conn: sqlalchemy.engine.Connection,
        schema: str,
        tables_prefix: str,
    ) -> Dict[Tuple[str, str], str]:
        """Fetch all procedure/function/package source code in the schema.

        Returns a mapping from ``(object_name, object_type)`` to the joined
        source text. PACKAGE BODY rows are merged under the PACKAGE key (spec
        text first, then body, per the query's ``ORDER BY name, type, line``)
        so a package's definition carries its full source, not just the spec.
        """

        def _fetch() -> Dict[Tuple[str, str], str]:
            source_query = PROCEDURE_SOURCES_FOR_SCHEMA_QUERY.format(
                tables_prefix=tables_prefix
            )

            texts_by_type: Dict[Tuple[str, str], str] = {}
            for row in conn.execute(sql.text(source_query), dict(schema=schema)):
                key = (row.name, row.type)
                texts_by_type[key] = texts_by_type.get(key, "") + row.text

            merged: Dict[Tuple[str, str], str] = {}
            for (name, obj_type), text in texts_by_type.items():
                if obj_type != OracleObjectType.PACKAGE_BODY.value:
                    merged[(name, obj_type)] = text
                    continue
                spec_key = (name, OracleObjectType.PACKAGE.value)
                spec_text = merged.get(spec_key, "")
                # Oracle doesn't guarantee the spec's last source line ends
                # with a newline, so force a boundary before the body.
                if spec_text and not spec_text.endswith("\n"):
                    spec_text += "\n"
                merged[spec_key] = spec_text + text
            return merged

        return self._run_schema_enrichment_query(
            operation=f"fetch procedure source code for schema {schema}",
            schema=schema,
            tables_prefix=tables_prefix,
            fetch=_fetch,
            default={},
        )

    def _get_procedure_arguments_for_schema(
        self,
        conn: sqlalchemy.engine.Connection,
        schema: str,
        tables_prefix: str,
    ) -> Dict[str, str]:
        """Fetch argument signatures for every procedure in the schema.

        Returns a mapping from procedure name to its rendered argument
        signature (e.g. ``"IN p1 VARCHAR2, OUT p2 NUMBER"``).
        """

        def _fetch() -> Dict[str, str]:
            args_query = PROCEDURE_ARGUMENTS_FOR_SCHEMA_QUERY.format(
                tables_prefix=tables_prefix
            )

            args_by_proc: Dict[str, List[str]] = defaultdict(list)
            for row in conn.execute(sql.text(args_query), dict(schema=schema)):
                args_by_proc[row.object_name].append(
                    f"{row.in_out} {row.argument_name} {row.data_type}"
                )

            return {name: ", ".join(args) for name, args in args_by_proc.items()}

        return self._run_schema_enrichment_query(
            operation=f"fetch procedure arguments for schema {schema}",
            schema=schema,
            tables_prefix=tables_prefix,
            fetch=_fetch,
            default={},
        )

    def _get_procedure_dependencies_for_schema(
        self,
        conn: sqlalchemy.engine.Connection,
        schema: str,
        tables_prefix: str,
    ) -> Dict[str, ProcedureDependencies]:
        """Fetch upstream and downstream dependencies for every procedure in the schema.

        Returns a mapping from procedure name to its ``ProcedureDependencies``.
        Procedures with no dependencies are not present in the result.
        """

        def _fetch() -> Dict[str, ProcedureDependencies]:
            upstream_query = PROCEDURE_UPSTREAM_DEPENDENCIES_FOR_SCHEMA_QUERY.format(
                tables_prefix=tables_prefix
            )
            downstream_query = (
                PROCEDURE_DOWNSTREAM_DEPENDENCIES_FOR_SCHEMA_QUERY.format(
                    tables_prefix=tables_prefix
                )
            )

            upstream_strs: Dict[str, List[str]] = defaultdict(list)
            for row in conn.execute(sql.text(upstream_query), dict(schema=schema)):
                upstream_strs[row.name].append(
                    f"{row.referenced_owner}.{row.referenced_name} "
                    f"({row.referenced_type})"
                )

            downstream_strs: Dict[str, List[str]] = defaultdict(list)
            for row in conn.execute(sql.text(downstream_query), dict(schema=schema)):
                downstream_strs[row.referenced_name].append(
                    f"{row.owner}.{row.name} ({row.type})"
                )

            result: Dict[str, ProcedureDependencies] = {}
            for name in set(upstream_strs) | set(downstream_strs):
                result[name] = ProcedureDependencies(
                    upstream=upstream_strs.get(name) or None,
                    downstream=downstream_strs.get(name) or None,
                )
            return result

        return self._run_schema_enrichment_query(
            operation=f"fetch procedure dependencies for schema {schema}",
            schema=schema,
            tables_prefix=tables_prefix,
            fetch=_fetch,
            default={},
        )

    def loop_materialized_views(
        self,
        inspector: Inspector,
        schema: str,
        sql_config: OracleConfig,
    ) -> Iterable[MetadataWorkUnit]:
        """Loop through materialized views in the schema."""
        # isinstance, not hasattr: SA 2.0's Inspector has its own
        # get_materialized_view_names, which doesn't exclude system schemas.
        if isinstance(inspector, OracleInspectorObjectWrapper):
            mview_names = inspector.get_materialized_view_names(schema=schema)
        else:
            logger.info("Fallback for regular inspector")
            mview_names = self._get_materialized_view_names_fallback(
                inspector=inspector, schema=schema
            )

        for mview in mview_names:
            dataset_name = self.get_identifier(
                schema=schema, entity=mview, inspector=inspector
            )

            if not self.config.view_pattern.allowed(dataset_name):
                self.report.report_dropped(dataset_name)
                continue

            if not self.recover_lost_connection(inspector, context=dataset_name):
                self.report_skipped_after_connection_loss()
                continue
            # _process_materialized_view reports its own errors, so one view that
            # fails (including over a dropped connection) doesn't stop the rest.
            yield from self._process_materialized_view(
                dataset_name=dataset_name,
                inspector=inspector,
                schema=schema,
                mview=mview,
                sql_config=sql_config,
            )

    def _get_materialized_view_names_fallback(
        self, inspector: Inspector, schema: Optional[str] = None
    ) -> List[str]:
        """Fallback method to get materialized view names when using regular inspector."""
        try:
            schema_to_denormalize = schema or inspector.dialect.default_schema_name
            schema = (
                inspector.dialect.denormalize_name(schema_to_denormalize)
                if schema_to_denormalize is not None
                else None
            )
            tables_prefix = self.config.data_dictionary_mode.value

            self._validate_tables_prefix(tables_prefix)
            with inspector.engine.connect() as conn:
                cursor = conn.execute(
                    sql.text(
                        MATERIALIZED_VIEWS_QUERY.format(tables_prefix=tables_prefix)
                    ),
                    dict(owner=schema),
                )

                return [
                    inspector.dialect.normalize_name(row[0])
                    or _raise_err(
                        ValueError(f"Invalid materialized view name: {row[0]}")
                    )
                    for row in cursor
                ]
        except Exception as e:
            logger.warning(
                f"Failed to get materialized view names for schema {schema}: {e}"
            )
            return []

    def _process_materialized_view(
        self,
        dataset_name: str,
        inspector: Inspector,
        schema: str,
        mview: str,
        sql_config: OracleConfig,
    ) -> Iterable[Union[MetadataWorkUnit]]:
        """Process materialized view similar to regular view but with materialized flag."""
        try:
            # Get materialized view definition
            if isinstance(inspector, OracleInspectorObjectWrapper):
                found_definition = inspector.get_materialized_view_definition(
                    mview_name=mview, schema=schema
                )
            else:
                # Fallback for regular inspector
                found_definition = self._get_materialized_view_definition_fallback(
                    inspector=inspector, mview_name=mview, schema=schema
                )
            # Like regular views: an unavailable definition is empty, not None
            # (viewLogic and customProperties require strings).
            mview_definition = found_definition or ""

            description, properties, location_urn = self.get_table_properties(
                inspector=inspector, schema=schema, table=mview
            )

            # Get columns for the materialized view
            columns = self._get_columns(
                dataset_name=dataset_name,
                inspector=inspector,
                schema=schema,
                table=mview,
            )
            schema_metadata = get_schema_metadata(
                sql_report=self.report,
                dataset_name=dataset_name,
                platform=self.platform,
                columns=columns,
            )

            dataset_urn = make_dataset_urn_with_platform_instance(
                platform=self.platform,
                name=dataset_name,
                platform_instance=self.config.platform_instance,
                env=self.config.env,
            )

            properties["materialized_view_definition"] = mview_definition
            if mview_definition and self.config.include_view_lineage:
                default_db = None
                default_schema = None
                try:
                    default_db, default_schema = self.get_db_schema(dataset_name)
                except ValueError:
                    logger.warning(
                        f"Invalid materialized view identifier: {dataset_name}"
                    )
                self.aggregator.add_view_definition(
                    view_urn=dataset_urn,
                    view_definition=mview_definition,
                    default_db=default_db,
                    default_schema=default_schema,
                )

            db_name = self.get_db_name(inspector=inspector)
            yield from self.add_table_to_schema_container(
                dataset_urn=dataset_urn,
                db_name=db_name,
                schema=schema,
            )

            # Create dataset properties
            dataset_properties = models.DatasetPropertiesClass(
                name=mview,
                description=description,
                customProperties=properties,
            )

            # Create MCP for dataset properties
            yield MetadataChangeProposalWrapper(
                entityUrn=dataset_urn,
                aspect=dataset_properties,
            ).as_workunit()

            if schema_metadata:
                yield MetadataChangeProposalWrapper(
                    entityUrn=dataset_urn,
                    aspect=schema_metadata,
                ).as_workunit()

            # Add platform instance if configured
            dpi_aspect = self.get_dataplatform_instance_aspect(dataset_urn=dataset_urn)
            if dpi_aspect:
                yield dpi_aspect

            # Mark as materialized view subtype
            yield MetadataChangeProposalWrapper(
                entityUrn=dataset_urn,
                aspect=SubTypesClass(typeNames=[DatasetSubTypes.VIEW]),
            ).as_workunit()

            # Add view properties aspect with materialized=True
            view_properties_aspect = ViewPropertiesClass(
                materialized=True, viewLanguage="SQL", viewLogic=mview_definition
            )
            yield MetadataChangeProposalWrapper(
                entityUrn=dataset_urn,
                aspect=view_properties_aspect,
            ).as_workunit()

            if self.config.domain and self.domain_registry:
                yield from get_domain_wu(
                    dataset_name=dataset_name,
                    entity_urn=dataset_urn,
                    domain_config=self.config.domain,
                    domain_registry=self.domain_registry,
                )

        except Exception as e:
            self.report.warning(
                title="Failed to Process Materialized View",
                message="Error processing materialized view. Check permissions on _MVIEWS or set 'include_materialized_views: false'.",
                context=f"view={schema}.{mview}, {self.config.data_dictionary_mode}_MVIEWS",
                exc=e,
            )

    def _get_materialized_view_definition_fallback(
        self, inspector: Inspector, mview_name: str, schema: Optional[str] = None
    ) -> Union[str, None]:
        """Fallback method to get materialized view definition when using regular inspector."""
        try:
            denormalized_mview_name = inspector.dialect.denormalize_name(mview_name)
            schema_to_denormalize = schema or inspector.dialect.default_schema_name
            schema = (
                inspector.dialect.denormalize_name(schema_to_denormalize)
                if schema_to_denormalize is not None
                else None
            )

            tables_prefix = self.config.data_dictionary_mode.value

            params = {"mview_name": denormalized_mview_name}
            text = MATERIALIZED_VIEW_DEFINITION_QUERY.format(
                tables_prefix=tables_prefix
            )

            if schema is not None:
                params["owner"] = schema
                text += "\nAND owner = :owner"

            result = (
                _inspector_connection(inspector)
                .execute(sql.text(text), params)
                .scalar()
            )
            return result
        except Exception as e:
            logger.warning(
                f"Failed to get materialized view definition for {schema}.{mview_name}: {e}"
            )
            return None

    def _get_metadata_engine(self) -> sqlalchemy.engine.Engine:
        """Create a fresh engine for metadata queries."""
        url = self.config.get_sql_alchemy_url()
        return create_engine(url, **self.config.options)

    def _vsql_query_text(self, row: Union[RowMapping, Mapping[str, Any]]) -> str:
        """Return the complete statement text for a V$SQL row.

        Prefers sql_fulltext and falls back to sql_text, which Oracle caps at
        1000 characters. SQLAlchemy's Oracle dialect fetches the CLOB as a string
        (auto_convert_lobs, on by default); when that is disabled a LOB object
        arrives and is read here. A failed read falls back to sql_text with a
        warning so one bad row cannot stop extraction for the whole run.

        Empty optimizer hints are removed before parsing. The aggregator
        reformats query text before storing it, so the stored text is never
        byte-identical to what ran in any case.
        """
        text = row.get("sql_fulltext")
        if text is not None and not isinstance(text, str):
            try:
                text = text.read()
            except oracledb.DatabaseError as e:
                self.report.warning(
                    title="Could not read full SQL text from V$SQL",
                    message="Falling back to sql_text, which Oracle caps at 1000 "
                    "characters; longer statements may fail to parse.",
                    context=f"sql_id={row.get('sql_id')}",
                    exc=e,
                )
                text = None
        if not text:
            text = row.get("sql_text") or ""
        return _EMPTY_HINT_PATTERN.sub(r"\1 ", text)

    def _check_vsql_prerequisites(
        self, engine: sqlalchemy.engine.Engine
    ) -> VSqlPrerequisiteCheckResult:
        """Check if V$SQL view is accessible for query extraction."""
        try:
            with engine.connect() as conn:
                conn.execute(sql.text(VSQL_PREREQUISITES_QUERY)).scalar()
            return VSqlPrerequisiteCheckResult(
                is_accessible=True, message="V$SQL is accessible"
            )
        except sqlalchemy.exc.DatabaseError as e:
            error_code = _extract_oracle_error_code(e)

            if error_code == OracleErrorCode.TABLE_OR_VIEW_NOT_EXIST:
                return VSqlPrerequisiteCheckResult(
                    is_accessible=False,
                    message="V$SQL view not accessible. Grant SELECT on V$SQL or SELECT_CATALOG_ROLE to user.",
                )
            elif error_code == OracleErrorCode.INSUFFICIENT_PRIVILEGES:
                return VSqlPrerequisiteCheckResult(
                    is_accessible=False,
                    message="Insufficient privileges to query V$SQL. Grant SELECT on V$SQL or SELECT_CATALOG_ROLE to user.",
                )
            else:
                error_msg = str(e)
                error_code_str = f"ORA-{error_code:05d}" if error_code else "UNKNOWN"
                return VSqlPrerequisiteCheckResult(
                    is_accessible=False,
                    message=f"Error accessing V$SQL ({error_code_str}): {error_msg}",
                )

    def _extract_queries_from_vsql(
        self, engine: sqlalchemy.engine.Engine
    ) -> Iterable[ObservedQuery]:
        """Extract queries from V$SQL for usage statistics."""
        params = {"max_queries": self.config.max_queries_to_extract}

        try:
            with engine.connect() as conn:
                # The parser fills a missing database from default_db, so it must
                # be exactly the database component of entity URNs (None when they
                # are two-part). Anything else, including the name detected via
                # get_db_name, puts usage on a second, container-less set of URNs.
                default_db = self.config.urn_database_name()
                result = conn.execute(sql.text(VSQL_USAGE_QUERY), params).mappings()

                for row in result:
                    sql_text = self._vsql_query_text(row)
                    if not sql_text:
                        continue

                    if self.config.query_exclude_patterns:
                        should_exclude = False
                        for pattern in self.config.query_exclude_patterns:
                            if re.search(pattern, sql_text, re.IGNORECASE):
                                logger.debug(
                                    f"Excluding query matching pattern '{pattern}': {sql_text[:100]}..."
                                )
                                should_exclude = True
                                break
                        if should_exclude:
                            continue

                    timestamp = None
                    first_load_time = row["first_load_time"]
                    if first_load_time:
                        try:
                            # V$SQL.first_load_time is VARCHAR2(19) in format 'YYYY-MM-DD/HH24:MI:SS'
                            timestamp = datetime.datetime.strptime(
                                first_load_time, "%Y-%m-%d/%H:%M:%S"
                            )
                        except ValueError:
                            # Fallback for alternative format
                            try:
                                timestamp = datetime.datetime.strptime(
                                    first_load_time, "%Y-%m-%d %H:%M:%S"
                                )
                            except ValueError:
                                pass

                    yield ObservedQuery(
                        query=sql_text,
                        default_db=default_db,
                        default_schema=row["parsing_schema_name"],
                        timestamp=timestamp,
                        session_id=f"sql_id:{row['sql_id']}",
                        user=None,
                    )

        except sqlalchemy.exc.DatabaseError as e:
            logger.error(f"Failed to extract queries from V$SQL: {e}", exc_info=True)
            self.report.failure(
                message="Failed to extract queries from V$SQL",
                context="query_extraction_from_vsql_failed",
                exc=e,
            )

    def _populate_aggregator_from_queries(self) -> None:
        """Extract queries from Oracle and add them to the SQL aggregator."""
        if not self.config.include_query_usage:
            return

        engine = self._get_metadata_engine()
        try:
            check_result = self._check_vsql_prerequisites(engine)
            if not check_result.is_accessible:
                logger.warning(
                    f"V$SQL not accessible for query extraction: {check_result.message}. "
                    "Query-based usage statistics will be skipped."
                )
                self.report.warning(
                    message=check_result.message,
                    context="vsql_not_accessible",
                    log=False,
                )
                return

            logger.info(f"V$SQL prerequisites check: {check_result.message}")

            with self.report.new_stage(QUERIES_EXTRACTION):
                logger.info(
                    f"Starting query extraction from V$SQL (max_queries={self.config.max_queries_to_extract})"
                )

                queries_processed = 0
                for observed_query in self._extract_queries_from_vsql(engine):
                    self.aggregator.add(observed_query)
                    queries_processed += 1

                    if queries_processed % 100 == 0:
                        logger.info(
                            f"Processed {queries_processed} queries to aggregator"
                        )

                logger.info(
                    f"Completed adding {queries_processed} queries from V$SQL to SqlParsingAggregator"
                )

                self.report.num_queries_extracted = queries_processed
        finally:
            engine.dispose()

    def _generate_aggregator_workunits(self) -> Iterable[MetadataWorkUnit]:
        # Deferred: called explicitly after V$SQL population in get_workunits_internal.
        return iter([])

    def get_workunits_internal(self) -> Iterable[MetadataWorkUnit]:
        # Schema first: registers table/view schemas into the resolver so that
        # V$SQL queries and view definitions can resolve column-level lineage.
        with self.report.new_stage(METADATA_EXTRACTION):
            yield from super().get_workunits_internal()
        logger.info("Schema metadata extraction complete")

        # V$SQL second: observed queries are added to the aggregator after the
        # schema resolver is populated. _generate_aggregator_workunits is a no-op
        # in the parent call above (overridden below) so lineage is not emitted yet.
        # _populate_aggregator_from_queries opens its own QUERIES_EXTRACTION stage.
        self._populate_aggregator_from_queries()

        with self.report.new_stage(LINEAGE_EXTRACTION):
            yield from super()._generate_aggregator_workunits()
        logger.info("Lineage and usage processing complete")

    def get_workunits(self):
        """
        Override get_workunits to patch Oracle dialect for custom types.
        """
        with patch.dict(
            "sqlalchemy.dialects.oracle.base.OracleDialect.ischema_names",
            {klass.__name__: klass for klass in extra_oracle_types},
            clear=False,
        ):
            yield from super().get_workunits()

    def generate_profile_candidates(
        self,
        inspector: Inspector,
        threshold_time: Optional[datetime.datetime],
        schema: str,
    ) -> Optional[List[str]]:
        tables_table_name = (
            "ALL_TABLES"
            if self.config.data_dictionary_mode == DataDictionaryMode.ALL
            else "DBA_TABLES"
        )

        # If stats are available , they are used even if they are stale.
        # Assuming that the table would typically grow over time, this will ensure to filter
        # large tables known at stats collection time from profiling candidates.
        # If stats are not available (NULL), such tables are not filtered and are considered
        # as profiling candidates.
        cursor = _inspector_connection(inspector).execute(
            sql.text(
                PROFILE_CANDIDATES_QUERY.format(tables_table_name=tables_table_name)
            ),
            dict(
                owner=inspector.dialect.denormalize_name(schema),
                table_row_limit=self.config.profiling.profile_table_row_limit,
                table_size_limit=self.config.profiling.profile_table_size_limit,
            ),
        )

        TABLE_NAME_COL_LOC = 1
        return [
            self.get_identifier(
                schema=schema,
                entity=inspector.dialect.normalize_name(row[TABLE_NAME_COL_LOC])
                or _raise_err(
                    ValueError(f"Invalid table name: {row[TABLE_NAME_COL_LOC]}")
                ),
                inspector=inspector,
            )
            for row in cursor
        ]
