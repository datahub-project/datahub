import dataclasses
import logging
import re
from abc import ABC, abstractmethod
from dataclasses import dataclass
from enum import Enum
from typing import (
    Any,
    Callable,
    Dict,
    FrozenSet,
    List,
    Mapping,
    Optional,
    Sequence,
    Set,
    Tuple,
    Type,
)
from urllib.parse import unquote

import sqlglot
from sqlglot import ParseError, expressions as exp
from sqlparse.exceptions import SQLParseError
from typing_extensions import LiteralString

from datahub.configuration.source_common import PlatformDetail
from datahub.emitter import mce_builder as builder
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.source.common.m_query import native_sql_parser
from datahub.ingestion.source.common.m_query.ast_utils import (
    find_nodes_by_kind,
    get_literal_value,
    get_record_field_values,
    resolve_identifier,
    resolve_parameter_value,
)
from datahub.ingestion.source.common.m_query.config import (
    EXTERNAL_QUERY_NOT_MAPPED,
    M_QUERY_NAVIGATION_UNRESOLVED,
    M_QUERY_NULL,
    SQL_PARSING_FAILURE,
    DataBricksPlatformDetail,
    DataPlatformPair,
    OraclePlatformDetail,
    PowerBIPlatformDetail,
    SupportedDataPlatform,
)
from datahub.ingestion.source.common.m_query.data_classes import (
    ColumnRenameStep,
    DataAccessFunctionDetail,
    DataflowReference,
    DataPlatformTable,
    FabricSqlEndpointReference,
    FunctionName,
    IdentifierAccessor,
    Lineage,
    ReferencedTable,
)
from datahub.ingestion.source.common.m_query.fabric_endpoint import (
    fabric_sql_endpoint_host,
)
from datahub.ingestion.source.common.m_query.instance_resolver import (
    AbstractDataPlatformInstanceResolver,
)
from datahub.ingestion.source.common.m_query.interfaces import (
    MQueryColumn,
    MQueryLineageConfig,
    MQueryTable,
)
from datahub.ingestion.source.common.m_query.odbc import (
    DB2_PLATFORM,
    INFORMIX_PLATFORM,
    TERADATA_PLATFORM,
    extract_database,
    extract_dsn,
    extract_platform,
    extract_server,
    normalize_dsn_key,
    normalize_platform_name,
)
from datahub.ingestion.source.common.m_query.report import MQueryLineageReport
from datahub.metadata.schema_classes import SchemaFieldDataTypeClass
from datahub.metadata.urns import DatasetUrn
from datahub.sql_parsing.sqlglot_lineage import (
    ColumnLineageInfo,
    ColumnRef,
    DownstreamColumnRef,
    SqlParsingResult,
)
from datahub.sql_parsing.sqlglot_utils import get_dialect
from datahub.utilities.urns.error import InvalidUrnError

logger = logging.getLogger(__name__)

_BIGQUERY_PLATFORM_NAME = (
    SupportedDataPlatform.GOOGLE_BIGQUERY.value.datahub_data_platform_name
)

# Record keys of the ``Source{[Schema=..., Item=...]}`` navigation step.
_ACCESSOR_KEY_SCHEMA = "Schema"
_ACCESSOR_KEY_ITEM = "Item"


# Segments of the mssql dataset name a native query resolves to; any platform
# instance prefix sits before them.
_MSSQL_QUALIFIED_NAME_PARTS = 3


def _split_mssql_qualified_name(
    name: str, platform_instance: Optional[str], database: Optional[str] = None
) -> Optional[Tuple[str, str, str]]:
    """``(database, schema, table)`` from an mssql dataset name.

    The name is ``[instance.]database.schema.table`` with the parts joined by
    unescaped dots, so the platform instance the URN was built with is
    stripped first; the first two remaining segments are then the database
    and schema, and the rest is the table, which keeps a bracketed table
    name containing a dot (``[v1.data]``) whole. *database*, when the query
    named it outside the SQL (a connection argument), is matched as a whole
    first so a database with a dot in its name is not split. None when fewer
    than three segments remain."""
    if platform_instance:
        prefix = f"{platform_instance.lower()}."
        if name.lower().startswith(prefix):
            name = name[len(prefix) :]
    if database and name.lower().startswith(f"{database.lower()}."):
        schema, sep, table = name[len(database) + 1 :].partition(".")
        if sep and schema and table:
            return name[: len(database)], schema, table
    parts = name.split(".")
    if len(parts) < _MSSQL_QUALIFIED_NAME_PARTS:
        return None
    return parts[0], parts[1], ".".join(parts[2:])


# First enum entry wins when multiple PowerBI names share a DataHub platform
# (e.g. Databricks / DatabricksMultiCloud both map to "databricks").
_DATAHUB_PLATFORM_TO_PAIR: Dict[str, DataPlatformPair] = {}
for _item in SupportedDataPlatform:
    _DATAHUB_PLATFORM_TO_PAIR.setdefault(
        _item.value.datahub_data_platform_name, _item.value
    )


@dataclass
class _ExternalQueryResolution:
    """Result of resolving BigQuery EXTERNAL_QUERY federations in a native query."""

    upstreams: List[DataPlatformTable]
    rewritten_query: str
    # Already reported; caller must not re-parse the outer query.
    outer_parse_failed: bool = False


@dataclass(frozen=True)
class _DsnDatabaseSchema:
    """Levels a dsn_to_database_schema value supplies for a DSN."""

    database: Optional[str] = None
    schema: Optional[str] = None


@dataclass(frozen=True)
class _InstanceSplitName:
    """A dataset URN name with its leading platform_instance segment split off."""

    instance_prefix: Optional[str]
    table_name: str


def _lookup_dsn(mapping: Mapping[str, str], dsn: str) -> Optional[str]:
    # Windows ODBC DSN names are case-insensitive, but recipe keys are
    # case-sensitive strings; an exact key still wins over a case-only match.
    if dsn in mapping:
        return mapping[dsn]
    dsn_key = normalize_dsn_key(dsn)
    for key, value in mapping.items():
        if normalize_dsn_key(key) == dsn_key:
            return value
    return None


def _data_platform_pair_for(platform: str) -> DataPlatformPair:
    """Resolve a DataPlatformPair for a DataHub platform name.

    Config validation already restricts external-query platforms to
    SupportedDataPlatform, so a miss here is a programming error — raise rather
    than return a silently wrong pair (powerbi name == datahub name).
    """
    try:
        return _DATAHUB_PLATFORM_TO_PAIR[platform]
    except KeyError:
        raise ValueError(
            f"platform '{platform}' is not a recognized DataHub platform. "
            f"Known platforms: {sorted(_DATAHUB_PLATFORM_TO_PAIR)}."
        ) from None


def _unwrap_csv(elem: dict) -> dict:
    """Unwrap a Csv wrapper node, returning the inner node."""
    if isinstance(elem, dict) and elem.get("kind") == "Csv":
        return elem.get("node", elem)
    return elem


def _get_invoke_elements(invoke_node: dict) -> List[dict]:
    """Return the unwrapped argument elements from an InvokeExpression."""
    content = invoke_node.get("content", {})
    if not isinstance(content, dict) or content.get("kind") != "ArrayWrapper":
        return []
    return [_unwrap_csv(e) for e in content.get("elements", []) if isinstance(e, dict)]


def _get_arg_values(
    invoke_node: dict,
    parameters: Dict[str, str],
) -> List[Optional[str]]:
    """Extract positional string arguments from an InvokeExpression node.

    Returns a list of Optional[str] -- one per argument.
    RecordExpression arguments return None.
    IdentifierExpression arguments are resolved via parameters dict.
    """
    values: List[Optional[str]] = []
    for inner in _get_invoke_elements(invoke_node):
        val = get_literal_value(inner)
        if val is None and isinstance(inner, dict):
            if inner.get("kind") == "IdentifierExpression":
                ref_name = inner.get("identifier", {}).get("literal", "")
                val = resolve_parameter_value(parameters, ref_name)
                if val is None:
                    logger.debug(
                        "Argument '%s' is an unresolved parameter reference"
                        " — not found in dataset parameters",
                        ref_name,
                    )
        values.append(val)
    return values


def _get_record_args(node_map: Dict[int, dict], invoke_node: dict) -> Dict[str, str]:
    """Extract all key-value pairs from RecordExpression arguments in an InvokeExpression."""
    result: Dict[str, str] = {}
    for inner in _get_invoke_elements(invoke_node):
        if isinstance(inner, dict) and inner.get("kind") == "RecordExpression":
            result.update(get_record_field_values(node_map, inner))
    return result


def _get_data_source_tokens(
    node_map: Dict[int, dict],
    arg_node: dict,
    parameters: Optional[Dict[str, str]] = None,
) -> List[str]:
    """Extract [platform_name, server, ...other_args] from a data source node.

    If arg_node is an IdentifierExpression, resolves it through the let scope.
    """
    # Resolve through let scope if identifier
    if arg_node.get("kind") == "IdentifierExpression":
        name = arg_node.get("identifier", {}).get("literal", "")
        let_nodes = sorted(
            find_nodes_by_kind(node_map, "LetExpression"),
            key=lambda n: n.get("id", 0),
        )
        if let_nodes:
            resolved = resolve_identifier(node_map, let_nodes[0], name)
            if resolved is not None:
                arg_node = resolved

    if arg_node.get("kind") != "RecursivePrimaryExpression":
        return []

    head = arg_node.get("head", {})
    platform_name = ""
    if head.get("kind") == "IdentifierExpression":
        platform_name = head.get("identifier", {}).get("literal", "")

    tokens: List[str] = [platform_name]

    rec_exprs = arg_node.get("recursiveExpressions", {})
    elements = rec_exprs.get("elements", []) if isinstance(rec_exprs, dict) else []

    for elem in elements:
        if elem.get("kind") == "ItemAccessExpression":
            # e.g. Snowflake.Databases(...){[Name=X, Kind="Database"]}[Data] --
            # the {[...]} step is an ItemAccessExpression whose content is the
            # RecordExpression directly (no ArrayWrapper/Csv wrapping here,
            # unlike a function call's argument list below).
            content = elem.get("content", {})
            if isinstance(content, dict) and content.get("kind") == "RecordExpression":
                kv = get_record_field_values(node_map, content, parameters=parameters)
                for k, v in kv.items():
                    tokens.append(k)
                    tokens.append(v)
            continue

        if elem.get("kind") != "InvokeExpression":
            continue
        content = elem.get("content", {})
        if not isinstance(content, dict) or content.get("kind") != "ArrayWrapper":
            continue
        for arg_elem in content.get("elements", []):
            inner = _unwrap_csv(arg_elem)
            if not isinstance(inner, dict):
                continue
            val = get_literal_value(inner)
            if val is None and inner.get("kind") == "IdentifierExpression":
                # Snowflake.Databases(SnowflakeURL, SnowflakeWarehouse) -- the
                # positional args are Parameter references, not literals.
                # Skipping them shifts {[Name=...]} into tokens[1], so
                # create_lineage treats the key "Name" as the server.
                val = resolve_parameter_value(
                    parameters, inner.get("identifier", {}).get("literal", "")
                )
            if val is not None:
                tokens.append(val)
            elif inner.get("kind") == "RecordExpression":
                kv = get_record_field_values(node_map, inner, parameters=parameters)
                for k, v in kv.items():
                    tokens.append(k)
                    tokens.append(v)

    return tokens


# Keys of Snowflake's {[Name=<db>, Kind="Database"]} navigation record.
# Snowflake.Databases(server, warehouse) takes positional args; if those
# IdentifierExpression args were unresolved, this record leaks into tokens[1]
# and must not be treated as the host. Other NativeQuery connectors (BigQuery
# BillingProject, Databricks Catalog, ...) take a record as the first argument,
# so a record key in tokens[1] is expected there.
_SNOWFLAKE_NAVIGATION_RECORD_KEYS = frozenset({"Name", "Kind"})


def _sql_has_unqualified_snowflake_tables(query: str) -> bool:
    try:
        tables = native_sql_parser.get_tables(query)
    except Exception as e:
        logger.debug(
            "Failed to parse native query for Snowflake table qualification: %s",
            e,
            exc_info=True,
        )
        return True
    return any(len(name.split(".")) < 3 for name in tables)


def get_next_item(items: List[str], item: str) -> Optional[str]:
    if item in items:
        try:
            index = items.index(item)
            return items[index + 1]
        except IndexError:
            logger.debug(f'item:"{item}", not found in item-list: {items}')
    return None


def urn_to_lowercase(value: str, flag: bool) -> str:
    if flag is True:
        return value.lower()

    return value


def _source_column_name(column: MQueryColumn) -> str:
    """The name the column has in the M query output: its source column when
    the model renamed it, otherwise the display name."""
    return column.source_column or column.name


def _source_columns(
    pbi_columns: Optional[Sequence[MQueryColumn]],
) -> List[MQueryColumn]:
    """Columns that exist in the partition's source. A calculated column is
    computed by DAX inside the model, so it has no upstream column."""
    return [col for col in pbi_columns or [] if not col.is_calculated]


def _remap_column_lineage_to_pbi_fields(
    column_lineage: List[ColumnLineageInfo],
    pbi_columns: Optional[Sequence[MQueryColumn]],
) -> List[ColumnLineageInfo]:
    """sqlglot returns downstream column names in the parsed SQL's casing (driven
    by the query's aliases and the source dialect's identifier folding), but
    PowerBI fields keep their original casing from the API response. Without this
    remap the downstream schemaField URN does not resolve and the column-level
    edge points to a non-existent field. Applied for every SQL-parsing path via
    parse_custom_sql (native-query, ODBC, and the two/three-step patterns).
    A SQL output column is matched against the field's source column name, so a
    field the model renamed still resolves to its Power BI display name."""
    if not column_lineage or not pbi_columns:
        return column_lineage

    pbi_col_map: Dict[str, str] = {
        _source_column_name(col).casefold(): col.name
        for col in _source_columns(pbi_columns)
    }

    remapped: List[ColumnLineageInfo] = []
    for cll_info in column_lineage:
        if cll_info.downstream and cll_info.downstream.column:
            pbi_name = pbi_col_map.get(cll_info.downstream.column.casefold())
            if pbi_name and pbi_name != cll_info.downstream.column:
                cll_info = ColumnLineageInfo(
                    downstream=DownstreamColumnRef(
                        table=cll_info.downstream.table,
                        column=pbi_name,
                        column_type=cll_info.downstream.column_type,
                        native_column_type=cll_info.downstream.native_column_type,
                    ),
                    upstreams=cll_info.upstreams,
                    logic=cll_info.logic,
                )
        remapped.append(cll_info)
    return remapped


def _name_before_renames(name: str, column_rename_steps: List[ColumnRenameStep]) -> str:
    """Walk outermost-first. Each step is applied as a set, so a swap holds."""
    for step in column_rename_steps:
        new_to_old = {
            rename.renamed_name: rename.source_name for rename in step.renames
        }
        name = new_to_old.get(name, name)
    return name


def _name_after_renames(name: str, column_rename_steps: List[ColumnRenameStep]) -> str:
    """Walk innermost-first. sqlglot output names can differ in case from the
    names the warehouse returned to Power BI (e.g. Snowflake folds unquoted
    identifiers), so a rename key matches case-insensitively when no key matches
    exactly."""
    for step in reversed(column_rename_steps):
        old_to_new = {
            rename.source_name: rename.renamed_name for rename in step.renames
        }
        old_to_new_folded = {
            source.lower(): renamed for source, renamed in old_to_new.items()
        }
        if name in old_to_new:
            name = old_to_new[name]
        else:
            name = old_to_new_folded.get(name.lower(), name)
    return name


def _rename_sql_output_columns(
    column_lineage: List[ColumnLineageInfo],
    column_rename_steps: List[ColumnRenameStep],
    pbi_columns: Optional[Sequence[MQueryColumn]],
) -> List[ColumnLineageInfo]:
    """Map native SQL output names forward through Table.RenameColumns.

    Runs before _remap_column_lineage_to_pbi_fields: otherwise an output name can
    be snapped onto a Power BI field that is really the target of a different
    rename. A rename whose result is not a Power BI field is left alone.
    """
    if not column_rename_steps or not column_lineage:
        return column_lineage

    pbi_names = {
        _source_column_name(col).lower() for col in _source_columns(pbi_columns)
    }
    renamed_lineage: List[ColumnLineageInfo] = []
    for info in column_lineage:
        output_name = info.downstream.column if info.downstream else ""
        renamed = (
            _name_after_renames(output_name, column_rename_steps)
            if output_name
            else output_name
        )
        if renamed == output_name or (pbi_names and renamed.lower() not in pbi_names):
            renamed_lineage.append(info)
            continue
        renamed_lineage.append(
            ColumnLineageInfo(
                downstream=DownstreamColumnRef(
                    table=info.downstream.table,
                    column=renamed,
                    column_type=info.downstream.column_type,
                    native_column_type=info.downstream.native_column_type,
                ),
                upstreams=info.upstreams,
                logic=info.logic,
            )
        )
    return renamed_lineage


def apply_table_rename_columns(
    lineage: Lineage,
    column_rename_steps: List[ColumnRenameStep],
) -> Lineage:
    """Point table-navigation column lineage at Table.RenameColumns names.

    Navigation lineage copies each Power BI field's source column name (the name
    the M query output has) onto the upstream side, so the upstream column is
    mapped back to its pre-rename name. Native SQL lineage already applied the
    renames in parse_custom_sql and is returned unchanged.
    """
    if (
        not column_rename_steps
        or not lineage.column_lineage
        or not lineage.downstream_names_are_powerbi_fields
    ):
        return lineage

    updated: List[ColumnLineageInfo] = []
    for info in lineage.column_lineage:
        renamed_upstreams = [
            ColumnRef(
                table=ref.table,
                column=_name_before_renames(ref.column, column_rename_steps),
            )
            for ref in info.upstreams
        ]
        if all(
            renamed.column == ref.column
            for renamed, ref in zip(renamed_upstreams, info.upstreams, strict=True)
        ):
            updated.append(info)
            continue
        updated.append(
            ColumnLineageInfo(
                downstream=info.downstream,
                upstreams=renamed_upstreams,
                logic=info.logic,
            )
        )
    # replace() keeps the reference lists (dataflow, Fabric SQL endpoint) that a
    # field-by-field rebuild would drop, which disabled the OneLake swap.
    return dataclasses.replace(lineage, column_lineage=updated)


def make_urn(
    config: MQueryLineageConfig,
    platform_instance_resolver: AbstractDataPlatformInstanceResolver,
    data_platform_pair: DataPlatformPair,
    server: str,
    qualified_table_name: str,
    platform_detail: Optional[PlatformDetail] = None,
) -> str:
    if platform_detail is None:
        platform_detail = platform_instance_resolver.get_platform_instance(
            PowerBIPlatformDetail(
                data_platform_pair=data_platform_pair,
                data_platform_server=server,
            )
        )

    return builder.make_dataset_urn_with_platform_instance(
        platform=data_platform_pair.datahub_data_platform_name,
        platform_instance=platform_detail.platform_instance,
        env=platform_detail.env,
        name=urn_to_lowercase(
            qualified_table_name, config.convert_lineage_urns_to_lowercase
        ),
    )


class AbstractLineage(ABC):
    """
    Base class to share common functionalities among different dataplatform for M-Query parsing.

    To create qualified table name we need to parse M-Query data-access-functions(https://learn.microsoft.com/en-us/powerquery-m/accessing-data-functions) and
    the data-access-functions has some define pattern to access database-name, schema-name and table-name, for example, see below M-Query.

        let
            Source = Sql.Database("localhost", "library"),
            dbo_book_issue = Source{[Schema="dbo",Item="book_issue"]}[Data]
        in
            dbo_book_issue

    It is MSSQL M-Query and Sql.Database is the data-access-function to access MSSQL. If this function is available in M-Query then database name is available in the second argument of the first statement and schema-name and table-name is available in the second statement. the second statement can be repeated to access different tables from MSSQL.

    DefaultTwoStepDataAccessSources extends the AbstractDataPlatformTableCreator and provides the common functionalities for data-platform which has above type of M-Query pattern

    data-access-function varies as per data-platform for example for MySQL.Database for MySQL, PostgreSQL.Database for Postgres and Oracle.Database for Oracle and number of statement to
    find out database-name , schema-name and table-name also varies as per dataplatform.

    Value.NativeQuery is one of the functions which is used to execute a native query inside M-Query, for example see below M-Query

        let
            Source = Value.NativeQuery(AmazonRedshift.Database("redshift-url","dev"), "select * from dev.public.category", null, [EnableFolding=true])
        in
            Source

    In this M-Query database-name is available in first argument and rest of the detail i.e database & schema is available in native query.

    NativeQueryDataPlatformTableCreator extends AbstractDataPlatformTableCreator to support Redshift and Snowflake native query parsing.

    """

    ctx: PipelineContext
    table: MQueryTable
    config: MQueryLineageConfig
    reporter: MQueryLineageReport
    platform_instance_resolver: AbstractDataPlatformInstanceResolver

    def __init__(
        self,
        ctx: PipelineContext,
        table: MQueryTable,
        config: MQueryLineageConfig,
        reporter: MQueryLineageReport,
        platform_instance_resolver: AbstractDataPlatformInstanceResolver,
        column_rename_steps: Optional[List[ColumnRenameStep]] = None,
    ) -> None:
        super().__init__()
        self.ctx = ctx
        self.table = table
        self.config = config
        self.reporter = reporter
        self.platform_instance_resolver = platform_instance_resolver
        self.column_rename_steps = column_rename_steps or []

    @abstractmethod
    def create_lineage(
        self, data_access_func_detail: DataAccessFunctionDetail
    ) -> Lineage:
        pass

    @abstractmethod
    def get_platform_pair(self) -> DataPlatformPair:
        pass

    def _resolve_platform_detail(
        self, server: str, platform_pair: Optional[DataPlatformPair] = None
    ) -> PlatformDetail:
        # platform_pair is only needed where it is decided at runtime (ODBC picks
        # it from the connect string); fixed-platform handlers use their own.
        return self.platform_instance_resolver.get_platform_instance(
            PowerBIPlatformDetail(
                data_platform_pair=platform_pair or self.get_platform_pair(),
                data_platform_server=server,
            )
        )

    def _fabric_endpoint_host(self, server: Optional[str]) -> Optional[str]:
        """The Fabric SQL analytics endpoint host *server* names, or None when
        it names none or extract_fabric_endpoint_lineage is off, so every
        endpoint-specific default and warning stays behind the flag."""
        if not server or not self.config.extract_fabric_endpoint_lineage:
            return None
        return fabric_sql_endpoint_host(server)

    def _add_fabric_endpoint_references_from_urns(
        self,
        lineage: Lineage,
        server: str,
        platform_pair: Optional[DataPlatformPair] = None,
        platform_detail: Optional[PlatformDetail] = None,
        database: Optional[str] = None,
    ) -> None:
        """SQL over a Fabric SQL analytics endpoint (``[Query=...]``,
        ``Value.NativeQuery`` or ODBC): one reference per mssql table
        resolved, read back from the URN as ``[instance.]database.schema.table``.
        A no-op unless `server` is a Fabric endpoint host and the platform
        is mssql. *platform_detail* is the one the URNs were built with when
        that was not resolved from `server` (an ODBC DSN); *database* is the
        one the connection named, kept whole when it contains a dot."""
        pair = platform_pair or self.get_platform_pair()
        endpoint_host = self._fabric_endpoint_host(server)
        if endpoint_host is None or pair.datahub_data_platform_name != (
            SupportedDataPlatform.MS_SQL.value.datahub_data_platform_name
        ):
            return
        # Strip the instance the URNs were built with.
        platform_instance = (
            platform_detail or self._resolve_platform_detail(server, pair)
        ).platform_instance
        for upstream in lineage.upstreams:
            parts = _split_mssql_qualified_name(
                DatasetUrn.from_string(upstream.urn).name,
                platform_instance,
                database,
            )
            if parts is None:
                self._report_fabric_endpoint_shape_unsupported(
                    endpoint_host,
                    f"the query table {upstream.urn} is not database-qualified",
                )
                continue
            database_name, schema_name, table_name = parts
            lineage.fabric_endpoint_references.append(
                FabricSqlEndpointReference(
                    server=endpoint_host,
                    database=database_name,
                    schema_name=schema_name,
                    table_name=table_name,
                    mssql_urn=upstream.urn,
                )
            )

    def _report_fabric_endpoint_shape_unsupported(
        self, server: str, reason: str
    ) -> None:
        self.reporter.report_fabric_endpoint_m_shape_unsupported(
            table=self.table.full_name,
            server=server,
            reason=reason,
            message="A query reads a Fabric SQL analytics endpoint in a shape the connector cannot map to a OneLake table; the table keeps a generic mssql upstream (or none) instead.",
        )

    def _oracle_sql_has_unqualified_tables(self, query: str) -> bool:
        """True if Oracle SQL references any table without a schema/owner prefix.
        Parsed with the Oracle dialect; shared by OracleLineage and Oracle Odbc.Query."""
        try:
            cleaned = native_sql_parser.remove_special_characters(query)
            cleaned = native_sql_parser.remove_drop_statement(cleaned)
            for statement in sqlglot.parse(cleaned, dialect="oracle"):
                if statement is None:
                    continue
                for table in statement.find_all(exp.Table):
                    if not table.db:
                        return True
        except (sqlglot.errors.SqlglotError, ValueError, AttributeError) as e:
            # Conservative: parse failure is reported as "unqualified" so the user
            # gets the missing-default_schema warning instead of silent zero-lineage.
            # Logged at WARNING so a dialect regression is visible, not hidden by
            # a perpetual default_schema warning.
            logger.warning(
                "Could not parse Oracle inline SQL for table %s to detect unqualified "
                "tables; assuming unqualified. Error type=%s: %s",
                self.table.full_name,
                type(e).__name__,
                e,
            )
            return True
        return False

    @staticmethod
    def get_db_detail_from_argument(
        arg_list: dict,
        parameters: Dict[str, str],
    ) -> Tuple[Optional[str], Optional[str]]:
        args = _get_arg_values(arg_list, parameters=parameters)
        logger.debug(f"DB Details: {args}")

        return (
            args[0] if len(args) > 0 else None,
            args[1] if len(args) > 1 else None,
        )

    @staticmethod
    def create_reference_table(
        arg_list: dict,
        table_detail: Dict[str, str],
        parameters: Dict[str, str],
        node_map: Optional[Dict[int, dict]] = None,
    ) -> Optional[ReferencedTable]:
        node_map = node_map or {}
        args = _get_arg_values(arg_list, parameters=parameters)
        record_fields = _get_record_args(node_map, arg_list)

        logger.debug(f"Processing arguments {args}, record_fields {record_fields}")

        warehouse = args[0] if args else None
        if warehouse is None:
            logger.debug(
                "No warehouse/host argument resolved from %s — skipping lineage",
                args,
            )
            return None

        catalog = record_fields.get("Catalog")
        if catalog is not None:
            return ReferencedTable(
                warehouse=warehouse,
                catalog=catalog,
                database=table_detail["Database"]
                if table_detail.get("Database")
                else catalog,
                schema=table_detail["Schema"],
                table=table_detail.get("Table") or table_detail["View"],
            )
        elif len(args) >= 2:
            return ReferencedTable(
                warehouse=warehouse,
                database=table_detail["Database"],
                schema=table_detail["Schema"],
                table=table_detail.get("Table") or table_detail["View"],
                catalog=None,
            )

        logger.debug(
            "Insufficient arguments to build table reference"
            " (warehouse=%s, args=%s, record_fields=%s) — skipping lineage",
            warehouse,
            args,
            record_fields,
        )
        return None

    @staticmethod
    def is_sql_query(query: Optional[str], platform: Optional[str] = None) -> bool:
        if not query:
            return False
        query = native_sql_parser.remove_special_characters(query)
        # Use the platform dialect so platform-specific syntax (e.g. BigQuery
        # backtick-quoted, hyphenated project ids) parses as SQL. Platforms
        # sqlglot has no dialect for (e.g. db2, vertica) fall back to the
        # default dialect rather than raising.
        dialect: Optional[sqlglot.Dialect] = None
        if platform:
            try:
                dialect = get_dialect(platform)
            except ValueError:
                dialect = None
        try:
            expression = sqlglot.parse_one(query, dialect=dialect)
            return isinstance(expression, exp.Select)
        except (ParseError, Exception):
            logger.debug(f"Failed to parse query as SQL: {query}")
            return False

    def _report_external_query_failure(
        self,
        message: LiteralString,
        context: str,
        exc: Optional[BaseException] = None,
    ) -> None:
        self.reporter.m_query_external_query_failures += 1
        self.reporter.warning(
            title=SQL_PARSING_FAILURE,
            message=message,
            context=context,
            exc=exc,
        )

    def _return_partial_external_lineage(
        self, external_upstreams: List[DataPlatformTable], context: str
    ) -> Lineage:
        # The outer (native) query failed to parse but federated EXTERNAL_QUERY upstreams
        # were resolved, so any remaining native BigQuery tables are dropped and the
        # lineage is only partial. Count it as an EXTERNAL_QUERY parse error so the run
        # summary reflects the partial loss, then return whatever federation we resolved.
        self._report_external_query_failure(
            message="Fail to parse native sql present in M-Query; "
            "only federated EXTERNAL_QUERY upstreams were resolved.",
            context=context,
        )
        return Lineage(upstreams=external_upstreams, column_lineage=[])

    def _resolve_external_query_upstreams(self, query: str) -> _ExternalQueryResolution:
        """Resolve upstreams for BigQuery EXTERNAL_QUERY federations in a native query.

        Each EXTERNAL_QUERY exposes a connection id and the SQL run on the external engine.
        The connection is mapped to its external platform via
        ``bigquery_external_query_connection_to_platform``, and the inner SQL is parsed in
        that platform's dialect — parsing in the correct dialect is what lets
        engine-specific syntax resolve to the real upstream table rather than failing.
        """
        assert native_sql_parser.contains_external_query_call(
            query, _BIGQUERY_PLATFORM_NAME
        ), "_resolve_external_query_upstreams requires EXTERNAL_QUERY in the query"
        extraction = native_sql_parser.extract_external_queries(
            query, _BIGQUERY_PLATFORM_NAME
        )

        if extraction.parse_failed or not (
            extraction.references or extraction.unresolvable
        ):
            # A cleanup-recoverable T-SQL preamble (USE/GO/SET/DROP ahead of the SELECT)
            # either fails the raw parse or collapses the batch into a single opaque
            # Command, and in both cases would otherwise discard the whole table's lineage,
            # native tables included. remove_drop_statement strips those statements, so
            # retry extraction on the cleaned query. The retry is reached only when the
            # first pass extracted no federation at all (references and unresolvable both
            # empty — either the parse failed or nothing federation-like was found), so —
            # unlike running cleanup up front — the regex cleanup has no preserved
            # federation string literal it could corrupt. The rewritten_query from this
            # retry is already cleaned, so the caller's later remove_drop_statement pass is
            # a no-op.
            cleaned_query = native_sql_parser.remove_drop_statement(query)
            if (
                cleaned_query != query
                and native_sql_parser.contains_external_query_call(
                    cleaned_query, _BIGQUERY_PLATFORM_NAME
                )
            ):
                extraction = native_sql_parser.extract_external_queries(
                    cleaned_query, _BIGQUERY_PLATFORM_NAME
                )

        upstreams: List[DataPlatformTable] = []

        if extraction.parse_failed:
            self._report_external_query_failure(
                message="Fail to parse M-Query containing EXTERNAL_QUERY; "
                "federated lineage will be skipped.",
                context=f"table-name={self.table.full_name}, sql={query}",
            )
            return _ExternalQueryResolution(
                upstreams=upstreams,
                rewritten_query=extraction.rewritten_query,
                outer_parse_failed=True,
            )

        for unresolvable_sql in extraction.unresolvable:
            self._report_external_query_failure(
                message="BigQuery EXTERNAL_QUERY could not be extracted (non-literal "
                "arguments or unsupported placement); federated lineage will be skipped.",
                context=f"table-name={self.table.full_name}, external-query={unresolvable_sql}",
            )

        mapping = self.config.bigquery_external_query_connection_to_platform
        for reference in extraction.references:
            connection_detail = mapping.get(reference.connection)
            if connection_detail is None:
                self.reporter.m_query_external_query_connections_unmapped += 1
                self.reporter.info(
                    title=EXTERNAL_QUERY_NOT_MAPPED,
                    message="BigQuery EXTERNAL_QUERY connection is not mapped to a "
                    "platform; skipping federated lineage. Add the connection to "
                    "bigquery_external_query_connection_to_platform to resolve it.",
                    context=f"table-name={self.table.full_name}, connection={reference.connection}",
                )
                continue

            # T-SQL cleanup on inner SQL only after extraction — regexes ignore string
            # boundaries and would corrupt USE/GO/SET/DROP inside the EXTERNAL_QUERY literal.
            inner_sql = reference.inner_sql
            if (
                connection_detail.platform
                == SupportedDataPlatform.MS_SQL.value.datahub_data_platform_name
            ):
                inner_sql = native_sql_parser.remove_drop_statement(inner_sql)

            parsed_result = native_sql_parser.parse_custom_sql(
                ctx=self.ctx,
                query=inner_sql,
                platform=connection_detail.platform,
                platform_instance=connection_detail.platform_instance,
                env=connection_detail.env,
                database=connection_detail.default_database,
                schema=connection_detail.default_schema,
            )

            table_error = (
                parsed_result.debug_info.table_error
                if parsed_result is not None and parsed_result.debug_info is not None
                else None
            )
            if parsed_result is None or table_error is not None:
                self._report_external_query_failure(
                    message="Fail to parse federated EXTERNAL_QUERY SQL in M-Query",
                    context=(
                        f"table-name={self.table.full_name}, connection={reference.connection}, "
                        f"platform={connection_detail.platform}, error={table_error}, "
                        f"sql={reference.inner_sql}"
                    ),
                )
                continue

            if not parsed_result.in_tables:
                self._report_external_query_failure(
                    message="EXTERNAL_QUERY inner SQL parsed but resolved no upstream "
                    "table; federated lineage will be skipped.",
                    context=(
                        f"table-name={self.table.full_name}, connection={reference.connection}, "
                        f"platform={connection_detail.platform}, sql={reference.inner_sql}"
                    ),
                )
                continue

            platform_pair = _data_platform_pair_for(connection_detail.platform)
            for urn in parsed_result.in_tables:
                upstreams.append(
                    DataPlatformTable(data_platform_pair=platform_pair, urn=urn)
                )
            self.reporter.m_query_external_query_connections_resolved += 1

        # Two federations (or a self-join within one) can resolve to the same table;
        # dedup by URN so identical upstream edges are not emitted twice. Order is
        # preserved so lineage output stays deterministic.
        seen_urns: Set[str] = set()
        deduped_upstreams: List[DataPlatformTable] = []
        for upstream in upstreams:
            if upstream.urn not in seen_urns:
                seen_urns.add(upstream.urn)
                deduped_upstreams.append(upstream)

        return _ExternalQueryResolution(
            upstreams=deduped_upstreams,
            rewritten_query=extraction.rewritten_query,
        )

    def get_tables_using_old_parser(self, query: str) -> List[str]:
        # sqlparse raises SQLParseError once its DoS-protection limits
        # (MAX_GROUPING_DEPTH / MAX_GROUPING_TOKENS) are hit. Without this, the
        # error escapes to the caller in parser.py, which abandons the remaining
        # data-access functions for this table and reports the generic "Unknown
        # M-Query Pattern" warning. Only that error is caught: anything else is a
        # bug in get_tables and should not be relabelled as a parse failure.
        try:
            return native_sql_parser.get_tables(query)
        except SQLParseError as e:
            self.reporter.warning(
                title=SQL_PARSING_FAILURE,
                message="Native SQL exceeded the SQL parser's size limits, so "
                "lineage for this query is skipped. Enabling "
                "enable_advance_lineage_sql_construct uses the sqlglot-based parser instead.",
                context=f"table-name={self.table.full_name}",
                exc=e,
            )
            return []

    def parse_custom_sql(
        self,
        query: str,
        server: str,
        database: Optional[str],
        schema: Optional[str],
        platform_pair: Optional[DataPlatformPair] = None,
        platform_detail: Optional[PlatformDetail] = None,
        report_empty_result: bool = False,
    ) -> Lineage:
        dataplatform_tables: List[DataPlatformTable] = []
        if not platform_pair:
            platform_pair = self.get_platform_pair()

        if platform_detail is None:
            platform_detail = self.platform_instance_resolver.get_platform_instance(
                PowerBIPlatformDetail(
                    data_platform_pair=platform_pair,
                    data_platform_server=server,
                )
            )

        # remove_special_characters must run first to expand #(lf) → \n before
        # remove_drop_statement applies line-anchored patterns (USE, GO, SET, etc.)
        query = native_sql_parser.remove_special_characters(query)

        # Extract EXTERNAL_QUERY before T-SQL cleanup so regexes do not rewrite
        # USE/GO/SET/DROP inside federation string literals.
        external_upstreams: List[DataPlatformTable] = []
        if platform_pair.datahub_data_platform_name == _BIGQUERY_PLATFORM_NAME:
            try:
                has_external_query = native_sql_parser.contains_external_query_call(
                    query, platform_pair.datahub_data_platform_name
                )
            except sqlglot.errors.SqlglotError as exc:
                # The query could not even be tokenized (e.g. an unterminated comment or
                # string literal). We cannot tell whether a real EXTERNAL_QUERY federation
                # is present, and the native parser below silently resolves no tables for
                # the same unparseable SQL, so the table would otherwise lose lineage with
                # no signal. Report it as a federation failure and skip, rather than
                # dropping it silently. Pass the parser diagnostic through so the structured
                # report keeps the exact tokenizer error.
                self._report_external_query_failure(
                    message="Fail to tokenize M-Query while detecting "
                    "EXTERNAL_QUERY federation; lineage for this query is skipped.",
                    context=f"table-name={self.table.full_name}, sql={query}",
                    exc=exc,
                )
                return Lineage.empty()

            if has_external_query:
                resolution = self._resolve_external_query_upstreams(query)
                if resolution.outer_parse_failed:
                    # Extraction could not parse the query even after retrying on the
                    # T-SQL-cleaned form (see _resolve_external_query_upstreams), so the
                    # EXTERNAL_QUERY calls were left in place (not rewritten to placeholders).
                    # Feeding that raw federation syntax to the native parser cannot isolate
                    # the BigQuery tables and only re-triggers the empty-URN failure this
                    # handling exists to avoid. The failure was already reported in
                    # _resolve_external_query_upstreams, so skip lineage here.
                    return Lineage.empty()
                external_upstreams = resolution.upstreams
                query = resolution.rewritten_query

        query = native_sql_parser.remove_drop_statement(query)

        parsed_result: Optional["SqlParsingResult"] = (
            native_sql_parser.parse_custom_sql(
                ctx=self.ctx,
                query=query,
                platform=platform_pair.datahub_data_platform_name,
                platform_instance=platform_detail.platform_instance,
                env=platform_detail.env,
                database=database,
                schema=schema,
            )
        )

        # A parse failure of the outer (native) query must still be reported even when
        # federated upstreams were resolved: any remaining native tables are lost, so the
        # lineage is only partial. Report first, then return whatever we did resolve.
        if parsed_result is None:
            if external_upstreams:
                return self._return_partial_external_lineage(
                    external_upstreams,
                    context=f"table-name={self.table.full_name}, sql={query}",
                )
            self.reporter.info(
                title=SQL_PARSING_FAILURE,
                message="Fail to parse native sql present in M-Query",
                context=f"table-name={self.table.full_name}, sql={query}",
            )
            return Lineage.empty()

        if parsed_result.debug_info and parsed_result.debug_info.table_error:
            context = f"table-name={self.table.full_name}, error={parsed_result.debug_info.table_error},sql={query}"
            if external_upstreams:
                # Same partial-lineage case as above but signalled via table_error rather
                # than a None result.
                return self._return_partial_external_lineage(
                    external_upstreams, context=context
                )
            self.reporter.warning(
                title=SQL_PARSING_FAILURE,
                message="Fail to parse native sql present in M-Query",
                context=context,
            )
            return Lineage.empty()

        # SQL sqlglot cannot parse as one statement (e.g. ODBC {call ...}
        # escapes or dialect-only clauses) falls back to a parse that returns no
        # tables and no table_error, so neither branch above reports it.
        if (
            report_empty_result
            and not parsed_result.in_tables
            and not external_upstreams
        ):
            self.reporter.warning(
                title="No upstream tables found in native SQL",
                message=(
                    "The SQL in this M-Query resolved to no upstream "
                    "tables, so lineage is skipped. The SQL may use syntax the "
                    "parser does not support."
                ),
                context=f"table-name={self.table.full_name}, sql={query}",
            )
            return Lineage.empty()

        dataplatform_tables.extend(external_upstreams)

        for urn in parsed_result.in_tables:
            dataplatform_tables.append(
                DataPlatformTable(
                    data_platform_pair=platform_pair,
                    urn=urn,
                )
            )

        logger.debug(f"Native Query parsed result={parsed_result}")
        logger.debug(f"Generated dataplatform_tables={dataplatform_tables}")

        column_lineage = _rename_sql_output_columns(
            parsed_result.column_lineage
            if parsed_result.column_lineage is not None
            else [],
            self.column_rename_steps,
            self.table.columns,
        )

        # Drop entries that resolved no upstream column. A resolved EXTERNAL_QUERY
        # federation is rewritten to an inert placeholder subquery
        # (SELECT 1 AS pbi_federation_placeholder), so its outer columns have nothing
        # real to trace into and sqlglot returns them with an empty upstreams list.
        # (Columns that simply fail to resolve upstreams, e.g. when the source schema
        # is unknown, land here too.) Emitting such a downstream as a FineGrainedLineage
        # with no upstreams is a meaningless edge, so skip it rather than propagate it.
        column_lineage = [cll for cll in column_lineage if cll.upstreams]

        # An output column that is not a source column of the Power BI table
        # (a calculated column of the same name, or a column the model
        # dropped) would become an edge onto a field it does not feed. Power
        # BI binds a loaded column by its sourceColumn, so the output name is
        # matched against that, not the display name: a field renamed in the
        # model keeps no edge from an output that only shares its display name.
        if self.table.columns:
            source_column_names = {
                _source_column_name(col).casefold()
                for col in _source_columns(self.table.columns)
            }
            kept: List[ColumnLineageInfo] = []
            for cll in column_lineage:
                downstream_name = cll.downstream.column if cll.downstream else ""
                if downstream_name.casefold() in source_column_names:
                    kept.append(cll)
                else:
                    self.reporter.cll_dropped_not_a_source_column += 1
                    self.reporter.cll_dropped_columns.append(
                        f"{self.table.full_name}.{downstream_name}"
                    )
            column_lineage = kept

        # sqlglot returns downstream columns in the SQL's alias casing, which
        # rarely matches the casing PowerBI stores its fields in. Remap in this
        # shared SQL-parsing path so the downstream column resolves to the real
        # PowerBI field regardless of the platform driving the parse.
        column_lineage = _remap_column_lineage_to_pbi_fields(
            column_lineage, self.table.columns
        )

        return Lineage(
            upstreams=dataplatform_tables,
            column_lineage=column_lineage,
            downstream_names_are_powerbi_fields=False,
        )

    def create_table_column_lineage(self, urn: str) -> List[ColumnLineageInfo]:
        column_lineage = []

        if self.table.columns is not None:
            # A calculated column is computed by DAX inside the model; an edge
            # to a same-named column of the upstream table would be invented.
            for column in _source_columns(self.table.columns):
                downstream = DownstreamColumnRef(
                    table=self.table.name,
                    column=column.name,
                    column_type=SchemaFieldDataTypeClass(type=column.datahubDataType),
                    native_column_type=column.dataType or "UNKNOWN",
                )

                upstreams = [
                    ColumnRef(
                        table=urn,
                        # The upstream column keeps the source column name and
                        # casing (TMDL `sourceColumn` when the model renamed the
                        # field) so the upstream schemaField URN matches the
                        # warehouse's field, which stores columns in their
                        # original casing. Lowercasing is governed for the
                        # dataset portion by convert_lineage_urns_to_lowercase
                        # downstream in powerbi.py.
                        column=_source_column_name(column),
                    )
                ]

                column_lineage_info = ColumnLineageInfo(
                    downstream=downstream, upstreams=upstreams
                )

                column_lineage.append(column_lineage_info)

        return column_lineage


class AmazonAthenaLineage(AbstractLineage):
    """
    Handles lineage extraction for Amazon Athena data sources in PowerBI.

    Athena uses a three-level hierarchy: catalog.database.table
    Example M-Query:
        Source = AmazonAthena.Databases("us-east-1")
        catalog = Source{[Name="AwsDataCatalog",Kind="Database"]}[Data]
        database = catalog{[Name="my_database",Kind="Schema"]}[Data]
        table = database{[Name="my_table",Kind="Table"]}[Data]

    URN Format:
        Generated URNs use database.table format (catalog is omitted) to match the
        standalone Athena connector behavior. This ensures URN consistency across
        different ingestion sources.
        Example: urn:li:dataset:(urn:li:dataPlatform:athena,my_database.my_table,PROD)

        Note: Athena's default catalog is "AwsDataCatalog", but users can have multiple
        catalogs (Glue, Hive, federated). The catalog is intentionally omitted from URNs
        because the standalone Athena connector also omits it, treating the database as
        the top-level namespace. This matches Athena's typical usage where most users
        work within a single catalog context.
    """

    def get_platform_pair(self) -> DataPlatformPair:
        return SupportedDataPlatform.AMAZON_ATHENA.value

    def create_lineage(
        self, data_access_func_detail: DataAccessFunctionDetail
    ) -> Lineage:
        logger.debug(
            f"Processing AmazonAthena data-access function detail {data_access_func_detail}"
        )

        server, _ = self.get_db_detail_from_argument(
            data_access_func_detail.arg_list,
            parameters=data_access_func_detail.parameters,
        )
        if server is None:
            logger.debug("Server/region not found in Athena data access function")
            return Lineage.empty()

        # Validate identifier accessor exists
        if data_access_func_detail.identifier_accessor is None:
            logger.warning(
                f"Missing identifier accessor for Athena table {self.table.full_name}"
            )
            return Lineage.empty()

        # Extract database and table names from Athena's 3-level hierarchy (catalog.database.table)
        # Note: Catalog is extracted but NOT included in URN to match the standalone Athena connector
        # which uses database.table format. This avoids URN mismatches between PowerBI and Athena sources.
        try:
            catalog_accessor = data_access_func_detail.identifier_accessor

            if catalog_accessor.next is None:
                logger.warning(
                    f"Incomplete Athena hierarchy for table {self.table.full_name}: "
                    f"missing database level after catalog. Expected format: catalog.database.table"
                )
                return Lineage.empty()

            db_accessor = catalog_accessor.next

            # Extract database name with specific error handling
            try:
                db_name: str = db_accessor.items["Name"]
            except KeyError:
                logger.warning(
                    f"Missing 'Name' key in database accessor for table {self.table.full_name}. "
                    f"Available keys: {list(db_accessor.items.keys())}"
                )
                return Lineage.empty()

            if db_accessor.next is None:
                logger.warning(
                    f"Incomplete Athena hierarchy for table {self.table.full_name}: "
                    f"missing table level after database '{db_name}'. Expected format: catalog.database.table"
                )
                return Lineage.empty()

            table_accessor = db_accessor.next

            # Extract table name with specific error handling
            try:
                table_name: str = table_accessor.items["Name"]
            except KeyError:
                logger.warning(
                    f"Missing 'Name' key in table accessor for table {self.table.full_name}. "
                    f"Available keys: {list(table_accessor.items.keys())}"
                )
                return Lineage.empty()

        except AttributeError as e:
            logger.warning(
                f"AttributeError while accessing Athena hierarchy for table {self.table.full_name}: {e}. "
                f"This usually indicates a malformed M-Query structure."
            )
            return Lineage.empty()
        except TypeError as e:
            logger.warning(
                f"TypeError while processing Athena hierarchy for table {self.table.full_name}: {e}. "
                f"This usually indicates unexpected data types in the M-Query structure."
            )
            return Lineage.empty()

        # Validate that database and table names are not empty to prevent malformed URNs
        if not db_name or not db_name.strip():
            logger.warning(
                f"Empty database name for table {self.table.full_name}. Cannot generate valid URN."
            )
            return Lineage.empty()

        if not table_name or not table_name.strip():
            logger.warning(
                f"Empty table name for table {self.table.full_name}. Cannot generate valid URN."
            )
            return Lineage.empty()

        qualified_table_name: str = f"{db_name}.{table_name}"
        logger.debug(
            f"Extracted Athena qualified table name: {qualified_table_name} from server: {server}"
        )

        urn = make_urn(
            config=self.config,
            platform_instance_resolver=self.platform_instance_resolver,
            data_platform_pair=self.get_platform_pair(),
            server=server,
            qualified_table_name=qualified_table_name,
        )

        column_lineage = self.create_table_column_lineage(urn)

        return Lineage(
            upstreams=[
                DataPlatformTable(
                    data_platform_pair=self.get_platform_pair(),
                    urn=urn,
                )
            ],
            column_lineage=column_lineage,
        )


class AmazonRedshiftLineage(AbstractLineage):
    def get_platform_pair(self) -> DataPlatformPair:
        return SupportedDataPlatform.AMAZON_REDSHIFT.value

    def create_lineage(
        self, data_access_func_detail: DataAccessFunctionDetail
    ) -> Lineage:
        logger.debug(
            f"Processing AmazonRedshift data-access function detail {data_access_func_detail}"
        )

        server, db_name = self.get_db_detail_from_argument(
            data_access_func_detail.arg_list,
            parameters=data_access_func_detail.parameters,
        )
        if db_name is None or server is None:
            logger.debug(
                "Server or database argument not resolved for Redshift table %s"
                " (server=%s, db=%s) — skipping lineage",
                self.table.full_name,
                server,
                db_name,
            )
            return Lineage.empty()

        accessor = data_access_func_detail.identifier_accessor
        if accessor is None or accessor.next is None:
            logger.debug(
                "Incomplete accessor chain for Redshift table %s"
                " — expected two navigation steps (schema then table)",
                self.table.full_name,
            )
            return Lineage.empty()

        schema_name = accessor.items.get("Name")
        table_name = accessor.next.items.get("Name")
        if not schema_name or not table_name:
            # A navigation step without a Name key is not the schema/table
            # shape this handler understands; report it rather than letting a
            # KeyError surface as a misleading "Unknown M-Query Pattern".
            self.reporter.warning(
                title=M_QUERY_NAVIGATION_UNRESOLVED,
                message="Redshift navigation steps lack a Name key, so the "
                "table's lineage was skipped.",
                context=f"table-name={self.table.full_name}, "
                f"schema={schema_name!r}, table={table_name!r}",
            )
            return Lineage.empty()

        qualified_table_name: str = f"{db_name}.{schema_name}.{table_name}"

        urn = make_urn(
            config=self.config,
            platform_instance_resolver=self.platform_instance_resolver,
            data_platform_pair=self.get_platform_pair(),
            server=server,
            qualified_table_name=qualified_table_name,
        )

        column_lineage = self.create_table_column_lineage(urn)

        return Lineage(
            upstreams=[
                DataPlatformTable(
                    data_platform_pair=self.get_platform_pair(),
                    urn=urn,
                )
            ],
            column_lineage=column_lineage,
        )


class OracleLineage(AbstractLineage):
    # Hyphens are valid in host names and TNS aliases (e.g. "oracle-tns.example.com").
    _TNS_ALIAS_RE = re.compile(r"^[A-Za-z0-9_-]+(?:\.[A-Za-z0-9_-]+)*$")
    _TNS_SERVICE_NAME_RE = re.compile(r"service_name\s*=\s*([A-Za-z0-9_.-]+)")

    def get_platform_pair(self) -> DataPlatformPair:
        return SupportedDataPlatform.ORACLE.value

    @staticmethod
    def _get_server_and_db_name(value: str) -> Tuple[Optional[str], Optional[str]]:
        splitter_result: List[str] = value.split("/")
        if len(splitter_result) == 2:
            db_name = splitter_result[1].split(".")[0]
            return splitter_result[0].strip('"'), db_name

        # Lowercased so customer recipe keys match regardless of the M-query's
        # casing of the TNS alias (Oracle TNS lookup is case-insensitive).
        cleaned = value.strip().strip('"').lower()

        if OracleLineage._TNS_ALIAS_RE.match(cleaned):
            return cleaned, None

        if cleaned.startswith("(") and "service_name" in cleaned:
            m = OracleLineage._TNS_SERVICE_NAME_RE.search(cleaned)
            if m:
                return m.group(1), None

        logger.debug(
            "Oracle.Database connection string %r is not in a recognized form "
            "(EZ-Connect, bare TNS alias, or descriptor with SERVICE_NAME). "
            "Skipping lineage.",
            value,
        )
        return None, None

    def create_lineage(
        self, data_access_func_detail: DataAccessFunctionDetail
    ) -> Lineage:
        logger.debug(
            f"Processing Oracle data-access function detail {data_access_func_detail}"
        )

        args = _get_arg_values(
            data_access_func_detail.arg_list,
            parameters=data_access_func_detail.parameters,
        )

        if not args or args[0] is None:
            return Lineage.empty()

        server, db_name = self._get_server_and_db_name(args[0])

        if server is None:
            self.reporter.warning(
                title="Oracle.Database connection string not recognized",
                message=(
                    "Could not parse host/db from the Oracle.Database first "
                    "argument; lineage skipped. Supported forms: EZ-Connect "
                    "'host:port/db', bare TNS alias, or a descriptor "
                    "containing SERVICE_NAME=."
                ),
                context=f"table={self.table.full_name}, value={args[0]!r}",
            )
            return Lineage.empty()

        record_fields = _get_record_args(
            data_access_func_detail.node_map,
            data_access_func_detail.arg_list,
        )
        inline_query: Optional[str] = record_fields.get("Query")
        if inline_query:
            return self._create_lineage_from_query(
                server=server,
                query=inline_query,
            )

        accessor = data_access_func_detail.identifier_accessor
        if accessor is None or accessor.next is None:
            logger.debug(
                "Oracle.Database for %s has no two-step identifier accessor; "
                "skipping hierarchical lineage.",
                self.table.full_name,
            )
            return Lineage.empty()

        schema_name: Optional[str] = accessor.items.get("Schema")
        table_name: Optional[str] = accessor.next.items.get("Name")
        if schema_name is None or table_name is None:
            self.reporter.warning(
                title="Oracle.Database hierarchical navigation missing schema/table",
                message=(
                    "Oracle.Database hierarchical navigation was found but its "
                    "Schema or table Name item is missing; lineage skipped."
                ),
                context=(
                    f"table={self.table.full_name}, server={server}, "
                    f"schema={schema_name}, name={table_name}"
                ),
            )
            return Lineage.empty()

        platform_detail = self._resolve_platform_detail(server)

        # A bare TNS alias / descriptor carries no database; fall back to a
        # configured `default_database` so Oracle ingestions using 3-part URNs
        # match, otherwise emit a 2-part `schema.table` URN.
        effective_db: Optional[str] = db_name
        if effective_db is None and isinstance(platform_detail, OraclePlatformDetail):
            effective_db = platform_detail.default_database
        if db_name is None and effective_db is None:
            self.reporter.info(
                title="Oracle lineage produced a 2-part URN",
                message=(
                    "A bare Oracle TNS alias/descriptor carries no database, so a "
                    "2-part schema.table URN was produced. If your Oracle "
                    "ingestion runs with add_database_name_to_urn=true (3-part "
                    "URNs), set 'default_database' under server_to_platform_instance."
                ),
                context=f"table={self.table.full_name}, server={server}",
            )

        qualified_table_name = ".".join(
            part for part in (effective_db, schema_name, table_name) if part is not None
        )

        urn = make_urn(
            config=self.config,
            platform_instance_resolver=self.platform_instance_resolver,
            data_platform_pair=self.get_platform_pair(),
            server=server,
            qualified_table_name=qualified_table_name,
            platform_detail=platform_detail,
        )

        column_lineage = self.create_table_column_lineage(urn)

        return Lineage(
            upstreams=[
                DataPlatformTable(
                    data_platform_pair=self.get_platform_pair(),
                    urn=urn,
                )
            ],
            column_lineage=column_lineage,
        )

    def _create_lineage_from_query(self, server: str, query: str) -> Lineage:
        """Resolve lineage for an ``Oracle.Database(…, Query="…")`` invocation."""
        if self.config.enable_advance_lineage_sql_construct is False:
            self.reporter.info(
                title="Oracle inline native-query lineage skipped",
                message=(
                    "Oracle.Database(…, Query=…) was found but "
                    "enable_advance_lineage_sql_construct=False — set the flag "
                    "to extract lineage from inline native SQL."
                ),
                context=f"table={self.table.full_name}",
            )
            return Lineage.empty()

        platform_detail = self._resolve_platform_detail(server)

        default_schema: Optional[str] = None
        default_database: Optional[str] = None
        if isinstance(platform_detail, OraclePlatformDetail):
            default_schema = platform_detail.default_schema
            default_database = platform_detail.default_database

        if default_schema is None and self._oracle_sql_has_unqualified_tables(query):
            self.reporter.warning(
                title="Oracle native-query lineage missing default_schema",
                message=(
                    'Oracle.Database(…, Query="…") references unqualified tables '
                    "but no default_schema is configured for this server. Add "
                    "'default_schema: <schema>' under server_to_platform_instance "
                    "in your recipe."
                ),
                context=f"table={self.table.full_name}, server={server}",
            )

        # `default_database` is None for the default 2-part URN shape; set, it
        # produces 3-part URNs matching `add_database_name_to_urn: true`.
        return self.parse_custom_sql(
            query=query,
            server=server,
            database=default_database,
            schema=default_schema,
            platform_detail=platform_detail,
        )


# Databricks navigation chains are ordered catalog -> schema -> table, so a step
# that omits Kind (valid M that Power BI refreshes) takes the first level the
# chain has not filled yet.
_DATABRICKS_NAVIGATION_LEVELS: Tuple[str, ...] = ("Database", "Schema", "Table")


class DatabricksLineage(AbstractLineage):
    def form_qualified_table_name(
        self,
        table_reference: ReferencedTable,
        data_platform_pair: DataPlatformPair,
    ) -> str:
        platform_detail: PlatformDetail = (
            self.platform_instance_resolver.get_platform_instance(
                PowerBIPlatformDetail(
                    data_platform_pair=data_platform_pair,
                    data_platform_server=table_reference.warehouse,
                )
            )
        )

        metastore: Optional[str] = None

        qualified_table_name: str = f"{table_reference.database}.{table_reference.schema}.{table_reference.table}"

        if isinstance(platform_detail, DataBricksPlatformDetail):
            metastore = platform_detail.metastore

        if metastore is not None:
            return f"{metastore}.{qualified_table_name}"

        return qualified_table_name

    def create_lineage(
        self, data_access_func_detail: DataAccessFunctionDetail
    ) -> Lineage:
        logger.debug(
            f"Processing Databrick data-access function detail {data_access_func_detail}"
        )
        table_detail: Dict[str, str] = {}
        temp_accessor: Optional[IdentifierAccessor] = (
            data_access_func_detail.identifier_accessor
        )

        while temp_accessor:
            # Condition to handle databricks M-query pattern where table, schema and database all are present in
            # the same invoke statement
            if all(
                element in temp_accessor.items
                for element in ["Item", "Schema", "Catalog"]
            ):
                table_detail["Schema"] = temp_accessor.items["Schema"]
                table_detail["Table"] = temp_accessor.items["Item"]
            else:
                name: Optional[str] = temp_accessor.items.get("Name")
                level: Optional[str] = temp_accessor.items.get("Kind")
                if level is None:
                    level = next(
                        (
                            candidate
                            for candidate in _DATABRICKS_NAVIGATION_LEVELS
                            if candidate not in table_detail
                        ),
                        None,
                    )

                if name is None or level is None:
                    self.reporter.warning(
                        title="Unusable M-Query navigation step",
                        message="A navigation step could not be mapped to a Databricks "
                        "catalog, schema or table. Lineage will be missing for this "
                        "table.",
                        context=f"table-full-name={self.table.full_name}, "
                        f"navigation-step={temp_accessor.items}",
                    )
                    return Lineage.empty()

                table_detail[level] = name

            if temp_accessor.next is not None:
                temp_accessor = temp_accessor.next
            else:
                break

        table_reference = self.create_reference_table(
            arg_list=data_access_func_detail.arg_list,
            table_detail=table_detail,
            node_map=data_access_func_detail.node_map,
            parameters=data_access_func_detail.parameters,
        )

        if table_reference:
            qualified_table_name: str = self.form_qualified_table_name(
                table_reference=table_reference,
                data_platform_pair=self.get_platform_pair(),
            )

            urn = make_urn(
                config=self.config,
                platform_instance_resolver=self.platform_instance_resolver,
                data_platform_pair=self.get_platform_pair(),
                server=table_reference.warehouse,
                qualified_table_name=qualified_table_name,
            )

            column_lineage = self.create_table_column_lineage(urn)

            return Lineage(
                upstreams=[
                    DataPlatformTable(
                        data_platform_pair=self.get_platform_pair(),
                        urn=urn,
                    )
                ],
                column_lineage=column_lineage,
            )

        return Lineage.empty()

    def get_platform_pair(self) -> DataPlatformPair:
        return SupportedDataPlatform.DATABRICKS_SQL.value


class TwoStepDataAccessPattern(AbstractLineage, ABC):
    """
    These are the DataSource for which PowerBI Desktop generates default M-Query of the following pattern
        let
            Source = Sql.Database("localhost", "library"),
            dbo_book_issue = Source{[Schema="dbo",Item="book_issue"]}[Data]
        in
            dbo_book_issue
    """

    def two_level_access_pattern(
        self, data_access_func_detail: DataAccessFunctionDetail
    ) -> Lineage:
        logger.debug(
            f"Processing {self.get_platform_pair().powerbi_data_platform_name} data-access function detail {data_access_func_detail}"
        )

        server, db_name = self.get_db_detail_from_argument(
            data_access_func_detail.arg_list,
            parameters=data_access_func_detail.parameters,
        )
        if db_name is None:
            logger.debug(
                "No database argument resolved for %s (%s) — skipping lineage",
                self.get_platform_pair().powerbi_data_platform_name,
                self.table.full_name,
            )
            return Lineage.empty()
        if server is None:
            # Server argument is an unresolved parameter reference (e.g. Sql.Database(ServerName, "db")).
            # Fall back to empty-string server to preserve the pre-v2-parser behavior (partial lineage).
            logger.info(
                "Server argument not resolved from dataset parameters for table %s"
                " — emitting partial lineage without server host."
                " Add the server parameter to the dataset to resolve fully.",
                self.table.full_name,
            )
            server = ""

        accessor = data_access_func_detail.identifier_accessor
        if accessor is None:
            logger.debug(
                "No accessor chain for %s (%s) — expression may reference the source"
                " directly without a table navigation step (e.g. missing"
                " Source{[Schema=...,Item=...]}[Data])",
                self.get_platform_pair().powerbi_data_platform_name,
                self.table.full_name,
            )
            return Lineage.empty()

        schema_name: Optional[str] = accessor.items.get("Schema")
        table_name: Optional[str] = accessor.items.get("Item")

        qualified_table_name: str = f"{db_name}.{schema_name}.{table_name}"

        logger.debug(
            f"Platform({self.get_platform_pair().datahub_data_platform_name}) qualified_table_name= {qualified_table_name}"
        )

        urn = make_urn(
            config=self.config,
            platform_instance_resolver=self.platform_instance_resolver,
            data_platform_pair=self.get_platform_pair(),
            server=server,
            qualified_table_name=qualified_table_name,
        )

        column_lineage = self.create_table_column_lineage(urn)

        return Lineage(
            upstreams=[
                DataPlatformTable(
                    data_platform_pair=self.get_platform_pair(),
                    urn=urn,
                )
            ],
            column_lineage=column_lineage,
        )


class MySQLLineage(AbstractLineage):
    def create_lineage(
        self, data_access_func_detail: DataAccessFunctionDetail
    ) -> Lineage:
        logger.debug(
            f"Processing {self.get_platform_pair().powerbi_data_platform_name} data-access function detail {data_access_func_detail}"
        )

        server, db_name = self.get_db_detail_from_argument(
            data_access_func_detail.arg_list,
            parameters=data_access_func_detail.parameters,
        )
        if server is None or db_name is None:
            logger.debug(
                "Server or database argument not resolved for MySQL table %s"
                " (server=%s, db=%s) — skipping lineage",
                self.table.full_name,
                server,
                db_name,
            )
            return Lineage.empty()

        accessor = data_access_func_detail.identifier_accessor
        if accessor is None:
            logger.debug(
                "No accessor chain for MySQL table %s"
                " — expected Source{[Schema=...,Item=...]} navigation step",
                self.table.full_name,
            )
            return Lineage.empty()

        schema_name: Optional[str] = accessor.items.get("Schema")
        table_name: Optional[str] = accessor.items.get("Item")

        qualified_table_name: str = f"{schema_name}.{table_name}"

        logger.debug(
            f"Platform({self.get_platform_pair().datahub_data_platform_name}) qualified_table_name= {qualified_table_name}"
        )

        urn = make_urn(
            config=self.config,
            platform_instance_resolver=self.platform_instance_resolver,
            data_platform_pair=self.get_platform_pair(),
            server=server,
            qualified_table_name=qualified_table_name,
        )

        column_lineage = self.create_table_column_lineage(urn)

        return Lineage(
            upstreams=[
                DataPlatformTable(
                    data_platform_pair=self.get_platform_pair(),
                    urn=urn,
                )
            ],
            column_lineage=column_lineage,
        )

    def get_platform_pair(self) -> DataPlatformPair:
        return SupportedDataPlatform.MYSQL.value


class PostgresLineage(TwoStepDataAccessPattern):
    def create_lineage(
        self, data_access_func_detail: DataAccessFunctionDetail
    ) -> Lineage:
        return self.two_level_access_pattern(data_access_func_detail)

    def get_platform_pair(self) -> DataPlatformPair:
        return SupportedDataPlatform.POSTGRES_SQL.value


class MSSqlLineage(TwoStepDataAccessPattern):
    # https://learn.microsoft.com/en-us/sql/relational-databases/security/authentication-access/ownership-and-user-schema-separation?view=sql-server-ver16
    DEFAULT_SCHEMA = "dbo"  # Default schema name in MS-SQL is dbo

    def get_platform_pair(self) -> DataPlatformPair:
        return SupportedDataPlatform.MS_SQL.value

    def create_urn_using_old_parser(
        self, query: str, db_name: str, server: str
    ) -> List[DataPlatformTable]:
        dataplatform_tables: List[DataPlatformTable] = []

        tables: List[str] = self.get_tables_using_old_parser(query)

        for parsed_table in tables:
            # components: List[str] = [v.strip("[]") for v in parsed_table.split(".")]
            components = [v.strip("[]") for v in parsed_table.split(".")]
            if len(components) == 3:
                database, schema, table = components
            elif len(components) == 2:
                schema, table = components
                database = db_name
            elif len(components) == 1:
                (table,) = components
                database = db_name
                schema = MSSqlLineage.DEFAULT_SCHEMA
            else:
                self.reporter.warning(
                    title="Invalid table format",
                    message="The advanced SQL lineage feature (enable_advance_lineage_sql_construct) is disabled. Please either enable this feature or ensure the table is referenced as <db-name>.<schema-name>.<table-name> in the SQL.",
                    context=f"table-name={self.table.full_name}",
                )
                continue

            qualified_table_name = f"{database}.{schema}.{table}"
            urn = make_urn(
                config=self.config,
                platform_instance_resolver=self.platform_instance_resolver,
                data_platform_pair=self.get_platform_pair(),
                server=server,
                qualified_table_name=qualified_table_name,
            )
            dataplatform_tables.append(
                DataPlatformTable(
                    data_platform_pair=self.get_platform_pair(),
                    urn=urn,
                )
            )

        logger.debug(f"Generated upstream tables = {dataplatform_tables}")

        return dataplatform_tables

    def create_lineage(
        self, data_access_func_detail: DataAccessFunctionDetail
    ) -> Lineage:
        node_map = data_access_func_detail.node_map

        server, database = self.get_db_detail_from_argument(
            data_access_func_detail.arg_list,
            parameters=data_access_func_detail.parameters,
        )
        if database is None:
            logger.debug(
                "No database argument resolved for MSSql table %s — skipping lineage",
                self.table.full_name,
            )
            return Lineage.empty()
        if server is None:
            # Server argument is an unresolved parameter reference (e.g. Sql.Database(ServerName, "db")).
            # The parameter is not in the dataset's parameters dict, so we can't resolve the host.
            # Fall back to empty-string server to preserve the pre-v2-parser behavior (partial lineage).
            logger.info(
                "Server argument not resolved from dataset parameters for table %s"
                " — emitting partial lineage without server host."
                " Add the server parameter to the dataset to resolve fully.",
                self.table.full_name,
            )
            server = ""

        # Check for inline SQL query in record arguments (e.g. [Query="SELECT ..."])
        record_fields = _get_record_args(node_map, data_access_func_detail.arg_list)
        query: Optional[str] = record_fields.get("Query")
        if query:
            if self.config.enable_advance_lineage_sql_construct is False:
                # Use previous parser to generate URN to keep backward compatibility
                lineage = Lineage(
                    upstreams=self.create_urn_using_old_parser(
                        query=query,
                        db_name=database,
                        server=server,
                    ),
                    column_lineage=[],
                )
            else:
                lineage = self.parse_custom_sql(
                    query=query,
                    database=database,
                    server=server,
                    schema=MSSqlLineage.DEFAULT_SCHEMA,
                )
            self._add_fabric_endpoint_references_from_urns(
                lineage, server, database=database
            )
            return lineage

        # It is a regular case of MS-SQL
        logger.debug("Handling with regular case")
        lineage = self.two_level_access_pattern(data_access_func_detail)
        endpoint_host = self._fabric_endpoint_host(server)
        if endpoint_host:
            self._add_fabric_endpoint_reference_from_navigation(
                lineage,
                endpoint_host,
                database,
                data_access_func_detail.identifier_accessor,
            )
        return lineage

    def _add_fabric_endpoint_reference_from_navigation(
        self,
        lineage: Lineage,
        server: str,
        database: str,
        accessor: Optional[IdentifierAccessor],
    ) -> None:
        """``Source{[Schema=..., Item=...]}`` over a Fabric endpoint: the
        endpoint is a TDS view over OneLake tables, so the mapper swaps the
        MSSQL edge for the OneLake one once it knows the item."""
        table_name = accessor.items.get(_ACCESSOR_KEY_ITEM) if accessor else None
        if not table_name:
            self._report_fabric_endpoint_shape_unsupported(
                server, "the navigation step has no Item"
            )
            return
        if not lineage.upstreams:
            self._report_fabric_endpoint_shape_unsupported(
                server, "the navigation step resolved no table"
            )
            return
        lineage.fabric_endpoint_references.append(
            FabricSqlEndpointReference(
                server=server,
                database=database,
                schema_name=accessor.items.get(_ACCESSOR_KEY_SCHEMA)
                if accessor
                else None,
                table_name=table_name,
                mssql_urn=lineage.upstreams[0].urn,
            )
        )


class MSSqlMultiDatabaseLineage(AbstractLineage):
    # https://learn.microsoft.com/en-us/sql/relational-databases/security/authentication-access/ownership-and-user-schema-separation?view=sql-server-ver16
    DEFAULT_SCHEMA = "dbo"  # Default schema name in MS-SQL is dbo

    def get_platform_pair(self) -> DataPlatformPair:
        return SupportedDataPlatform.MS_SQL.value

    def create_lineage(
        self, data_access_func_detail: DataAccessFunctionDetail
    ) -> Lineage:
        logger.debug(
            f"Platform({self.get_platform_pair().datahub_data_platform_name}) function detail {data_access_func_detail}"
        )

        accessor = data_access_func_detail.identifier_accessor
        if accessor is None or accessor.next is None:
            return Lineage.empty()

        # First is host name
        server, _ = self.get_db_detail_from_argument(
            data_access_func_detail.arg_list,
            parameters=data_access_func_detail.parameters,
        )
        if server is None:
            logger.debug("Server not found in MSSQL Sql.Databases data access function")
            return Lineage.empty()
        if self._fabric_endpoint_host(server) is not None:
            # Sql.Databases(host){[Name=...]} is not mapped to OneLake yet.
            self.reporter.report_fabric_endpoint_m_shape_unsupported(
                table=self.table.full_name,
                server=server,
                reason="a Sql.Databases navigation",
                message="A Sql.Databases navigation reads a Fabric SQL analytics endpoint; only Sql.Database queries are mapped to OneLake tables, so this table keeps a generic mssql upstream.",
            )

        # Second is database name
        db_name = accessor.items.get("Name")
        # Third is schema name and table name
        schema_name = accessor.next.items.get("Schema")
        table_name = accessor.next.items.get("Item")
        if not db_name or not schema_name or not table_name:
            # Sql.Databases navigation is {[Name=db]} then {[Schema=..,Item=..]};
            # anything else is not a table reference this handler can resolve.
            self.reporter.warning(
                title=M_QUERY_NAVIGATION_UNRESOLVED,
                message="MSSQL Sql.Databases navigation steps lack the expected "
                "Name/Schema/Item keys, so the table's lineage was skipped.",
                context=f"table-name={self.table.full_name}, db={db_name!r}, "
                f"schema={schema_name!r}, table={table_name!r}",
            )
            return Lineage.empty()

        qualified_table_name: str = f"{db_name}.{schema_name}.{table_name}"

        urn = make_urn(
            config=self.config,
            platform_instance_resolver=self.platform_instance_resolver,
            data_platform_pair=self.get_platform_pair(),
            server=server,
            qualified_table_name=qualified_table_name,
        )

        column_lineage = self.create_table_column_lineage(urn)

        return Lineage(
            upstreams=[
                DataPlatformTable(
                    data_platform_pair=self.get_platform_pair(),
                    urn=urn,
                )
            ],
            column_lineage=column_lineage,
        )


class ThreeStepDataAccessPattern(AbstractLineage, ABC):
    def get_datasource_server(
        self,
        args: List[Optional[str]],
        data_access_func_detail: DataAccessFunctionDetail,
    ) -> str:
        return args[0].strip('"') if args and args[0] else ""

    def create_lineage(
        self, data_access_func_detail: DataAccessFunctionDetail
    ) -> Lineage:
        logger.debug(
            f"Processing {self.get_platform_pair().datahub_data_platform_name} function detail {data_access_func_detail}"
        )

        args = _get_arg_values(
            data_access_func_detail.arg_list,
            parameters=data_access_func_detail.parameters,
        )

        accessor = data_access_func_detail.identifier_accessor
        if accessor is None or accessor.next is None or accessor.next.next is None:
            return Lineage.empty()

        # First is database name
        db_name: str = accessor.items["Name"]
        # Second is schema name
        schema_name: str = accessor.next.items["Name"]
        # Third is table name
        table_name: str = accessor.next.next.items["Name"]

        qualified_table_name: str = f"{db_name}.{schema_name}.{table_name}"

        logger.debug(
            f"{self.get_platform_pair().datahub_data_platform_name} qualified_table_name {qualified_table_name}"
        )

        server: str = self.get_datasource_server(args, data_access_func_detail)

        urn = make_urn(
            config=self.config,
            platform_instance_resolver=self.platform_instance_resolver,
            data_platform_pair=self.get_platform_pair(),
            server=server,
            qualified_table_name=qualified_table_name,
        )

        column_lineage = self.create_table_column_lineage(urn)

        return Lineage(
            upstreams=[
                DataPlatformTable(
                    data_platform_pair=self.get_platform_pair(),
                    urn=urn,
                )
            ],
            column_lineage=column_lineage,
        )


class SnowflakeLineage(ThreeStepDataAccessPattern):
    def get_platform_pair(self) -> DataPlatformPair:
        return SupportedDataPlatform.SNOWFLAKE.value


class StarburstTrinoLineage(ThreeStepDataAccessPattern):
    def get_platform_pair(self) -> DataPlatformPair:
        return SupportedDataPlatform.STARBURST_TRINO.value


class GoogleBigQueryLineage(ThreeStepDataAccessPattern):
    def get_platform_pair(self) -> DataPlatformPair:
        return SupportedDataPlatform.GOOGLE_BIGQUERY.value

    def get_datasource_server(
        self,
        args: List[Optional[str]],
        data_access_func_detail: DataAccessFunctionDetail,
    ) -> str:
        # In Google BigQuery server is project-name
        return (
            data_access_func_detail.identifier_accessor.items["Name"]
            if data_access_func_detail.identifier_accessor is not None
            else ""
        )


# Record keys of the navigation steps below PowerPlatform.Dataflows(null) /
# PowerBI.Dataflows(null): ...{[workspaceId=…]}[Data]{[dataflowId=…]}[Data]
# {[entity=…, version=…]}[Data]. PowerPlatform.Dataflows adds a leading
# {[Id="Workspaces"]} step that carries nothing we need.
_DATAFLOW_KEY_WORKSPACE_ID = "workspaceid"
_DATAFLOW_KEY_DATAFLOW_ID = "dataflowid"
_DATAFLOW_KEY_ENTITY = "entity"

# Dataflow entities are Power BI datasets themselves; this pair only satisfies
# the handler contract and never reaches dataset_type_mapping.
_POWERBI_DATAFLOW_PLATFORM_PAIR = DataPlatformPair(
    powerbi_data_platform_name="PowerBIDataflow",
    datahub_data_platform_name="powerbi",
)


class DataflowLineage(AbstractLineage):
    """``PowerPlatform.Dataflows`` / ``PowerBI.Dataflows`` navigation. The
    result is a DataflowReference rather than an upstream URN: only the
    mapper knows whether the referenced dataflow entity was ingested, and an
    edge to a dataset that does not exist is worse than none."""

    def get_platform_pair(self) -> DataPlatformPair:
        return _POWERBI_DATAFLOW_PLATFORM_PAIR

    def create_lineage(
        self, data_access_func_detail: DataAccessFunctionDetail
    ) -> Lineage:
        items: Dict[str, str] = {}
        accessor: Optional[IdentifierAccessor] = (
            data_access_func_detail.identifier_accessor
        )
        while accessor is not None:
            for key, value in accessor.items.items():
                items[key.lower()] = value
            accessor = accessor.next

        dataflow_id = items.get(_DATAFLOW_KEY_DATAFLOW_ID)
        entity = items.get(_DATAFLOW_KEY_ENTITY)
        if not dataflow_id or not entity:
            if not self.config.extract_dataflows:
                # No dataflow is ingested by choice, so there is nothing to
                # resolve to; unchanged recipes must not gain a warning.
                return Lineage.empty()
            self.reporter.dataflow_references_unresolved += 1
            self.reporter.warning(
                title="Dataflow Reference Not Resolved",
                message="A PowerPlatform.Dataflows / PowerBI.Dataflows navigation has no literal dataflowId or entity step (for example a parameter that could not be resolved); lineage to the dataflow is missing for this table.",
                context=f"table={self.table.full_name}, keys={sorted(items)}",
            )
            return Lineage.empty()
        return Lineage(
            upstreams=[],
            column_lineage=[],
            dataflow_references=[
                DataflowReference(
                    workspace_id=items.get(_DATAFLOW_KEY_WORKSPACE_ID),
                    dataflow_id=dataflow_id,
                    entity=entity,
                )
            ],
        )


# Both Databricks connectors are called as (host, http path, [Database=…,
# Catalog=…]), so a native query's database resolves identically for either.
_DATABRICKS_NATIVE_QUERY_FUNCTIONS = frozenset(
    {
        FunctionName.DATABRICK_DATA_ACCESS.value,
        FunctionName.DATABRICK_MULTI_CLOUD_DATA_ACCESS.value,
    }
)


class NativeQueryLineage(AbstractLineage):
    # Maps the full data-access function name (e.g. "Snowflake.Databases") to its platform.
    SUPPORTED_NATIVE_QUERY_DATA_PLATFORM: dict = {
        FunctionName.SNOWFLAKE_DATA_ACCESS.value: SupportedDataPlatform.SNOWFLAKE,
        FunctionName.AMAZON_REDSHIFT_DATA_ACCESS.value: SupportedDataPlatform.AMAZON_REDSHIFT,
        FunctionName.DATABRICK_DATA_ACCESS.value: SupportedDataPlatform.DATABRICKS_SQL,
        FunctionName.DATABRICK_MULTI_CLOUD_DATA_ACCESS.value: SupportedDataPlatform.DatabricksMultiCloud_SQL,
        FunctionName.MSSQL_DATA_ACCESS.value: SupportedDataPlatform.MS_SQL,
        FunctionName.POSTGRESQL_DATA_ACCESS.value: SupportedDataPlatform.POSTGRES_SQL,
        FunctionName.GOOGLE_BIGQUERY_DATA_ACCESS.value: SupportedDataPlatform.GOOGLE_BIGQUERY,
    }
    current_data_platform: SupportedDataPlatform = SupportedDataPlatform.SNOWFLAKE

    def get_platform_pair(self) -> DataPlatformPair:
        return self.current_data_platform.value

    @staticmethod
    def is_native_parsing_supported(data_access_function_name: str) -> bool:
        return (
            data_access_function_name
            in NativeQueryLineage.SUPPORTED_NATIVE_QUERY_DATA_PLATFORM
        )

    def create_urn_using_old_parser(self, query: str, server: str) -> Lineage:
        dataplatform_tables: List[DataPlatformTable] = []

        tables: List[str] = self.get_tables_using_old_parser(query)

        column_lineage = []
        for qualified_table_name in tables:
            if len(qualified_table_name.split(".")) != 3:
                logger.debug(
                    f"Skipping table {qualified_table_name} as it is not as per qualified_table_name format"
                )
                continue

            urn = make_urn(
                config=self.config,
                platform_instance_resolver=self.platform_instance_resolver,
                data_platform_pair=self.get_platform_pair(),
                server=server,
                qualified_table_name=qualified_table_name,
            )

            dataplatform_tables.append(
                DataPlatformTable(
                    data_platform_pair=self.get_platform_pair(),
                    urn=urn,
                )
            )

            column_lineage = self.create_table_column_lineage(urn)

        logger.debug(f"Generated dataplatform_tables {dataplatform_tables}")

        return Lineage(upstreams=dataplatform_tables, column_lineage=column_lineage)

    def get_db_name(self, data_access_tokens: List[str]) -> Optional[str]:
        if data_access_tokens[0] in _DATABRICKS_NATIVE_QUERY_FUNCTIONS:
            database: Optional[str] = get_next_item(data_access_tokens, "Database")

            if database and database != M_QUERY_NULL:  # database name is explicitly set
                return database

            return (
                get_next_item(  # database name is set in Name argument
                    data_access_tokens, "Name"
                )
                or get_next_item(  # If both above arguments are not available, then try Catalog
                    data_access_tokens, "Catalog"
                )
            )

        if data_access_tokens[0] == FunctionName.GOOGLE_BIGQUERY_DATA_ACCESS.value:
            return get_next_item(data_access_tokens, "BillingProject")

        if data_access_tokens[0] == FunctionName.SNOWFLAKE_DATA_ACCESS.value:
            # Snowflake.Databases(server, warehouse) does not take the database
            # as a function argument -- it comes from the next navigation step,
            # e.g. Snowflake.Databases(...){[Name=<db>, Kind="Database"]}[Data].
            return get_next_item(data_access_tokens, "Name")

        return None

    def create_lineage(
        self, data_access_func_detail: DataAccessFunctionDetail
    ) -> Lineage:
        node_map = data_access_func_detail.node_map
        invoke_node = data_access_func_detail.arg_list

        elements = _get_invoke_elements(invoke_node)

        if len(elements) < 2:
            logger.debug(
                "Expecting at least 2 arguments for Value.NativeQuery, got %d",
                len(elements),
            )
            return Lineage.empty()

        source_node = elements[0]
        sql_node = elements[1]

        # Extract SQL query from second arg
        sql_query = get_literal_value(sql_node)
        if sql_query is None:
            logger.debug("Could not extract SQL query from second argument")
            return Lineage.empty()

        # Extract data source tokens from first arg
        data_access_tokens = _get_data_source_tokens(
            node_map, source_node, parameters=data_access_func_detail.parameters
        )

        if not data_access_tokens or not self.is_native_parsing_supported(
            data_access_tokens[0]
        ):
            logger.debug(
                "Unsupported native-query data-platform = %s",
                data_access_tokens[0] if data_access_tokens else "none",
            )
            return Lineage.empty()

        platform = self.SUPPORTED_NATIVE_QUERY_DATA_PLATFORM[data_access_tokens[0]]

        if len(data_access_tokens) < 2 or (
            platform == SupportedDataPlatform.SNOWFLAKE
            and data_access_tokens[1] in _SNOWFLAKE_NAVIGATION_RECORD_KEYS
        ):
            logger.debug(
                "Server not available in data source tokens for %s",
                data_access_tokens[0],
            )
            return Lineage.empty()

        self.current_data_platform = platform
        # data_access_tokens[0] = platform name, [1] = first literal arg = server
        # (for record-first connectors such as BigQuery this is a record key,
        # used only for server_to_platform_instance lookup)
        server = data_access_tokens[1]

        if self.config.enable_advance_lineage_sql_construct is False:
            lineage = self.create_urn_using_old_parser(
                query=sql_query,
                server=server,
            )
            self._add_fabric_endpoint_references_from_urns(lineage, server)
            return lineage

        database_name: Optional[str] = self.get_db_name(data_access_tokens)
        if (
            database_name is None
            and platform == SupportedDataPlatform.MS_SQL
            and self._fabric_endpoint_host(server)
            and len(data_access_tokens) > 2
        ):
            # Sql.Database(host, database): a Fabric endpoint's database is
            # the item, which the OneLake swap needs on every table.
            database_name = data_access_tokens[2]

        if (
            database_name is None
            and self.current_data_platform == SupportedDataPlatform.SNOWFLAKE
            and _sql_has_unqualified_snowflake_tables(sql_query)
        ):
            self.reporter.warning(
                title="Unresolved database name in Value.NativeQuery",
                message=(
                    "Could not determine the Snowflake database from the M-Query's "
                    "data-access navigation chain (the `{[Name=...]}` step). This "
                    "typically happens when `Name` is a Power Query parameter or "
                    "identifier reference rather than a quoted literal, and the "
                    "dataset's parameter values were not available. Lineage will "
                    "still be attempted from the SQL text alone; any table "
                    "referenced there without an explicit database prefix may "
                    "resolve to the wrong URN or be dropped."
                ),
                context=f"table-full-name={self.table.full_name}, server={server}",
            )

        # An unqualified table on a Fabric endpoint lives in dbo, as for
        # Sql.Database(..., [Query=...]); the OneLake swap needs all three parts.
        default_schema = (
            MSSqlLineage.DEFAULT_SCHEMA
            if platform == SupportedDataPlatform.MS_SQL
            and self._fabric_endpoint_host(server)
            else None
        )
        lineage = self.parse_custom_sql(
            query=sql_query,
            server=server,
            database=database_name,
            schema=default_schema,
        )
        self._add_fabric_endpoint_references_from_urns(
            lineage, server, database=database_name
        )
        return lineage


_ODBC_NAVIGATION_KINDS: FrozenSet[str] = frozenset(
    {"Database", "Schema", "Table", "View"}
)

# Platforms whose standalone connectors emit schema.table URNs by default.
# ODBC nav for these must not prepend Kind=Database or a dsn_to_database_schema
# database onto Schema+Table (that would force three-part URNs that mismatch
# the connector). Hive also drops its constant "HIVE" pseudo-catalog.
ODBC_TWO_TIER_PLATFORMS: FrozenSet[str] = frozenset(
    {
        SupportedDataPlatform.HIVE.value.datahub_data_platform_name,
        SupportedDataPlatform.ORACLE.value.datahub_data_platform_name,
    }
)

# Platforms whose standalone connectors emit database.schema.table (or the
# BigQuery equivalent project.dataset.table). When ODBC navigation (+ optional
# dsn_to_database_schema backfill) yields database + table but no schema, these
# must warn-and-skip rather than emit a truncated database.table URN. Db2Source
# emits database.schema.object and InformixSource database.owner.table.

ODBC_THREE_TIER_PLATFORMS: FrozenSet[str] = frozenset(
    {
        SupportedDataPlatform.GOOGLE_BIGQUERY.value.datahub_data_platform_name,
        SupportedDataPlatform.SNOWFLAKE.value.datahub_data_platform_name,
        SupportedDataPlatform.POSTGRES_SQL.value.datahub_data_platform_name,
        SupportedDataPlatform.MS_SQL.value.datahub_data_platform_name,
        SupportedDataPlatform.AMAZON_REDSHIFT.value.datahub_data_platform_name,
        SupportedDataPlatform.DATABRICKS_SQL.value.datahub_data_platform_name,
        DB2_PLATFORM,
        INFORMIX_PLATFORM,
    }
)

# Platforms whose standalone connectors (TwoTierSQLAlchemySource) emit
# database.table. Other platforms keep every level navigation exposes.
ODBC_DATABASE_TABLE_PLATFORMS: FrozenSet[str] = frozenset(
    {
        SupportedDataPlatform.MYSQL.value.datahub_data_platform_name,
        TERADATA_PLATFORM,
    }
)

ATHENA_PLATFORM: str = (
    SupportedDataPlatform.AMAZON_ATHENA.value.datahub_data_platform_name
)
ORACLE_PLATFORM: str = SupportedDataPlatform.ORACLE.value.datahub_data_platform_name
HIVE_PLATFORM: str = SupportedDataPlatform.HIVE.value.datahub_data_platform_name
DATABRICKS_PLATFORM: str = (
    SupportedDataPlatform.DATABRICKS_SQL.value.datahub_data_platform_name
)
# odbc.py maps the Simba Spark driver to databricks, whose navigation can expose a
# constant "SPARK" catalog like Hive's "HIVE". spark.<schema>.<table> never joins
# the Databricks connector's <catalog>.<schema>.<table> (e.g. hive_metastore), so
# SPARK is treated as a missing catalog that dsn_to_database_schema must supply.
# Exact case only: a Unity Catalog catalog really named "spark" is lowercase.
SIMBA_SPARK_PSEUDO_CATALOG: str = "SPARK"


class OdbcLineage(AbstractLineage):
    def create_lineage(
        self, data_access_func_detail: DataAccessFunctionDetail
    ) -> Lineage:
        logger.debug(
            f"Processing {self.get_platform_pair().powerbi_data_platform_name} "
            f"data-access function detail {data_access_func_detail}"
        )

        connect_string, query = self.get_db_detail_from_argument(
            data_access_func_detail.arg_list,
            parameters=data_access_func_detail.parameters,
        )

        if not connect_string:
            self.reporter.warning(
                title="Can not extract ODBC connect string",
                message="Can not extract ODBC connect string from data access function. Skipping Lineage creation.",
                context=f"table-name={self.table.full_name}, data-access-func-detail={data_access_func_detail}",
            )
            return Lineage.empty()

        logger.debug(f"ODBC connect string: {connect_string}")
        data_platform, powerbi_platform = extract_platform(connect_string)
        server_name = extract_server(connect_string)

        dsn = extract_dsn(connect_string)
        if not dsn and data_platform:
            # A Fabric SQL analytics endpoint is usually reached with only
            # Driver and Server; the host stands in for the DSN that keys the
            # dsn_* mappings.
            dsn = self._fabric_endpoint_host(server_name)
        if not dsn:
            self.reporter.warning(
                title="Can not determine ODBC DSN",
                message="Can not extract DSN from ODBC connect string. Skipping Lineage creation.",
                context=f"table-name={self.table.full_name}, connect-string={connect_string}",
            )
            return Lineage.empty()
        logger.debug(f"Extracted DSN: {dsn}")

        if not data_platform:
            server_name = dsn
            if self.config.dsn_to_platform_name:
                logger.debug(f"Attempting to map DSN {dsn} to platform")
                name = _lookup_dsn(self.config.dsn_to_platform_name, dsn)
                if name:
                    logger.debug(f"Found DSN {dsn} mapped to platform {name}")
                    data_platform, powerbi_platform = normalize_platform_name(name)

        if not data_platform or not powerbi_platform:
            self.reporter.warning(
                title="Can not determine ODBC platform",
                message="Can not determine platform from ODBC connect string. Skipping Lineage creation.",
                context=f"table-name={self.table.full_name}, connect-string={connect_string}",
            )
            return Lineage.empty()

        platform_pair: DataPlatformPair = self.create_platform_pair(
            data_platform, powerbi_platform
        )

        if not server_name and self.config.server_to_platform_instance:
            self.reporter.warning(
                title="Can not determine ODBC server name",
                message="Can not determine server name with server_to_platform_instance mapping. Skipping Lineage creation.",
                context=f"table-name={self.table.full_name}",
            )
            return Lineage.empty()
        elif not server_name:
            server_name = "unknown"

        platform_detail = self._resolve_platform_detail(server_name, platform_pair)
        # A DSN-mapped string replaced server_name with the DSN above; the
        # endpoint host is still in its Server= part.
        endpoint_server = extract_server(connect_string) or server_name
        fabric_endpoint = (
            self._fabric_endpoint_host(endpoint_server) is not None
            and platform_pair.datahub_data_platform_name
            == SupportedDataPlatform.MS_SQL.value.datahub_data_platform_name
        )
        connect_database = extract_database(connect_string) if fabric_endpoint else None

        # Odbc.Query always carries SQL, so it must not fall into navigation when
        # the SQL is not a bare SELECT (e.g. UNION, CALL, or unparseable SQL).
        if data_access_func_detail.data_access_function_name == (
            FunctionName.ODBC_QUERY.value
        ) or self.is_sql_query(query, platform_pair.datahub_data_platform_name):
            # The OneLake swap needs database.schema.table: on an endpoint the
            # warehouse is the connect string's Database= and an unqualified
            # table lives in dbo, as for Sql.Database(..., [Query=...]).
            lineage = self.query_lineage(
                query,
                platform_pair,
                server_name,
                dsn,
                platform_detail,
                default_database=connect_database,
                default_schema=(
                    MSSqlLineage.DEFAULT_SCHEMA if fabric_endpoint else None
                ),
            )
            self._add_fabric_endpoint_references_from_urns(
                lineage,
                endpoint_server,
                platform_pair,
                platform_detail,
                database=connect_database
                or self._resolve_dsn_database_schema(dsn).database,
            )
            return lineage
        # Navigation knows the database it selected, which may differ from the
        # connect string's (or be its only source), so it adds the endpoint
        # references itself.
        return self.expression_lineage(
            data_access_func_detail,
            data_platform,
            platform_pair,
            server_name,
            dsn,
            platform_detail,
            default_database=connect_database,
            endpoint_server=endpoint_server,
        )

    def _resolve_dsn_database_schema(self, dsn: str) -> _DsnDatabaseSchema:
        """Resolve the configured database (and optional schema) for a DSN.

        ODBC inline SQL and hierarchical navigation do not always expose every
        level of a table's qualified name (e.g. a driver that reports no catalog,
        so navigation starts at the schema). dsn_to_database_schema
        supplies those missing high-order levels so a fully-qualified upstream
        URN can still be built.
        """
        value = _lookup_dsn(self.config.dsn_to_database_schema, dsn)
        if not value:
            return _DsnDatabaseSchema()
        # Config validation already stripped segments and rejected blanks.
        parts = value.split(".")
        if len(parts) == 1:
            return _DsnDatabaseSchema(database=parts[0])
        return _DsnDatabaseSchema(database=parts[0], schema=parts[1])

    def query_lineage(
        self,
        query: Optional[str],
        platform_pair: DataPlatformPair,
        server_name: str,
        dsn: str,
        platform_detail: Optional[PlatformDetail] = None,
        default_database: Optional[str] = None,
        default_schema: Optional[str] = None,
    ) -> Lineage:
        if not query:
            # Odbc.Query always routes here, so its SQL argument is None when it
            # is a parameter or an expression get_db_detail_from_argument cannot
            # resolve to a literal.
            self.reporter.warning(
                title="ODBC Query SQL not resolved",
                message=(
                    "The Odbc.Query SQL argument could not be resolved to a literal "
                    "(for example a parameter or an expression); skipping lineage."
                ),
                context=f"table-name={self.table.full_name}, dsn={dsn}",
            )
            return Lineage.empty()

        if platform_detail is None:
            platform_detail = self._resolve_platform_detail(server_name, platform_pair)

        dsn_levels = self._resolve_dsn_database_schema(dsn)
        # An explicit Database= in the connect string overrides the DSN's
        # database, as in ODBC itself and in navigation; the schema default
        # (dbo on a Fabric endpoint) is only a fallback, so a mapped schema wins.
        database = default_database or dsn_levels.database
        schema = dsn_levels.schema or default_schema
        if platform_pair.datahub_data_platform_name == ORACLE_PLATFORM:
            # Same rule as navigation: Oracle URNs carry a database only when
            # default_database opts into database.schema.table, and then the
            # per-DSN mapping wins over default_database. The schema falls back
            # to default_schema, as native Oracle SQL does.
            oracle_detail = (
                platform_detail
                if isinstance(platform_detail, OraclePlatformDetail)
                else None
            )
            oracle_default_database = (
                oracle_detail.default_database if oracle_detail else None
            )
            database = (
                (database or oracle_default_database)
                if oracle_default_database
                else None
            )
            schema = schema or (oracle_detail.default_schema if oracle_detail else None)
            if schema is None and self._oracle_sql_has_unqualified_tables(query):
                self.reporter.warning(
                    title="Oracle ODBC query lineage missing schema",
                    message=(
                        "Odbc.Query references unqualified tables but no schema is "
                        "configured for this DSN. Add 'dsn_to_database_schema: "
                        "{<dsn>: <database>.<schema>}' or 'default_schema' under "
                        "server_to_platform_instance in your recipe."
                    ),
                    context=f"table-name={self.table.full_name}, dsn={dsn}",
                )
        elif platform_pair.datahub_data_platform_name in (
            ODBC_DATABASE_TABLE_PLATFORMS | {HIVE_PLATFORM}
        ):
            # These platforms name tables database.table, which sqlglot reads as
            # schema.table, so the level navigation uses becomes the default
            # schema: the database part for MySQL/Teradata, the schema (or a
            # one-part value) for Hive. As the default database it would also
            # prefix database-qualified SQL or add a third level.
            if platform_pair.datahub_data_platform_name == HIVE_PLATFORM:
                schema = schema or database
            else:
                schema = database
            database = None

        logger.debug(f"ODBC query processing: dsn={dsn} mapped to {dsn_levels}")
        result = self.parse_custom_sql(
            query=query,
            server=server_name,
            database=database,
            schema=schema,
            platform_pair=platform_pair,
            platform_detail=platform_detail,
            report_empty_result=True,
        )
        logger.debug(f"ODBC query lineage generated {len(result.upstreams)} upstreams")

        result = self._prefix_databricks_metastore(
            result, platform_pair, platform_detail
        )
        return self._post_process_athena(result, platform_pair, platform_detail, dsn)

    def _prefix_databricks_metastore(
        self,
        lineage: Lineage,
        platform_pair: DataPlatformPair,
        platform_detail: PlatformDetail,
    ) -> Lineage:
        """Prefix a configured metastore to catalog.schema.table names, as ODBC
        navigation and Databricks.Catalogs do, so SQL and navigation emit the same
        URN. Names without a catalog are left alone."""
        if platform_pair.datahub_data_platform_name != DATABRICKS_PLATFORM or (
            not isinstance(platform_detail, DataBricksPlatformDetail)
        ):
            return lineage
        # Lowercased like the rest of the name, as make_urn does for navigation.
        metastore = urn_to_lowercase(
            platform_detail.metastore, self.config.convert_lineage_urns_to_lowercase
        )
        platform_instance = platform_detail.platform_instance

        def prefix_metastore(urn: str) -> str:
            try:
                parsed = DatasetUrn.from_string(urn)
            except InvalidUrnError as e:
                self.reporter.warning(
                    title="Failed to apply Databricks metastore prefix",
                    message=(
                        "Could not parse a Databricks upstream URN to prefix the "
                        "configured metastore; the emitted URN may not match the "
                        "Databricks connector."
                    ),
                    context=f"table-name={self.table.full_name}, urn={urn}",
                    exc=e,
                )
                return urn
            split_name = self._split_platform_instance_prefix(
                parsed.name, platform_instance
            )
            if len(split_name.table_name.split(".")) != 3:
                return urn
            name = f"{metastore}.{split_name.table_name}"
            if split_name.instance_prefix:
                name = f"{split_name.instance_prefix}.{name}"
            return str(DatasetUrn(platform=parsed.platform, name=name, env=parsed.env))

        return self._transform_lineage_urns(lineage, prefix_metastore)

    def _post_process_athena(
        self,
        result: Lineage,
        platform_pair: DataPlatformPair,
        platform_detail: PlatformDetail,
        dsn: str,
    ) -> Lineage:
        """Athena-specific post-processing for the Odbc.Query path. Strips the
        catalog prefix so URNs match the standalone Athena connector's
        database.table shape, then applies federated table platform overrides
        (e.g. athena -> mysql). No-op for other platforms."""
        if platform_pair.datahub_data_platform_name != ATHENA_PLATFORM:
            return result
        # URNs embed the configured platform_instance as the leading segment of
        # the dataset name; catalog stripping and override matching must operate
        # on the real table portion instead of dropping the instance.
        platform_instance = platform_detail.platform_instance
        result = self._strip_athena_catalog_from_lineage(result, platform_instance)
        return self._apply_table_platform_override(result, dsn, platform_instance)

    @staticmethod
    def _split_platform_instance_prefix(
        name: str, platform_instance: Optional[str]
    ) -> _InstanceSplitName:
        """Separate a leading platform_instance prefix from a dataset URN name.

        make_dataset_urn_with_platform_instance embeds the instance as the first
        dot-segment of the name (``instance.database.table``). Splitting it off
        lets the Athena catalog-strip / override logic manipulate the real
        qualified table name without clobbering the instance.

        The match is case-insensitive: sqlglot's schema resolver lowercases the
        whole URN (instance included) for case-insensitive platforms like Athena
        on a resolution miss, so the embedded segment may not match the
        config-cased platform_instance. The returned prefix is the configured
        platform_instance, so a rebuilt URN matches navigation and the standalone
        Athena source even when convert_lineage_urns_to_lowercase is off."""
        if platform_instance:
            prefix = f"{platform_instance}."
            if name[: len(prefix)].lower() == prefix.lower():
                return _InstanceSplitName(
                    instance_prefix=platform_instance,
                    table_name=name[len(prefix) :],
                )
        return _InstanceSplitName(instance_prefix=None, table_name=name)

    @staticmethod
    def _transform_lineage_urns(
        lineage: Lineage, transform_fn: Callable[[str], str]
    ) -> Lineage:
        """
        Transform URNs in lineage using the provided transformation function.

        This is a helper method used by _strip_athena_catalog_from_lineage and
        _apply_table_platform_override to avoid code duplication.

        Args:
            lineage: The lineage object to transform
            transform_fn: Function that takes a URN string and returns a transformed URN

        Returns:
            New Lineage object with transformed URNs
        """
        # Column refs repeat their table's URN; transform each URN once so its
        # warnings and override matches are reported once.
        transformed: Dict[str, str] = {}

        def transform_once(urn: str) -> str:
            if urn not in transformed:
                transformed[urn] = transform_fn(urn)
            return transformed[urn]

        # Distinct references can collapse to one URN (e.g. awsdatacatalog.db1.t
        # and db1.t once the Athena catalog is stripped); keep the first.
        updated_upstreams: List[DataPlatformTable] = []
        seen_upstream_urns: Set[str] = set()
        for upstream in lineage.upstreams:
            transformed_urn = transform_once(upstream.urn)
            if transformed_urn in seen_upstream_urns:
                continue
            seen_upstream_urns.add(transformed_urn)
            platform_pair = upstream.data_platform_pair
            if transformed_urn != upstream.urn:
                # A platform override hands the upstream to another platform; the
                # dataset_type_mapping filter and instance resolution must judge it
                # by that platform, not by Athena.
                platform = (
                    DatasetUrn.from_string(transformed_urn)
                    .get_data_platform_urn()
                    .platform_name
                )
                if platform != platform_pair.datahub_data_platform_name:
                    platform_pair = _data_platform_pair_for(platform)
            updated_upstreams.append(
                DataPlatformTable(
                    data_platform_pair=platform_pair,
                    urn=transformed_urn,
                )
            )

        # Transform column lineage URNs
        updated_column_lineage: List[ColumnLineageInfo] = []
        for col_info in lineage.column_lineage:
            updated_col_upstreams: List[ColumnRef] = []
            for col_ref in col_info.upstreams:
                transformed_ref = ColumnRef(
                    table=transform_once(col_ref.table), column=col_ref.column
                )
                if transformed_ref not in updated_col_upstreams:
                    updated_col_upstreams.append(transformed_ref)

            updated_column_lineage.append(
                ColumnLineageInfo(
                    downstream=col_info.downstream,
                    upstreams=updated_col_upstreams,
                    logic=col_info.logic,
                )
            )

        return Lineage(
            upstreams=updated_upstreams,
            column_lineage=updated_column_lineage,
            downstream_names_are_powerbi_fields=lineage.downstream_names_are_powerbi_fields,
        )

    def _strip_athena_catalog_from_lineage(
        self, lineage: Lineage, platform_instance: Optional[str]
    ) -> Lineage:
        """
        Strip catalog/database prefix from Athena URNs to normalize to database.table format.

        Athena queries may reference tables as:
        - awsdatacatalog.database.table (AWS Glue catalog)
        - catalog.database.table (any 3-part reference like thread-prod-data.normalized-data.table)

        This method strips the first part from 3-part references to produce database.table format,
        matching the standalone Athena connector URN format and enabling lineage connections
        to entities cataloged with 2-part names.

        This affects both:
        - Table-level lineage (upstreams[*].urn)
        - Column-level lineage (column_lineage[*].upstreams[*].table)
        """

        def strip_catalog_from_urn(urn: str) -> str:
            """Strip first part from 3-part table names in URN."""
            try:
                parsed = DatasetUrn.from_string(urn)
            except InvalidUrnError as e:
                self.reporter.warning(
                    title="Failed to normalize Athena URN",
                    message=(
                        "Could not parse an Athena upstream URN to strip its catalog "
                        "prefix; the emitted URN may not match the standalone Athena "
                        "connector."
                    ),
                    context=f"table-name={self.table.full_name}, urn={urn}",
                    exc=e,
                )
                return urn

            split_name = self._split_platform_instance_prefix(
                parsed.name, platform_instance
            )
            instance_prefix = split_name.instance_prefix
            parts = split_name.table_name.split(".")
            # Strip the catalog from catalog.database.table. A name without a
            # catalog is still rebuilt so the instance gets its configured casing.
            # Known limitation (as on master): only the URN name is visible here,
            # so a catalog-less federated "database"."dotted.table" also has 3+
            # parts and loses its database. Fully qualified SQL is unaffected.
            stripped_name = ".".join(parts[1:] if len(parts) >= 3 else parts)
            if instance_prefix:
                stripped_name = f"{instance_prefix}.{stripped_name}"
            if stripped_name == parsed.name:
                return urn
            stripped_urn = str(
                DatasetUrn(platform=parsed.platform, name=stripped_name, env=parsed.env)
            )
            logger.debug(f"Stripped catalog prefix from URN: {urn} -> {stripped_urn}")
            return stripped_urn

        return self._transform_lineage_urns(lineage, strip_catalog_from_urn)

    def _apply_table_platform_override(
        self, lineage: Lineage, dsn: str, platform_instance: Optional[str]
    ) -> Lineage:
        """
        Override the platform in URNs for specific tables based on config.

        This is used when Athena queries federated data sources (e.g., MySQL)
        and the lineage should point to the actual source platform entity.

        The rewritten URN carries the matched override's own platform_instance (or
        none), never Athena's — the resolved Athena instance names an Athena
        deployment, not the federated source, so re-using it would dangle.

        Matching priority:
        1. DSN-scoped overrides (where override.dsn matches the current DSN)
        2. Global overrides (where override.dsn is None)
        """
        if not self.config.athena_table_platform_override:
            return lineage

        def override_platform_in_urn(urn: str) -> str:
            """Check if table matches override config and replace platform."""
            try:
                parsed = DatasetUrn.from_string(urn)
            except InvalidUrnError as e:
                self.reporter.warning(
                    title="Failed to apply Athena table platform override",
                    message=(
                        "Could not parse an Athena upstream URN to apply the "
                        "configured platform override; leaving the original platform."
                    ),
                    context=f"table-name={self.table.full_name}, dsn={dsn}, urn={urn}",
                    exc=e,
                )
                return urn

            current_platform = str(parsed.platform)

            # Parse database and table from URN name, ignoring any embedded
            # platform_instance prefix. Athena has no schema level, so the name is
            # database.table. Split on the first dot only: Glue database names
            # cannot contain dots, but federated table names can (e.g. orders.v2).
            table_name = self._split_platform_instance_prefix(
                parsed.name, platform_instance
            ).table_name
            name_parts = table_name.split(".", 1)
            if len(name_parts) != 2:
                return urn
            urn_database, urn_table = name_parts

            # Find matching override: DSN-scoped first, then global. Compare
            # case-insensitively: make_urn lowercases names by default
            # (convert_lineage_urns_to_lowercase), while users copy mixed-case
            # names straight from the Power Query navigator. URN names are
            # percent-encoded (orders(v2) is orders%28v2%29) and config names are
            # not, so decode first.
            urn_database_key = unquote(urn_database).casefold()
            urn_table_key = unquote(urn_table).casefold()
            dsn_key = normalize_dsn_key(dsn)
            scoped_indexes: List[int] = []
            global_indexes: List[int] = []
            for index, override in enumerate(
                self.config.athena_table_platform_override
            ):
                if (
                    override.database.casefold() != urn_database_key
                    or override.table.casefold() != urn_table_key
                ):
                    continue
                if override.dsn is None:
                    global_indexes.append(index)
                elif normalize_dsn_key(override.dsn) == dsn_key:
                    scoped_indexes.append(index)

            candidates = scoped_indexes + global_indexes
            if not candidates:
                return urn
            # Every candidate matched this upstream, including a global entry that
            # a DSN-scoped one outranks, so none of them is a typo to warn about.
            self.reporter.report_athena_overrides_matched(candidates)
            matched_override = self.config.athena_table_platform_override[candidates[0]]
            target_platform = matched_override.platform
            target_platform_instance = matched_override.platform_instance

            # The overridden upstream is filtered by its target platform's
            # dataset_type_mapping key, not Athena's. With an explicit mapping
            # that lacks that key the upstream is dropped later at debug level,
            # and since the override counts as matched, no other warning fires.
            target_pair = _data_platform_pair_for(target_platform)
            if not self.config.is_upstream_platform_in_dataset_type_mapping(
                target_pair
            ):
                self.reporter.warning(
                    title="Athena platform override target not in dataset_type_mapping",
                    message=(
                        "An athena_table_platform_override entry matched, but its "
                        "target platform has no dataset_type_mapping entry, so the "
                        "upstream will be dropped. Add the target platform to "
                        "dataset_type_mapping."
                    ),
                    context=(
                        f"table-name={self.table.full_name}, dsn={dsn}, "
                        f"override={matched_override.database}."
                        f"{matched_override.table}, platform={target_platform}, "
                        "missing-dataset-type-mapping-key="
                        f"{target_pair.powerbi_data_platform_name}"
                    ),
                )

            # A platform change hands the entity to the source connector (e.g.
            # mysql), so Athena's platform_instance must never carry over — it
            # names an Athena deployment, not the source, and would point at a URN
            # that connector never emits. The Athena prefix was only split off so
            # the override could match the real database.table. Rebuild the URN
            # with the target connector's own platform_instance when the operator
            # supplies one, otherwise emit an instance-less URN (the common case).
            # (Catalog stripping keeps its prefix because it stays on athena.)
            overridden_urn = builder.make_dataset_urn_with_platform_instance(
                platform=target_platform,
                name=table_name,
                platform_instance=target_platform_instance,
                env=matched_override.env or parsed.env,
            )
            logger.debug(
                f"Overriding platform for table {table_name}: {current_platform} -> {target_platform}"
            )
            return overridden_urn

        return self._transform_lineage_urns(lineage, override_platform_in_urn)

    def _qualify_odbc_navigation_table(
        self,
        data_platform: str,
        dsn: str,
        database_name: Optional[str],
        schema_name: Optional[str],
        table_name: Optional[str],
        config_database: Optional[str],
        config_schema: Optional[str],
        oracle_default_database: Optional[str] = None,
        navigation_items: Optional[List[Dict[str, Any]]] = None,
    ) -> Optional[str]:
        """Build the fully-qualified upstream name from an ODBC hierarchical
        navigation, backfilling levels navigation did not supply from
        dsn_to_database_schema (navigation always wins). URN shapes mirror each
        platform's standalone connector. Returns None, after reporting why, when a
        required level cannot be resolved."""
        context = (
            f"table-name={self.table.full_name}, data-platform={data_platform}, "
            f"dsn={dsn}, database={database_name}, schema={schema_name}, "
            f"table={table_name}"
        )

        def skip_missing_level() -> None:
            self.reporter.warning(
                title="Can not determine qualified table name",
                message=(
                    "ODBC hierarchical navigation did not expose every level of "
                    "the qualified table name, and no mapping supplied the rest. "
                    "Skipping lineage. Add the missing level(s) via "
                    "'dsn_to_database_schema: {<dsn>: <database>[.<schema>]}' "
                    "in your recipe."
                ),
                context=context,
            )

        if table_name is None:
            # dsn_to_database_schema can only supply database/schema levels, so
            # pointing users at it here would be wrong advice.
            self.reporter.warning(
                title="ODBC navigation has no table",
                message=(
                    "ODBC hierarchical navigation did not reach a Table or View "
                    "step (with a Kind of Table or View), so there is no upstream "
                    "table to link. Skipping lineage."
                ),
                context=f"{context}, navigation={navigation_items}",
            )
            return None

        if data_platform in ODBC_TWO_TIER_PLATFORMS:
            # schema.table (Oracle/Hive). A Kind=Database node is a pseudo-catalog
            # (e.g. Hive's "HIVE"), never the schema. Hive has no separate schema
            # tier, so a one-part mapping value (a database) doubles as the schema;
            # Oracle has real schemas, so it does not.
            schema = schema_name or config_schema
            if schema is None and data_platform == HIVE_PLATFORM:
                schema = config_database
            if schema is None:
                if data_platform == ORACLE_PLATFORM:
                    message: LiteralString = (
                        "ODBC navigation exposed no schema level, and no mapping "
                        "supplied one; skipping lineage. Add "
                        "'dsn_to_database_schema: {<dsn>: <database>.<schema>}' "
                        "to your recipe."
                    )
                else:
                    message = (
                        "ODBC navigation exposed no schema level, and no mapping "
                        "supplied one; skipping lineage. Add "
                        "'dsn_to_database_schema: {<dsn>: <schema>}' "
                        "to your recipe."
                    )
                self.reporter.warning(
                    title="Cannot build two-tier ODBC table name",
                    message=message,
                    context=context,
                )
                return None
            if data_platform == ORACLE_PLATFORM and oracle_default_database:
                # default_database opts into database.schema.table, mirroring
                # standalone Oracle's add_database_name_to_urn=true. Precedence
                # matches OracleLineage's effective_db: navigation, then the per-DSN
                # mapping, then the per-server default_database.
                oracle_database = (
                    database_name or config_database or oracle_default_database
                )
                return f"{oracle_database}.{schema}.{table_name}"
            return f"{schema}.{table_name}"

        if data_platform in ODBC_THREE_TIER_PLATFORMS:
            if (
                data_platform == DATABRICKS_PLATFORM
                and database_name == SIMBA_SPARK_PSEUDO_CATALOG
            ):
                # Like Hive's HIVE, the constant SPARK catalog names no real
                # catalog, so treat it as missing and let the mapping supply one.
                if config_database is None:
                    self.reporter.warning(
                        title="Cannot map Spark ODBC catalog to Databricks",
                        message=(
                            "ODBC navigation exposed the constant SPARK catalog, "
                            "which does not match any Databricks catalog; skipping "
                            "lineage rather than emitting a URN that never joins. "
                            "Add 'dsn_to_database_schema: {<dsn>: <catalog>}' (for "
                            "example hive_metastore) to your recipe."
                        ),
                        context=context,
                    )
                    return None
                database_name = None
            # database.schema.table; never fall back to a truncated database.table.
            database = database_name or config_database
            schema = schema_name or config_schema
            if database is None or schema is None:
                skip_missing_level()
                return None
            return f"{database}.{schema}.{table_name}"

        if data_platform == ATHENA_PLATFORM:
            # database.table, where Athena's database sits in navigation's schema
            # slot below the strippable Kind=Database catalog, so the catalog can
            # never stand in for it.
            athena_database = schema_name or config_schema or config_database
            if athena_database is None:
                skip_missing_level()
                return None
            return f"{athena_database}.{table_name}"

        if data_platform in ODBC_DATABASE_TABLE_PLATFORMS:
            # database.table; a schema tier is never spliced in. A navigation
            # Schema with no Database above it is the database (e.g. Teradata's
            # Schema -> Table) and must win over the mapping, or a DSN serving
            # several databases collapses onto one.
            if database_name is None and schema_name is not None:
                return f"{schema_name}.{table_name}"
            database = database_name or config_database
            if database is None:
                skip_missing_level()
                return None
            if (
                schema_name is not None
                and schema_name.casefold() != database.casefold()
            ):
                # database.table cannot hold a second level, and dropping it
                # would merge db.s1.t and db.s2.t into one upstream.
                self.reporter.warning(
                    title="Cannot map ODBC navigation schema level",
                    message=(
                        "ODBC navigation exposed both a database and a different "
                        "schema level, but this platform's URNs are database.table; "
                        "skipping lineage rather than merging tables from different "
                        "schemas."
                    ),
                    context=context,
                )
                return None
            return f"{database}.{table_name}"

        # No standalone connector pins the URN shape (Sybase, Firebird, Hadoop,
        # ...), so navigation decides the tier count: keep every level it exposed
        # rather than drop one and risk merging distinct tables. The mapping only
        # backfills the database; it never splices in a schema navigation lacked.
        # The default dataset_type_mapping filters these platforms out; they are
        # emitted only when a recipe maps their PowerBI name (e.g. "SAP Sybase")
        # explicitly, which keeps master's database.schema.table for them.
        database = database_name or config_database
        if database is None:
            skip_missing_level()
            return None
        if schema_name is not None:
            return f"{database}.{schema_name}.{table_name}"
        return f"{database}.{table_name}"

    def expression_lineage(
        self,
        data_access_func_detail: DataAccessFunctionDetail,
        data_platform: str,
        platform_pair: DataPlatformPair,
        server_name: str,
        dsn: str,
        platform_detail: Optional[PlatformDetail] = None,
        default_database: Optional[str] = None,
        endpoint_server: Optional[str] = None,
    ) -> Lineage:
        """*default_database* is the database the connect string opens; a
        navigation that starts below the database level is qualified with
        it before falling back to dsn_to_database_schema. *endpoint_server*,
        when it is a Fabric SQL analytics endpoint, adds the OneLake
        reference for the table, split on the database the navigation used."""
        if platform_detail is None:
            platform_detail = self._resolve_platform_detail(server_name, platform_pair)

        database_name = None
        schema_name = None
        table_name = None
        navigation_items: List[Dict[str, Any]] = []

        temp_accessor: Optional[IdentifierAccessor] = (
            data_access_func_detail.identifier_accessor
        )

        while temp_accessor:
            logger.debug(
                f"identifier = {temp_accessor.identifier} items = {temp_accessor.items}"
            )
            items = temp_accessor.items
            navigation_items.append(items)
            kind = items.get("Kind")
            if items and kind not in _ODBC_NAVIGATION_KINDS:
                # A step without a recognised Kind (M allows Source{[Name="x"]})
                # still names a level; we cannot tell which, and backfilling
                # that level from dsn_to_database_schema could point lineage at
                # another database on the same DSN.
                self.reporter.warning(
                    title="ODBC navigation level not recognised",
                    message=(
                        "An ODBC navigation step has no Kind of Database, Schema, "
                        "Table or View, so its level is unknown; skipping lineage. "
                        "Add the Kind to the navigation step of the M-Query."
                    ),
                    context=f"table-name={self.table.full_name}, navigation-step={items}",
                )
                return Lineage.empty()
            if kind in _ODBC_NAVIGATION_KINDS and not isinstance(
                items.get("Name"), str
            ):
                # get_record_field_values leaves out a Name it cannot resolve (a
                # parameter or an expression); guessing that level could point
                # lineage at the wrong table.
                self.reporter.warning(
                    title="ODBC navigation name not resolved",
                    message=(
                        "An ODBC navigation step's Name could not be resolved to a "
                        "literal; skipping lineage."
                    ),
                    context=f"table-name={self.table.full_name}, navigation-step={items}",
                )
                return Lineage.empty()
            name = items.get("Name")
            if isinstance(name, str) and not name.strip():
                # A blank name is a missing level, never an empty URN segment.
                name = None
            if kind == "Database":
                database_name = name

            if kind == "Schema":
                schema_name = name

            # A view leaf uses Kind="View"; treat it as a table leaf
            # (cf. create_reference_table).
            if kind in ("Table", "View"):
                table_name = name

            if temp_accessor.next is not None:
                temp_accessor = temp_accessor.next
            else:
                break

        dsn_levels = self._resolve_dsn_database_schema(dsn)
        config_database = default_database or dsn_levels.database
        # default_database opts Oracle into database.schema.table URNs (the
        # standalone connector's add_database_name_to_urn=true).
        oracle_default_database = (
            platform_detail.default_database
            if isinstance(platform_detail, OraclePlatformDetail)
            else None
        )

        qualified_table_name = self._qualify_odbc_navigation_table(
            data_platform=data_platform,
            dsn=dsn,
            database_name=database_name,
            schema_name=schema_name,
            table_name=table_name,
            config_database=config_database,
            config_schema=dsn_levels.schema,
            oracle_default_database=oracle_default_database,
            navigation_items=navigation_items,
        )

        if qualified_table_name is None:
            return Lineage.empty()

        if data_platform == DATABRICKS_PLATFORM and isinstance(
            platform_detail, DataBricksPlatformDetail
        ):
            # Same as DatabricksLineage: a configured metastore prefixes the
            # catalog (legacy include_metastore=true Unity Catalog URNs).
            qualified_table_name = f"{platform_detail.metastore}.{qualified_table_name}"

        logger.debug(
            f"ODBC Platform {data_platform} found qualified table name {qualified_table_name}"
        )

        urn = make_urn(
            config=self.config,
            platform_instance_resolver=self.platform_instance_resolver,
            data_platform_pair=platform_pair,
            server=server_name,
            qualified_table_name=qualified_table_name,
            platform_detail=platform_detail,
        )

        column_lineage = self.create_table_column_lineage(urn)

        result = Lineage(
            upstreams=[
                DataPlatformTable(
                    data_platform_pair=platform_pair,
                    urn=urn,
                )
            ],
            column_lineage=column_lineage,
        )
        if endpoint_server:
            self._add_fabric_endpoint_references_from_urns(
                result,
                endpoint_server,
                platform_pair,
                platform_detail,
                database=database_name or config_database,
            )

        if platform_pair.datahub_data_platform_name != ATHENA_PLATFORM:
            return result
        # Navigation names are built without the catalog already, so the
        # catalog strip would only ever delete a real level here.
        return self._apply_table_platform_override(
            result, dsn, platform_detail.platform_instance
        )

    @staticmethod
    def create_platform_pair(
        data_platform: str, powerbi_platform: str
    ) -> DataPlatformPair:
        return DataPlatformPair(data_platform, powerbi_platform)

    def get_platform_pair(self) -> DataPlatformPair:
        return SupportedDataPlatform.ODBC.value


def native_sql_lineage(
    ctx: PipelineContext,
    table: MQueryTable,
    config: MQueryLineageConfig,
    reporter: MQueryLineageReport,
    platform_instance_resolver: AbstractDataPlatformInstanceResolver,
    query: str,
    platform_pair: DataPlatformPair,
    server: str,
    database: Optional[str],
    schema: Optional[str],
) -> Lineage:
    # Runs SQL found outside an M expression through the native-SQL path, so
    # the T-SQL cleanup, EXTERNAL_QUERY handling and Databricks metastore
    # prefixing stay in one place. The ODBC handler is used because its
    # platform is chosen at runtime, as here.
    handler = OdbcLineage(
        ctx=ctx,
        table=table,
        config=config,
        reporter=reporter,
        platform_instance_resolver=platform_instance_resolver,
    )
    platform_detail = handler._resolve_platform_detail(server, platform_pair)
    lineage = handler.parse_custom_sql(
        query=query,
        server=server,
        database=database,
        schema=schema,
        platform_pair=platform_pair,
        platform_detail=platform_detail,
        report_empty_result=True,
    )
    return handler._prefix_databricks_metastore(lineage, platform_pair, platform_detail)


class SupportedPattern(Enum):
    DATABRICKS_QUERY = (
        DatabricksLineage,
        FunctionName.DATABRICK_DATA_ACCESS,
    )

    DATABRICKS_MULTI_CLOUD = (
        DatabricksLineage,
        FunctionName.DATABRICK_MULTI_CLOUD_DATA_ACCESS,
    )

    POSTGRES_SQL = (
        PostgresLineage,
        FunctionName.POSTGRESQL_DATA_ACCESS,
    )

    ORACLE = (
        OracleLineage,
        FunctionName.ORACLE_DATA_ACCESS,
    )

    SNOWFLAKE = (
        SnowflakeLineage,
        FunctionName.SNOWFLAKE_DATA_ACCESS,
    )

    MS_SQL = (
        MSSqlLineage,
        FunctionName.MSSQL_DATA_ACCESS,
    )

    MS_SQL_MULTI_DATABASE = (
        MSSqlMultiDatabaseLineage,
        FunctionName.MSSQL_MULTI_DATABASE_DATA_ACCESS,
    )

    GOOGLE_BIG_QUERY = (
        GoogleBigQueryLineage,
        FunctionName.GOOGLE_BIGQUERY_DATA_ACCESS,
    )

    AMAZON_ATHENA = (
        AmazonAthenaLineage,
        FunctionName.AMAZON_ATHENA_DATA_ACCESS,
    )

    AMAZON_REDSHIFT = (
        AmazonRedshiftLineage,
        FunctionName.AMAZON_REDSHIFT_DATA_ACCESS,
    )

    MYSQL = (
        MySQLLineage,
        FunctionName.MYSQL_DATA_ACCESS,
    )

    NATIVE_QUERY = (
        NativeQueryLineage,
        FunctionName.NATIVE_QUERY,
    )

    ODBC = (
        OdbcLineage,
        FunctionName.ODBC_DATA_ACCESS,
    )

    ODBC_QUERY = (
        OdbcLineage,
        FunctionName.ODBC_QUERY,
    )

    STARBURST_AAD = (
        StarburstTrinoLineage,
        FunctionName.STARBURST_AAD_DATA_ACCESS,
    )

    STARBURST_PRESTO = (
        StarburstTrinoLineage,
        FunctionName.STARBURST_PRESTO_DATA_ACCESS,
    )

    POWERPLATFORM_DATAFLOWS = (
        DataflowLineage,
        FunctionName.POWERPLATFORM_DATAFLOWS,
    )

    POWERBI_DATAFLOWS = (
        DataflowLineage,
        FunctionName.POWERBI_DATAFLOWS,
    )

    def handler(self) -> Type[AbstractLineage]:
        return self.value[0]

    def function_name(self) -> str:
        return self.value[1].value

    @staticmethod
    def get_function_names() -> List[str]:
        functions: List[str] = []
        for supported_resolver in SupportedPattern:
            functions.append(supported_resolver.function_name())

        return functions

    @staticmethod
    def get_pattern_handler(function_name: str) -> Optional["SupportedPattern"]:
        logger.debug(f"Looking for pattern-handler for {function_name}")
        for supported_resolver in SupportedPattern:
            if function_name == supported_resolver.function_name():
                return supported_resolver
        logger.debug(f"pattern-handler not found for function_name {function_name}")
        return None
