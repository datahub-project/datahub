from datahub.sql_parsing._sqlglot_patch import SQLGLOT_PATCHED

import contextlib
import copy
import dataclasses
import functools
import logging
import re
import traceback
import uuid
from collections import defaultdict
from typing import (
    AbstractSet,
    Any,
    Callable,
    Dict,
    Hashable,
    Iterable,
    Iterator,
    List,
    Optional,
    Set,
    Tuple,
    TypeVar,
    Union,
)

import pydantic.dataclasses
import sqlglot
import sqlglot.errors
import sqlglot.expressions
import sqlglot.lineage
import sqlglot.optimizer
import sqlglot.optimizer.annotate_types
import sqlglot.optimizer.journal
import sqlglot.optimizer.optimizer
import sqlglot.optimizer.qualify
import sqlglot.optimizer.qualify_columns
import sqlglot.optimizer.unnest_subqueries
from pydantic import field_serializer, field_validator
from sqlglot.dialects.dialect import DialectType
from sqlglot.optimizer.normalize_identifiers import normalize_identifiers
from sqlglot.optimizer.scope import find_all_in_scope
from sqlglot.schema import MappingSchema, Schema

from datahub.cli.env_utils import get_boolean_env_variable
from datahub.configuration.env_vars import (
    get_sql_agg_skip_joins,
    get_sql_lineage_timeout_seconds,
    get_sql_parse_cache_size,
)
from datahub.emitter.mce_builder import make_schema_field_urn
from datahub.ingestion.graph.client import DataHubGraph
from datahub.metadata.schema_classes import (
    ArrayTypeClass,
    BooleanTypeClass,
    DateTypeClass,
    NullTypeClass,
    NumberTypeClass,
    SchemaFieldClass,
    SchemaFieldDataTypeClass,
    StringTypeClass,
    TimeTypeClass,
)
from datahub.metadata.urns import DatasetUrn
from datahub.sql_parsing._infer_single_source_columns import (
    infer_single_source_columns,
    may_name_projection_alias,
    source_identifier,
)
from datahub.sql_parsing._legacy_pushdown_projections import (
    pushdown_projections as legacy_pushdown_projections,
)
from datahub.sql_parsing._models import _FrozenModel, _ParserBaseModel, _TableName
from datahub.sql_parsing.query_types import (
    get_copy_load_target,
    get_query_type_of_sql,
    is_copy_load,
    is_copy_source_uri_table,
    is_create_table_ddl,
    is_schema_or_index_ddl,
    is_snowflake_stage_table,
)
from datahub.sql_parsing.schema_resolver import (
    SchemaInfo,
    SchemaResolver,
    SchemaResolverInterface,
)
from datahub.sql_parsing.split_statements import split_statements
from datahub.sql_parsing.sql_parsing_common import (
    DIALECTS_WITH_CASE_INSENSITIVE_COLS,
    DIALECTS_WITH_DEFAULT_UPPERCASE_COLS,
    QueryType,
    QueryTypeProps,
    get_dialect_str,
)
from datahub.sql_parsing.sqlglot_utils import (
    DialectOrStr,
    get_dialect,
    get_query_fingerprint_debug,
    is_dialect_instance,
    parse_statement,
)
from datahub.utilities.cooperative_timeout import (
    CooperativeTimeoutError,
    cooperate,
    cooperative_timeout,
    interrupt_on_cooperative_deadline,
)
from datahub.utilities.ordered_set import OrderedSet

assert SQLGLOT_PATCHED

logger = logging.getLogger(__name__)


def _restore_mssql_temp_table_prefix(
    identifier: sqlglot.exp.Expression,
    dialect: Optional[sqlglot.Dialect],
) -> str:
    """Restore MSSQL temp table prefix (# or ##) stripped by SQLGlot.

    For MSSQL dialect, SQLGlot strips the # or ## prefix from temp tables
    but sets flags on the identifier. We need to restore the prefix so that
    downstream temp table detection (which checks for startswith("#")) works.

    - Local temp tables (#name): 'temporary' flag is set
    - Global temp tables (##name): 'global' flag is set

    The following functions depend on the # prefix for temp table detection:
      - datahub.ingestion.source.sql.mssql.source.SQLServerSource.is_temp_table()
      - datahub.ingestion.source.sql_queries.SqlQueriesSource.is_temp_table()
      - datahub.ingestion.source.bigquery_v2.queries_extractor.BigQueryQueriesExtractor.is_temp_table()
      - datahub.ingestion.source.snowflake.snowflake_queries.SnowflakeQueriesExtractor.is_temp_table()
      - datahub.sql_parsing.sql_parsing_aggregator.SqlParsingAggregator.is_temp_table()

    Args:
        identifier: The table's name expression: ``table.this``, or the rightmost
            element of a ``Dot`` chain.
        dialect: The SQL dialect being used.

    Returns:
        ``identifier.name`` with ``#`` or ``##`` prepended for MSSQL temp tables,
        unchanged otherwise.
    """
    name = identifier.name
    if dialect is None or not is_dialect_instance(dialect, ["mssql"]):
        return name

    # TODO: MSSQL table-valued functions still resolve to the function name
    # here (ghost URNs). sqlglot's Table.name is "" when Table.this is a Func,
    # but this reads the name off the function node. Once sqlglot parses bare
    # hints like `dbo.t (NOLOCK)` as table hints
    # (https://github.com/tobymao/sqlglot/issues/8468), return "" for a Func
    # here.

    # Note: sqlglot v28+ uses "global_" instead of "global"
    is_global_temp = identifier.args.get("global_", False) or identifier.args.get(
        "global", False
    )
    is_local_temp = identifier.args.get("temporary", False)
    if is_global_temp and not name.startswith("##"):
        return f"##{name}"
    if is_local_temp and not name.startswith("#"):
        return f"#{name}"
    return name


def _table_name_as_sqlglot_table(table: _TableName) -> sqlglot.exp.Table:
    return sqlglot.exp.Table(
        catalog=(
            sqlglot.exp.Identifier(this=table.database) if table.database else None
        ),
        db=sqlglot.exp.Identifier(this=table.db_schema) if table.db_schema else None,
        this=sqlglot.exp.Identifier(this=table.table),
    )


def _table_name_from_sqlglot_table(
    table: sqlglot.exp.Table,
    dialect: Optional[sqlglot.Dialect],
    default_db: Optional[str] = None,
    default_schema: Optional[str] = None,
) -> _TableName:
    """Create a _TableName from a sqlglot Table, handling MSSQL temp table prefixes.

    Restores MSSQL temp table prefixes (# or ##) that SQLGlot strips during parsing.

    Args:
        table: The SQLGlot Table expression
        dialect: The SQL dialect being used
        default_db: Default database if not specified in table
        default_schema: Default schema if not specified in table

    Returns:
        A _TableName with the correct table name (including temp prefix for MSSQL)
    """
    # sqlglot wraps Snowflake's IDENTIFIER('db.schema.tbl') in a DynamicIdentifier without
    # splitting it; parse the literal as a table so quoting and dotted names resolve.
    if isinstance(table.this, sqlglot.exp.DynamicIdentifier):
        literal = table.this.this
        if not (isinstance(literal, sqlglot.exp.Literal) and literal.is_string):
            raise SqlUnderstandingError(
                f"Cannot statically resolve table name from IDENTIFIER(...) argument: {literal}"
            )
        try:
            identifier_table = sqlglot.parse_one(
                literal.this, into=sqlglot.exp.Table, dialect=dialect
            )
        except Exception as e:
            raise SqlUnderstandingError(
                f"Cannot parse IDENTIFIER(...) argument as a table name: {literal.this!r}"
            ) from e
        return _table_name_from_sqlglot_table(
            identifier_table, dialect, default_db, default_schema
        )

    # Handle Snowflake semantic views: SEMANTIC_VIEW(table_name ...)
    # sqlglot parses every SEMANTIC_VIEW variant (simple/qualified name,
    # METRICS, DIMENSIONS) as SemanticView(this=Table), so unwrap and recurse.
    if isinstance(table.this, sqlglot.exp.SemanticView):
        inner_table = table.this.this
        if isinstance(inner_table, sqlglot.exp.Table):
            return _table_name_from_sqlglot_table(
                inner_table, dialect, default_db, default_schema
            )
        # sqlglot always wraps the reference in a Table today; fall back to
        # the bare leaf if that ever changes, rather than crashing.
        return _TableName(
            database=table.catalog or default_db,
            db_schema=table.db or default_schema,
            table=_restore_mssql_temp_table_prefix(inner_table, dialect),
            parts=None,
        )

    # Handle Dot expressions (more than 3-part names).
    # Dot is left-associative (a.b.c = Dot(Dot(a,b),c)), so collect right-side
    # identifiers while walking left, then reverse.
    if isinstance(table.this, sqlglot.exp.Dot):
        all_parts_exp: List[sqlglot.exp.Expression] = []
        exp: sqlglot.exp.Expression = table.this
        while isinstance(exp, sqlglot.exp.Dot):
            all_parts_exp.append(exp.expression)
            exp = exp.this
        all_parts_exp.append(exp)
        all_parts_exp.reverse()
        # Only the rightmost part (the actual table name) can be a temp table.
        parts = [p.name for p in all_parts_exp[:-1]] + [
            _restore_mssql_temp_table_prefix(all_parts_exp[-1], dialect)
        ]
        table_name = ".".join(parts)
    elif dialect is not None and is_dialect_instance(dialect, ["mssql"]):
        table_name = _restore_mssql_temp_table_prefix(table.this, dialect)
    else:
        # Table.name is "" for a table function, which callers skip.
        table_name = table.name

    # Extract parts tuple for multi-part table names (for schema resolver compatibility)
    parts_tuple = tuple(p.name for p in table.parts) if table.parts else None

    return _TableName(
        database=table.catalog or default_db,
        db_schema=table.db or default_schema,
        table=table_name,
        parts=parts_tuple,
    )


Urn = str

SQL_PARSE_RESULT_CACHE_SIZE = get_sql_parse_cache_size()
_COLUMN_NAME_CACHE_SIZE = 10_000
SQL_LINEAGE_TIMEOUT_ENABLED = get_boolean_env_variable(
    "SQL_LINEAGE_TIMEOUT_ENABLED", True
)
SQL_LINEAGE_TIMEOUT_SECONDS = get_sql_lineage_timeout_seconds()
SQL_PARSER_TRACE = get_boolean_env_variable("DATAHUB_SQL_PARSER_TRACE", False)


def _qualify(
    expression: sqlglot.exp.Expr,
    schema: Schema,
    dialect: DialectType = None,
    db: Optional[str] = None,
    catalog: Optional[str] = None,
    isolate_tables: bool = False,
    qualify_columns: bool = True,
    allow_partial_qualification: bool = False,
    validate_qualify_columns: bool = True,
    quote_identifiers: bool = True,
    identify: bool = True,
    sql: Optional[str] = None,
) -> sqlglot.exp.Expr:
    # Like _pushdown_projections, every kwarg optimize() hands to qualify must be
    # named here or it gets dropped.
    qualified = sqlglot.optimizer.qualify.qualify(
        expression,
        dialect=dialect,
        db=db,
        catalog=catalog,
        schema=schema,
        isolate_tables=isolate_tables,
        qualify_columns=qualify_columns,
        allow_partial_qualification=allow_partial_qualification,
        # Validated below, once the inferred columns are qualified too.
        validate_qualify_columns=False,
        quote_identifiers=quote_identifiers,
        identify=identify,
        sql=sql,
    )
    if qualify_columns:
        qualified = infer_single_source_columns(qualified, schema)
    if validate_qualify_columns:
        sqlglot.optimizer.qualify_columns.validate_qualify_columns(qualified, sql=sql)
    return qualified


@dataclasses.dataclass
class _OptimizerStats:
    used_legacy_pushdown_projections: bool = False


# The message upstream's projection_reachability raises for a star it can't expand.
_UNEXPANDABLE_STAR_ERROR = "requires star-free selections"


def _pushdown_projections(
    expression: sqlglot.exp.Expr,
    schema: Optional[Schema] = None,
    dialect: DialectType = None,
    datahub_optimizer_stats: Optional[_OptimizerStats] = None,
) -> sqlglot.exp.Expr:
    # sqlglot's optimize() passes a rule only the kwargs its signature names, so
    # schema, dialect and the stats must stay explicit parameters to reach us.
    journal: sqlglot.optimizer.journal.Journal = []
    try:
        return sqlglot.optimizer.optimizer.pushdown_projections(
            expression, journal=journal
        )
    except sqlglot.errors.OptimizeError as e:
        # Upstream raises on stars it can't expand, which is the normal case for
        # tables we have no schema for. See _legacy_pushdown_projections. Any other
        # optimizer error is not ours to paper over, so let it propagate.
        if _UNEXPANDABLE_STAR_ERROR not in str(e):
            raise
        # Upstream checks for stars before pruning anything, but don't rely on it:
        # the fallback must see the tree exactly as qualify left it.
        sqlglot.optimizer.journal.revert(journal)
        logger.debug("Falling back to the sqlglot 30.20 pushdown_projections: %s", e)
        if datahub_optimizer_stats is not None:
            datahub_optimizer_stats.used_legacy_pushdown_projections = True
        return legacy_pushdown_projections(expression, schema=schema, dialect=dialect)


# These rules are a subset of the rules in sqlglot.optimizer.optimizer.RULES.
# If there's a change in their rules, we probably need to re-evaluate our list as well.
assert len(sqlglot.optimizer.optimizer.RULES) == 14

_OPTIMIZE_RULES = (
    _qualify,
    # We need to enable this in order for annotate types to work.
    _pushdown_projections,
    # sqlglot.optimizer.optimizer.normalize,  # causes perf issues
    sqlglot.optimizer.optimizer.unnest_subqueries,
    # sqlglot.optimizer.optimizer.pushdown_predicates,  # causes perf issues
    # sqlglot.optimizer.optimizer.optimize_joins,
    # sqlglot.optimizer.optimizer.eliminate_subqueries,
    # sqlglot.optimizer.optimizer.merge_subqueries,
    # sqlglot.optimizer.optimizer.eliminate_joins,
    # sqlglot.optimizer.optimizer.eliminate_ctes,
    sqlglot.optimizer.optimizer.quote_identifiers,
    # These three are run separately or not run at all.
    # sqlglot.optimizer.optimizer.annotate_types,
    # sqlglot.optimizer.canonicalize.canonicalize,
    # sqlglot.optimizer.simplify.simplify,
)

_DEBUG_TYPE_ANNOTATIONS = False

# sqlglot names unaliased projections `_col_<N>`. Since 30.13 the name follows the
# dialect's identifier case, so Snowflake produces `_COL_<N>`.
_SQLGLOT_SYNTHETIC_COLUMN_RE = re.compile(r"_col_\d+", re.IGNORECASE)

# qualify rewrites NATURAL JOIN to an explicit ON and drops the NATURAL method, so we
# mark those joins beforehand to keep reporting their join type.
_NATURAL_JOIN_META_KEY = "datahub_natural_join"


class _ColumnRef(_FrozenModel):
    table: _TableName
    column: str


class ColumnRef(_FrozenModel):
    table: Urn
    column: str


class _DownstreamColumnRef(_ParserBaseModel):
    table: Optional[_TableName] = None
    column: str
    column_type: Optional[sqlglot.exp.DataType] = None


class DownstreamColumnRef(_ParserBaseModel):
    """
    TODO: Instead of implementing custom __hash__ function this class should simply inherit from _FrozenModel.
          What stops us is that `column_type` field of type `SchemaFieldDataTypeClass` is not hashable - it's an
          auto-generated class from .pdl model files. We need generic solution allowing us to either:
          1. Implement hashing for .pdl model objects
          2. Reliably provide pydantic (both v1 and v2) with information to skip particular fields from default
             hash function - with a twist here that _FrozenModel implements its own `__lt__` function - it needs
             to understand that instruction as well.
          Instances of this class needs to be hashable as we store them in a set when processing lineage from queries.
    """

    table: Optional[Urn] = None
    column: str
    column_type: Optional[SchemaFieldDataTypeClass] = None
    native_column_type: Optional[str] = None

    @field_validator("column_type", mode="before")
    @classmethod
    def _load_column_type(
        cls, v: Optional[Union[dict, SchemaFieldDataTypeClass]]
    ) -> Optional[SchemaFieldDataTypeClass]:
        if v is None:
            return None
        if isinstance(v, SchemaFieldDataTypeClass):
            return v
        return SchemaFieldDataTypeClass.from_obj(v)

    @field_serializer("column_type", when_used="json")
    def _serialize_column_type(
        self, value: Optional[SchemaFieldDataTypeClass]
    ) -> Optional[dict]:
        """Pydantic v2 replacement for json_encoders={SchemaFieldDataTypeClass: lambda v: v.to_obj()} in _ParserBaseModel"""
        if value is None:
            return None
        return value.to_obj()

    def __hash__(self) -> int:
        return hash((self.table, self.column, self.native_column_type))


class ColumnTransformation(_FrozenModel):
    is_direct_copy: bool
    column_logic: str


class _ColumnLineageInfo(_ParserBaseModel):
    downstream: _DownstreamColumnRef
    upstreams: List[_ColumnRef]

    logic: Optional[ColumnTransformation] = None


def column_refs_to_schema_field_urns(refs: Iterable[ColumnRef]) -> List[str]:
    # A ColumnRef can carry an empty column when upstream resolution couldn't
    # cleanly identify a column (see _translate_internal_column_lineage), so we
    # filter those out here rather than build an invalid schemaField URN.
    return [make_schema_field_urn(ref.table, ref.column) for ref in refs if ref.column]


class ColumnLineageInfo(_ParserBaseModel):
    """
    TODO: Instead of implementing custom __hash__ function this class should simply inherit from _FrozenModel.
          To achieve this, we need to change `upstreams` to `Tuple[ColumnRef, ...]` - along with many code lines
          depending on it.
          Instances of this class needs to be hashable as we store them in a set when processing lineage from queries.
    """

    downstream: DownstreamColumnRef
    upstreams: List[ColumnRef]

    logic: Optional[ColumnTransformation] = pydantic.Field(default=None)

    def __hash__(self) -> int:
        return hash((self.downstream, tuple(self.upstreams), self.logic))

    def downstream_schema_field_urn(self) -> Optional[str]:
        if not self.downstream.table or not self.downstream.column:
            return None
        return make_schema_field_urn(self.downstream.table, self.downstream.column)

    def upstream_schema_field_urns(self) -> List[str]:
        return column_refs_to_schema_field_urns(self.upstreams)


class _JoinInfo(_ParserBaseModel):
    join_type: str
    left_tables: List[_TableName]
    right_tables: List[_TableName]
    on_clause: Optional[str]
    columns_involved: List[_ColumnRef]


class JoinInfo(_ParserBaseModel):
    join_type: str
    left_tables: List[Urn]
    right_tables: List[Urn]
    on_clause: Optional[str]
    columns_involved: List[ColumnRef]


class SqlParsingDebugInfo(_ParserBaseModel):
    confidence: float = 0.0

    tables_discovered: int = pydantic.Field(0, exclude=True)
    table_schemas_resolved: int = pydantic.Field(0, exclude=True)

    generalized_statement: Optional[str] = None

    table_error: Optional[Exception] = pydantic.Field(default=None, exclude=True)
    column_error: Optional[Exception] = pydantic.Field(default=None, exclude=True)

    # Whether column lineage needed the vendored sqlglot 30.20 pushdown_projections
    # rule. Tracked so we know when _legacy_pushdown_projections can be deleted.
    used_legacy_pushdown_projections: bool = pydantic.Field(False, exclude=True)

    # Fallback parser statistics (for stored procedures)
    num_statements_parsed: Optional[int] = pydantic.Field(default=None, exclude=True)
    num_statements_failed: Optional[int] = pydantic.Field(default=None, exclude=True)

    @property
    def error(self) -> Optional[Exception]:
        return self.table_error or self.column_error

    @field_validator("table_error", "column_error", mode="before")
    @classmethod
    def remove_variables_from_error(cls, v: Optional[Exception]) -> Optional[Exception]:
        if v and v.__traceback__:
            # Remove local variables from the traceback to avoid memory leaks.
            # See https://docs.python.org/3/library/traceback.html#traceback.clear_frames
            # and https://docs.python.org/3/reference/datamodel.html#frame.clear
            traceback.clear_frames(v.__traceback__)

        return v


class SqlParsingResult(_ParserBaseModel):
    query_type: QueryType = QueryType.UNKNOWN
    query_type_props: QueryTypeProps = {}
    query_fingerprint: Optional[str] = None

    in_tables: List[Urn]
    out_tables: List[Urn]

    column_lineage: Optional[List[ColumnLineageInfo]] = None
    joins: Optional[List[JoinInfo]] = None

    # TODO include formatted original sql logic
    # TODO include list of referenced columns

    debug_info: SqlParsingDebugInfo = pydantic.Field(
        default_factory=lambda: SqlParsingDebugInfo()
    )

    @classmethod
    def make_from_error(cls, error: Exception) -> "SqlParsingResult":
        return cls(
            in_tables=[],
            out_tables=[],
            debug_info=SqlParsingDebugInfo(
                table_error=error,
            ),
        )


def _extract_table_names(
    iterable: Iterable[sqlglot.exp.Table],
    dialect: sqlglot.Dialect,
) -> OrderedSet[_TableName]:
    result: OrderedSet[_TableName] = OrderedSet()
    for table in iterable:
        try:
            name = _table_name_from_sqlglot_table(table, dialect)
        except SqlUnderstandingError as e:
            # One unresolvable table ref must not drop the whole statement's lineage.
            logger.debug(f"Skipping unresolvable table reference: {e}")
            continue
        # e.g. table functions like mysql() or generate_series(). Without a table
        # name there is no valid dataset URN to build.
        if not name.table:
            logger.debug(
                f"Skipping table reference with no name: {table.sql(dialect=dialect)}"
            )
            continue
        result.add(name)
    return result


# ==============================================================================
# ClickHouse-specific helpers
# ==============================================================================
# ClickHouse has unique SQL features that require special handling:
# 1. Dictionary functions (dictGet, etc.) - first arg is a dict name backed by a table
# 2. Materialized views with TO clause - output goes to target table, not the view
# 3. ARRAY JOIN pseudo-tables - may create unresolvable table references


# Built-in functions whose first argument is a dictionary name
# (https://clickhouse.com/docs/en/sql-reference/functions/ext-dict-functions).
# Union of ClickHouse 25.3 and 26.9:
# SELECT lower(name) FROM system.functions WHERE name ILIKE 'dict%' AND origin = 'System'
_CLICKHOUSE_DICTIONARY_FUNCTIONS = frozenset(
    {
        "dictget",
        "dictgetall",
        "dictgetchildren",
        "dictgetdate",
        "dictgetdateordefault",
        "dictgetdatetime",
        "dictgetdatetimeordefault",
        "dictgetdescendants",
        "dictgetfloat32",
        "dictgetfloat32ordefault",
        "dictgetfloat64",
        "dictgetfloat64ordefault",
        "dictgethierarchy",
        "dictgetint16",
        "dictgetint16ordefault",
        "dictgetint32",
        "dictgetint32ordefault",
        "dictgetint64",
        "dictgetint64ordefault",
        "dictgetint8",
        "dictgetint8ordefault",
        "dictgetipv4",
        "dictgetipv4ordefault",
        "dictgetipv6",
        "dictgetipv6ordefault",
        "dictgetkeys",
        "dictgetordefault",
        "dictgetornull",
        "dictgetroot",
        "dictgetstring",
        "dictgetstringordefault",
        "dictgetuint16",
        "dictgetuint16ordefault",
        "dictgetuint32",
        "dictgetuint32ordefault",
        "dictgetuint64",
        "dictgetuint64ordefault",
        "dictgetuint8",
        "dictgetuint8ordefault",
        "dictgetuuid",
        "dictgetuuidordefault",
        "dicthas",
        "dictisin",
    }
)


def _clickhouse_table_name_from_arg(
    arg: sqlglot.exp.Expression, function_name: str
) -> Optional[_TableName]:
    if isinstance(arg, sqlglot.exp.Column):
        if arg.db:
            # ClickHouse has no catalog level; mirror the literal branch below.
            logger.warning(f"Unexpected {function_name} table name: {arg.sql()}")
            return None
        return _TableName(
            database=None,
            db_schema=arg.table if arg.table else None,
            table=arg.name,
        )

    if isinstance(arg, sqlglot.exp.Literal) and arg.is_string:
        name = arg.this
    else:
        logger.debug(f"Unexpected {function_name} first argument type: {type(arg)}")
        return None

    parts = [part for part in name.split(".") if part]
    if len(parts) == 2:
        return _TableName(database=None, db_schema=parts[0], table=parts[1])
    if len(parts) == 1:
        return _TableName(database=None, db_schema=None, table=parts[0])

    logger.warning(
        f"Unexpected {function_name} table name with {len(parts)} parts: {name}"
    )
    return None


def _clickhouse_extract_dictionary_tables(
    statement: sqlglot.exp.Expression,
    dialect: sqlglot.Dialect,
) -> OrderedSet[_TableName]:
    """Extract dictionaries referenced by ClickHouse dictionary functions.

    Function arguments are Column or Literal nodes rather than Table nodes.

    TODO: CLL currently points to dict_name as a column; should point to
    dict_name.attr_name. Needs post-processor to extract attr_name from second
    argument and map to table.column.
    """
    if not is_dialect_instance(dialect, "clickhouse"):
        return OrderedSet()

    result: OrderedSet[_TableName] = OrderedSet()
    for func in statement.find_all(sqlglot.exp.Anonymous):
        function_name = func.name.lower()
        if (
            function_name not in _CLICKHOUSE_DICTIONARY_FUNCTIONS
            or not func.expressions
        ):
            continue

        table_name = _clickhouse_table_name_from_arg(func.expressions[0], function_name)
        if table_name is not None:
            result.add(table_name)

    if result:
        logger.debug(f"Extracted ClickHouse dictionary references: {result}")
    return result


def _clickhouse_bare_dictionary_tables(
    statement: sqlglot.exp.Expression,
    dialect: sqlglot.Dialect,
) -> Set[_TableName]:
    """Dictionary names without a database part, which may refer to global XML dictionaries."""
    return {
        table
        for table in _clickhouse_extract_dictionary_tables(statement, dialect)
        if table.db_schema is None
    }


def _resolve_clickhouse_bare_dictionary_table(
    schema_resolver: SchemaResolverInterface,
    table: _TableName,
    qualified_table: _TableName,
    qualified_urn: str,
    qualified_schema_info: Optional[SchemaInfo],
    bare_dictionary_tables: Set[_TableName],
) -> Tuple[str, Optional[SchemaInfo]]:
    # ClickHouse checks global (XML) dictionaries before the current database.
    # resolve_table also matches case-folded names, so require an exact-case
    # global match before overriding a current-database hit.
    if table in bare_dictionary_tables and table != qualified_table:
        global_urn, global_schema_info = schema_resolver.resolve_table(table)
        if global_schema_info is not None and (
            qualified_schema_info is None
            or DatasetUrn.from_string(global_urn).name.split(".")[-1] == table.table
        ):
            return global_urn, global_schema_info
    return qualified_urn, qualified_schema_info


def clickhouse_extract_to_tables(
    statement: sqlglot.exp.Expression,
    dialect: sqlglot.Dialect,
) -> OrderedSet[_TableName]:
    """Extract TO tables from ClickHouse CREATE MATERIALIZED VIEW ... TO statements.

    In ClickHouse, materialized views can write to a separate target table:
        CREATE MATERIALIZED VIEW mv_name TO target_table AS SELECT ...

    The actual output is target_table, not mv_name. This function extracts
    the TO tables so they can be used as the output instead of the view name.
    """
    if not is_dialect_instance(dialect, "clickhouse"):
        return OrderedSet()

    return _extract_table_names(
        (
            to_prop.this
            for to_prop in statement.find_all(sqlglot.exp.ToTableProperty)
            if isinstance(to_prop.this, sqlglot.exp.Table)
        ),
        dialect,
    )


def _is_clickhouse_non_input(
    table: sqlglot.exp.Table,
    dialect: sqlglot.Dialect,
    has_to_table: bool,
) -> bool:
    """Check if a table should be excluded from input tables for ClickHouse.

    Excludes:
    - TO table references (they are outputs, not inputs)
    - Materialized view name when TO table exists (not an input)

    Returns False for non-ClickHouse dialects (no filtering applied).
    """
    if not is_dialect_instance(dialect, "clickhouse"):
        return False

    return isinstance(table.parent, sqlglot.exp.ToTableProperty) or (
        has_to_table and isinstance(table.parent, sqlglot.exp.Schema)
    )


def _clickhouse_filter_column_lineage(
    column_lineage: List[_ColumnLineageInfo],
    table_name_urn_mapping: Dict["_TableName", str],
) -> List[_ColumnLineageInfo]:
    """Filter column lineage to remove entries with unresolvable tables.

    ClickHouse ARRAY JOIN and other constructs can create pseudo-table references
    that don't exist in the table mapping. This filters those out to prevent
    KeyError during translation.
    """
    filtered = []
    dropped_downstream = 0
    dropped_upstream = 0

    for col_lineage in column_lineage:
        # Skip if downstream table is unresolvable
        if (
            col_lineage.downstream.table
            and col_lineage.downstream.table not in table_name_urn_mapping
        ):
            dropped_downstream += 1
            continue

        # Keep only resolvable upstreams
        resolved_upstreams = [
            upstream
            for upstream in col_lineage.upstreams
            if upstream.table in table_name_urn_mapping
        ]
        dropped_upstream += len(col_lineage.upstreams) - len(resolved_upstreams)

        filtered.append(
            _ColumnLineageInfo(
                downstream=col_lineage.downstream,
                upstreams=resolved_upstreams,
                logic=col_lineage.logic,
            )
        )

    if dropped_downstream or dropped_upstream:
        logger.debug(
            f"ClickHouse column lineage filter: kept {len(filtered)}/{len(column_lineage)} entries, "
            f"dropped {dropped_downstream} unresolvable downstreams, {dropped_upstream} unresolvable upstreams"
        )

    return filtered


# ==============================================================================
# End ClickHouse-specific helpers
# ==============================================================================


def _build_tsql_update_alias_map(
    statement: sqlglot.exp.Expression,
) -> Dict[str, sqlglot.exp.Table]:
    """Build alias → table mapping for TSQL UPDATE/DELETE statements.

    TSQL allows "UPDATE alias FROM table alias" and "DELETE alias FROM table alias"
    syntax where the target is just the alias, not the real table name. This function
    builds a mapping from alias names to their corresponding real tables.

    Only looks at immediate tables, not tables inside subqueries (which have their
    own scope for alias resolution).

    Note: We only track aliases that differ from table names. sqlglot's qualify()
    normalizes "FROM orders" to "FROM orders AS orders", so filtering same-name
    aliases preserves legitimate table references in subqueries.

    Example:
        UPDATE dst SET col1 = 1 FROM dbo.target_table dst
        → alias_map = {"dst": Table(dbo.target_table)}

        DELETE dst FROM dbo.target_table dst WHERE ...
        → alias_map = {"dst": Table(dbo.target_table)}

    Args:
        statement: The UPDATE or DELETE statement to analyze

    Returns:
        Dict mapping lowercase alias names to their Table expressions
    """
    alias_map: Dict[str, sqlglot.exp.Table] = {}

    def _add_table_if_aliased(table: sqlglot.exp.Table) -> None:
        # Track aliases that differ from table names (e.g., "target_table AS dst").
        # sqlglot's qualify() normalizes "FROM orders" to "FROM orders AS orders",
        # so we skip same-name aliases to preserve legitimate table references.
        if table.alias and table.alias.lower() != table.name.lower():
            alias_map[table.alias.lower()] = table

    # For DELETE, the aliased table is in statement.this directly
    # (e.g., DELETE dst FROM target_table dst → statement.this = target_table AS dst)
    if isinstance(statement, sqlglot.exp.Delete):
        if isinstance(statement.this, sqlglot.exp.Table):
            _add_table_if_aliased(statement.this)
        return alias_map

    # For UPDATE, check the FROM clause and JOINs
    # 1. Check the FROM clause (immediate table only, not subqueries)
    from_clause = statement.find(sqlglot.exp.From)
    if from_clause and isinstance(from_clause.this, sqlglot.exp.Table):
        _add_table_if_aliased(from_clause.this)

    # 2. Check JOINs (immediate tables only, skip subqueries)
    for join in statement.args.get("joins", []):
        if isinstance(join.this, sqlglot.exp.Table):
            _add_table_if_aliased(join.this)

    return alias_map


def _resolve_tsql_update_alias(
    table: sqlglot.exp.Table,
    alias_map: Dict[str, sqlglot.exp.Table],
) -> sqlglot.exp.Table:
    """Resolve TSQL UPDATE target alias to the real table.

    If the table name matches a known alias from the FROM clause,
    return the real table instead.

    Alias matching is case-insensitive, which aligns with TSQL's default
    behavior where identifiers are case-insensitive.

    Args:
        table: The table expression from UPDATE clause (might be an alias)
        alias_map: Mapping from alias names to real tables

    Returns:
        The resolved real table, or the original table if no resolution needed
    """
    # Check if the table name matches a known alias
    real_table = alias_map.get(table.name.lower())
    if real_table is not None:
        return real_table
    return table


def _copy_input_tables(statement: sqlglot.exp.Copy) -> Iterator[sqlglot.exp.Table]:
    # Copy.args["params"] can hold unquoted FILE_FORMAT=(FORMAT_NAME=db.s.ff) as a
    # Table under Property; that is a format object, not an upstream. The source
    # list is Copy.args["files"]. Unloads (COPY … TO, COPY INTO `stg/out` FROM t)
    # keep the exported table on Copy.this, which files does not contain.
    for file_expr in statement.args.get("files") or []:
        yield from file_expr.find_all(sqlglot.exp.Table)
    if is_copy_load(statement):
        return
    target = statement.this
    if isinstance(target, sqlglot.exp.Table):
        yield target
    elif isinstance(target, sqlglot.exp.Schema) and isinstance(
        target.this, sqlglot.exp.Table
    ):
        yield target.this
    else:
        yield from target.find_all(sqlglot.exp.Table)


def _table_level_lineage(
    statement: sqlglot.exp.Expression, dialect: sqlglot.Dialect
) -> Tuple[AbstractSet[_TableName], AbstractSet[_TableName]]:
    # TSQL-specific: Build alias → table mapping for UPDATE/DELETE statements.
    # TSQL syntax "UPDATE dst FROM target_table dst" places only the alias in the
    # UPDATE clause. Without resolution, lineage would show "dst" as the output
    # table instead of "target_table", breaking downstream lineage tracking.
    tsql_alias_map: Dict[str, sqlglot.exp.Table] = {}
    if is_dialect_instance(dialect, "tsql") and isinstance(
        statement, (sqlglot.exp.Update, sqlglot.exp.Delete)
    ):
        tsql_alias_map = _build_tsql_update_alias_map(statement)

    def _maybe_resolve_tsql_alias(
        expr: sqlglot.exp.Expr,
    ) -> sqlglot.exp.Table:
        """Resolve TSQL UPDATE/DELETE alias if applicable."""
        table = expr.this
        if (
            tsql_alias_map
            and isinstance(expr, sqlglot.exp.Update)
            and isinstance(table, sqlglot.exp.Table)
        ):
            return _resolve_tsql_update_alias(table, tsql_alias_map)
        return table

    if is_schema_or_index_ddl(statement):
        return OrderedSet(), OrderedSet()

    # Generate table-level lineage.
    # ClickHouse: Extract TO tables from materialized view definitions (empty for other dialects)
    clickhouse_to_tables = clickhouse_extract_to_tables(statement, dialect)

    modified = (
        _extract_table_names(
            (
                _maybe_resolve_tsql_alias(expr)
                for expr in statement.find_all(
                    sqlglot.exp.Create,
                    sqlglot.exp.Insert,
                    sqlglot.exp.Update,
                    sqlglot.exp.Delete,
                    sqlglot.exp.Merge,
                    sqlglot.exp.Alter,
                )
                # In some cases like "MERGE ... then INSERT (col1, col2) VALUES (col1, col2)",
                # the `this` on the INSERT part isn't a table.
                if isinstance(expr.this, sqlglot.exp.Table)
            ),
            dialect,
        )
        | _extract_table_names(
            # For statements that include a column list, like
            # CREATE DDL statements and `INSERT INTO table (col1, col2) SELECT ...`
            # the table name is nested inside a Schema object.
            # ClickHouse: Skip view name when TO table exists (use TO table instead).
            (
                expr.this.this
                for expr in statement.find_all(
                    sqlglot.exp.Create,
                    sqlglot.exp.Insert,
                )
                if isinstance(expr.this, sqlglot.exp.Schema)
                and isinstance(expr.this.this, sqlglot.exp.Table)
                and not clickhouse_to_tables
            ),
            dialect,
        )
        | clickhouse_to_tables
        | _extract_table_names(
            # For drop statements, we only want it if a table/view is being dropped.
            # Other "kinds" will not have table.name populated.
            (
                table
                for table in (
                    (statement.args.get("tables") or [])
                    if isinstance(statement, sqlglot.exp.Drop)
                    else []
                )
                if isinstance(table, sqlglot.exp.Table) and table.this and table.name
            ),
            dialect,
        )
        | _extract_table_names(
            (
                target
                for target in [get_copy_load_target(statement)]
                if target is not None
            ),
            dialect,
        )
        | _extract_table_names(
            (
                expr
                for expr in (
                    statement.expressions
                    if isinstance(statement, sqlglot.exp.TruncateTable)
                    else []
                )
                if isinstance(expr, sqlglot.exp.Table)
            ),
            dialect,
        )
    )

    input_table_nodes: Iterable[sqlglot.exp.Table]
    if isinstance(statement, sqlglot.exp.Copy):
        input_table_nodes = _copy_input_tables(statement)
    else:
        input_table_nodes = statement.find_all(sqlglot.exp.Table)

    tables = (
        (
            _extract_table_names(
                (
                    table
                    for table in input_table_nodes
                    # A DROP reads nothing, including the table that `DROP INDEX ix
                    # ON t` names, which 30.22 nests under an OnProperty.
                    # TRUNCATE is a write of its targets (like DELETE), not a read.
                    if not isinstance(
                        statement,
                        (
                            sqlglot.exp.Drop,
                            sqlglot.exp.Grant,
                            sqlglot.exp.Revoke,
                            sqlglot.exp.TruncateTable,
                        ),
                    )
                    and not is_snowflake_stage_table(table)
                    and not (
                        isinstance(statement, sqlglot.exp.Copy)
                        and is_copy_source_uri_table(table)
                    )
                    and not _is_clickhouse_non_input(
                        table, dialect, bool(clickhouse_to_tables)
                    )
                ),
                dialect,
            )
            | _clickhouse_extract_dictionary_tables(statement, dialect)
        )
        # ignore references created in this query
        - modified
        # ignore CTEs created in this statement
        - {
            _TableName(database=None, db_schema=None, table=cte.alias_or_name)
            for cte in statement.find_all(sqlglot.exp.CTE)
        }
    )
    # TODO: If a CTAS has "LIMIT 0", it's not really lineage, just copying the schema.

    # TSQL-specific: Remove aliases from input tables to avoid phantom dependencies.
    # In "UPDATE dst FROM target_table dst", sqlglot creates a Table node for "dst"
    # that would otherwise appear as a separate input dataset (e.g., "mydb.dbo.dst").
    if tsql_alias_map:
        tables = {t for t in tables if t.table.lower() not in tsql_alias_map}

    # Update statements implicitly read from the table being updated, so add those back in.
    if isinstance(statement, sqlglot.exp.Update):
        tables = tables | modified

    return tables, modified


# TODO: Once PEP 604 is supported (Python 3.10), we can unify these into a
# single type. See https://peps.python.org/pep-0604/#isinstance-and-issubclass.
_SupportedColumnLineageTypes = Union[
    # Note that Select and Union inherit from Query.
    sqlglot.exp.Query,
    # For actual subqueries, the statement type might also be DerivedTable.
    sqlglot.exp.DerivedTable,
]
_SupportedColumnLineageTypesTuple = (sqlglot.exp.Query, sqlglot.exp.DerivedTable)
# These statement types cannot produce column lineage. Attempting it raises
# UnsupportedStatementTypeError, which callers count as a column-lineage
# failure and inflates parse-failure stats for query-log sources.
_NO_COLUMN_LINEAGE_TYPES = (
    sqlglot.exp.Delete,
    sqlglot.exp.Copy,
    sqlglot.exp.Grant,
    sqlglot.exp.Revoke,
    sqlglot.exp.Drop,
    sqlglot.exp.TruncateTable,
    sqlglot.exp.Alter,
)


class UnsupportedStatementTypeError(TypeError):
    pass


class SqlUnderstandingError(Exception):
    # Usually hit when we need schema info for a given statement but don't have it.
    pass


@dataclasses.dataclass
class _ColumnResolver:
    sqlglot_db_schema: sqlglot.MappingSchema
    table_schema_normalized_mapping: Dict[_TableName, Dict[str, str]]
    use_case_insensitive_cols: bool

    def schema_aware_fuzzy_column_resolve(
        self, table: Optional[_TableName], sqlglot_column: str
    ) -> str:
        default_col_name = (
            sqlglot_column.lower() if self.use_case_insensitive_cols else sqlglot_column
        )
        if table:
            return self.table_schema_normalized_mapping[table].get(
                sqlglot_column, default_col_name
            )
        else:
            return default_col_name

    def is_schema_column(
        self, table: Optional[_TableName], sqlglot_column: str
    ) -> bool:
        return (
            table is not None
            and sqlglot_column in self.table_schema_normalized_mapping.get(table, {})
        )


def _prepare_query_columns(
    statement: sqlglot.exp.Expression,
    dialect: sqlglot.Dialect,
    table_schemas: Dict[_TableName, SchemaInfo],
    default_db: Optional[str],
    default_schema: Optional[str],
    optimizer_stats: Optional[_OptimizerStats] = None,
) -> Tuple[sqlglot.exp.Expression, "_ColumnResolver"]:
    is_create_ddl = is_create_table_ddl(statement)
    if (
        not isinstance(
            statement,
            _SupportedColumnLineageTypesTuple,
        )
        and not is_create_ddl
    ):
        raise UnsupportedStatementTypeError(
            f"Can only generate column-level lineage for select-like inner statements, not {type(statement)}"
        )

    use_case_insensitive_cols = is_dialect_instance(
        dialect, DIALECTS_WITH_CASE_INSENSITIVE_COLS
    )

    sqlglot_db_schema = sqlglot.MappingSchema(
        dialect=dialect,
        # We do our own normalization, so don't let sqlglot do it.
        normalize=False,
    )
    table_schema_normalized_mapping: Dict[_TableName, Dict[str, str]] = defaultdict(
        dict
    )
    for table, table_schema in table_schemas.items():
        normalized_table_schema: SchemaInfo = {}
        for col, col_type in table_schema.items():
            if use_case_insensitive_cols:
                col_normalized = (
                    # This is required to match Sqlglot's behavior.
                    col.upper()
                    if is_dialect_instance(
                        dialect, DIALECTS_WITH_DEFAULT_UPPERCASE_COLS
                    )
                    else col.lower()
                )
            else:
                col_normalized = col

            table_schema_normalized_mapping[table][col_normalized] = col
            normalized_table_schema[col_normalized] = col_type or "UNKNOWN"

        sqlglot_db_schema.add_table(
            _table_name_as_sqlglot_table(table),
            column_mapping=normalized_table_schema,
        )

    if use_case_insensitive_cols:

        def _sqlglot_force_column_normalizer(
            node: sqlglot.exp.Expression,
        ) -> sqlglot.exp.Expression:
            if isinstance(node, sqlglot.exp.Column):
                node.this.set("quoted", False)

            return node

        if SQL_PARSER_TRACE:
            logger.debug(
                "Prior to case normalization sql %s",
                statement.sql(pretty=True, dialect=dialect),
            )
        statement = statement.transform(_sqlglot_force_column_normalizer, copy=False)
        # logger.debug(
        #     "Sql after casing normalization %s",
        #     statement.sql(pretty=True, dialect=dialect),
        # )

    if not is_create_ddl:
        for join in statement.find_all(sqlglot.exp.Join):
            if join.method == "NATURAL":
                join.meta[_NATURAL_JOIN_META_KEY] = True

        # Optimize the statement + qualify column references.
        if logger.getEffectiveLevel() <= logging.DEBUG:
            logger.debug(
                "Prior to column qualification sql %s",
                statement.sql(pretty=True, dialect=dialect),
            )
        try:
            # Second time running qualify, this time with:
            # - the select instead of the full outer statement
            # - schema info
            # - column qualification enabled
            # - running the full pre-type annotation optimizer

            # logger.debug("Schema: %s", sqlglot_db_schema.mapping)
            # optimize() does not call cooperate(), so the surrounding
            # cooperative_timeout cannot stop it. Interrupt on the same deadline.
            with interrupt_on_cooperative_deadline():
                optimized = sqlglot.optimizer.optimizer.optimize(
                    # Skipping the copy is safe because _sqlglot_lineage_inner owns
                    # this tree, but a copy also has no parent. Some rules walk up
                    # past the select, e.g. into the aliased subquery of a MERGE's
                    # USING, so detach it to keep them inside it.
                    statement.pop(),
                    dialect=dialect,
                    schema=sqlglot_db_schema,
                    qualify_columns=True,
                    validate_qualify_columns=False,
                    allow_partial_qualification=True,
                    identify=True,
                    # sqlglot calls the db -> schema -> table hierarchy "catalog", "db", "table".
                    catalog=default_db,
                    db=default_schema,
                    rules=_OPTIMIZE_RULES,
                    copy=False,
                    datahub_optimizer_stats=optimizer_stats,
                )
            if not isinstance(optimized, sqlglot.exp.Expression):
                raise SqlUnderstandingError(
                    f"Expected Expression from optimizer, got {type(optimized)}"
                )
            statement = optimized
        except (sqlglot.errors.OptimizeError, ValueError) as e:
            raise SqlUnderstandingError(
                f"sqlglot failed to map columns to their source tables; likely missing/outdated table schema info: {e}"
            ) from e
        if logger.getEffectiveLevel() <= logging.DEBUG:
            logger.debug(
                "Qualified sql %s", statement.sql(pretty=True, dialect=dialect)
            )

        # Try to figure out the types of the output columns.
        try:
            statement = sqlglot.optimizer.annotate_types.annotate_types(
                statement, schema=sqlglot_db_schema
            )
        except (sqlglot.errors.OptimizeError, sqlglot.errors.ParseError) as e:
            # This is not a fatal error, so we can continue.
            logger.debug("sqlglot failed to annotate or parse types: %s", e)
        if _DEBUG_TYPE_ANNOTATIONS and logger.getEffectiveLevel() <= logging.DEBUG:
            logger.debug(
                "Type annotated sql %s", statement.sql(pretty=True, dialect=dialect)
            )

    return statement, _ColumnResolver(
        sqlglot_db_schema=sqlglot_db_schema,
        table_schema_normalized_mapping=table_schema_normalized_mapping,
        use_case_insensitive_cols=use_case_insensitive_cols,
    )


def _create_table_ddl_cll(
    statement: sqlglot.exp.Expression,
    dialect: sqlglot.Dialect,
    column_resolver: _ColumnResolver,
    output_table: Optional[_TableName],
) -> List[_ColumnLineageInfo]:
    column_lineage: List[_ColumnLineageInfo] = []

    assert output_table is not None, (
        "output_table must be set for create DDL statements"
    )

    create_schema: sqlglot.exp.Schema = statement.this
    sqlglot_columns = create_schema.expressions

    for column_def in sqlglot_columns:
        if not isinstance(column_def, sqlglot.exp.ColumnDef):
            # Ignore things like constraints.
            continue

        output_col = column_resolver.schema_aware_fuzzy_column_resolve(
            output_table, column_def.name
        )
        output_col_type = column_def.args.get("kind")

        column_lineage.append(
            _ColumnLineageInfo(
                downstream=_DownstreamColumnRef(
                    table=output_table,
                    column=output_col,
                    column_type=output_col_type,
                ),
                upstreams=[],
            )
        )

    return column_lineage


def _select_statement_cll(
    statement: _SupportedColumnLineageTypes,
    dialect: sqlglot.Dialect,
    root_scope: sqlglot.optimizer.Scope,
    column_resolver: _ColumnResolver,
    inference_guard: "_LineageInferenceGuard",
    output_table: Optional[_TableName],
    table_name_schema_mapping: Dict[_TableName, SchemaInfo],
    default_db: Optional[str] = None,
    default_schema: Optional[str] = None,
    explicit_synthetic_aliases: AbstractSet[str] = frozenset(),
) -> List[_ColumnLineageInfo]:
    empty_schema = _empty_lineage_schema(dialect)
    # The column logic is rendered once the guard's placeholders are gone.
    pending: List[
        Tuple[_DownstreamColumnRef, List[_ColumnRef], sqlglot.lineage.Node]
    ] = []

    inference_guard.hide_rejected()
    try:
        output_columns = [
            (select_col.alias_or_name, select_col) for select_col in statement.selects
        ]
        logger.debug("output columns: %s", [col[0] for col in output_columns])

        for output_col, _original_col_expression in output_columns:
            cooperate()
            if not output_col or output_col == "*":
                # If schema information is available, the * will be expanded to the actual columns.
                # Otherwise, we can't process it.
                continue

            if is_dialect_instance(dialect, "bigquery") and output_col.lower() in {
                "_partitiontime",
                "_partitiondate",
            }:
                # These are not real columns, just a way to filter by partition.
                # TODO: We should add these columns to the schema info instead.
                # Once that's done, we should actually generate lineage for these
                # if they appear in the output.
                continue

            try:
                # output_col already holds the column's real casing (qualified with
                # normalize=False). sqlglot.lineage would re-normalize the lookup name
                # per dialect (upper for Snowflake, lower for case-insensitive ones),
                # breaking the match and silently dropping lineage for mixed-case
                # columns. case_sensitive marks the identifier so normalization skips
                # it on every dialect and lineage() matches the name verbatim.
                output_col_expr = sqlglot.expressions.column(output_col)
                output_col_expr.this.meta["case_sensitive"] = True
                lineage_node = sqlglot.lineage.lineage(
                    output_col_expr,
                    statement,
                    schema=empty_schema,
                    dialect=dialect,
                    scope=root_scope,
                    trim_selects=False,
                    copy=False,
                )
            except Exception as e:
                logger.warning(
                    f"Failed to compute lineage for column '{output_col}': {e}"
                )
                continue

            # Generate SELECT lineage.
            try:
                direct_raw_col_upstreams = _get_direct_raw_col_upstreams(
                    lineage_node,
                    dialect,
                    default_db,
                    default_schema,
                )
            except Exception as e:
                logger.warning(
                    f"Failed to get upstreams for column '{output_col}': {e}"
                )
                continue

            direct_raw_col_upstreams = OrderedSet(
                inference_guard.corrected_upstreams.get(edge, edge)
                for edge in direct_raw_col_upstreams
            )

            # Fuzzy resolve the output column.
            original_col_expression = lineage_node.expression
            if (
                _SQLGLOT_SYNTHETIC_COLUMN_RE.fullmatch(output_col)
                and output_col.lower() not in explicit_synthetic_aliases
            ):
                # This is the format sqlglot uses for unnamed columns e.g. 'count(id)' -> 'count(id) AS _col_0'
                # This is a bit jank since we're relying on sqlglot internals, but it seems to be
                # the best way to do it.
                output_col = original_col_expression.this.sql(dialect=dialect)

            output_col_in_schema = column_resolver.is_schema_column(
                output_table, output_col
            )
            output_col = column_resolver.schema_aware_fuzzy_column_resolve(
                output_table, output_col
            )

            # Guess the output column type.
            output_col_type = None
            if original_col_expression.type:
                output_col_type = original_col_expression.type

            # Resolve upstream columns - table names should already be qualified from placeholder processing
            direct_resolved_col_upstreams = {
                _ColumnRef(
                    table=edge.table,
                    column=column_resolver.schema_aware_fuzzy_column_resolve(
                        edge.table, edge.column
                    ),
                )
                for edge in direct_raw_col_upstreams
            }

            # Databricks folds the query's columns but preserves the declared casing,
            # so when the output table's schema doesn't name the column (e.g. a bare
            # SELECT, as in a dbt model) it would come out folded. If the upstream
            # columns of the same name (one, or several in a UNION or COALESCE) agree
            # on their casing, the output column takes it; if they disagree it stays
            # folded. Other case-insensitive dialects keep the folded name; Snowflake's,
            # for example, is the lowercase convention its source emits.
            if (
                column_resolver.use_case_insensitive_cols
                and is_dialect_instance(dialect, "databricks")
                and not output_col_in_schema
            ):
                same_named_upstream_cols = {
                    upstream.column
                    for upstream in direct_resolved_col_upstreams
                    if upstream.column.lower() == output_col.lower()
                }
                if len(same_named_upstream_cols) == 1:
                    (output_col,) = same_named_upstream_cols

            if not direct_resolved_col_upstreams:
                logger.debug(f'  "{output_col}" has no upstreams')
            pending.append(
                (
                    _DownstreamColumnRef(
                        table=output_table,
                        column=output_col,
                        column_type=output_col_type,
                    ),
                    sorted(direct_resolved_col_upstreams),
                    lineage_node,
                )
            )

        # TODO: Also extract referenced columns (aka auxiliary / non-SELECT lineage)
    except (sqlglot.errors.OptimizeError, ValueError, IndexError) as e:
        raise SqlUnderstandingError(
            f"sqlglot failed to compute some lineage: {e}"
        ) from e
    finally:
        inference_guard.restore_rejected()

    return [
        _ColumnLineageInfo(
            downstream=downstream,
            upstreams=upstreams,
            logic=_get_column_transformation(lineage_node, dialect),
        )
        for downstream, upstreams, lineage_node in pending
    ]


def _empty_lineage_schema(dialect: sqlglot.Dialect) -> MappingSchema:
    # The columns are already qualified, so lineage() and to_node() need no schema.
    # sqlglot 30.22 made the argument required; an empty one matches the old default.
    return MappingSchema(dialect=dialect)


# Stands in for the qualifier of a column whose lineage() guess we reject, so that
# lineage() and to_node() leave it an unresolved leaf. Only set while they run.
_UNRESOLVED_QUALIFIER = "__datahub_unresolved__"


class _LineageInferenceGuard:
    """Checks the table guesses that sqlglot.lineage makes for unqualified columns.

    Since 30.22, lineage() and to_node() attribute a column that qualification left
    unqualified to the sole named source of its scope, whether or not that source has
    the column, and write the guess into the tree. Up to 30.21 such a column had no
    upstream at all. A guess is kept only when it can be checked:

    - into a table, when the table's known schema has the column (ignoring case) or
      the table has no known schema;
    - into a CTE or subquery, when it projects a column of that name. Otherwise
      lineage() falls back to its whole SELECT, and every column it reads, e.g. in
      WHERE or QUALIFY, would become an upstream.

    Kept guesses are qualified once, up front, quoted like the rest of the statement.
    The rejected ones get a placeholder qualifier only while lineage() or to_node()
    runs, so the tree never renders with it.
    """

    def __init__(
        self,
        root_scope: sqlglot.optimizer.Scope,
        dialect: sqlglot.Dialect,
        column_resolver: _ColumnResolver,
    ) -> None:
        self._rejected: List[sqlglot.exp.Column] = []
        # The inferred upstreams whose column casing the known schema corrects.
        self.corrected_upstreams: Dict[_ColumnRef, _ColumnRef] = {}

        for scope in root_scope.traverse():
            named_sources = [
                (name, source) for name, source in scope.sources.items() if name
            ]
            if len(named_sources) != 1:
                continue
            ((source_name, source),) = named_sources
            # find_all_in_scope, unlike scope.columns, includes pseudocolumns and
            # leaves out a subquery's columns, which lineage() guesses in their own
            # scope.
            columns = [
                column
                for column in find_all_in_scope(scope.expression, sqlglot.exp.Column)
                if not column.table and not may_name_projection_alias(scope, column)
            ]
            if not columns:
                continue

            table: Optional[_TableName] = None
            if isinstance(source, sqlglot.exp.Table):
                try:
                    table = _table_name_from_sqlglot_table(source, dialect)
                except SqlUnderstandingError as e:
                    # e.g. IDENTIFIER($var): the per-column error belongs to the
                    # columns that read it, not to the whole statement.
                    logger.debug("Not inferring columns of %s: %s", source, e)

            for column in columns:
                upstream: Optional[_ColumnRef] = None
                checked: Optional[_ColumnRef] = None
                if isinstance(column, sqlglot.exp.Pseudocolumn):
                    # Supplied by the warehouse, e.g. BigQuery's _TABLE_SUFFIX, so
                    # never a column of the table.
                    keep = False
                elif isinstance(source, sqlglot.optimizer.Scope):
                    keep = (
                        isinstance(source.expression, sqlglot.exp.Query)
                        and column.name in source.expression.named_selects
                    )
                elif table is not None:
                    upstream = _ColumnRef(table=table, column=column.name)
                    checked = _match_known_schema_column(upstream, column_resolver)
                    keep = checked is not None
                else:
                    keep = False

                if not keep:
                    self._rejected.append(column)
                    continue
                column.set("table", source_identifier(scope, source_name))
                if upstream is not None and checked is not None and checked != upstream:
                    self.corrected_upstreams[upstream] = checked

    def hide_rejected(self) -> None:
        """Keep lineage() and to_node() from guessing the rejected columns."""
        for column in self._rejected:
            column.set("table", sqlglot.exp.to_identifier(_UNRESOLVED_QUALIFIER))

    def restore_rejected(self) -> None:
        for column in self._rejected:
            column.set("table", None)

    @contextlib.contextmanager
    def rejected_hidden(self) -> Iterator[None]:
        self.hide_rejected()
        try:
            yield
        finally:
            self.restore_rejected()


def _match_known_schema_column(
    upstream: _ColumnRef, column_resolver: _ColumnResolver
) -> Optional[_ColumnRef]:
    # Qualification leaves a column unqualified when the known schema doesn't have it,
    # often only because the casing differs, e.g. a folded `columna` against a
    # declared `columnA`. Taking lineage()'s inferred upstream as-is would emit a
    # schemaField that doesn't exist, so it must match the known schema, ignoring case.
    known_columns = column_resolver.table_schema_normalized_mapping.get(upstream.table)
    if not known_columns or upstream.column in known_columns:
        return upstream

    matches = [col for col in known_columns if col.lower() == upstream.column.lower()]
    if len(matches) != 1:
        logger.debug(
            "Dropping upstream %s.%s: not in the table's known schema",
            upstream.table,
            upstream.column,
        )
        return None
    return _ColumnRef(table=upstream.table, column=matches[0])


class _ColumnLineageWithDebugInfo(_ParserBaseModel):
    column_lineage: List[_ColumnLineageInfo]
    joins: Optional[List[_JoinInfo]] = None

    select_statement: Optional[sqlglot.exp.Expression] = None
    # TODO: Add column exceptions here.


def _get_insert_column_list(
    statement: sqlglot.exp.Expression,
) -> Optional[List[sqlglot.exp.Identifier]]:
    if not (
        isinstance(statement, sqlglot.exp.Insert)
        and isinstance(statement.this, sqlglot.exp.Schema)
        and statement.this.expressions
    ):
        return None
    identifiers = [
        col.this if isinstance(col, sqlglot.exp.Column) else col
        for col in statement.this.expressions
    ]
    if not all(isinstance(ident, sqlglot.exp.Identifier) for ident in identifiers):
        return None
    return identifiers


def _alias_projections_to_insert_columns(
    select_statement: sqlglot.exp.Query,
    insert_columns: List[sqlglot.exp.Identifier],
    dialect: sqlglot.Dialect,
    column_resolver: _ColumnResolver,
) -> Optional[List[str]]:
    """Rename the i-th projection to the i-th INSERT target column.

    An INSERT column list binds by position, not by the SELECT's output names. This
    runs after qualification so a `SELECT *` is already expanded when its schema is
    known. When the counts differ or a star is left unexpanded the positions can't be
    matched, so the projections are left as they are.
    """
    projections = select_statement.selects
    # is_star covers a bare `*` and a qualified `t.*`, whatever name sqlglot gives it.
    if len(projections) != len(insert_columns) or any(
        projection.is_star for projection in projections
    ):
        logger.debug(
            "Not mapping INSERT column list positionally: %d target columns, "
            "projections %s",
            len(insert_columns),
            [projection.alias_or_name for projection in projections],
        )
        return None

    target_names = []
    for projection, insert_column in zip(projections, insert_columns, strict=True):
        # Normalize the target name the way qualification normalized the projections,
        # so it resolves against the target table's schema like a SELECT alias would.
        insert_column = insert_column.copy()
        if column_resolver.use_case_insensitive_cols:
            insert_column.set("quoted", False)
        target_name = normalize_identifiers(insert_column, dialect=dialect).name
        target_names.append(target_name)

        alias = sqlglot.exp.to_identifier(target_name, quoted=True)
        if isinstance(projection, sqlglot.exp.Alias):
            projection.set("alias", alias)
        else:
            aliased = sqlglot.exp.Alias(this=projection.copy(), alias=alias)
            aliased.type = projection.type
            projection.replace(aliased)
    return target_names


def _column_level_lineage(
    statement: sqlglot.exp.Expression,
    dialect: sqlglot.Dialect,
    downstream_table: Optional[_TableName],
    table_name_schema_mapping: Dict[_TableName, SchemaInfo],
    default_db: Optional[str],
    default_schema: Optional[str],
    optimizer_stats: Optional[_OptimizerStats] = None,
) -> _ColumnLineageWithDebugInfo:
    # Simplify the input statement for column-level lineage generation.
    try:
        select_statement = _try_extract_select(statement)
    except Exception as e:
        raise SqlUnderstandingError(
            f"Failed to extract select from statement: {e}"
        ) from e

    try:
        assert select_statement is not None
        # Qualification aliases every projection, so a user-written `_col_<N>` alias
        # can only be told apart from a generated one beforehand.
        explicit_synthetic_aliases = (
            {
                projection.alias.lower()
                for projection in select_statement.selects
                if isinstance(projection, sqlglot.exp.Alias)
                and _SQLGLOT_SYNTHETIC_COLUMN_RE.fullmatch(projection.alias)
            }
            if isinstance(select_statement, sqlglot.exp.Query)
            else set()
        )
        (select_statement, column_resolver) = _prepare_query_columns(
            select_statement,
            dialect=dialect,
            table_schemas=table_name_schema_mapping,
            default_db=default_db,
            default_schema=default_schema,
            optimizer_stats=optimizer_stats,
        )
    except UnsupportedStatementTypeError as e:
        # Inject details about the outer statement type too.
        e.args = (f"{e.args[0]} (outer statement type: {type(statement)})",)
        logger.debug(e)
        raise e

    # Handle the create table DDL case separately.
    if is_create_table_ddl(select_statement):
        column_lineage = _create_table_ddl_cll(
            select_statement,
            dialect=dialect,
            column_resolver=column_resolver,
            output_table=downstream_table,
        )
        return _ColumnLineageWithDebugInfo(
            column_lineage=column_lineage,
            select_statement=select_statement,
        )

    # Handle VALUES expressions separately - they have no upstream tables and no column lineage
    if isinstance(select_statement, sqlglot.exp.Values):
        return _ColumnLineageWithDebugInfo(
            column_lineage=[],
            select_statement=select_statement,
        )

    assert isinstance(select_statement, _SupportedColumnLineageTypesTuple)
    insert_columns = _get_insert_column_list(statement)
    if insert_columns and isinstance(select_statement, sqlglot.exp.Query):
        target_names = _alias_projections_to_insert_columns(
            select_statement,
            insert_columns,
            dialect=dialect,
            column_resolver=column_resolver,
        )
        if target_names:
            explicit_synthetic_aliases |= {name.lower() for name in target_names}

    try:
        root_scope = sqlglot.optimizer.build_scope(select_statement)
        if root_scope is None:
            raise SqlUnderstandingError(
                f"Failed to build scope for statement - scope was empty: {statement}"
            )
    except (sqlglot.errors.OptimizeError, ValueError, IndexError) as e:
        raise SqlUnderstandingError(
            f"sqlglot failed to preprocess statement: {e}"
        ) from e

    # Must run before lineage() or to_node(), which guess in place.
    inference_guard = _LineageInferenceGuard(root_scope, dialect, column_resolver)

    # Generate column-level lineage.
    column_lineage = _select_statement_cll(
        select_statement,
        dialect=dialect,
        root_scope=root_scope,
        column_resolver=column_resolver,
        inference_guard=inference_guard,
        output_table=downstream_table,
        table_name_schema_mapping=table_name_schema_mapping,
        default_db=default_db,
        default_schema=default_schema,
        explicit_synthetic_aliases=explicit_synthetic_aliases,
    )

    joins: Optional[List[_JoinInfo]] = None
    if not get_sql_agg_skip_joins():
        try:
            joins = _list_joins(
                dialect=dialect,
                root_scope=root_scope,
                column_resolver=column_resolver,
                inference_guard=inference_guard,
            )
            if logger.getEffectiveLevel() <= logging.DEBUG:
                logger.debug("Joins: %s", joins)
        except Exception as e:
            # This is a non-fatal error, so we can continue.
            logger.debug("Failed to list joins: %s", e)

    return _ColumnLineageWithDebugInfo(
        column_lineage=column_lineage,
        joins=joins,
        select_statement=select_statement,
    )


def _parent_leaf_subfields(
    parent: sqlglot.lineage.Node,
) -> Dict[str, OrderedSet[str]]:
    """Map each leaf name to the struct-field accesses (`col.a.b`) that to_node
    dropped, recovered by rescanning the parent's select expression.

    Built once per parent (many leaves share one) to avoid a per-leaf rescan that is
    quadratic on wide selects. One base column with several subfields (e.g.
    LEAST(c.a, c.b)) collapses to a single leaf, so we keep all its subfields; ""
    means no subfield.
    """
    subfields_by_leaf: Dict[str, OrderedSet[str]] = {}
    for column in find_all_in_scope(parent.expression, sqlglot.exp.Column):
        parts = []
        field: sqlglot.exp.Expression = column
        while isinstance(field.parent, sqlglot.exp.Dot):
            field = field.parent
            parts.append(field.name)
        subfields_by_leaf.setdefault(column.sql(comments=False), OrderedSet()).add(
            ".".join(parts)
        )
    return subfields_by_leaf


@functools.lru_cache(maxsize=_COLUMN_NAME_CACHE_SIZE)
def _column_name_from_node_name(node_name: str) -> str:
    # Sqlglot names lineage nodes by calling .sql(), so we have to do the inverse.
    # sqlglot renders them without a dialect, so they are parsed without one too.
    return sqlglot.parse_one(node_name).this.name


def _get_direct_raw_col_upstreams(
    lineage_node: sqlglot.lineage.Node,
    dialect: Optional[sqlglot.Dialect] = None,
    default_db: Optional[str] = None,
    default_schema: Optional[str] = None,
) -> OrderedSet[_ColumnRef]:
    # Using an OrderedSet here to deduplicate upstreams while preserving "discovery" order.
    direct_raw_col_upstreams: OrderedSet[_ColumnRef] = OrderedSet()

    # Map each node to its parent so leaf handling can recover the select expression
    # that produced it (needed to reconstruct struct-field subfields).
    node_parents: Dict[int, sqlglot.lineage.Node] = {}
    for node in lineage_node.walk():
        for child in node.downstream:
            node_parents[id(child)] = node

    # Build each parent's subfield map once up front (many leaves share a parent),
    # keyed by id(parent). Only Table leaves consume it (the branch below), so we
    # skip the rest. Membership guards recompute, so an empty map still counts as cached.
    parent_subfields: Dict[int, Dict[str, OrderedSet[str]]] = {}
    for node in lineage_node.walk():
        if node.downstream or not isinstance(node.expression, sqlglot.exp.Table):
            continue
        parent = node_parents.get(id(node))
        if parent is not None and id(parent) not in parent_subfields:
            parent_subfields[id(parent)] = _parent_leaf_subfields(parent)

    for node in lineage_node.walk():
        cooperate()
        if node.downstream:
            # We only want the leaf nodes.
            pass

        elif isinstance(node.expression, sqlglot.exp.Table):
            table_ref = _table_name_from_sqlglot_table(node.expression, dialect)

            if node.name == "*":
                # This will happen if we couldn't expand the * to actual columns e.g. if
                # we don't have schema info for the table. In this case, we can't generate
                # column-level lineage, so we skip it.
                continue

            normalized_col = _column_name_from_node_name(node.name)

            # No parent (root leaf) or a name absent from the map means no subfield;
            # the "" fallback emits the base column.
            parent = node_parents.get(id(node))
            leaf_subfields = (
                parent_subfields.get(id(parent), {}).get(node.name)
                if parent is not None
                else None
            )
            for subfield in leaf_subfields or OrderedSet([""]):
                column = f"{normalized_col}.{subfield}" if subfield else normalized_col
                direct_raw_col_upstreams.add(_ColumnRef(table=table_ref, column=column))
        elif isinstance(node.expression, sqlglot.exp.Placeholder) and node.name != "*":
            # Handle placeholder expressions from lateral joins.
            #
            # In newer SQLGlot versions, columns from lateral subqueries appear as sqlglot.exp.Placeholder
            # expressions instead of regular table references. This is critical for lateral join column lineage.
            #
            # Example: In "SELECT t2.value FROM t1, LATERAL (SELECT value FROM t2 WHERE t1.id = t2.id) t2"
            # The "t2.value" column reference creates a placeholder with name like '"my_table2"."value"'
            # which we need to parse to establish the lineage: output.value <- my_table2.value
            #
            # Without this handling, lateral join column lineage would be incomplete/missing.
            try:
                parsed = sqlglot.parse_one(node.name, dialect=dialect)
                if (
                    isinstance(parsed, sqlglot.exp.Column)
                    and parsed.table
                    # A column _LineageInferenceGuard keeps unresolved.
                    and parsed.table.lower() != _UNRESOLVED_QUALIFIER
                ):
                    table_ref = _table_name_from_sqlglot_table(
                        sqlglot.parse_one(
                            parsed.table, into=sqlglot.exp.Table, dialect=dialect
                        ),
                        dialect,
                    )

                    # SQLGlot's qualification process doesn't fully qualify placeholder names from lateral joins.
                    # Even after statement-level qualification, these placeholders remain unqualified (e.g., "t2.value").
                    # We need this runtime qualification to ensure proper lineage resolution.
                    # Only qualify if this appears to be a real table reference (not a temporary construct)
                    if (
                        not (table_ref.database or table_ref.db_schema)
                        and dialect is not None
                    ):
                        table_ref = table_ref.qualified(
                            default_db=default_db,
                            default_schema=default_schema,
                        )

                    # Extract column name using proper isinstance check
                    if isinstance(parsed.this, sqlglot.exp.Identifier):
                        column_name = parsed.this.name
                    else:
                        column_name = str(parsed.this)
                    direct_raw_col_upstreams.add(
                        _ColumnRef(table=table_ref, column=column_name)
                    )
            except Exception as e:
                logger.debug(
                    f"Failed to parse placeholder column expression: {node.name} with dialect {dialect}. The exception was: {e}",
                    exc_info=True,
                )
        else:
            # This branch doesn't matter. For example, a count(*) column would go here, and
            # we don't get any column-level lineage for that.
            pass

    return direct_raw_col_upstreams


def _is_single_column_expression(
    expression: sqlglot.exp.Expr,
) -> bool:
    # Check if the expression is trivial, i.e. it's just a single column.
    # Things like count(*) or coalesce(col, 0) are not single columns.
    if isinstance(expression, sqlglot.exp.Alias):
        expression = expression.this

    return isinstance(expression, sqlglot.exp.Column)


def _get_column_transformation(
    lineage_node: sqlglot.lineage.Node,
    dialect: sqlglot.Dialect,
    parent: Optional[sqlglot.lineage.Node] = None,
) -> ColumnTransformation:
    # expression = lineage_node.expression
    # is_single_column_expression = _is_single_column_expression(lineage_node.expression)
    if not lineage_node.downstream:
        # parent_expression = parent.expression if parent else expression
        if parent:
            expression = parent.expression
            is_copy = _is_single_column_expression(expression)
        else:
            # This case should rarely happen.
            is_copy = True
            expression = lineage_node.expression
        return ColumnTransformation(
            is_direct_copy=is_copy,
            column_logic=expression.sql(dialect=dialect),
        )

    elif len(lineage_node.downstream) > 1 or not _is_single_column_expression(
        lineage_node.expression
    ):
        return ColumnTransformation(
            is_direct_copy=False,
            column_logic=lineage_node.expression.sql(dialect=dialect),
        )

    else:
        return _get_column_transformation(
            lineage_node=lineage_node.downstream[0],
            dialect=dialect,
            parent=lineage_node,
        )


def _is_unnamed_table(table: _TableName) -> bool:
    # e.g. a table function such as generate_series(), which sqlglot parses as a
    # table with an empty name.
    return not table.table


def _has_only_unnamed_tables(tables: OrderedSet[_TableName]) -> bool:
    return bool(tables) and all(_is_unnamed_table(t) for t in tables)


def _drop_unnamed_tables(tables: Iterable[_TableName]) -> OrderedSet[_TableName]:
    return OrderedSet(t for t in tables if not _is_unnamed_table(t))


# Physical tables reachable from each scope. Only valid while the scope tree is unchanged,
# so it must not outlive a single _list_joins call.
_ScopeTablesCache = Dict[sqlglot.optimizer.Scope, OrderedSet[_TableName]]


def _collect_tables_from_scope(
    scope: sqlglot.optimizer.Scope,
    dialect: sqlglot.Dialect,
    cache: _ScopeTablesCache,
) -> OrderedSet[_TableName]:
    """Collect physical tables from a scope by walking scope.sources.

    Recurses into subquery/derived-table scopes (inline wrappers from
    qualification) to find actual Table nodes. For CTE scopes, only follows
    those that are actually referenced in the scope's FROM/JOIN clauses — not
    sibling CTEs that are merely visible from the same WITH clause. Skips
    UDTF scopes (LATERAL/UNNEST) since those include correlated references.

    A CTE referenced several times is the same scope object each time, so results are
    cached per scope. Otherwise, chained self-joined CTEs take time exponential in the
    length of the chain. Callers must not mutate the returned set.
    """
    if (cached := cache.get(scope)) is not None:
        return cached

    tables: OrderedSet[_TableName] = OrderedSet()

    # Determine which source names are actually used as FROM/JOIN targets
    # in this scope's expression, so we can skip unreferenced CTE sources.
    referenced_names: Optional[Set[str]] = None

    for name, source in scope.sources.items():
        if isinstance(source, sqlglot.exp.Table):
            tables.add(_table_name_from_sqlglot_table(source, dialect))
        elif isinstance(source, sqlglot.optimizer.Scope):
            if source.scope_type == source.scope_type.UDTF:
                continue
            if source.scope_type == source.scope_type.CTE:
                # Lazily compute referenced names only when we encounter a CTE.
                if referenced_names is None:
                    referenced_names = {
                        t.alias_or_name
                        for t in find_all_in_scope(scope.expression, sqlglot.exp.Table)
                    }
                if name not in referenced_names:
                    continue
            tables.update(_collect_tables_from_scope(source, dialect, cache))

    cache[scope] = tables
    return tables


def _get_join_side_tables(
    target: sqlglot.exp.Expression,
    dialect: sqlglot.Dialect,
    scope: sqlglot.optimizer.Scope,
    cache: _ScopeTablesCache,
) -> OrderedSet[_TableName]:
    target_alias_or_name = target.alias_or_name
    source = scope.sources.get(target_alias_or_name)
    if isinstance(source, sqlglot.exp.Table):
        return OrderedSet([_table_name_from_sqlglot_table(source, dialect)])
    elif isinstance(source, sqlglot.optimizer.Scope):
        if source.scope_type == source.scope_type.UDTF:
            # UDTF scopes (LATERAL, UNNEST) include correlated references as
            # direct Table sources, which would pollute results. These are
            # handled by the dedicated LATERAL section in _list_joins.
            return OrderedSet()
        return _collect_tables_from_scope(source, dialect, cache)
    return OrderedSet()


def _get_raw_col_upstreams_for_expression(
    select: sqlglot.exp.Expression,
    dialect: sqlglot.Dialect,
    scope: sqlglot.optimizer.Scope,
) -> OrderedSet[_ColumnRef]:
    if not isinstance(scope.expression, sqlglot.exp.Query):
        # Note that Select, Subquery, SetOperation, etc. are all subclasses of Query.
        # So this line should basically never happen.
        return OrderedSet()

    # Temporarily swap the selects list to contain only the target expression,
    # avoiding a full deep copy of the entire AST that .select(copy=True) would do.
    # This is safe because to_node() only reads from the expression tree.
    original_selects = scope.expression.args.get("expressions", [])

    try:
        scope.expression.args["expressions"] = [select]
        cooperate()
        node = sqlglot.lineage.to_node(
            column=0,
            scope=scope,
            dialect=dialect,
            schema=_empty_lineage_schema(dialect),
            trim_selects=False,
        )

        return _get_direct_raw_col_upstreams(node, dialect, None, None)
    finally:
        scope.expression.args["expressions"] = original_selects


def _list_joins(
    dialect: sqlglot.Dialect,
    root_scope: sqlglot.optimizer.Scope,
    column_resolver: _ColumnResolver,
    inference_guard: _LineageInferenceGuard,
) -> List[_JoinInfo]:
    # TODO: Add a confidence tracker here.

    # Databricks folds the query's columns but preserves the declared casing, so join
    # columns are matched to the schema's casing like the column lineage upstreams.
    # Other dialects keep the folded names that their existing join output relies on.
    resolve_join_column_case = is_dialect_instance(dialect, "databricks")

    joins: List[_JoinInfo] = []
    scope_tables_cache: _ScopeTablesCache = {}

    # Every scope lies within the root expression, so one search can rule out the
    # full subtree walk that each scope would otherwise need.
    has_lateral = root_scope.expression.find(sqlglot.exp.Lateral) is not None

    scope: sqlglot.optimizer.Scope
    for scope in root_scope.traverse():
        cooperate()
        # PART 1: Handle regular explicit JOINs (updated API)
        # Hoist FROM clause table resolution outside the join loop — the FROM
        # tables are the same for every join in this scope.
        from_tables: OrderedSet[_TableName] = OrderedSet()
        from_clause: sqlglot.exp.From
        for from_clause in scope.find_all(sqlglot.exp.From):
            from_tables.update(
                _get_join_side_tables(
                    target=from_clause.this,
                    dialect=dialect,
                    scope=scope,
                    cache=scope_tables_cache,
                )
            )

        join: sqlglot.exp.Join
        for join in find_all_in_scope(scope.expression, sqlglot.exp.Join):
            left_side_tables = OrderedSet(from_tables)

            right_side_tables: OrderedSet[_TableName] = OrderedSet()
            if join_target := join.this:
                right_side_tables = _get_join_side_tables(
                    target=join_target,
                    dialect=dialect,
                    scope=scope,
                    cache=scope_tables_cache,
                )

            # We don't need to check for `using` here because it's normalized to `on`
            # by the sqlglot optimizer.
            on_clause: Optional[sqlglot.exp.Expression] = join.args.get("on")
            if on_clause:
                with inference_guard.rejected_hidden():
                    joined_columns = _get_raw_col_upstreams_for_expression(
                        select=on_clause, dialect=dialect, scope=scope
                    )
                unique_tables = OrderedSet(col.table for col in joined_columns)

                if not unique_tables:
                    if logger.getEffectiveLevel() <= logging.DEBUG:
                        logger.debug(
                            "Skipping join because we couldn't resolve the tables from the join condition: %s",
                            join.sql(dialect=dialect),
                        )
                    continue

                # When we have an `on` clause, we only want to include tables whose columns are
                # involved in the join condition. Without this, a statement like this:
                #   WITH cte_alias AS (select t1.id, t1.user_id, t2.other_col from t1 join t2 on t1.id = t2.id)
                #   SELECT * FROM users
                #   JOIN cte_alias ON users.id = cte_alias.user_id
                # would incorrectly include t2 as part of the left side tables.
                #
                # Keep the order in which the tables appear in the query. unique_tables is
                # only good for membership checks: sqlglot collects the columns of the join
                # condition in a plain set, so its order changes with the hash seed. Note
                # that `left_side_tables & unique_tables` would take on that order.
                left_side_tables = OrderedSet(
                    t for t in left_side_tables if t in unique_tables
                )
                right_side_tables = OrderedSet(
                    t for t in right_side_tables if t in unique_tables
                )
            else:
                # Some joins (cross join, lateral join, etc.) don't have an ON clause.
                # In those cases, we have some best-effort logic at least extract the
                # tables involved.
                joined_columns = OrderedSet()

                if not left_side_tables and not right_side_tables:
                    if logger.getEffectiveLevel() <= logging.DEBUG:
                        logger.debug(
                            "Skipping join because we couldn't resolve any tables from the join operands: %s",
                            join.sql(dialect=dialect),
                        )
                    continue
                elif (
                    len(_drop_unnamed_tables(left_side_tables | right_side_tables)) == 1
                ):
                    # When we don't have an ON clause, we're more strict about the
                    # minimum number of tables we need to resolve to avoid false positives.
                    # On the off chance someone is doing a self-cross-join, we'll miss it.
                    if logger.getEffectiveLevel() <= logging.DEBUG:
                        logger.debug(
                            "Skipping join because we couldn't resolve enough tables from the join operands: %s",
                            join.sql(dialect=dialect),
                        )
                    continue

            # An unnamed table has no URN, so the URN lookup would discard the whole
            # join. Drop unnamed tables here instead, and skip the join if nothing else
            # is left on a side, e.g. `a JOIN generate_series(...)`.
            if _has_only_unnamed_tables(left_side_tables) or _has_only_unnamed_tables(
                right_side_tables
            ):
                continue
            left_side_tables = _drop_unnamed_tables(left_side_tables)
            right_side_tables = _drop_unnamed_tables(right_side_tables)
            joined_columns = OrderedSet(
                col for col in joined_columns if not _is_unnamed_table(col.table)
            )
            if resolve_join_column_case:
                joined_columns = OrderedSet(
                    _ColumnRef(
                        table=col.table,
                        column=column_resolver.schema_aware_fuzzy_column_resolve(
                            col.table, col.column
                        ),
                    )
                    for col in joined_columns
                )

            joins.append(
                _JoinInfo(
                    join_type=_get_join_type(join),
                    left_tables=list(left_side_tables),
                    right_tables=list(right_side_tables),
                    on_clause=on_clause.sql(dialect=dialect) if on_clause else None,
                    columns_involved=list(sorted(joined_columns)),
                )
            )

        # PART 2: Handle LATERAL constructs
        laterals = scope.expression.find_all(sqlglot.exp.Lateral) if has_lateral else ()
        for lateral in laterals:
            # Get tables from non-lateral FROM clauses
            qualified_left: OrderedSet[_TableName] = OrderedSet()
            for from_clause in scope.find_all(sqlglot.exp.From):
                if not isinstance(from_clause.this, sqlglot.exp.Lateral):
                    qualified_left.update(
                        _get_join_side_tables(
                            from_clause.this, dialect, scope, scope_tables_cache
                        )
                    )

            # Get tables from lateral subquery
            qualified_right: OrderedSet[_TableName] = OrderedSet()
            if lateral.this and isinstance(lateral.this, sqlglot.exp.Subquery):
                lateral_tables: OrderedSet[_TableName] = OrderedSet(
                    _table_name_from_sqlglot_table(t, dialect)
                    for t in lateral.this.find_all(sqlglot.exp.Table)
                )
                # A body of only unnamed tables, e.g. `LATERAL (SELECT n FROM
                # generate_series(...))`, would leave just the merged-in left side
                # below and report a self-join.
                if _has_only_unnamed_tables(lateral_tables):
                    continue
                qualified_right.update(_drop_unnamed_tables(lateral_tables))
            qualified_left = _drop_unnamed_tables(qualified_left)
            qualified_right.update(qualified_left)

            if qualified_left and qualified_right:
                joins.append(
                    _JoinInfo(
                        join_type="LATERAL JOIN",
                        left_tables=list(qualified_left),
                        right_tables=list(qualified_right),
                        on_clause=None,
                        columns_involved=[],
                    )
                )

    return joins


def _get_join_type(join: sqlglot.exp.Join) -> str:
    """Returns the type of join as a string.

    Args:
        join: A sqlglot Join expression.

    Returns:
        Stringified join type e.g. "LEFT JOIN", "RIGHT OUTER JOIN", "LATERAL JOIN", etc.
    """
    # This logic was derived from the sqlglot join_sql method.
    # https://github.com/tobymao/sqlglot/blob/07bf71bae5d2a5c381104a86bb52c06809c21174/sqlglot/generator.py#L2248

    # Special case for lateral joins
    if isinstance(join.this, sqlglot.exp.Lateral):
        if join.this.args.get("cross_apply") is not None:
            return "CROSS APPLY"
        return "LATERAL JOIN"

    # Special case for STRAIGHT_JOIN (MySQL)
    if join.args.get("kind") == "STRAIGHT":
        return "STRAIGHT_JOIN"

    # <method> <global> <side> <kind> JOIN
    #  - method = "HASH", "MERGE"
    #  - global = "GLOBAL"
    #  - side = "LEFT", "RIGHT"
    #  - kind = "INNER", "OUTER", "SEMI", "ANTI"
    components = []
    if method := join.args.get("method") or (
        "NATURAL" if join.meta.get(_NATURAL_JOIN_META_KEY) else None
    ):
        components.append(method)
    if join.args.get("global"):
        components.append("GLOBAL")
    if side := join.args.get("side"):
        # For SEMI/ANTI joins, side is optional
        components.append(side)
    if kind := join.args.get("kind"):
        components.append(kind)

    components.append("JOIN")
    return " ".join(components)


def _extract_select_from_create(
    statement: sqlglot.exp.Create,
) -> sqlglot.exp.Expression:
    # TODO: Validate that this properly includes WITH clauses in all dialects.
    inner = statement.expression

    if inner:
        return inner
    else:
        return statement


_UPDATE_ARGS_NOT_SUPPORTED_BY_SELECT: Set[str] = set(
    sqlglot.exp.Update.arg_types.keys()
) - set(sqlglot.exp.Select.arg_types.keys())
_UPDATE_FROM_TABLE_ARGS_TO_MOVE = {"joins", "laterals", "pivot"}


def _extract_select_from_update(
    statement: sqlglot.exp.Update,
) -> sqlglot.exp.Select:
    # This is a defensive copy, we don't need it since we don't mutate the statement
    # Note at the end of the function, we create a new statement with the same args from scratch
    # We keep it here for future reference
    # statement = statement.copy()

    # The "SET" expressions need to be converted.
    # For the update command, it'll be a list of EQ expressions, but the select
    # should contain aliased columns.
    new_expressions = []
    for expr in statement.expressions:
        if isinstance(expr, sqlglot.exp.EQ) and isinstance(
            expr.left, sqlglot.exp.Column
        ):
            new_expressions.append(
                sqlglot.exp.Alias(
                    this=expr.right,
                    alias=expr.left.this,
                )
            )
        else:
            # If we don't know how to convert it, just leave it as-is. If this causes issues,
            # they'll get caught later.
            new_expressions.append(expr)

    # Special translation for the `from` clause.
    # Note: In sqlglot v28+, the parameter was renamed from "from" to "from_"
    extra_args: dict = {}
    original_from = statement.args.get("from_") or statement.args.get("from")
    if original_from and isinstance(original_from.this, sqlglot.exp.Table):
        # Move joins, laterals, and pivots from the Update->From->Table->field
        # to the top-level Select->field.

        for k in _UPDATE_FROM_TABLE_ARGS_TO_MOVE:
            if k in original_from.this.args:
                # Mutate the from table clause in-place.
                extra_args[k] = original_from.this.args.get(k)
                original_from.this.set(k, None)

    select_statement = sqlglot.exp.Select(
        **{
            **{
                k: v
                for k, v in statement.args.items()
                if k not in _UPDATE_ARGS_NOT_SUPPORTED_BY_SELECT
            },
            **extra_args,
            "expressions": new_expressions,
        }
    )

    # Update statements always implicitly have the updated table in context.
    # TODO: Retain table name alias, if one was present.
    # Note: In sqlglot v28+, the parameter was renamed from "from" to "from_"
    if select_statement.args.get("from_") or select_statement.args.get("from"):
        select_statement = select_statement.join(
            statement.this, append=True, join_type="cross"
        )
    else:
        select_statement = select_statement.from_(statement.this)

    return select_statement


def _merge_assignments(
    statement: sqlglot.exp.Merge,
    source_identifier: Optional[sqlglot.exp.Identifier],
) -> Dict[str, Tuple[sqlglot.exp.Identifier, Dict[str, sqlglot.exp.Expression]]]:
    """Target column -> the distinct expressions the WHEN clauses assign to it.

    Covers ``UPDATE SET col = expr`` and ``INSERT (cols) VALUES (exprs)``. An
    ``INSERT VALUES (...)`` without a column list has no names to map to.
    """
    assignments: Dict[
        str, Tuple[sqlglot.exp.Identifier, Dict[str, sqlglot.exp.Expression]]
    ] = {}

    def add_assignment(
        column: sqlglot.exp.Column,
        value: sqlglot.exp.Expression,
        qualify_with_source: bool = False,
    ) -> None:
        identifier = column.this
        if not isinstance(identifier, sqlglot.exp.Identifier):
            return
        value = value.copy()
        if qualify_with_source and source_identifier is not None:
            # Only the USING source is visible to a NOT MATCHED ... INSERT, so its
            # bare column names cannot refer to the target table. Columns inside a
            # nested query (e.g. a scalar subquery) belong to that query's own
            # scope and are left for the optimizer to qualify.
            for ref in value.find_all(sqlglot.exp.Column):
                if ref.args.get("table"):
                    continue
                if ref.find_ancestor(sqlglot.exp.Query) is not None:
                    continue
                ref.set("table", source_identifier.copy())
        _, values = assignments.setdefault(identifier.name, (identifier, {}))
        values.setdefault(value.sql(), value)

    whens = statement.args.get("whens")
    for when in whens.expressions if isinstance(whens, sqlglot.exp.Whens) else []:
        then = when.args.get("then")
        if isinstance(then, sqlglot.exp.Update):
            for expr in then.expressions:
                if isinstance(expr, sqlglot.exp.EQ) and isinstance(
                    expr.this, sqlglot.exp.Column
                ):
                    add_assignment(expr.this, expr.expression)
        elif isinstance(then, sqlglot.exp.Insert):
            columns = then.this
            values = then.expression
            if (
                isinstance(columns, sqlglot.exp.Tuple)
                and isinstance(values, sqlglot.exp.Tuple)
                and len(columns.expressions) == len(values.expressions)
            ):
                for column, value in zip(
                    columns.expressions, values.expressions, strict=True
                ):
                    if isinstance(column, sqlglot.exp.Column):
                        add_assignment(column, value, qualify_with_source=True)

    return assignments


def _extract_select_from_merge(
    statement: sqlglot.exp.Merge,
) -> sqlglot.exp.Expression:
    """Rewrite a MERGE as a SELECT whose output columns are the target columns it writes.

    Each ``WHEN ... THEN UPDATE SET col = expr`` assignment and each ``INSERT (cols)
    VALUES (exprs)`` pair becomes ``expr AS col``, so downstream columns are named
    after the target table rather than after the USING source. A target column that
    several WHEN clauses write gets a single output carrying every clause's upstreams.
    """
    source = statement.args["using"]
    source_alias = source.args.get("alias")
    source_identifier: Optional[sqlglot.exp.Identifier] = None
    if isinstance(source_alias, sqlglot.exp.TableAlias) and isinstance(
        source_alias.this, sqlglot.exp.Identifier
    ):
        source_identifier = source_alias.this
    elif isinstance(source, sqlglot.exp.Table) and isinstance(
        source.this, sqlglot.exp.Identifier
    ):
        source_identifier = source.this

    assignments = _merge_assignments(statement, source_identifier)
    if not assignments:
        # Nothing to map, so fall back to the USING source's own output columns.
        if isinstance(source, sqlglot.exp.Table):
            # If we're querying a table directly, wrap it in a SELECT.
            return sqlglot.exp.Select().select("*").from_(source)
        return source

    projections: List[sqlglot.exp.Expression] = []
    for identifier, values in assignments.values():
        distinct_values = list(values.values())
        if len(distinct_values) == 1:
            (value,) = distinct_values
        else:
            # MERGE applies exactly one clause per row, so there is no single
            # expression for the column. COALESCE is only the vehicle that keeps
            # every clause's upstream columns in one projection.
            value = sqlglot.exp.Coalesce(
                this=distinct_values[0], expressions=distinct_values[1:]
            )
        projections.append(sqlglot.exp.Alias(this=value, alias=identifier.copy()))

    # Like UPDATE, a MERGE implicitly has the target table in scope: assignments
    # may read the target's own columns (e.g. `t.total = t.total + s.amount`).
    # Joining on the MERGE's own ON clause keeps that join real rather than a
    # phantom cross join.
    select_statement = sqlglot.exp.Select().select(*projections).from_(source.copy())
    on_clause = statement.args.get("on")
    if on_clause is not None:
        return select_statement.join(
            statement.this.copy(), on=on_clause.copy(), join_type="full outer"
        )
    return select_statement.join(statement.this.copy(), join_type="cross")


def _try_extract_select(
    statement: sqlglot.exp.Expression,
) -> sqlglot.exp.Expression:
    # Try to extract the core select logic from a more complex statement.
    # If it fails, just return the original statement.

    if isinstance(statement, sqlglot.exp.Merge):
        # Assumption: the output table is already captured in the modified tables list.
        statement = _extract_select_from_merge(statement)
    elif isinstance(statement, sqlglot.exp.Insert):
        # Preserve CTEs when extracting the SELECT expression from INSERT
        original_ctes = statement.ctes
        # A column list (`INSERT INTO t (a, b) SELECT ...`) is applied once the
        # projections are qualified; see _alias_projections_to_insert_columns.
        statement = statement.expression
        if isinstance(statement, sqlglot.exp.Query) and original_ctes:
            for cte in original_ctes:
                statement = statement.with_(alias=cte.alias, as_=cte.this)
    elif isinstance(statement, sqlglot.exp.Update):
        # Assumption: the output table is already captured in the modified tables list.
        statement = _extract_select_from_update(statement)
    elif isinstance(statement, sqlglot.exp.Create):
        # TODO May need to map column renames.
        # Assumption: the output table is already captured in the modified tables list.
        statement = _extract_select_from_create(statement)

    if isinstance(statement, sqlglot.exp.Subquery):
        unnested = statement.unnest()
        if not isinstance(unnested, sqlglot.exp.Expression):
            raise TypeError(f"Expected Expression from unnest(), got {type(unnested)}")
        statement = unnested

    return statement


def _translate_sqlglot_type(
    sqlglot_type: sqlglot.exp.DataType.Type,  # type: ignore[valid-type]
) -> Optional[SchemaFieldDataTypeClass]:
    TypeClass: Any
    if sqlglot_type in sqlglot.exp.DataType.TEXT_TYPES:
        TypeClass = StringTypeClass
    elif sqlglot_type in sqlglot.exp.DataType.NUMERIC_TYPES or sqlglot_type in {
        sqlglot.exp.DataType.Type.DECIMAL,
    }:
        TypeClass = NumberTypeClass
    elif sqlglot_type in {
        sqlglot.exp.DataType.Type.BOOLEAN,
        sqlglot.exp.DataType.Type.BIT,
    }:
        TypeClass = BooleanTypeClass
    elif sqlglot_type in {
        sqlglot.exp.DataType.Type.DATE,
    }:
        TypeClass = DateTypeClass
    elif sqlglot_type in sqlglot.exp.DataType.TEMPORAL_TYPES:
        TypeClass = TimeTypeClass
    elif sqlglot_type in {
        sqlglot.exp.DataType.Type.ARRAY,
    }:
        TypeClass = ArrayTypeClass
    elif sqlglot_type in {
        sqlglot.exp.DataType.Type.UNKNOWN,
        sqlglot.exp.DataType.Type.NULL,
    }:
        return None
    else:
        logger.debug("Unknown sqlglot type: %s", sqlglot_type)
        return None

    return SchemaFieldDataTypeClass(type=TypeClass())


def _translate_internal_column_lineage(
    table_name_urn_mapping: Dict[_TableName, str],
    raw_column_lineage: _ColumnLineageInfo,
    dialect: sqlglot.Dialect,
) -> ColumnLineageInfo:
    downstream_urn = None
    if raw_column_lineage.downstream.table:
        downstream_urn = table_name_urn_mapping.get(raw_column_lineage.downstream.table)
    return ColumnLineageInfo(
        downstream=DownstreamColumnRef(
            table=downstream_urn,
            column=raw_column_lineage.downstream.column,
            column_type=(
                _translate_sqlglot_type(raw_column_lineage.downstream.column_type.this)
                if raw_column_lineage.downstream.column_type
                else None
            ),
            native_column_type=(
                raw_column_lineage.downstream.column_type.sql(dialect=dialect)
                if raw_column_lineage.downstream.column_type
                and raw_column_lineage.downstream.column_type.this
                not in {
                    sqlglot.exp.DataType.Type.UNKNOWN,
                    sqlglot.exp.DataType.Type.NULL,
                }
                else None
            ),
        ),
        upstreams=[
            ColumnRef(
                table=table_name_urn_mapping[upstream.table],
                column=upstream.column,
            )
            for upstream in raw_column_lineage.upstreams
            # upstream.column can be empty when sqlglot's column-lineage resolution
            # can't cleanly resolve a column identifier against the upstream table's
            # schema (e.g. under a schema/platform mismatch). Filtering it here means
            # every consumer of ColumnLineageInfo gets a valid schemaField URN instead
            # of one with an empty field path.
            if upstream.table in table_name_urn_mapping and upstream.column
        ],
        logic=raw_column_lineage.logic,
    )


def _translate_internal_joins(
    table_name_urn_mapping: Dict[_TableName, str],
    raw_joins: List[_JoinInfo],
    dialect: sqlglot.Dialect,
) -> List[JoinInfo]:
    joins = []
    for raw_join in raw_joins:
        try:
            joins.append(
                JoinInfo(
                    join_type=raw_join.join_type,
                    left_tables=[
                        table_name_urn_mapping[table] for table in raw_join.left_tables
                    ],
                    right_tables=[
                        table_name_urn_mapping[table] for table in raw_join.right_tables
                    ],
                    on_clause=raw_join.on_clause,
                    columns_involved=[
                        ColumnRef(
                            table=table_name_urn_mapping[col.table],
                            column=col.column,
                        )
                        for col in raw_join.columns_involved
                    ],
                )
            )
        except KeyError as e:
            # Skip joins that reference tables we can't resolve (e.g., from CTE subqueries)
            logger.debug(f"Skipping join with unresolvable table: {e}")
            continue
    return joins


_StrOrNone = TypeVar("_StrOrNone", str, Optional[str])


def _normalize_db_or_schema(
    db_or_schema: _StrOrNone,
    dialect: sqlglot.Dialect,
) -> _StrOrNone:
    if db_or_schema is None:
        return None

    # In snowflake, table identifiers must be uppercased to match sqlglot's behavior.
    if is_dialect_instance(dialect, "snowflake"):
        return db_or_schema.upper()

    # In mssql, table identifiers must be lowercased.
    elif is_dialect_instance(dialect, "mssql"):
        return db_or_schema.lower()

    return db_or_schema


def _simplify_select_into(statement: sqlglot.exp.Expression) -> sqlglot.exp.Expression:
    """
    Check if the expression is a SELECT INTO statement. If so, converts it into a CTAS.
    Other expressions are returned as-is.
    """

    if not (isinstance(statement, sqlglot.exp.Select) and statement.args.get("into")):
        return statement

    # Convert from SELECT <cols> INTO <out> <expr>
    # to CREATE TABLE <out> AS SELECT <cols> <expr>
    into_expr: sqlglot.exp.Into = statement.args["into"].pop()
    into_table = into_expr.this

    create = sqlglot.exp.Create(
        this=into_table,
        kind="TABLE",
        expression=statement,
    )
    return create


def _sqlglot_lineage_inner(
    sql: sqlglot.exp.ExpOrStr,
    schema_resolver: SchemaResolverInterface,
    default_db: Optional[str] = None,
    default_schema: Optional[str] = None,
    override_dialect: Optional[DialectOrStr] = None,
    generate_column_lineage: bool = True,
) -> SqlParsingResult:
    if override_dialect:
        dialect = get_dialect(override_dialect)
    else:
        dialect = get_dialect(schema_resolver.platform)

    default_db = _normalize_db_or_schema(default_db, dialect)
    default_schema = _normalize_db_or_schema(default_schema, dialect)

    if is_dialect_instance(dialect, "redshift") and not default_schema:
        # On Redshift, there's no "USE SCHEMA <schema>" command. The default schema
        # is public, and "current schema" is the one at the front of the search path.
        # See https://docs.aws.amazon.com/redshift/latest/dg/r_search_path.html
        # and https://stackoverflow.com/questions/9067335/how-does-the-search-path-influence-identifier-resolution-and-the-current-schema?noredirect=1&lq=1
        # default_schema = "public"
        # TODO: Re-enable this.
        pass

    logger.debug("Parsing lineage from sql statement: %s", sql)
    statement = parse_statement(sql, dialect=dialect)

    if isinstance(statement, (sqlglot.exp.Command, sqlglot.exp.Execute)):
        # For unsupported syntax, sqlglot will usually fallback to parsing as a Command.
        # This is effectively a parsing error, and we won't get any lineage from it.
        # See https://github.com/tobymao/sqlglot/commit/3a13fdf4e597a2f0a3f9fc126a129183fe98262f
        # and https://github.com/tobymao/sqlglot/pull/2874
        #
        # Execute is rejected for a different reason: it parses, but the callee is an
        # `exp.Table`, so table-level lineage would report a procedure call as an
        # upstream dataset that does not exist. Procedure-call lineage is built from
        # the parsed call elsewhere and does not come through here.
        raise UnsupportedStatementTypeError(
            f"Got unsupported syntax for statement: {sql}"
        )

    original_statement, statement = statement, statement.copy()
    # logger.debug(
    #     "Formatted sql statement: %s",
    #     original_statement.sql(pretty=True, dialect=dialect),
    # )

    statement = _simplify_select_into(statement)

    # Make sure the tables are resolved with the default db / schema.
    # This only works for Unionable statements. For other types of statements,
    # we have to do it manually afterwards, but that's slightly lower accuracy
    # because of CTEs.
    qualified = sqlglot.optimizer.qualify.qualify(
        statement,
        dialect=dialect,
        # sqlglot calls the db -> schema -> table hierarchy "catalog", "db", "table".
        catalog=default_db,
        db=default_schema,
        # At this stage we only want to qualify the table names. The columns will be dealt with later.
        qualify_columns=False,
        validate_qualify_columns=False,
        allow_partial_qualification=True,
        # Only insert quotes where necessary.
        identify=False,
    )
    if not isinstance(qualified, sqlglot.exp.Expression):
        raise TypeError(f"Expected Expression from qualify(), got {type(qualified)}")
    statement = qualified

    # Generate table-level lineage.
    tables, modified = _table_level_lineage(statement, dialect=dialect)

    # Prep for generating column-level lineage.
    downstream_table: Optional[_TableName] = None
    if len(modified) == 1:
        downstream_table = next(iter(modified))

    # Fetch schema info for the relevant tables.
    table_name_urn_mapping: Dict[_TableName, str] = {}
    table_name_schema_mapping: Dict[_TableName, SchemaInfo] = {}
    bare_dictionary_tables = _clickhouse_bare_dictionary_tables(statement, dialect)
    total_schemas_resolved = 0

    for table in tables | modified:
        # For select statements, qualification will be a no-op. For other statements, this
        # is where the qualification actually happens.
        qualified_table = table.qualified(
            default_db=default_db, default_schema=default_schema
        )

        qualified_urn, qualified_schema_info = schema_resolver.resolve_table(
            qualified_table
        )
        lineage_urn, lineage_schema_info = _resolve_clickhouse_bare_dictionary_table(
            schema_resolver,
            table=table,
            qualified_table=qualified_table,
            qualified_urn=qualified_urn,
            qualified_schema_info=qualified_schema_info,
            bare_dictionary_tables=bare_dictionary_tables,
        )

        # A bare dictionary and a qualified table can share the same qualified
        # name, so the qualified mapping must always retain the table resolution.
        table_name_urn_mapping[qualified_table] = qualified_urn
        if qualified_schema_info:
            table_name_schema_mapping[qualified_table] = qualified_schema_info

        # Differs from the qualified URN when a bare name is a global dictionary.
        table_name_urn_mapping[table] = lineage_urn
        # Not added to table_name_schema_mapping: an unqualified key breaks CLL.
        if lineage_schema_info:
            total_schemas_resolved += 1

    total_tables_discovered = len(tables | modified)
    debug_info = SqlParsingDebugInfo(
        confidence=(
            0.9
            if total_tables_discovered == total_schemas_resolved
            # If we're missing any schema info, our confidence will be in the 0.2-0.5 range depending
            # on how many tables we were able to resolve.
            else 0.2 + 0.3 * total_schemas_resolved / total_tables_discovered
        ),
        tables_discovered=total_tables_discovered,
        table_schemas_resolved=total_schemas_resolved,
    )
    logger.debug(
        f"Resolved {total_schemas_resolved} of {total_tables_discovered} table schemas"
    )
    if SQL_PARSER_TRACE:
        for qualified_table, schema_info in table_name_schema_mapping.items():
            logger.debug(
                "Table name %s resolved to %s with schema %s",
                qualified_table,
                table_name_urn_mapping[qualified_table],
                schema_info,
            )

    column_lineage: Optional[List[_ColumnLineageInfo]] = None
    joins = None
    if (
        generate_column_lineage
        and not isinstance(statement, _NO_COLUMN_LINEAGE_TYPES)
        and not is_schema_or_index_ddl(statement)
    ):
        optimizer_stats = _OptimizerStats()
        try:
            with cooperative_timeout(
                timeout=(
                    SQL_LINEAGE_TIMEOUT_SECONDS if SQL_LINEAGE_TIMEOUT_ENABLED else None
                )
            ):
                column_lineage_debug_info = _column_level_lineage(
                    statement,
                    dialect=dialect,
                    downstream_table=downstream_table,
                    table_name_schema_mapping=table_name_schema_mapping,
                    default_db=default_db,
                    default_schema=default_schema,
                    optimizer_stats=optimizer_stats,
                )
                column_lineage = column_lineage_debug_info.column_lineage
                joins = column_lineage_debug_info.joins
        except CooperativeTimeoutError as e:
            logger.debug(f"Timed out while generating column-level lineage: {e}")
            debug_info.column_error = e
        except UnsupportedStatementTypeError as e:
            # For this known exception type, we assume the error is logged at the point of failure.
            debug_info.column_error = e
        except Exception as e:
            logger.debug(f"Failed to generate column-level lineage: {e}", exc_info=True)
            debug_info.column_error = e
        debug_info.used_legacy_pushdown_projections = (
            optimizer_stats.used_legacy_pushdown_projections
        )

    # TODO: Can we generate a common JOIN tables / keys section?
    # TODO: Can we generate a common WHERE clauses section?

    # Convert TableName to urns.
    in_urns = sorted({table_name_urn_mapping[table] for table in tables})
    out_urns = sorted({table_name_urn_mapping[table] for table in modified})
    column_lineage_urns = None
    if column_lineage:
        # ClickHouse: Filter out pseudo-table references (e.g., from DICTGET, ARRAY JOIN)
        if is_dialect_instance(dialect, "clickhouse"):
            column_lineage = _clickhouse_filter_column_lineage(
                column_lineage, table_name_urn_mapping
            )
        try:
            column_lineage_urns = [
                _translate_internal_column_lineage(
                    table_name_urn_mapping, internal_col_lineage, dialect=dialect
                )
                for internal_col_lineage in column_lineage
            ]
        except KeyError as e:
            # When this happens, it's usually because of things like PIVOT where we can't
            # really go up the scope chain.
            logger.debug(
                f"Failed to translate column lineage to urns: {e}", exc_info=True
            )
            debug_info.column_error = e
    joins_urns = None
    if joins is not None:
        try:
            joins_urns = _translate_internal_joins(
                table_name_urn_mapping, raw_joins=joins, dialect=dialect
            )
        except KeyError as e:
            logger.debug(f"Failed to translate joins to urns: {e}", exc_info=True)

    query_type, query_type_props = get_query_type_of_sql(
        original_statement, dialect=dialect
    )
    query_fingerprint, debug_info.generalized_statement = get_query_fingerprint_debug(
        original_statement, dialect
    )
    return SqlParsingResult(
        query_type=query_type,
        query_type_props=query_type_props,
        query_fingerprint=query_fingerprint,
        in_tables=in_urns,
        out_tables=out_urns,
        column_lineage=column_lineage_urns,
        joins=joins_urns,
        debug_info=debug_info,
    )


def _sqlglot_lineage_nocache(
    sql: sqlglot.exp.ExpOrStr,
    schema_resolver: SchemaResolverInterface,
    default_db: Optional[str] = None,
    default_schema: Optional[str] = None,
    override_dialect: Optional[DialectOrStr] = None,
    generate_column_lineage: bool = True,
) -> SqlParsingResult:
    """Parse a SQL statement and generate lineage information.

    This is a schema-aware lineage generator, meaning that it will use the
    schema information for the tables involved to generate lineage information
    for the columns involved. The schema_resolver is responsible for providing
    the table schema information. In most cases, the DataHubGraph can be used
    to construct a schema_resolver that will fetch schemas from DataHub.

    The parser supports most types of DML statements (SELECT, INSERT, UPDATE,
    DELETE, MERGE) as well as CREATE TABLE AS SELECT (CTAS) statements. It
    does not support DDL statements (CREATE TABLE, ALTER TABLE, etc.).

    The table-level lineage tends to be fairly reliable, while column-level
    can be brittle with respect to missing schema information and complex
    SQL logic like UNNESTs.

    The SQL dialect will be inferred from the schema_resolver's platform.
    That inference can be overridden by passing an override_dialect argument.
    The set of supported dialects is the same as sqlglot's. See their
    `documentation <https://sqlglot.com/sqlglot/dialects/dialect.html#Dialects>`_
    for the full list.

    The default_db and default_schema parameters are used to resolve unqualified
    table names. For example, the statement "SELECT * FROM my_table" would be
    converted to "SELECT * FROM default_db.default_schema.my_table".

    Args:
        sql: The SQL statement to parse. This should be a single statement, not
            a multi-statement string.
        schema_resolver: The schema resolver to use for resolving table schemas.
        default_db: The default database to use for unqualified table names.
        default_schema: The default schema to use for unqualified table names.
        override_dialect: Override the dialect provided by 'schema_resolver'.

    Returns:
        A SqlParsingResult object containing the parsed lineage information.

        The in_tables and out_tables fields contain the input and output tables
        for the statement, respectively. These are represented as urns.
        The out_tables field will be empty for SELECT statements.

        The column_lineage field contains the column-level lineage information
        for the statement. This is a list of ColumnLineageInfo objects, each
        representing the lineage for a single output column. The downstream
        field contains the output column, and the upstreams field contains the
        (urn, column) pairs for the input columns.

        The debug_info field contains debug information about the parsing. If
        table_error or column_error are set, then the parsing failed and the
        other fields may be incomplete.
    """
    try:
        return _sqlglot_lineage_inner(
            sql=sql,
            schema_resolver=schema_resolver,
            default_db=default_db,
            default_schema=default_schema,
            override_dialect=override_dialect,
            generate_column_lineage=generate_column_lineage,
        )
    except Exception as e:
        return SqlParsingResult.make_from_error(e)
    except BaseException as e:
        # Check if this is a PanicException from SQLGlot's Rust tokenizer
        # We use runtime type checking instead of isinstance() because pyo3_runtime
        # is only available when sqlglot[rs] is installed and may not be importable
        # at module load time, but the exception can still be raised at runtime
        if (
            e.__class__.__name__ == "PanicException"
            and e.__class__.__module__ == "pyo3_runtime"
        ):
            # Handle pyo3_runtime.PanicException from SQLGlot's Rust tokenizer.
            # pyo3_runtime.PanicException inherits from BaseException (like SystemExit or
            # KeyboardInterrupt) rather than Exception, so it bypasses normal exception handling.
            # Avoid catching BaseException, as it includes KeyboardInterrupt
            # and would prevent Ctrl+C from working.
            wrapped_exception = Exception(
                f"pyo3_runtime.PanicException during SQL parsing: {e}"
            )
            wrapped_exception.__cause__ = e
            return SqlParsingResult.make_from_error(wrapped_exception)
        else:
            # Re-raise other BaseException types (SystemExit, KeyboardInterrupt, etc.)
            raise


def _dialect_settings_key(
    dialect: Optional[DialectOrStr],
) -> Optional[Tuple[Hashable, ...]]:
    """What sqlglot's dialect equality leaves out: instances compare equal to any other
    instance of their class, and to its name, whatever their settings."""
    if not isinstance(dialect, sqlglot.Dialect):
        return None
    return (
        dialect.version,
        dialect.normalization_strategy,
        # By repr, since setting values need not be hashable.
        tuple(sorted((name, repr(value)) for name, value in dialect.settings.items())),
    )


def _copy_result(result: SqlParsingResult) -> SqlParsingResult:
    """Copy everything a caller could modify in place. Not `model_copy(deep=True)`,
    which also copies the frozen models, and the exceptions in `debug_info`, not all of
    which support it."""
    column_lineage = result.column_lineage
    if column_lineage is not None:
        column_lineage = [
            info.model_copy(
                update={
                    "downstream": info.downstream.model_copy(
                        update={
                            "column_type": copy.deepcopy(info.downstream.column_type)
                        }
                    ),
                    "upstreams": list(info.upstreams),
                }
            )
            for info in column_lineage
        ]
    joins = result.joins
    if joins is not None:
        joins = [
            join.model_copy(
                update={
                    "left_tables": list(join.left_tables),
                    "right_tables": list(join.right_tables),
                    "columns_involved": list(join.columns_involved),
                }
            )
            for join in joins
        ]
    return result.model_copy(
        update={
            "query_type_props": result.query_type_props.copy(),
            "in_tables": list(result.in_tables),
            "out_tables": list(result.out_tables),
            "column_lineage": column_lineage,
            "joins": joins,
            "debug_info": result.debug_info.model_copy(),
        }
    )


@functools.lru_cache(maxsize=SQL_PARSE_RESULT_CACHE_SIZE)
def _sqlglot_lineage_cached(
    sql: sqlglot.exp.ExpOrStr,
    schema_resolver: SchemaResolverInterface,
    default_db: Optional[str] = None,
    default_schema: Optional[str] = None,
    override_dialect: Optional[DialectOrStr] = None,
    generate_column_lineage: bool = True,
    # Only part of the cache key. See sqlglot_lineage.
    temp_tables_cache_version: Optional[Tuple[int, int]] = None,
    dialect_settings_key: Optional[Tuple[Hashable, ...]] = None,
) -> SqlParsingResult:
    return _sqlglot_lineage_nocache(
        sql=sql,
        schema_resolver=schema_resolver,
        default_db=default_db,
        default_schema=default_schema,
        override_dialect=override_dialect,
        generate_column_lineage=generate_column_lineage,
    )


def sqlglot_lineage(
    sql: sqlglot.exp.ExpOrStr,
    schema_resolver: SchemaResolverInterface,
    default_db: Optional[str] = None,
    default_schema: Optional[str] = None,
    override_dialect: Optional[DialectOrStr] = None,
    generate_column_lineage: bool = True,
) -> SqlParsingResult:
    # A result depends on the arguments and on what the resolver answers for the
    # tables in the query. Resolvers hash by identity, so a cached result is only ever
    # shared between queries using the same resolver object. That is safe as long as
    # the resolver's answers have not changed in between:
    # - Session with temp tables: the aggregator builds a resolver for each query, so
    #   there is nothing to share, and caching would only keep those resolvers alive.
    #   Its version is None and we skip the cache.
    # - No session ID: all such queries share one resolver, which gains temp tables as
    #   the run goes on. Its version goes in the cache key and changes when a temp
    #   table is added or altered, or a schema is registered, so a result from before
    #   that is not reused.
    # - Otherwise: the plain resolver, keyed by identity alone. Schemas registered with
    #   it after a query was cached are not picked up when that query repeats.
    # Errors are cached too, including column lineage timeouts, so a repeat of a query
    # that timed out is not retried.
    temp_tables_cache_version: Optional[Tuple[int, int]] = None
    if schema_resolver.includes_temp_tables():
        # Resolvers that match SchemaResolverInterface without subclassing it may
        # predate this method.
        get_version = getattr(schema_resolver, "temp_tables_cache_version", None)
        if get_version is not None:
            temp_tables_cache_version = get_version()
        if temp_tables_cache_version is None:
            return _sqlglot_lineage_nocache(
                sql=sql,
                schema_resolver=schema_resolver,
                default_db=default_db,
                default_schema=default_schema,
                override_dialect=override_dialect,
                generate_column_lineage=generate_column_lineage,
            )

    cached = _sqlglot_lineage_cached(
        sql=sql,
        schema_resolver=schema_resolver,
        default_db=default_db,
        default_schema=default_schema,
        override_dialect=override_dialect,
        generate_column_lineage=generate_column_lineage,
        temp_tables_cache_version=temp_tables_cache_version,
        dialect_settings_key=_dialect_settings_key(override_dialect),
    )
    # Some callers extend the lists in the result, which must not reach the cache.
    return _copy_result(cached)


@functools.lru_cache(maxsize=128)
def create_and_cache_schema_resolver(
    platform: str,
    env: str,
    graph: Optional[DataHubGraph] = None,
    platform_instance: Optional[str] = None,
    schema_aware: bool = True,
) -> SchemaResolver:
    return create_schema_resolver(
        platform=platform,
        env=env,
        graph=graph,
        platform_instance=platform_instance,
        schema_aware=schema_aware,
    )


def create_schema_resolver(
    platform: str,
    env: str,
    graph: Optional[DataHubGraph] = None,
    platform_instance: Optional[str] = None,
    schema_aware: bool = True,
) -> SchemaResolver:
    if graph and schema_aware:
        return graph._make_schema_resolver(
            platform=platform,
            platform_instance=platform_instance,
            env=env,
        )

    return SchemaResolver(
        platform=platform,
        platform_instance=platform_instance,
        env=env,
        graph=None,
    )


def create_lineage_sql_parsed_result(
    query: str,
    default_db: Optional[str],
    platform: str,
    platform_instance: Optional[str],
    env: str,
    default_schema: Optional[str] = None,
    graph: Optional[DataHubGraph] = None,
    schema_aware: bool = True,
    override_dialect: Optional[DialectOrStr] = None,
    generate_column_lineage: bool = True,
) -> SqlParsingResult:
    schema_resolver = create_schema_resolver(
        platform=platform,
        platform_instance=platform_instance,
        env=env,
        schema_aware=schema_aware,
        graph=graph,
    )

    needs_close: bool = True
    if graph and schema_aware:
        needs_close = False

    try:
        return sqlglot_lineage(
            query,
            schema_resolver=schema_resolver,
            default_db=default_db,
            default_schema=default_schema,
            override_dialect=override_dialect,
            generate_column_lineage=generate_column_lineage,
        )
    except Exception as e:
        return SqlParsingResult.make_from_error(e)
    finally:
        if needs_close:
            schema_resolver.close()


def _prepare_sql_query_list(
    queries: Union[str, List[str]], dialect: Optional[str] = None
) -> List[str]:
    if isinstance(queries, str):
        return [
            stmt for stmt in split_statements(queries, dialect=dialect) if stmt.strip()
        ]
    else:
        result: List[str] = []
        for q in queries:
            if q and str(q).strip():
                result.extend(
                    stmt
                    for stmt in split_statements(str(q), dialect=dialect)
                    if stmt.strip()
                )
        return result


def create_lineage_from_sql_statements(
    queries: Union[str, List[str]],
    default_db: Optional[str],
    platform: str,
    platform_instance: Optional[str],
    env: str,
    default_schema: Optional[str] = None,
    graph: Optional[DataHubGraph] = None,
    schema_aware: bool = True,
    is_temp_table: Optional[Callable[[str], bool]] = None,
    schema_resolver: Optional[SchemaResolver] = None,
) -> SqlParsingResult:
    """Parse multiple SQL statements and return merged lineage with temp table resolution.

    Processes all statements sequentially with a shared session, resolving temp table
    lineage to produce a single SqlParsingResult without temp tables.

    This is the multi-statement counterpart to create_lineage_sql_parsed_result().

    Args:
        queries: Either a single SQL string (which may contain multiple statements
                 separated by semicolons) or a list of SQL statement strings.
                 If a string is provided, it will be split into statements using
                 SQL-aware parsing that handles strings, comments, and keywords.
        default_db: Default database for unqualified table references
        platform: Data platform identifier (e.g., 'snowflake', 'postgres')
        platform_instance: Optional platform instance identifier
        env: Environment (e.g., 'PROD', 'DEV')
        default_schema: Optional default schema for unqualified table references
        graph: Optional DataHub graph client for schema resolution
        schema_aware: Whether to use schema-aware parsing
        is_temp_table: Optional predicate, given the table name in
                       ``db.schema.table`` form (the platform instance, if any,
                       is stripped before the predicate is called), returning
                       whether it is an intermediate temp table. Use it when the
                       dialect's own syntax does not mark them (e.g. Teradata
                       ``CREATE VOLATILE TABLE`` parsed under another platform's
                       dialect); such tables are then collapsed so lineage flows
                       through to the real base tables.
        schema_resolver: Optional resolver to use instead of building one per
                         call. The caller keeps ownership (it is not closed
                         here), so a resolver shared across many calls keeps
                         its schema cache and fetches each table at most once.

    Returns:
        SqlParsingResult containing merged lineage from all statements
    """
    from datahub.sql_parsing.sql_parsing_aggregator import (
        ObservedQuery,
        QueryMetadata,
        SqlParsingAggregator,
    )

    queries = _prepare_sql_query_list(queries, dialect=get_dialect_str(platform))

    if not queries:
        return SqlParsingResult.make_from_error(
            ValueError("No SQL statements provided")
        )

    needs_close: bool = True
    if schema_resolver is not None:
        needs_close = False
    else:
        schema_resolver = create_schema_resolver(
            platform=platform,
            platform_instance=platform_instance,
            env=env,
            schema_aware=schema_aware,
            graph=graph,
        )
        if graph and schema_aware:
            needs_close = False

    try:
        aggregator = SqlParsingAggregator(
            platform=platform,
            platform_instance=platform_instance,
            env=env,
            schema_resolver=schema_resolver,
            generate_lineage=True,
            generate_queries=False,
            generate_usage_statistics=False,
            generate_operations=False,
            generate_query_subject_fields=False,
            generate_query_usage_statistics=False,
            is_temp_table=is_temp_table,
        )

        try:
            session_id = str(uuid.uuid4())
            for query in queries:
                aggregator.add_observed_query(
                    observed=ObservedQuery(
                        query=query,
                        default_db=default_db,
                        default_schema=default_schema,
                        session_id=session_id,
                    )
                )

            resolved_by_id: Dict[str, QueryMetadata] = {}
            for query_id, query_meta in aggregator._query_map.items():
                resolved_by_id[query_id] = aggregator._resolve_query_with_temp_tables(
                    query_meta
                )

            # Invert _lineage_map (downstream → query_ids) so we can look up
            # each query's target table during the single-pass aggregation below.
            query_to_downstream: Dict[str, str] = {}
            for table_urn in aggregator._lineage_map:
                for query_id in aggregator._lineage_map[table_urn]:
                    query_to_downstream[query_id] = table_urn

            # Temp table creators produce CLL like "staging.id <- source.id"
            # where staging is a temp table. We must exclude these because
            # _resolve_query_with_temp_tables already traced downstream queries
            # through the temp tables to produce "target.id <- source.id".
            # Including both would create phantom CLL entries referencing temp
            # tables that don't appear in out_tables.
            temp_creator_ids: Set[str] = set()
            session_temp_data = aggregator._temp_lineage_map.get(session_id)
            if session_temp_data:
                for creator_ids in session_temp_data.values():
                    temp_creator_ids.update(creator_ids)

            # _lineage_map only tracks non-temp outputs, so its keys are
            # already the correct set of real downstream tables.
            all_out_tables: List[str] = list(aggregator._lineage_map.keys())
            in_tables: OrderedSet[str] = OrderedSet()
            min_confidence = 1.0
            has_resolved_queries = False
            all_column_lineage: List[ColumnLineageInfo] = []

            for query_id, resolved in resolved_by_id.items():
                if query_id in temp_creator_ids:
                    continue

                has_resolved_queries = True

                for upstream in resolved.upstreams:
                    in_tables.add(upstream)
                min_confidence = min(min_confidence, resolved.confidence_score)

                # Skip CLL for SELECT-only queries (no output table).
                downstream_urn: Optional[str] = query_to_downstream.get(query_id)
                if downstream_urn is not None:
                    all_column_lineage.extend(resolved.column_lineage)
        finally:
            aggregator.close()

        all_in_tables = list(in_tables)

        if not all_in_tables and not all_out_tables:
            return SqlParsingResult(
                in_tables=[],
                out_tables=[],
                column_lineage=None,
                debug_info=SqlParsingDebugInfo(
                    confidence=0.0,
                ),
            )

        return SqlParsingResult(
            in_tables=all_in_tables,
            out_tables=all_out_tables,
            column_lineage=all_column_lineage if all_column_lineage else None,
            debug_info=SqlParsingDebugInfo(
                confidence=min_confidence if has_resolved_queries else 0.0,
            ),
        )
    except Exception as e:
        return SqlParsingResult.make_from_error(e)
    finally:
        if needs_close:
            schema_resolver.close()


def infer_output_schema(result: SqlParsingResult) -> Optional[List[SchemaFieldClass]]:
    if result.column_lineage is None:
        return None

    output_schema = []
    for column_info in result.column_lineage:
        output_schema.append(
            SchemaFieldClass(
                fieldPath=column_info.downstream.column,
                type=(
                    column_info.downstream.column_type
                    or SchemaFieldDataTypeClass(type=NullTypeClass())
                ),
                nativeDataType=column_info.downstream.native_column_type or "",
            )
        )
    return output_schema


def view_definition_lineage_helper(
    result: SqlParsingResult, view_urn: str
) -> SqlParsingResult:
    if result.query_type is QueryType.SELECT or (
        result.out_tables and result.out_tables != [view_urn]
    ):
        # Some platforms (e.g. postgres) store only <select statement> from view definition
        # `create view V as <select statement>` . For such view definitions, `result.out_tables` and
        # `result.column_lineage[].downstream` are empty in `sqlglot_lineage` response, whereas upstream
        # details and downstream column details are extracted correctly.
        # Here, we inject view V's urn in `result.out_tables` and `result.column_lineage[].downstream`
        # to get complete lineage result.

        # Some platforms(e.g. mssql) may have slightly different view name in view definition than
        # actual view name used elsewhere. Therefore we overwrite downstream table for such cases as well.

        result.out_tables = [view_urn]
        if result.column_lineage:
            for col_result in result.column_lineage:
                col_result.downstream.table = view_urn
    return result
