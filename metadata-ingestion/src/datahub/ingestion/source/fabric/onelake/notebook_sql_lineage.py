"""Table and column lineage from the SQL statements in a Fabric notebook's source.

Spark-plan lineage only sees writes that a notebook run performs. A statement
such as ``CREATE MATERIALIZED LAKE VIEW ... AS SELECT`` writes no table inside
the notebook's Spark session (Fabric fills the view in a separate refresh), and
``CREATE ... IF NOT EXISTS`` does nothing at all once the object exists. The
definition still states exactly which tables feed the output and how each column
is derived, so it is read from the source text instead.

Handles ``CREATE [OR REPLACE] [MATERIALIZED LAKE] VIEW|TABLE ... AS SELECT``
and ``INSERT INTO|OVERWRITE ... SELECT``, in the SQL and ``%%sql`` cells of both
notebook source formats (``-- CELL`` and ``# CELL``). Temporary views are
followed through, so a table created from one inherits its upstreams.
"""

import json
import logging
import re
from dataclasses import dataclass, field
from typing import Callable, Dict, FrozenSet, List, Optional, Set, Tuple

from datahub.emitter.mce_builder import make_dataset_urn
from datahub.metadata.urns import DatasetUrn
from datahub.sql_parsing._models import _TableName
from datahub.sql_parsing.schema_resolver import SchemaInfo
from datahub.sql_parsing.sqlglot_lineage import SqlParsingResult, sqlglot_lineage

logger = logging.getLogger(__name__)

_SPARK_PLATFORM = "spark"
_SPARK_DIALECT = "spark"
# Tables with no schema in the statement live in the lakehouse's default schema.
_DEFAULT_SCHEMA = "dbo"

_CELL_START = re.compile(r"^(?:--|#) CELL \*+\s*$")
_METADATA_START = re.compile(r"^(?:--|#) METADATA \*+\s*$")
_META_LINE = re.compile(r"^(?:--|#) META ?(.*)$")
_MAGIC_LINE = re.compile(r"^(?:--|#) MAGIC ?(.*)$")
_SQL_MAGIC = re.compile(r"^%%\s*(?:sql|sparksql)\s*$", re.IGNORECASE)
_OTHER_MAGIC = re.compile(r"^%%")
_SQL_CELL_LANGUAGES = frozenset({"sparksql", "sql"})

_NAME = r"(?:`[^`]+`|[\w$-]+)"
_QUALIFIED_NAME = rf"{_NAME}(?:\s*\.\s*{_NAME}){{0,2}}"
_CREATE = re.compile(
    r"^\s*CREATE\s+(?:OR\s+REPLACE\s+)?"
    r"(?P<temp>(?:GLOBAL\s+)?TEMP(?:ORARY)?\s+)?"
    r"(?:MATERIALIZED\s+LAKE\s+VIEW|MATERIALIZED\s+VIEW|VIEW|TABLE)\s+"
    r"(?:IF\s+NOT\s+EXISTS\s+)?"
    rf"(?P<name>{_QUALIFIED_NAME})(?P<rest>.*)$",
    re.IGNORECASE | re.DOTALL,
)
_AS_SELECT = re.compile(r"\bAS\b\s*(?=\(?\s*(?:SELECT|WITH)\b)", re.IGNORECASE)
_INSERT = re.compile(r"^\s*INSERT\s+(?:INTO|OVERWRITE)\b", re.IGNORECASE)


@dataclass(frozen=True)
class SqlTableName:
    """A lakehouse table as written in SQL, lower-cased."""

    lakehouse: str
    schema: str
    table: str


@dataclass(frozen=True)
class DefaultLakehouse:
    """The lakehouse a notebook is attached to, from its ``META`` block."""

    id: Optional[str]
    name: Optional[str]
    workspace_id: Optional[str]


@dataclass
class NotebookSqlSource:
    default_lakehouse: Optional[DefaultLakehouse] = None
    statements: List[str] = field(default_factory=list)


@dataclass
class SqlWrite:
    """A table the notebook's SQL defines or fills, with what feeds it."""

    output: SqlTableName
    inputs: FrozenSet[SqlTableName]
    columns: Dict[str, Set[Tuple[SqlTableName, str]]]


@dataclass
class _Cell:
    lines: List[str] = field(default_factory=list)
    meta: List[str] = field(default_factory=list)


def _parse_meta(lines: List[str]) -> Dict[str, object]:
    try:
        parsed = json.loads("\n".join(lines))
    except ValueError:
        return {}
    return parsed if isinstance(parsed, dict) else {}


def _default_lakehouse(meta: Dict[str, object]) -> Optional[DefaultLakehouse]:
    dependencies = meta.get("dependencies")
    lakehouse = (
        dependencies.get("lakehouse") if isinstance(dependencies, dict) else None
    )
    if not isinstance(lakehouse, dict) or not lakehouse.get("default_lakehouse"):
        return None
    name = lakehouse.get("default_lakehouse_name")
    workspace_id = lakehouse.get("default_lakehouse_workspace_id")
    return DefaultLakehouse(
        id=str(lakehouse["default_lakehouse"]),
        name=name if isinstance(name, str) else None,
        workspace_id=workspace_id if isinstance(workspace_id, str) else None,
    )


def _split_cells(content: str) -> Tuple[Dict[str, object], List[_Cell]]:
    """Split notebook source into its header ``META`` and its cells."""
    header = _Cell()
    cells: List[_Cell] = []
    current = header
    in_meta = False
    for line in content.splitlines():
        if _CELL_START.match(line):
            current = _Cell()
            cells.append(current)
            in_meta = False
        elif _METADATA_START.match(line):
            in_meta = True
        elif in_meta:
            meta_line = _META_LINE.match(line)
            if meta_line:
                current.meta.append(meta_line.group(1))
        else:
            current.lines.append(line)
    return _parse_meta(header.meta), [cell for cell in cells if cell.lines or cell.meta]


def _sql_text(cell: _Cell) -> Optional[str]:
    """The SQL in a cell, or None when the cell is another language."""
    lines = [
        m.group(1) if (m := _MAGIC_LINE.match(line)) else line for line in cell.lines
    ]
    body = [line for line in lines if line.strip()]
    first = body[0].strip() if body else ""
    if _OTHER_MAGIC.match(first) and not _SQL_MAGIC.match(first):
        return None
    language = _parse_meta(cell.meta).get("language")
    if not _SQL_MAGIC.match(first) and language not in _SQL_CELL_LANGUAGES:
        return None
    if _SQL_MAGIC.match(first):
        lines = lines[lines.index(body[0]) + 1 :]
    return "\n".join(lines)


def split_statements(sql: str) -> List[str]:
    """Split on top-level ``;``, dropping comments and honouring quoted text."""
    statements: List[str] = []
    buffer: List[str] = []
    quote: Optional[str] = None
    i = 0
    while i < len(sql):
        char = sql[i]
        if quote:
            buffer.append(char)
            if char == "\\" and quote != "`" and i + 1 < len(sql):
                buffer.append(sql[i + 1])
                i += 1
            elif char == quote:
                quote = None
        elif char in ("'", '"', "`"):
            quote = char
            buffer.append(char)
        elif sql.startswith("--", i):
            end = sql.find("\n", i)
            i = len(sql) if end == -1 else end
            continue
        elif sql.startswith("/*", i):
            end = sql.find("*/", i + 2)
            i = len(sql) if end == -1 else end + 2
            buffer.append(" ")
            continue
        elif char == ";":
            statements.append("".join(buffer))
            buffer = []
        else:
            buffer.append(char)
        i += 1
    statements.append("".join(buffer))
    return [s.strip() for s in statements if s.strip()]


def parse_notebook_sql_source(content: str) -> NotebookSqlSource:
    header_meta, cells = _split_cells(content)
    source = NotebookSqlSource(default_lakehouse=_default_lakehouse(header_meta))
    for cell in cells:
        sql = _sql_text(cell)
        if sql:
            source.statements.extend(split_statements(sql))
    return source


@dataclass(frozen=True)
class _Normalized:
    sql: str
    is_temp: bool


def _normalize_statement(statement: str) -> Optional[_Normalized]:
    """Reduce a statement to ``CREATE VIEW name AS <select>`` or an ``INSERT``.

    Fabric's materialized-lake-view syntax and the many table/view options
    (``COMMENT``, ``PARTITIONED BY``, constraints) are not needed for lineage and
    are not all understood by the SQL parser, so the header is dropped.
    """
    if _INSERT.match(statement):
        return _Normalized(statement, is_temp=False)
    create = _CREATE.match(statement)
    if not create:
        return None
    query = _AS_SELECT.search(create.group("rest"))
    if not query:
        return None
    return _Normalized(
        f"CREATE VIEW {create.group('name')} AS {create.group('rest')[query.end() :]}",
        is_temp=bool(create.group("temp")),
    )


class _NotebookSchemaResolver:
    """Resolves tables to ``spark`` URNs named ``lakehouse.schema.table``.

    Column lists come from the schemas already ingested, so ``SELECT *`` and
    unqualified columns across several tables resolve.
    """

    platform = _SPARK_PLATFORM
    platform_instance: Optional[str] = None

    def __init__(
        self, columns_of: Callable[[SqlTableName], Optional[List[str]]]
    ) -> None:
        self._columns_of = columns_of

    def includes_temp_tables(self) -> bool:
        return False

    def resolve_table(self, table: _TableName) -> Tuple[str, Optional[SchemaInfo]]:
        parts = [p for p in (table.database, table.db_schema, table.table) if p]
        urn = make_dataset_urn(_SPARK_PLATFORM, ".".join(parts).lower(), "PROD")
        name = _table_from_urn(urn)
        columns = self._columns_of(name) if name else None
        return urn, ({column: "string" for column in columns} if columns else None)


def _table_from_urn(urn: str) -> Optional[SqlTableName]:
    parts = DatasetUrn.from_string(urn).name.split(".")
    if len(parts) != 3 or not all(parts):
        return None
    return SqlTableName(lakehouse=parts[0], schema=parts[1], table=parts[2])


@dataclass
class _Lineage:
    inputs: Set[SqlTableName] = field(default_factory=set)
    columns: Dict[str, Set[Tuple[SqlTableName, str]]] = field(default_factory=dict)


def _lineage_of(
    result: SqlParsingResult, temp_views: Dict[SqlTableName, _Lineage]
) -> Optional[Tuple[SqlTableName, _Lineage]]:
    if len(result.out_tables) != 1:
        return None
    output = _table_from_urn(result.out_tables[0])
    if output is None:
        return None

    lineage = _Lineage()
    for urn in result.in_tables:
        table = _table_from_urn(urn)
        if table is None:
            continue
        upstream = temp_views.get(table)
        lineage.inputs.update(upstream.inputs if upstream else {table})

    for info in result.column_lineage or []:
        refs: Set[Tuple[SqlTableName, str]] = set()
        for ref in info.upstreams:
            table = _table_from_urn(ref.table)
            if table is None:
                continue
            upstream = temp_views.get(table)
            if upstream is None:
                refs.add((table, ref.column.lower()))
            else:
                refs.update(upstream.columns.get(ref.column.lower(), set()))
        if refs:
            lineage.columns[info.downstream.column.lower()] = refs
    return output, lineage


def analyze_notebook_sql(
    source: NotebookSqlSource,
    *,
    columns_of: Callable[[SqlTableName], Optional[List[str]]],
    on_parse_error: Optional[Callable[[Exception], None]] = None,
) -> List[SqlWrite]:
    """Lineage for every table the notebook's SQL creates or fills.

    Tables written more than once keep the lineage of the last statement, as
    ``CREATE OR REPLACE`` and ``INSERT OVERWRITE`` replace what came before.
    """
    default = source.default_lakehouse
    default_db = default.name if default and default.name else None
    temp_views: Dict[SqlTableName, _Lineage] = {}
    # Lets a later ``SELECT *`` over a temporary view expand to its columns.
    temp_columns: Dict[SqlTableName, List[str]] = {}
    resolver = _NotebookSchemaResolver(
        lambda table: temp_columns.get(table) or columns_of(table)
    )
    writes: Dict[SqlTableName, SqlWrite] = {}

    for statement in source.statements:
        normalized = _normalize_statement(statement)
        if normalized is None:
            continue
        result = sqlglot_lineage(
            normalized.sql,
            schema_resolver=resolver,
            default_db=default_db,
            default_schema=_DEFAULT_SCHEMA,
            override_dialect=_SPARK_DIALECT,
        )
        error = result.debug_info.table_error
        if error is not None:
            logger.debug("Could not parse notebook SQL statement: %s", error)
            if on_parse_error is not None:
                on_parse_error(error)
            continue
        parsed = _lineage_of(result, temp_views)
        if parsed is None:
            continue
        output, lineage = parsed
        if normalized.is_temp:
            temp_views[output] = lineage
            temp_columns[output] = list(lineage.columns)
        else:
            writes[output] = SqlWrite(
                output=output,
                inputs=frozenset(lineage.inputs - {output}),
                columns=lineage.columns,
            )
    return list(writes.values())
