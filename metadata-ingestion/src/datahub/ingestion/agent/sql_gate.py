"""The scope gate for `probe run sql`: one SELECT that reads only catalog relations.

Fail-closed at every step. Refused: an unresolvable dialect or unparseable query;
a write anywhere in the tree; a vendor function, unless the connector lists it as
a catalog table function and it is called in that shape; a model call, decryption, a file
or secret read, or a sequence increment; server or session state; a withheld
column name, an alias column list or a NATURAL JOIN; a reference outside
the connector's CatalogScope; and a query that reads no relation at all.

The gate bounds which relations a query may name, and the credential's grants
bound what those relations show. A query that escapes the gate is a security bug.
"""

from dataclasses import dataclass, field, replace
from typing import Dict, FrozenSet, List, Literal, Optional, Set, Tuple

import sqlglot
from sqlglot import exp
from sqlglot.tokens import TokenType

from datahub.ingestion.agent.verdicts import ProbeArgumentError
from datahub.sql_parsing.sql_parsing_common import get_dialect_str
from datahub.sql_parsing.sqlglot_utils import get_dialect

# The one schema that is catalog metadata by definition, in every dialect that has
# it. Everything beyond this is the connector's to declare.
INFORMATION_SCHEMA = "information_schema"

# The MySQL protocol's information_schema views holding other sessions' SQL
# text (PROCESSLIST.INFO, INNODB_TRX.trx_query), WHERE-clause literals and
# IDENTIFIED BY passwords included. Withheld by default, so a scope admitting
# information_schema whole cannot forget them; where they do not exist,
# withholding them changes nothing.
SESSION_TEXT_RELATIONS: FrozenSet[str] = frozenset({"processlist", "innodb_trx"})

# Prefixed to a name that must match no scope entry (a quoted name outside the
# dialect's folded case, a quoted part of a table function's name, or a
# non-ASCII one): entries never hold a quote.
_OTHER_CASE_MARK = '"'


@dataclass(frozen=True)
class CatalogScope:
    """What one dialect considers catalog metadata, declared per connector
    (SQLCommonConfig.probe_catalog_scope, or a provider's catalog_scope).

    Prefer `relations` over `schemas`: a vendor catalog schema is rarely wholly
    metadata (query logs carry WHERE-clause literals), and a whole-schema allow
    with exclusions is a denylist that admits the next such view by default.

    A ceiling, not the bound: the recipe's credential decides what an admitted
    relation reveals. Even `information_schema` can hold other sessions' SQL
    text, so the default withholds SESSION_TEXT_RELATIONS, and a connector whose
    dialect keeps more there adds them to `excluded_relations`.
    """

    # Whole schemas whose every relation is metadata by definition.
    schemas: FrozenSet[str] = field(
        default_factory=lambda: frozenset({INFORMATION_SCHEMA})
    )

    # Individually permitted relations, for a schema that is not wholly safe.
    # "schema.relation", or a bare name where the dialect exposes the relation
    # unqualified (Oracle's dictionary views are public synonyms).
    relations: FrozenSet[str] = field(default_factory=frozenset)

    # Relations refused inside a permitted schema; sound only where the schema
    # is metadata apart from a known few. A scope that sets its own replaces
    # the default, so it keeps SESSION_TEXT_RELATIONS by naming them too.
    excluded_relations: FrozenSet[str] = field(
        default_factory=lambda: SESSION_TEXT_RELATIONS
    )

    # Split an identifier slot holding dots into path parts. Some parsers leave
    # a path's dots inside one slot (`ds.INFORMATION_SCHEMA.TABLES` with the
    # name slot `INFORMATION_SCHEMA.TABLES`), and such a reference matches
    # nothing until it is split. Safe only where an identifier cannot contain a
    # dot: elsewhere a quoted user table named "information_schema.tables"
    # would split into a permitted path. False keeps every slot whole, so such
    # a reference is refused rather than misread.
    split_dotted_identifiers: bool = False

    # The case the dialect folds unquoted identifiers to, where a quoted one is
    # case-sensitive (Snowflake and Oracle fold to upper, Postgres and Redshift
    # to lower). Quoted in any other case, a name is a different object from the
    # catalog one of that name, so it matches no entry; matching is otherwise
    # case-insensitive. None leaves it to the query's dialect
    # (_DIALECT_UNQUOTED_CASE): case-insensitive, quoted or not, unless that
    # dialect folds.
    unquoted_case: Optional[Literal["upper", "lower"]] = None

    # Vendor table functions whose rows are catalog metadata, as
    # "schema.function". Admitted only when called as TABLE(...) in FROM,
    # qualified with unquoted identifiers that match an entry, and given string
    # literals alone (_admitted_table_function). Name each one: a schema's other
    # table functions can read query text (Snowflake's QUERY_HISTORY()).
    table_functions: FrozenSet[str] = field(default_factory=frozenset)

    def permits_path(self, parts: List[str]) -> bool:
        """Whether a reference, given as its dotted path parts, is in scope.

        A `relations` entry matches the reference's suffix, so it pins as much of
        the path as it needs: three parts pin the catalog too, the only way to
        tell a system schema from a user schema of the same name. Bare entries
        are for permits_unqualified only; suffix-matching them would admit a user
        table named like a dictionary view under any schema.
        """
        schema, relation = parts[-2], parts[-1]
        if not (schema.isascii() and relation.isascii()):
            # Every catalog name is ASCII, and Python's case mapping is wider
            # than SQL's: a lookalike could lower-case onto an entry, or past an
            # exclusion.
            return False
        if schema.lower() in {s.lower() for s in self.schemas}:
            # A relation quoted in another case (_as_matched) is not the catalog's.
            if relation.startswith(_OTHER_CASE_MARK):
                return False
            return relation.lower() not in {r.lower() for r in self.excluded_relations}
        return _matches_an_entry(self.relations, parts)

    def permits_table_function(self, parts: List[str]) -> bool:
        """Whether a function call, given as its qualifier parts and name, is a
        listed table function. Matched like `relations`, so a bare entry or an
        unqualified call never matches."""
        return _matches_an_entry(self.table_functions, parts)

    def permits(self, schema: str, relation: str) -> bool:
        return self.permits_path([schema, relation])

    def permits_unqualified(self, relation: str) -> bool:
        return relation.isascii() and relation.lower() in {
            r.lower() for r in self.relations if "." not in r
        }

    def describe(self) -> str:
        """What to tell a caller whose reference was refused."""
        parts = [f"schemas {sorted(self.schemas)}"] if self.schemas else []
        if self.relations:
            parts.append(f"{len(self.relations)} individually listed relations")
        return " and ".join(parts) or "nothing"


def _matches_an_entry(entries: FrozenSet[str], parts: List[str]) -> bool:
    """Whether a dotted entry of two or more parts matches the path's suffix."""
    # Every catalog name is ASCII, and Python's case mapping is wider than SQL's
    # (the Kelvin sign lower-cases to an ASCII "k"), so a non-ASCII part matches
    # no entry. It can still be the database in front of a matched suffix.
    lowered = [
        part.lower() if part.isascii() else _OTHER_CASE_MARK + part for part in parts
    ]
    for entry in entries:
        entry_parts = entry.lower().split(".")
        if len(entry_parts) < 2 or len(entry_parts) > len(lowered):
            # Bare, or longer than the reference: cannot be shown to match.
            continue
        if lowered[-len(entry_parts) :] == entry_parts:
            return True
    return False


_DEFAULT_SCOPE = CatalogScope()

# sqlglot leaves vendor functions as exp.Anonymous, and every known way to read
# data without naming a table is one (pg_read_file, dblink, SYSTEM$...,
# EXTERNAL_QUERY). Refusing the class is fail-closed where a denylist of names
# could never be complete. Add a function only once it is shown to return
# catalog metadata and to read no user rows or host files.
_ALLOWED_VENDOR_FUNCTIONS: FrozenSet[str] = frozenset()


# A refusal names the SQL keyword: sqlglot's node name can mislead (FLUSH
# PRIVILEGES parses to an Alias).
_STATEMENT_KEYWORDS: Dict[type, str] = {
    node: keyword
    for node, keyword in (
        (getattr(exp, name, None), keyword)
        for name, keyword in (
            ("Insert", "INSERT"),
            ("Update", "UPDATE"),
            ("Delete", "DELETE"),
            ("Drop", "DROP"),
            ("Create", "CREATE"),
            ("Alter", "ALTER"),
            ("Merge", "MERGE"),
            # `SELECT ... INTO tbl` creates a table (MSSQL, Postgres); sqlglot
            # models it as an arg of the Select, not as a Create or Insert.
            ("Into", "SELECT ... INTO"),
            # `FOR UPDATE` / `FOR SHARE` holds row locks that can block a
            # writer; also an arg of the Select.
            ("Lock", "row-locking SELECT"),
        )
    )
    if node is not None
}


# The same node types for a walk of the whole tree, plus Command: a nested
# statement sqlglot cannot model is as unclearable as a top-level one.
_WRITE_NODES: Tuple[type, ...] = tuple(_STATEMENT_KEYWORDS) + (exp.Command,)


class SqlScopeError(ProbeArgumentError):
    """A query refused as not a read of catalog metadata: the caller's to fix
    (exit 2). The gate bounds what a query may name; the database's grants bound
    what it can see (see probe_interface.md)."""


def check_query_scope(
    sql: str, platform: str, scope: Optional[CatalogScope] = None
) -> None:
    """Raise SqlScopeError unless `sql` is a single SELECT over catalog metadata.

    `scope` is the connector's declared catalog; absent one, `information_schema`
    only. Every doubt is a refusal, never a warning or a guess.
    """
    dialect = _resolve_dialect(platform)
    permitted = _with_dialect_folding(scope or _DEFAULT_SCOPE, dialect)
    _refuse_comments(sql, dialect)
    statement = _parse_single_statement(sql, dialect, platform)

    if isinstance(statement, exp.Command):
        # A statement sqlglot does not model: what it touches cannot be seen.
        raise SqlScopeError(
            f"the probe could not analyze this statement on '{platform}'; "
            f"only SELECT queries over catalog metadata are permitted"
        )
    if not isinstance(statement, exp.Query):
        keyword = _STATEMENT_KEYWORDS.get(type(statement))
        if keyword:
            article = "an" if keyword[0] in "AEIOU" else "a"
            raise SqlScopeError(
                f"only SELECT queries are permitted; this is {article} {keyword} "
                f"statement"
            )
        raise SqlScopeError(
            "only SELECT queries over catalog metadata are permitted; this "
            "statement is not a SELECT"
        )

    # Writes are judged over the whole tree, not the root: a Postgres
    # data-modifying CTE (`WITH x AS (DELETE FROM t RETURNING 1) SELECT * FROM
    # x`) is a Select whose body deletes, and its target resolves to the real
    # table, never the CTE. First, since a write is refused whatever it touches.
    # Annotated: find_all cannot infer the element type from a Tuple[type, ...].
    write: exp.Expr
    for write in statement.find_all(*_WRITE_NODES):
        keyword = _STATEMENT_KEYWORDS.get(type(write))
        # Rewrite guidance names a CTE only when the write is in one.
        in_cte = any(isinstance(ancestor, exp.CTE) for ancestor in _ancestors(write))
        because = (
            " A data-modifying CTE is still a write, however the query reads "
            "at the top level."
            if in_cte
            else " It is refused wherever it appears, including nested inside a SELECT."
        )
        raise SqlScopeError(
            f"only SELECT queries are permitted; this contains "
            f"{'a ' + keyword if keyword else 'a statement'} "
            f"that the probe cannot clear as read-only.{because}"
        )

    # Before the table walk: `SELECT pg_read_file('/etc/passwd')` names no table.
    _check_functions(statement, dialect, permitted)
    _check_table_calls(statement, permitted)
    _check_server_state(statement, dialect)
    # The first of two layers over redact.WITHHELD_COLUMN_NAMES, deliberately
    # one constant: the gate refuses a query naming a withheld column (the
    # caller chooses output names), mask_identity_columns covers `SELECT *`.
    # Not per connector, so the layers cannot disagree and none has to opt in.
    _check_withheld_columns(statement)

    saw_relation = False
    for table in statement.find_all(exp.Table):
        # `or` would short-circuit and stop checking the rest.
        if _check_table(table, scope=permitted):
            saw_relation = True
    # A listed table function is a catalog read too; _check_functions has
    # already refused every other vendor function.
    if any(
        _admitted_table_function(func, permitted)
        for func in statement.find_all(exp.Anonymous)
    ):
        saw_relation = True

    # A query reading no physical relation computes from server state
    # (`SELECT VERSION()`), including builtins sqlglot models as their own
    # nodes. A CTE alias parses as exp.Table but is not a relation.
    if not saw_relation:
        raise SqlScopeError(
            "a probe query must read from a catalog relation (for example a "
            "table in information_schema); this query names none, so it "
            "inspects server state rather than catalog metadata"
        )


def _ancestors(node: exp.Expr) -> List[exp.Expr]:
    """The node's parents, innermost first."""
    chain: List[exp.Expr] = []
    current = node.parent
    while current is not None:
        chain.append(current)
        current = current.parent
    return chain


def _check_withheld_columns(statement: exp.Expr) -> None:
    """Refuse a query that names a column whose values are withheld.

    Masking matches the driver's output names, which the caller chooses
    (`user_name AS u`, `LOWER(user_name)`, `ARRAY_AGG(user_name)`), so the name
    is refused wherever it is written, WHERE included. `SELECT *` names none and
    is left to the masker. Refused outright, since each hides a name from both
    layers: an alias column list (`AS t(a, b)` renames positionally), a NATURAL
    JOIN, and `USING` names (sqlglot keeps them as Identifiers, not Columns).
    """
    # lazy: redact is cheap, but this keeps the import beside its one use
    from datahub.ingestion.agent.redact import WITHHELD_COLUMN_NAMES

    for alias in statement.find_all(exp.TableAlias):
        if alias.args.get("columns"):
            raise SqlScopeError(
                "an alias column list can rename a withheld column out of "
                "sight of both the name check and the output masker, so this "
                "probe does not accept one; alias the table alone, or "
                "`SELECT *` and read the real column names"
            )

    # Refused rather than resolved: the shared columns need schemas the gate
    # does not have.
    for join in statement.find_all(exp.Join):
        if str(join.args.get("method") or "").upper() == "NATURAL":
            raise SqlScopeError(
                "a NATURAL JOIN matches columns implicitly, so it can join on "
                "a withheld column without naming it; say what you are joining "
                "on with ON or USING"
            )

    using_names = [
        identifier
        for join in statement.find_all(exp.Join)
        for identifier in (join.args.get("using") or [])
        if isinstance(identifier, exp.Identifier)
    ]

    for column in list(statement.find_all(exp.Column)) + using_names:
        if column.name.lower() in WITHHELD_COLUMN_NAMES:
            raise SqlScopeError(
                f"'{column.name}' names a person rather than describing shape, "
                f"so this probe does not return it. The relation is readable -- "
                f"select the columns you need, or `SELECT *`, where the value is "
                f"masked on the way out"
            )


# Functions sqlglot models, so the Anonymous rule below never sees them, that reach
# past their arguments: model invocations, decryption, file and secret reads, and
# sequence increments, which write. Matched by class name, with the AI/ML/Decrypt
# families by prefix, so the same names are refused on every sqlglot version and
# a new member of a family is refused as soon as sqlglot models it.
_REFUSED_FUNCTION_PREFIXES: Tuple[str, ...] = ("AI", "ML", "Decrypt")
_REFUSED_FUNCTION_CLASSES: FrozenSet[str] = frozenset(
    {
        # BigQuery's AI.GENERATE_* / ML.GENERATE_* model calls. Not a Generate
        # prefix: GENERATE_SERIES and GENERATE_DATE_ARRAY are plain functions.
        "GenerateBool",
        "GenerateDouble",
        "GenerateEmbedding",
        "GenerateInt",
        "GenerateTable",
        "GenerateText",
        "FeaturesAtTime",
        "Predict",
        "VectorSearch",
        "ReadCSV",
        "ReadParquet",
        "ToFile",
        # Databricks secret(); sqlglot models it from 30.22, before which it is
        # exp.Anonymous and refused by the vendor-function rule.
        "Secret",
        "NextValueFor",
    }
)
# `seq.NEXTVAL` / `seq.CURRVAL` (Snowflake, Oracle) parse as a column of the sequence.
_SEQUENCE_PSEUDOCOLUMNS: FrozenSet[str] = frozenset({"nextval", "currval"})


def _is_refused_function(func: exp.Func) -> bool:
    name = type(func).__name__
    # The prefix must end the name or start a new word: AIClassify, Decrypt,
    # DecryptRaw, but not a class that merely begins with those letters.
    return name in _REFUSED_FUNCTION_CLASSES or any(
        name == prefix or (name.startswith(prefix) and name[len(prefix)].isupper())
        for prefix in _REFUSED_FUNCTION_PREFIXES
    )


def _function_label(func: exp.Func, dialect: sqlglot.Dialect) -> str:
    """The function's name as the query wrote it: `ML.FORECAST`, not the
    `M_L_FORECAST` that sql_name() makes of the MLForecast class."""
    # BigQuery's AI.* / ML.* calls parse as a Dot around the function, which on
    # its own renders without the namespace.
    node: exp.Expr = func
    while isinstance(node.parent, exp.Dot):
        node = node.parent
    return node.sql(dialect=dialect).split("(", 1)[0].strip()


def _qualifier_identifiers(node: exp.Expr) -> Optional[List[exp.Identifier]]:
    """The identifiers of a dotted qualifier (`my_db.information_schema`), or
    None when any part is something other than an identifier."""
    if isinstance(node, exp.Identifier):
        return [node]
    if isinstance(node, exp.Dot) and isinstance(node.expression, exp.Identifier):
        head = _qualifier_identifiers(node.this)
        return None if head is None else head + [node.expression]
    return None


def _admitted_table_function(func: exp.Anonymous, scope: CatalogScope) -> bool:
    """Whether `func` is a table function the scope lists, called in the one
    shape that runs it: TABLE(<schema>.<function>(<string literals>)) in FROM.

    Each condition closes a way the same name could run something else.
    Unqualified, the name resolves through the session's search path, where a
    user function can come first; a quoted schema or function name is
    case-sensitive on Snowflake and can name a schema other than the system one;
    a column or subquery argument feeds it another relation's values. A quoted
    database in front of the schema is still that database's catalog, and a
    database whose name has lower-case letters can only be written quoted.
    """
    if not scope.table_functions:
        return False
    qualified = func.parent
    if not (isinstance(qualified, exp.Dot) and qualified.expression is func):
        return False
    table_call = qualified.parent
    if not isinstance(table_call, exp.TableFromRows):
        return False
    container = table_call.parent
    # `JOIN LATERAL TABLE(...)` wraps the call in one Lateral; the arguments
    # are still checked below, so a correlated column is refused either way.
    if isinstance(container, exp.Lateral) and container.this is table_call:
        container = container.parent
    if not isinstance(container, (exp.From, exp.Join)):
        return False
    qualifier = _qualifier_identifiers(qualified.this)
    if qualifier is None:
        return False
    if not all(
        isinstance(argument, exp.Literal) and argument.is_string
        for argument in func.expressions
    ):
        return False
    name = (
        func.this
        if isinstance(func.this, exp.Identifier)
        else exp.to_identifier(func.name)
    )
    # A quoted part matches no entry, so only a part ahead of the matched
    # suffix (the database) may be quoted.
    return scope.permits_table_function(
        [
            _OTHER_CASE_MARK + identifier.name if identifier.quoted else identifier.name
            for identifier in qualifier + [name]
        ]
    )


def _check_table_calls(statement: exp.Expr, scope: CatalogScope) -> None:
    """Refuse every TABLE(...) but a listed table function, and every name
    resolved at run time.

    sqlglot parses TABLE('<name>') and TABLE(IDENTIFIER('<name>')) into a
    TableFromRows holding a string, not an exp.Table, so the table walk never
    sees what they read; IDENTIFIER('<name>') is a DynamicIdentifier wherever it
    stands. Beside a real catalog table such a query would also pass the
    must-read-a-relation rule. Only the one call shape _admitted_table_function
    clears may stand inside TABLE(...).
    """
    for dynamic in statement.find_all(exp.DynamicIdentifier):
        raise SqlScopeError(
            f"'{dynamic.sql()}' names its object at run time, so the probe cannot "
            f"check what it reads; name catalog tables directly"
        )
    for table_call in statement.find_all(exp.TableFromRows):
        call = table_call.this
        if (
            isinstance(call, exp.Dot)
            and isinstance(call.expression, exp.Anonymous)
            and _admitted_table_function(call.expression, scope)
        ):
            continue
        raise SqlScopeError(
            "TABLE(...) here reads an object the probe cannot check; only a "
            "catalog table function this source lists may be called in "
            "TABLE(...), e.g. TABLE(<database>.information_schema.<function>("
            "'<object>', '<domain>'))"
        )


def _check_functions(
    statement: exp.Expr, dialect: sqlglot.Dialect, scope: CatalogScope
) -> None:
    for func in statement.find_all(exp.Func):
        if _is_refused_function(func):
            raise SqlScopeError(
                f"'{_function_label(func, dialect)}' reaches beyond catalog metadata (a model, a "
                f"secret, a file or a sequence); only standard SQL over catalog "
                f"tables is permitted"
            )
    for column in statement.find_all(exp.Column):
        if column.table and column.name.lower() in _SEQUENCE_PSEUDOCOLUMNS:
            raise SqlScopeError(
                f"'{column.table}.{column.name}' advances or reads a sequence, which "
                f"is not catalog metadata; only SELECTs over catalog tables are "
                f"permitted"
            )
    for func in statement.find_all(exp.Anonymous):
        if func.name.lower() in _ALLOWED_VENDOR_FUNCTIONS:
            continue
        if _admitted_table_function(func, scope):
            continue
        listed = sorted(
            entry
            for entry in scope.table_functions
            if entry.lower().rsplit(".", 1)[-1] == func.name.lower()
        )
        if listed:
            # Database-qualified: the probe session may have no current
            # database, where the schema alone does not resolve.
            raise SqlScopeError(
                f"'{func.name}' is read only as TABLE(<database>.{listed[0]}(...)) "
                f"in FROM, qualified with that schema unquoted and given string "
                f"literals alone, e.g. SELECT * FROM "
                f"TABLE(<database>.{listed[0]}('<object>', '<domain>'))"
            )
        raise SqlScopeError(
            f"'{func.name}' is a vendor-specific function whose output the probe "
            f"cannot verify as catalog metadata; only standard SQL over catalog "
            f"tables is permitted"
        )


# Server and session state sqlglot models as first-class nodes, so neither
# _check_functions nor, beside a real table, the must-read-a-relation rule sees
# them. Clock builtins are absent: they disclose nothing. Every other CURRENT_*
# builtin is refused by _check_server_state below, by class name.
_SERVER_STATE_NODES: Dict[type, str] = {
    node: label
    for node, label in (
        (getattr(exp, name, None), label)
        for name, label in (
            ("CurrentUser", "CURRENT_USER"),
            ("SessionUser", "SESSION_USER"),
            ("CurrentVersion", "VERSION()"),
            ("CurrentSchema", "CURRENT_SCHEMA"),
        )
    )
    if node is not None
}


_CLOCK_FUNCTIONS: FrozenSet[str] = frozenset(
    {
        "CurrentDate",
        "CurrentDatetime",
        "CurrentTime",
        "CurrentTimestamp",
        "CurrentTimestampLTZ",
        # The session's time zone: it says no more than a clock does, and a probe
        # formatting timestamps may need it.
        "CurrentTimezone",
    }
)


def _check_server_state(statement: exp.Expr, dialect: sqlglot.Dialect) -> None:
    """Refuse server or session state (`@@datadir`, `@@SERVERNAME`, `@v`,
    CURRENT_USER, VERSION()) anywhere, a UNION branch beside a real catalog table included."""
    for param in statement.find_all(exp.SessionParameter):
        raise SqlScopeError(
            f"'@@{param.name}' reads a server/session variable, which is server "
            f"state rather than catalog metadata; only SELECTs over catalog "
            f"tables are permitted"
        )
    # T-SQL parses `@@SERVERNAME` as a Parameter inside a Parameter, not as a
    # SessionParameter. The same node holds user and script variables (MySQL
    # `@v`, T-SQL `@v`, Snowflake `$v`, BigQuery `@p`), which read session state
    # too. The gate only ever receives a SQL string with no values bound to it,
    # so no query that runs needs one.
    for variable in statement.find_all(exp.Parameter):
        raise SqlScopeError(
            f"'{variable.sql(dialect=dialect)}' reads a server, session or script "
            f"variable rather than catalog metadata; only SELECTs over catalog "
            f"tables are permitted"
        )
    for node_type, label in _SERVER_STATE_NODES.items():
        if next(statement.find_all(node_type), None) is None:
            continue
        raise SqlScopeError(
            f"'{label}' reads server or session state rather than catalog "
            f"metadata; only SELECTs over catalog tables are permitted"
        )
    # CURRENT_ROLE, CURRENT_ACCOUNT, CURRENT_IP_ADDRESS, CURRENT_WAREHOUSE, ...: by
    # class name, so one a sqlglot upgrade adds is refused too.
    for func in statement.find_all(exp.Func):
        name = type(func).__name__
        if name.startswith("Current") and name not in _CLOCK_FUNCTIONS:
            raise SqlScopeError(
                f"'{_function_label(func, dialect)}' reads server or session state rather than "
                f"catalog metadata; only SELECTs over catalog tables are permitted"
            )


# How each dialect folds unquoted identifiers, where a quoted one is
# case-sensitive. The fold belongs to the dialect, not the connector: a scope
# that declares none (the generic SQLAlchemy source, whatever database it points
# at) still gets the folding of the dialect its query resolves to. Keyed on the
# parse dialect, which is the platform's own: _resolve_dialect refuses a
# platform parsed with a borrowed grammar.
_DIALECT_UNQUOTED_CASE: Dict[str, Literal["upper", "lower"]] = {
    "snowflake": "upper",
    "oracle": "upper",
    "postgres": "lower",
    "redshift": "lower",
}


def _with_dialect_folding(
    scope: CatalogScope, dialect: sqlglot.Dialect
) -> CatalogScope:
    """`scope`, with the dialect's folding when the scope declares none."""
    if scope.unquoted_case is not None:
        return scope
    fold = _DIALECT_UNQUOTED_CASE.get(type(dialect).__name__.lower())
    return replace(scope, unquoted_case=fold) if fold else scope


# Platforms get_dialect_str maps to another sqlglot name because they speak that
# language (TimescaleDB is Postgres, TiDB and OceanBase are MySQL, "mssql" is
# sqlglot's "tsql").
# Any other remapped platform borrows a near-enough grammar because sqlglot has
# none of its own (HANA as Postgres): good enough for lineage, but the gate would
# fold names the way the borrowed engine does and trust an information_schema
# the platform may not reserve. A new remap is refused until it is listed here.
_SAME_LANGUAGE_ALIASES: FrozenSet[str] = frozenset(
    {
        "athena",
        "fabric-onelake",
        "fabricspark",
        "glue",
        "mariadb",
        "mssql",
        "oceanbase",
        "presto-on-hive",
        "tidb",
        "timescaledb",
    }
)


def _resolve_dialect(platform: str) -> sqlglot.Dialect:
    parsed_as = get_dialect_str(platform).split(",")[0].strip()
    if parsed_as != platform.lower() and platform.lower() not in _SAME_LANGUAGE_ALIASES:
        raise SqlScopeError(
            f"cannot resolve a SQL dialect for platform '{platform}': sqlglot has "
            f"no grammar for it, and the '{parsed_as}' grammar DataHub uses in its "
            f"place is not exact enough to check a query against"
        )
    try:
        dialect = get_dialect(platform)
    except Exception as exc:
        # Falling back to a default dialect would parse the query against the
        # wrong grammar and clear references it had misread.
        raise SqlScopeError(
            f"cannot resolve a SQL dialect for platform '{platform}', so the "
            f"query cannot be checked"
        ) from exc
    # sqlglot's dialect registry is process-wide, and a source may register its
    # own grammar there (Db2Source does, under "db2"). Only sqlglot's own
    # dialects are trusted to parse a query the scope is then checked against.
    if not type(dialect).__module__.startswith("sqlglot."):
        raise SqlScopeError(
            f"cannot resolve a SQL dialect for platform '{platform}', so the "
            f"query cannot be checked"
        )
    return dialect


def _refuse_comments(sql: str, dialect: sqlglot.Dialect) -> None:
    """Refuse a query holding a comment or an optimizer hint.

    The gate checks the parsed tree, but the provider runs the raw text, and
    the two disagree inside comments: MySQL executes `/*! ... */` and
    `/*+ ... */`, and reads `--1` as `- -1` where sqlglot sees a comment. So
    a `UNION` hidden in one passes the check and then runs. A catalog query
    never needs a comment, so any is refused. Tokenised, not searched for
    `/*`, so the same characters inside a string literal stay allowed.
    """
    try:
        tokens = dialect.tokenize(sql)
    except Exception:
        # _parse_single_statement refuses what cannot be tokenised, by name.
        return
    if any(token.comments or token.token_type == TokenType.HINT for token in tokens):
        raise SqlScopeError(
            "the query holds a comment or an optimizer hint; remove it: some "
            "engines run text inside comments, so a query with one is not "
            "checked"
        )


def _parse_single_statement(
    sql: str, dialect: sqlglot.Dialect, platform: str
) -> exp.Expr:
    try:
        statements: List[exp.Expr] = [
            statement
            for statement in sqlglot.parse(sql, dialect=dialect)
            if statement is not None
        ]
    except Exception as exc:
        raise SqlScopeError(
            f"could not parse the query as {platform} SQL: {exc}"
        ) from exc

    if not statements:
        raise SqlScopeError("no SQL statement found in the query")
    if len(statements) > 1:
        raise SqlScopeError(f"the probe runs a single statement; got {len(statements)}")
    return statements[0]


def _slot_pieces(slot: object, scope: CatalogScope) -> List[str]:
    """The path pieces one identifier slot contributes.

    The scope decides (split_dotted_identifiers), not `Identifier.quoted`: a
    parser may mark a dotted slot quoted when the query did not quote it.
    Unsplit, a quoted dotted name is one unqualified name and is refused.
    """
    if not isinstance(slot, exp.Identifier):
        # No path; _check_table guarantees the name slot is an identifier.
        return []
    text = slot.name
    if not text:
        return []
    if not scope.split_dotted_identifiers:
        return [text]
    return [piece for piece in text.split(".") if piece]


def _cte_key(name: str, quoted: bool, scope: CatalogScope) -> str:
    """The name a CTE declaration and a reference to it are compared by.

    Folded the way the dialect folds an unquoted name (CatalogScope.unquoted_case),
    so `"T"` and `"t"` stay distinct where quoting makes them distinct objects.
    """
    case_sensitive = quoted and scope.unquoted_case is not None
    if name.isascii():
        folded = name.upper() if scope.unquoted_case == "upper" else name.lower()
        if not case_sensitive or name == folded:
            return folded
    if case_sensitive:
        # Never equal to an unquoted key: an unquoted name cannot hold a quote.
        return _OTHER_CASE_MARK + name
    # Non-ASCII and unquoted: Python's case mapping is wider than SQL's, so
    # folding it could equate names the engine keeps apart.
    return name


def _visible_cte_names(table: exp.Table, scope: CatalogScope) -> Set[str]:
    """CTE keys (_cte_key) in scope for this table: only those an enclosing WITH declares.

    An inner WITH does not reach an outer FROM, where SQL resolves the name to
    the real table (`SELECT * FROM t WHERE 1 IN (WITH t AS (...) SELECT ...)`).
    """
    names: Set[str] = set()
    node: Optional[exp.Expr] = table.parent
    # Which CTE's body this reference sits in, if any -- set on the way up.
    inside: Optional[exp.Expr] = None
    while node is not None:
        if isinstance(node, exp.CTE):
            inside = node
        # Matched by node type, not by arg key ("with_" on this sqlglot pin),
        # so a rename cannot hide every CTE.
        for value in node.args.values():
            if not isinstance(value, exp.With):
                continue
            ctes = list(value.expressions)
            visible = ctes
            if inside is not None and inside in ctes:
                # A CTE body sees earlier siblings only, and itself only under
                # RECURSIVE: a later sibling's name resolves to a real table.
                cut = ctes.index(inside)
                visible = ctes[: cut + 1] if value.args.get("recursive") else ctes[:cut]
            for cte in visible:
                alias = cte.args.get("alias")
                identifier = alias.this if isinstance(alias, exp.TableAlias) else None
                if isinstance(identifier, exp.Identifier):
                    names.add(_cte_key(identifier.name, identifier.quoted, scope))
        node = node.parent
    return names


def _as_matched(slot: object, piece: str, scope: CatalogScope) -> str:
    """The piece as scope matching sees it (CatalogScope.unquoted_case)."""
    if (
        scope.unquoted_case is None
        or not isinstance(slot, exp.Identifier)
        or not slot.quoted
    ):
        return piece
    folded = piece.upper() if scope.unquoted_case == "upper" else piece.lower()
    # ASCII only: Python's case mapping is wider than SQL's. The Kelvin sign is
    # its own upper case yet lower-cases to an ASCII "k", so a quoted name using
    # it would pass as folded and then match an entry spelled with "k".
    if piece.isascii() and piece == folded:
        return piece
    return _OTHER_CASE_MARK + piece


def _check_table(table: exp.Table, scope: CatalogScope) -> bool:
    """Clear one table reference; True when it is a physical relation (a CTE
    reference parses as exp.Table but is not one)."""
    if not isinstance(table.this, exp.Identifier):
        # A function in FROM position, refused here too so a function sqlglot
        # does model cannot enter through the table walk.
        rendered = getattr(table.this, "name", "") or table.sql()
        raise SqlScopeError(
            f"'{rendered}' is a function in FROM position, not a catalog table"
        )

    # Flattened: dialects disagree about which slot holds what
    # (CatalogScope.split_dotted_identifiers).
    pieces = [
        (slot, piece)
        for slot in (
            table.args.get("catalog"),
            table.args.get("db"),
            table.args.get("this"),
        )
        for piece in _slot_pieces(slot, scope)
    ]
    parts = [piece for _, piece in pieces]
    # What scope matching compares; `parts` stays as written for messages.
    matched = [_as_matched(slot, piece, scope) for slot, piece in pieces]

    if len(parts) < 2:
        name = parts[0] if parts else table.name
        slot = pieces[0][0] if pieces else table.this
        quoted = isinstance(slot, exp.Identifier) and slot.quoted
        # A CTE alias: permitted, but not a relation read.
        if _cte_key(name, quoted, scope) in _visible_cte_names(table, scope):
            return False
        # Some dialects expose their catalog unqualified (Oracle's public
        # synonyms such as `dba_tables`).
        if scope.permits_unqualified(matched[0] if matched else name):
            return True
        raise SqlScopeError(
            f"'{name}' is not schema-qualified, so it cannot be shown to be "
            f"catalog metadata; qualify it (e.g. {INFORMATION_SCHEMA}.{name}), or "
            f"use one of the relations this source lists"
        )

    rendered = ".".join(parts)

    if not scope.permits_path(matched):
        raise SqlScopeError(
            f"'{rendered}' is outside the catalog metadata this probe may read; "
            f"this source permits {scope.describe()}"
        )

    return True
