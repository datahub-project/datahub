"""Deeply nested SQL must fail to parse instead of crashing the process.

The end-to-end tests run in a subprocess because the failure they guard against is a
segfault in compiled sqlglot, which would take pytest down with it.
"""

import subprocess
import sys
from typing import Callable, Dict

import pytest
import sqlglot

from datahub.configuration import env_vars
from datahub.sql_parsing import _nesting_guard, sqlglot_utils
from datahub.sql_parsing.schema_resolver import SchemaResolver
from datahub.sql_parsing.sqlglot_lineage import sqlglot_lineage
from datahub.sql_parsing.sqlglot_utils import (
    generalize_query,
    get_dialect,
    get_query_fingerprint,
    parse_statement,
    parse_statements_and_pick,
    try_format_query,
)

LIMIT = 200

# Threads get 8 MB on most Linux hosts and 16 MB on macOS.
_PARSE_IN_SMALL_THREAD = """
import threading
from datahub.sql_parsing.schema_resolver import SchemaResolver
from datahub.sql_parsing.sqlglot_lineage import sqlglot_lineage

queries = {queries!r}

def target():
    for query in queries:
        result = sqlglot_lineage(query, schema_resolver=SchemaResolver(platform="snowflake"))
        # Flushed so that a crash still shows which queries were fine.
        print(type(result.debug_info.table_error).__name__, flush=True)

threading.stack_size({stack_kb} * 1024)
thread = threading.Thread(target=target)
thread.start()
thread.join()
"""


def _parens(depth: int) -> str:
    return "SELECT " + "(" * depth + "a" + ")" * depth + " AS c FROM t"


def _subqueries(depth: int) -> str:
    return "SELECT a FROM " + "(SELECT a FROM " * depth + "t" + ") x" * depth


def _cases(depth: int) -> str:
    return (
        "SELECT " + "CASE WHEN a = 1 THEN 1 ELSE " * depth + "2" + " END" * depth
    ) + " AS c FROM t"


def _repeat(prefix: str, suffix: str = "") -> Callable[[int], str]:
    return lambda depth: f"SELECT {prefix * depth}a{suffix * depth} FROM t"


# Each of these segfaults compiled sqlglot when nested deeply enough.
_NESTED: Dict[str, Callable[[int], str]] = {
    "parens": _parens,
    "subqueries": _subqueries,
    "cases": _cases,
    # `t.end` is a column, so it must not close the CASE.
    "cases_on_end_column": _repeat("CASE WHEN t.end = 1 THEN 1 ELSE ", " END"),
    "cases_on_bare_end_column": _repeat("CASE WHEN b < end THEN 1 ELSE ", " END"),
    "not": _repeat("NOT "),
    "not_in_comparison": _repeat("a = NOT "),
    "minus": _repeat("- "),
    "mixed_unary": _repeat("NOT - + "),
    "interval": _repeat("INTERVAL "),
    "if": _repeat("IF b THEN "),
    "array_type": _repeat("ARRAY<"),
    "joins_without_on": lambda depth: "SELECT a FROM t" + " JOIN t" * depth,
}


def _run_in_small_thread(
    *queries: str, stack_kb: int = 512
) -> "subprocess.CompletedProcess[str]":
    return subprocess.run(
        [sys.executable, "-"],
        input=_PARSE_IN_SMALL_THREAD.format(queries=queries, stack_kb=stack_kb),
        capture_output=True,
        text=True,
        timeout=60,
    )


def test_deep_nesting_in_small_thread_is_a_parse_failure() -> None:
    result = _run_in_small_thread(*(make(3000) for make in _NESTED.values()))

    outcomes = dict(zip(_NESTED, result.stdout.split(), strict=False))
    assert outcomes == dict.fromkeys(_NESTED, "SqlNestingTooDeepError")
    assert result.returncode == 0, result.stderr[-2000:]


def test_nesting_at_the_limit_is_safe_in_small_thread() -> None:
    result = _run_in_small_thread(
        _parens(LIMIT), _cases(LIMIT), _repeat("NOT ")(LIMIT), stack_kb=1024
    )

    assert result.returncode == 0, result.stderr[-2000:]
    assert result.stdout.split() == ["NoneType"] * 3


@pytest.mark.parametrize("make_query", [_parens, _subqueries, _cases])
def test_nested_query_below_limit_still_has_lineage(
    make_query: Callable[[int], str],
) -> None:
    result = sqlglot_lineage(
        make_query(20), schema_resolver=SchemaResolver(platform="snowflake")
    )

    assert result.debug_info.error is None
    assert result.in_tables == ["urn:li:dataset:(urn:li:dataPlatform:snowflake,t,PROD)"]


def test_every_string_entry_point_is_guarded() -> None:
    query = _parens(LIMIT + 1)
    dialect = get_dialect("snowflake")

    with pytest.raises(_nesting_guard.SqlNestingTooDeepError, match="201 levels deep"):
        parse_statement(query, dialect)
    with pytest.raises(_nesting_guard.SqlNestingTooDeepError):
        parse_statements_and_pick(query, "snowflake")
    with pytest.raises(_nesting_guard.SqlNestingTooDeepError):
        generalize_query(query, "snowflake")

    # These are best effort, and fall back to the raw text.
    assert try_format_query(query, "snowflake") == query
    assert get_query_fingerprint(query, "snowflake")


@pytest.mark.parametrize(
    "item, separator",
    [
        ("COALESCE(a, -1)", ", "),
        ("t.case", ", "),
        ("t.end", ", "),
        ("a:case", ", "),
        ("t.if", " + "),
        ("if", ", "),
        ("if * 2", " + "),
        ("while", " + "),
        ("set", " + "),
        ("INTERVAL 1 DAY", " + "),
        ("a NOT LIKE 'x'", " AND "),
        ("NOT a IN (1, 2)", " OR "),
        ("CASE WHEN a IS NOT NULL AND NOT b THEN -1 ELSE t.end END", ", "),
        ("CASE WHEN b < end THEN 1 ELSE end END", " + "),
        ("IF(a, 1, 2)", ", "),
        ("NOT a", " AND "),
        ("a", " - "),
        ("a", " + -1 * "),
        ("b BETWEEN 1 AND 2", " AND "),
        ("CAST(a AS ARRAY<INT>)", ", "),
    ],
)
def test_wide_query_is_not_deep(item: str, separator: str) -> None:
    dialect = get_dialect("databricks")
    statement = parse_statement(
        f"SELECT {separator.join([item] * LIMIT * 2)} FROM t", dialect
    )

    assert isinstance(statement, sqlglot.exp.Select)


@pytest.mark.parametrize(
    "platform, start, sibling",
    [
        (
            "snowflake",
            "MERGE INTO t USING u ON t.a = u.a",
            " WHEN MATCHED AND NOT u.b THEN UPDATE SET a = 1",
        ),
        (
            "bigquery",
            "SELECT a FROM t",
            " UNION ALL SELECT a FROM t FOR SYSTEM_TIME AS OF b",
        ),
        ("bigquery", "SELECT a FROM t", " JOIN u FOR SYSTEM_TIME AS OF b ON t.a = u.a"),
        ("postgres", "SELECT a FROM t", " UNION ALL SELECT a FROM t NATURAL JOIN u"),
        ("snowflake", "SELECT a FROM t", " NATURAL LEFT JOIN u"),
        ("snowflake", "SELECT a FROM t", " NATURAL FULL OUTER JOIN u"),
        ("snowflake", "SELECT a FROM t", " NATURAL INNER JOIN u"),
        ("bigquery", "SELECT a FROM t", " LEFT JOIN UNNEST(a) AS b"),
        ("clickhouse", "SELECT a FROM t", " LEFT ARRAY JOIN a AS b"),
        ("snowflake", "SELECT a FROM t", " LEFT JOIN u ON t.a = u.a AND NOT u.b"),
        ("snowflake", "SELECT a FROM t", " JOIN u USING (a)"),
        ("snowflake", "SELECT a FROM t", " CROSS JOIN u"),
        ("snowflake", "SELECT a FROM t", " JOIN if ON t.a = if.a"),
    ],
)
def test_many_siblings_are_not_deep(platform: str, start: str, sibling: str) -> None:
    dialect = get_dialect(platform)
    query = start + sibling * LIMIT * 2

    assert not isinstance(parse_statement(query, dialect), sqlglot.exp.Command)
    # Adding siblings must not add any depth.
    assert _nesting_guard.nesting_depth(
        dialect.tokenize(query), dialect
    ) == _nesting_guard.nesting_depth(dialect.tokenize(start + sibling * 2), dialect)


@pytest.mark.parametrize(
    "platform, sql, expected",
    [
        ("snowflake", "SELECT a FROM t", 0),
        ("snowflake", "SELECT f(g(a)), h(b) FROM t", 2),
        ("snowflake", "SELECT CASE WHEN f(a) THEN CASE WHEN b THEN 1 END END", 2),
        ("snowflake", "SELECT '(((' /* ((( */ FROM t -- (((\n WHERE (a = 1)", 1),
        ("bigquery", r"SELECT 'it\'s (((', [f(1)]", 2),
        ("mssql", "SELECT [((( odd name] FROM t", 0),
        ("snowflake", "SELECT f(t.case), f(t.case), f(t.case) FROM t", 1),
        ("snowflake", "CASE x WHEN 1 THEN y; END CASE; CASE x WHEN 1 THEN y; END", 1),
        ("snowflake", ")) SELECT (a", 1),
        ("snowflake", "SELECT CASE WHEN t.end = 1 THEN t.end ELSE end END, (a)", 1),
        ("snowflake", 'SELECT "case", ("end"), t."case" FROM t', 1),
        ("snowflake", "SELECT NOT NOT a, - - - b, a - b - c", 3),
        ("snowflake", "SELECT NOT (NOT (a))", 4),
        ("snowflake", "SELECT if + if + if FROM t", 3),
        ("mysql", "SET a = SET b = SET c = 1", 3),
        ("tsql", "IF 1 = 1 SELECT 1; IF 1 = 1 SELECT 2;", 2),
        ("tsql", "DROP TABLE IF EXISTS t; DROP TABLE IF EXISTS u;", 0),
        ("tsql", "SET a = 1; SET b = 2; UPDATE t SET a = 1", 1),
        ("snowflake", "SELECT a IS NOT NULL, NOT a AND NOT b", 1),
        ("snowflake", "SELECT a:case WHEN, a:b.case::INT", 0),
        ("clickhouse", "SELECT a ? f(b) : CASE WHEN c THEN 1 END", 1),
        ("clickhouse", "SELECT a ? b + 1 : CASE WHEN c THEN a ? b : CASE d", 2),
        ("snowflake", "SELECT a FROM t JOIN u JOIN v ON u.a = v.a ON t.a = u.a", 2),
        ("bigquery", "SELECT CAST(a AS STRUCT<b ARRAY<STRUCT<c INT64>>>), (a)", 4),
    ],
)
def test_nesting_depth(platform: str, sql: str, expected: int) -> None:
    dialect = get_dialect(platform)

    assert _nesting_guard.nesting_depth(dialect.tokenize(sql), dialect) == expected


def test_zero_turns_the_guard_off(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sqlglot_utils, "SQL_PARSE_MAX_NESTING_DEPTH", 0)

    # Just over the default limit, and safe to parse on a normal stack. Parse results are
    # cached, so no other test may expect this same query to be rejected.
    statement = parse_statement(_parens(LIMIT + 2), get_dialect("snowflake"))

    assert isinstance(statement, sqlglot.exp.Select)


def test_limit_env_var(monkeypatch: pytest.MonkeyPatch) -> None:
    var = "DATAHUB_SQL_PARSE_MAX_NESTING_DEPTH"
    monkeypatch.delenv(var, raising=False)
    assert env_vars.get_sql_parse_max_nesting_depth() == LIMIT
    monkeypatch.setenv(var, "250")
    assert env_vars.get_sql_parse_max_nesting_depth() == 250
    monkeypatch.setenv(var, "-1")
    with pytest.raises(ValueError, match=var):
        env_vars.get_sql_parse_max_nesting_depth()
