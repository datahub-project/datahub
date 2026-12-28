"""Deeply nested SQL must fail to parse instead of crashing the process.

The end-to-end tests run in a subprocess because the failure they guard against is a
segfault in compiled sqlglot, which would take pytest down with it.
"""

import subprocess
import sys
from typing import Callable

import pytest

from datahub.configuration import env_vars
from datahub.sql_parsing import sqlglot_utils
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

LIMIT = 100

# 512 KB is the smallest thread stack we protect. Threads get 8 MB on most Linux hosts.
_PARSE_IN_SMALL_THREAD = """
import threading
from datahub.sql_parsing.schema_resolver import SchemaResolver
from datahub.sql_parsing.sqlglot_lineage import sqlglot_lineage

queries = {queries!r}

def target():
    for query in queries:
        result = sqlglot_lineage(query, schema_resolver=SchemaResolver(platform="snowflake"))
        print(type(result.debug_info.table_error).__name__)

threading.stack_size(512 * 1024)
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


def _run_in_small_thread(*queries: str) -> "subprocess.CompletedProcess[str]":
    return subprocess.run(
        [sys.executable, "-c", _PARSE_IN_SMALL_THREAD.format(queries=queries)],
        capture_output=True,
        text=True,
        timeout=60,
    )


@pytest.mark.parametrize("make_query", [_parens, _subqueries, _cases])
def test_deep_nesting_in_small_thread_is_a_parse_failure(
    make_query: Callable[[int], str],
) -> None:
    result = _run_in_small_thread(make_query(2000))

    assert result.returncode == 0, result.stderr[-2000:]
    assert result.stdout.split() == ["SqlNestingTooDeepError"]


def test_nesting_at_the_limit_is_safe_in_small_thread() -> None:
    result = _run_in_small_thread(_parens(LIMIT), _cases(LIMIT))

    assert result.returncode == 0, result.stderr[-2000:]
    assert result.stdout.split() == ["NoneType", "NoneType"]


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

    with pytest.raises(sqlglot_utils.SqlNestingTooDeepError, match="101 levels deep"):
        parse_statement(query, dialect)
    with pytest.raises(sqlglot_utils.SqlNestingTooDeepError):
        parse_statements_and_pick(query, "snowflake")
    with pytest.raises(sqlglot_utils.SqlNestingTooDeepError):
        generalize_query(query, "snowflake")

    # These are best effort, and fall back to the raw text.
    assert try_format_query(query, "snowflake") == query
    assert get_query_fingerprint(query, "snowflake")


def test_many_shallow_brackets_still_parse() -> None:
    columns = ", ".join(f"COALESCE(a, {i}) AS c{i}" for i in range(LIMIT * 3))
    statement = parse_statement(f"SELECT {columns} FROM t", get_dialect("snowflake"))

    assert len(statement.expressions) == LIMIT * 3


@pytest.mark.parametrize(
    "platform, sql, expected",
    [
        ("snowflake", "SELECT a FROM t", 0),
        ("snowflake", "SELECT f(g(a)), h(b) FROM t", 2),
        ("snowflake", "SELECT CASE WHEN f(a) THEN CASE WHEN b THEN 1 END END", 2),
        ("snowflake", "SELECT '(((' /* ((( */ FROM t -- (((\n WHERE (a = 1)", 1),
        ("bigquery", r"SELECT 'it\'s (((', [f(1)]", 2),
        ("mssql", "SELECT [((( odd name] FROM t", 0),
        ("snowflake", "SELECT f(t.case), f(t.case), f(t.case) FROM t", 2),
        ("snowflake", "CASE x WHEN 1 THEN y; END CASE; CASE x WHEN 1 THEN y; END", 1),
        ("snowflake", ")) SELECT (a", 1),
    ],
)
def test_max_nesting_depth(platform: str, sql: str, expected: int) -> None:
    assert sqlglot_utils._max_nesting_depth(sql, get_dialect(platform)) == expected


def test_zero_turns_the_guard_off(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sqlglot_utils, "SQL_PARSE_MAX_NESTING_DEPTH", 0)

    # Just over the default limit, and safe to parse on a normal stack.
    sqlglot_utils._check_nesting_depth(_parens(LIMIT + 1), get_dialect("snowflake"))


def test_limit_env_var(monkeypatch: pytest.MonkeyPatch) -> None:
    var = "DATAHUB_SQL_PARSE_MAX_NESTING_DEPTH"
    monkeypatch.delenv(var, raising=False)
    assert env_vars.get_sql_parse_max_nesting_depth() == LIMIT
    monkeypatch.setenv(var, "250")
    assert env_vars.get_sql_parse_max_nesting_depth() == 250
    monkeypatch.setenv(var, "-1")
    with pytest.raises(ValueError, match=var):
        env_vars.get_sql_parse_max_nesting_depth()
