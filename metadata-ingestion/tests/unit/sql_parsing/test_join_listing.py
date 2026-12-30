import json
import os
import subprocess
import sys
from typing import Any

import pytest

from datahub.sql_parsing import sqlglot_lineage as sqlglot_lineage_module
from datahub.sql_parsing.schema_resolver import SchemaResolver
from datahub.sql_parsing.sqlglot_lineage import sqlglot_lineage


def _snowflake_urn(table: str) -> str:
    return (
        f"urn:li:dataset:(urn:li:dataPlatform:snowflake,my_db.my_schema.{table},PROD)"
    )


def test_chained_self_joined_ctes_visit_scopes_linearly(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Each CTE joins the previous one to itself, so walking the CTEs without remembering
    # visited scopes doubles the work at every level.
    levels = 12
    ctes = ["s0 AS (SELECT col_a, col_b FROM my_db.my_schema.events)"] + [
        f"s{i} AS (SELECT a.col_a, b.col_b FROM s{i - 1} a JOIN s{i - 1} b ON a.col_a = b.col_a)"
        for i in range(1, levels + 1)
    ]
    query = f"WITH {', '.join(ctes)} SELECT * FROM s{levels}"

    calls = 0
    collect_tables = sqlglot_lineage_module._collect_tables_from_scope

    def counting_collect_tables(*args: Any, **kwargs: Any) -> Any:
        nonlocal calls
        calls += 1
        return collect_tables(*args, **kwargs)

    monkeypatch.setattr(
        sqlglot_lineage_module, "_collect_tables_from_scope", counting_collect_tables
    )
    result = sqlglot_lineage(
        query, schema_resolver=SchemaResolver(platform="snowflake")
    )

    assert result.joins is not None
    assert [(join.left_tables, join.right_tables) for join in result.joins] == [
        ([_snowflake_urn("events")], [_snowflake_urn("events")])
    ] * levels
    # Per level: one call for each side of the join, plus one for each of the two
    # references followed the first time the scope is visited.
    assert 0 < calls <= 4 * (levels + 1)


_PRINT_JOINS_SCRIPT = """
import json
from datahub.sql_parsing.schema_resolver import SchemaResolver
from datahub.sql_parsing.sqlglot_lineage import sqlglot_lineage

result = sqlglot_lineage(
    '''
    WITH l AS (
        SELECT t1.id AS id1, t2.id AS id2, t3.id AS id3
        FROM my_db.my_schema.t1 t1, my_db.my_schema.t2 t2, my_db.my_schema.t3 t3
    ), r AS (
        SELECT t4.id AS id4, t5.id AS id5, t6.id AS id6
        FROM my_db.my_schema.t4 t4, my_db.my_schema.t5 t5, my_db.my_schema.t6 t6
    )
    SELECT l.id1 FROM l JOIN r ON l.id1 = r.id4 AND l.id2 = r.id5 AND l.id3 = r.id6
    ''',
    schema_resolver=SchemaResolver(platform="snowflake"),
)
[join] = [join for join in result.joins if join.on_clause]
print(json.dumps([join.left_tables, join.right_tables]))
"""


@pytest.mark.parametrize("hash_seed", ["0", "1", "2"])
def test_join_table_order_does_not_depend_on_hash_seed(hash_seed: str) -> None:
    # The hash seed is fixed at interpreter startup, so this needs a new process. Every seed
    # must give the same result: the order in which the tables appear in the query.
    proc = subprocess.run(
        [sys.executable, "-c", _PRINT_JOINS_SCRIPT],
        env={**os.environ, "PYTHONHASHSEED": hash_seed},
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 0, proc.stderr

    assert json.loads(proc.stdout) == [
        [_snowflake_urn("t1"), _snowflake_urn("t2"), _snowflake_urn("t3")],
        [_snowflake_urn("t4"), _snowflake_urn("t5"), _snowflake_urn("t6")],
    ]
