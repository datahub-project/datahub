"""Lineage read from the SQL in a Fabric notebook's source."""

from typing import List, Optional

from datahub.ingestion.source.fabric.onelake.notebook_sql_lineage import (
    SqlTableName,
    analyze_notebook_sql,
    parse_notebook_sql_source,
)

_HEADER = """-- Fabric notebook source

-- METADATA ********************

-- META {
-- META   "kernel_info": {
-- META     "name": "synapse_pyspark"
-- META   },
-- META   "dependencies": {
-- META     "lakehouse": {
-- META       "default_lakehouse": "lh-gold-id",
-- META       "default_lakehouse_name": "LH_GOLD",
-- META       "default_lakehouse_workspace_id": "ws-id"
-- META     }
-- META   }
-- META }
"""


def _sql_cell(sql: str) -> str:
    return f"""
-- CELL ********************

{sql}

-- METADATA ********************

-- META {{
-- META   "language": "sparksql"
-- META }}
"""


def _no_columns(_table: SqlTableName) -> Optional[List[str]]:
    return None


def _table(lakehouse: str, schema: str, table: str) -> SqlTableName:
    return SqlTableName(lakehouse=lakehouse, schema=schema, table=table)


def test_materialized_lake_view_gives_table_and_column_lineage() -> None:
    content = _HEADER + _sql_cell(
        """CREATE MATERIALIZED LAKE VIEW IF NOT EXISTS `fact`.`orders`
COMMENT "Orders fact"
AS
SELECT customer_id,
       order_date_full AS order_date
FROM LH_SILVER.dbo.orders
WHERE audit_is_current = 1 ;"""
    )

    source = parse_notebook_sql_source(content)
    writes = analyze_notebook_sql(source, columns_of=_no_columns)

    assert source.default_lakehouse is not None
    assert source.default_lakehouse.id == "lh-gold-id"
    assert source.default_lakehouse.name == "LH_GOLD"
    assert source.default_lakehouse.workspace_id == "ws-id"
    assert len(writes) == 1
    write = writes[0]
    silver = _table("lh_silver", "dbo", "orders")
    assert write.output == _table("lh_gold", "fact", "orders")
    assert write.inputs == {silver}
    assert write.columns == {
        "customer_id": {(silver, "customer_id")},
        "order_date": {(silver, "order_date_full")},
    }


def test_select_cells_and_other_languages_produce_no_lineage() -> None:
    content = (
        _HEADER
        + _sql_cell("SELECT * FROM LH_SILVER.dbo.orders ;")
        + """
-- CELL ********************

-- MAGIC %%pyspark
-- MAGIC df.write.saveAsTable("fact.orders")

-- METADATA ********************

-- META {
-- META   "language": "python"
-- META }
"""
    )

    source = parse_notebook_sql_source(content)

    assert analyze_notebook_sql(source, columns_of=_no_columns) == []


def test_sql_magic_cell_in_a_python_notebook_is_read() -> None:
    content = """# Fabric notebook source

# METADATA ********************

# META {
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "lh-gold-id",
# META       "default_lakehouse_name": "LH_GOLD"
# META     }
# META   }
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC INSERT INTO fact.orders
# MAGIC SELECT customer_id FROM LH_SILVER.dbo.orders

# METADATA ********************

# META {
# META   "language": "sparksql"
# META }
"""

    writes = analyze_notebook_sql(
        parse_notebook_sql_source(content), columns_of=_no_columns
    )

    assert [w.output for w in writes] == [_table("lh_gold", "fact", "orders")]
    assert writes[0].inputs == {_table("lh_silver", "dbo", "orders")}


def test_table_created_from_a_temp_view_inherits_its_upstreams() -> None:
    content = _HEADER + _sql_cell(
        """CREATE OR REPLACE TEMP VIEW staged AS SELECT a, b AS c FROM LH_SILVER.sales.items;
CREATE TABLE dim.items AS SELECT * FROM staged;"""
    )

    writes = analyze_notebook_sql(
        parse_notebook_sql_source(content),
        columns_of=lambda t: ["a", "b"] if t.table == "items" else None,
    )

    assert [w.output for w in writes] == [_table("lh_gold", "dim", "items")]
    items = _table("lh_silver", "sales", "items")
    assert writes[0].inputs == {items}
    assert writes[0].columns == {"a": {(items, "a")}, "c": {(items, "b")}}


def test_semicolons_and_comment_markers_inside_strings_do_not_split() -> None:
    content = _HEADER + _sql_cell(
        """-- a leading comment; with a semicolon
CREATE TABLE dim.labels AS
SELECT ';' AS sep, '--' AS dashes, id FROM LH_SILVER.dbo.labels;"""
    )

    source = parse_notebook_sql_source(content)

    assert len(source.statements) == 1
    assert [w.output for w in analyze_notebook_sql(source, columns_of=_no_columns)] == [
        _table("lh_gold", "dim", "labels")
    ]
