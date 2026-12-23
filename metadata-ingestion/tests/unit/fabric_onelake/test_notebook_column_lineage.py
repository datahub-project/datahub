import base64
from typing import Optional, Tuple

from datahub.ingestion.source.fabric.onelake.notebook_column_lineage import (
    extract_column_lineage,
)
from datahub.ingestion.source.fabric.onelake.notebook_spark_lineage import (
    SparkTableRef,
)

WS = "11111111-1111-1111-1111-111111111111"
LH = "22222222-2222-2222-2222-222222222222"
ORDERS = SparkTableRef(workspace_id=WS, item_id=LH, table="orders", schema="silver")
CUSTOMERS = SparkTableRef(
    workspace_id=WS, item_id=LH, table="customers", schema="silver"
)
GOLD = SparkTableRef(workspace_id=WS, item_id=LH, table="gold_orders", schema=None)


def _onelake(path: str) -> str:
    return f"abfss://{WS}@onelake.dfs.fabric.microsoft.com/{LH}/{path}"


def _namespace() -> str:
    raw = base64.b32hexencode(b"spark_catalog%sales_ws%sales_lh").decode()
    return raw.rstrip("=").lower()


def _resolve(workspace: str, item: str) -> Optional[Tuple[str, str]]:
    return (WS, LH) if (workspace, item) == ("sales_ws", "sales_lh") else None


def _scan(num: int, table_path: str, output: str) -> str:
    return (
        f"({num}) Scan parquet spark_catalog.ns.t\n"
        f"Output [{output.count('#')}]: [{output}]\n"
        f"Location: PreparedDeltaFileIndex [{_onelake(table_path)}]\n\n"
    )


def _catalog_write(query: str) -> str:
    return (
        "== Physical Plan ==\nAtomicReplaceTableAsSelect (1)\n\n\n"
        "(1) AtomicReplaceTableAsSelect\n"
        f"Arguments: org.apache.spark.sql.delta.catalog.DeltaCatalog@1, "
        f"{_namespace()}.gold_orders, {query}, TableSpec(Map()), [], true\n"
    )


_READ_ORDERS = (
    "== Physical Plan ==\nProject (2)\n+- Scan parquet (1)\n\n\n"
    + _scan(1, "Tables/silver/orders", "order_id#1L, amount#2, cust_id#3L")
    + "(2) Project\nOutput [3]: [order_id#1L, amount#2, cust_id#3L]\n"
)


def _sources(lineage: dict, column: str) -> set:
    return {(ref.table, name) for ref, name in lineage[GOLD][column]}


def test_written_columns_trace_back_through_aliases_to_the_read_table() -> None:
    write = _catalog_write(
        "Project [order_id#1L AS id#10L, (amount#2 * 2) AS doubled#11, cust_id#3L]"
    )

    lineage, hidden = extract_column_lineage([_READ_ORDERS, write], _resolve)

    assert _sources(lineage, "id") == {("orders", "order_id")}
    assert _sources(lineage, "doubled") == {("orders", "amount")}
    assert _sources(lineage, "cust_id") == {("orders", "cust_id")}
    assert hidden == {}


def test_aggregates_and_joins_in_earlier_executions_are_followed() -> None:
    joined = (
        "== Physical Plan ==\nHashAggregate (3)\n\n\n"
        + _scan(1, "Tables/silver/customers", "cust_id#20L, region#21")
        + "(3) HashAggregate\n"
        "Input [2]: [region#21, amount#2]\n"
        "Keys [1]: [region#21]\n"
        "Functions [1]: [sum(amount#2)]\n"
        "Aggregate Attributes [1]: [sum(amount#2)#30]\n"
        "Results [2]: [region#21, sum(amount#2)#30 AS total#31]\n"
    )
    write = _catalog_write("Project [region#21, total#31]")

    lineage, _ = extract_column_lineage([_READ_ORDERS, joined, write], _resolve)

    assert _sources(lineage, "region") == {("customers", "region")}
    assert _sources(lineage, "total") == {("orders", "amount")}


def test_a_cached_dataframe_maps_its_renamed_columns_by_position() -> None:
    cached = (
        "== Physical Plan ==\n"
        "InMemoryTableScan (1)\n"
        "   +- InMemoryRelation (2)\n"
        "         +- * Project (4)\n"
        "            +- Scan parquet (3)\n\n\n"
        "(1) InMemoryTableScan\nOutput: []\n\n"
        "(2) InMemoryRelation\n"
        "Arguments: [oid#40L, amt#41], StorageLevel(disk, memory, 1 replicas)\n\n"
        + _scan(3, "Tables/silver/orders", "order_id#5L, amount#6")
        + "(4) Project [codegen id : 1]\n"
        "Output [2]: [order_id#5L, amount#6]\n"
        "Input [2]: [order_id#5L, amount#6]\n"
    )
    write = _catalog_write("Project [oid#40L, amt#41]")

    lineage, _ = extract_column_lineage([cached, write], _resolve)

    assert _sources(lineage, "oid") == {("orders", "order_id")}
    assert _sources(lineage, "amt") == {("orders", "amount")}


def test_an_unpivot_maps_each_output_to_its_stacked_values_only() -> None:
    unpivot = (
        "== Physical Plan ==\nGenerate (2)\n\n\n"
        + _scan(1, "Tables/silver/orders", "order_id#1L, target#7, actual#8")
        + "(2) Generate\n"
        "Input [3]: [order_id#1L, target#7, actual#8]\n"
        "Arguments: stack(2, 0, target#7, 2, actual#8), [order_id#1L], false, "
        "[kind#50, value#51]\n"
    )
    write = _catalog_write("Project [order_id#1L, kind#50, value#51]")

    lineage, _ = extract_column_lineage([unpivot, write], _resolve)

    assert _sources(lineage, "value") == {("orders", "target"), ("orders", "actual")}
    # A column of literals has no source column.
    assert "kind" not in lineage[GOLD]


def test_columns_spark_did_not_print_are_counted() -> None:
    write = _catalog_write("Project [order_id#1L, amount#2, ... 40 more fields]")

    lineage, hidden = extract_column_lineage([_READ_ORDERS, write], _resolve)

    assert set(lineage[GOLD]) == {"order_id", "amount"}
    assert hidden == {GOLD: 40}


def test_a_column_from_local_data_has_no_lineage() -> None:
    local = (
        "== Physical Plan ==\nLocalTableScan (1)\n\n\n"
        "(1) LocalTableScan\nOutput [1]: [code#60]\nArguments: [code#60]\n"
    )
    write = _catalog_write("Project [code#60, amount#2]")

    lineage, _ = extract_column_lineage([_READ_ORDERS, local, write], _resolve)

    assert set(lineage[GOLD]) == {"amount"}


def test_an_unresolved_catalog_write_yields_no_column_lineage() -> None:
    write = _catalog_write("Project [order_id#1L]")

    lineage, _ = extract_column_lineage([_READ_ORDERS, write], lambda w, i: None)

    assert lineage == {}


def test_a_path_write_uses_its_sink_as_the_target() -> None:
    write = (
        "== Physical Plan ==\nAppendData (1)\n\n\n"
        "(1) AppendData\n"
        f"Arguments: [path={_onelake('Tables/gold_orders')}], "
        "Project [order_id#1L AS id#10L]\n"
    )

    lineage, _ = extract_column_lineage([_READ_ORDERS, write])

    assert _sources(lineage, "id") == {("orders", "order_id")}


def test_each_aggregate_result_traces_to_its_own_function() -> None:
    aggregated = (
        "== Physical Plan ==\nHashAggregate (2)\n\n\n"
        + _scan(1, "Tables/silver/orders", "cust_id#3L, amount#2, order_id#1L")
        + "(2) HashAggregate\n"
        "Keys [1]: [cust_id#3L]\n"
        "Functions [2]: [sum(amount#2), count(order_id#1L)]\n"
        "Aggregate Attributes [2]: [sum(amount#2)#30, count(order_id#1L)#32L]\n"
        "Results [3]: [cust_id#3L, sum(amount#2)#30 AS total#31, "
        "count(order_id#1L)#32L AS orders#33L]\n"
    )
    write = _catalog_write("Project [cust_id#3L, total#31, orders#33L]")

    lineage, _ = extract_column_lineage([aggregated, write], _resolve)

    assert _sources(lineage, "total") == {("orders", "amount")}
    assert _sources(lineage, "orders") == {("orders", "order_id")}


def test_a_write_query_topped_by_an_aggregate_reads_its_output_list() -> None:
    write = _catalog_write(
        "Aggregate [cust_id#3L], [cust_id#3L, sum(amount#2) AS total#31]"
    )

    lineage, _ = extract_column_lineage([_READ_ORDERS, write], _resolve)

    assert set(lineage[GOLD]) == {"cust_id", "total"}
    assert _sources(lineage, "total") == {("orders", "amount")}


def test_a_write_query_topped_by_a_sort_names_no_columns() -> None:
    write = _catalog_write("Sort [order_id#1L ASC NULLS FIRST], true")

    lineage, _ = extract_column_lineage([_READ_ORDERS, write], _resolve)

    assert GOLD not in lineage


def test_column_names_with_spaces_are_kept_whole() -> None:
    write = _catalog_write("Project [order_id#1L AS order id#10L, amount#2]")

    lineage, _ = extract_column_lineage([_READ_ORDERS, write], _resolve)

    assert _sources(lineage, "order id") == {("orders", "order_id")}


def test_a_union_feeds_its_columns_from_every_branch() -> None:
    union = (
        "== Physical Plan ==\nUnion (3)\n:- Scan parquet (1)\n+- Scan parquet (2)\n\n\n"
        + _scan(1, "Tables/silver/orders", "order_id#1L, amount#2")
        + _scan(2, "Tables/silver/customers", "cust_id#20L, region#21")
        + "(3) Union\n"
    )
    write = _catalog_write("Project [order_id#1L, amount#2]")

    lineage, _ = extract_column_lineage([union, write], _resolve)

    assert _sources(lineage, "order_id") == {
        ("orders", "order_id"),
        ("customers", "cust_id"),
    }
    assert _sources(lineage, "amount") == {
        ("orders", "amount"),
        ("customers", "region"),
    }


def test_a_cached_relation_with_hidden_columns_maps_the_printed_ones() -> None:
    cached = (
        "== Physical Plan ==\n"
        "InMemoryTableScan (1)\n"
        "   +- InMemoryRelation (2)\n"
        "         +- * Project (4)\n"
        "            +- Scan parquet (3)\n\n\n"
        "(1) InMemoryTableScan\nOutput: []\n\n"
        "(2) InMemoryRelation\n"
        "Arguments: [oid#40L, amt#41, ... 3 more fields], "
        "StorageLevel(disk, memory, 1 replicas)\n\n"
        + _scan(3, "Tables/silver/orders", "order_id#5L, amount#6")
        + "(4) Project [codegen id : 1]\n"
        "Output [2]: [order_id#5L, amount#6]\n"
        "Input [2]: [order_id#5L, amount#6]\n"
    )
    write = _catalog_write("Project [oid#40L, amt#41]")

    lineage, _ = extract_column_lineage([cached, write], _resolve)

    assert _sources(lineage, "oid") == {("orders", "order_id")}
    assert _sources(lineage, "amt") == {("orders", "amount")}


def test_ids_that_are_not_columns_are_ignored() -> None:
    write = _catalog_write(
        "Project [order_id#1L, scalar-subquery#9 [id=#45] AS latest#12]"
    )

    lineage, _ = extract_column_lineage([_READ_ORDERS, write], _resolve)

    assert _sources(lineage, "order_id") == {("orders", "order_id")}
    assert "latest" not in lineage[GOLD]
