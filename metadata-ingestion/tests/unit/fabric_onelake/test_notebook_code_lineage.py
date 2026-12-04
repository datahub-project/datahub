"""Notebook source lineage, reconciled with the tables a Spark run actually touched."""

from unittest.mock import MagicMock, patch

import pytest

from datahub.emitter.mce_builder import make_schema_field_urn
from datahub.ingestion.source.fabric.common.models import (
    FabricSparkSession,
    SparkSqlExecution,
)
from datahub.ingestion.source.fabric.onelake.notebook_code_lineage import (
    CodeTable,
    ColumnsOf,
    NotebookCodeExtractionError,
    analyze_notebook_code,
    columns_resolver,
    extract_notebook_code_lineage,
    reconcile_spark_lineage,
)
from datahub.ingestion.source.fabric.onelake.notebook_jobs import (
    NotebookProcessEmitter,
    PendingNotebook,
)
from datahub.ingestion.source.fabric.onelake.notebook_spark_lineage import (
    SparkTableRef,
    extract_spark_lineage,
)
from datahub.ingestion.source.fabric.onelake.report import FabricOneLakeSourceReport
from datahub.metadata.schema_classes import DataJobInputOutputClass
from datahub.sdk.datajob import DataJob


def _executions(plans: list) -> list:
    return [SparkSqlExecution(plan=plan) for plan in plans]


WS = "11111111-1111-1111-1111-111111111111"
LH = "22222222-2222-2222-2222-222222222222"
NB = "33333333-3333-3333-3333-333333333333"

# Loads three tables, writes dim_user from two of them, and writes dim_accounts
# from one. The dim_products write is commented out, so it is not a real target.
# Paths are assembled at run time the way Fabric notebooks build lakehouse paths.
_NOTEBOOK = """
%pip install example-lib

silver_path = f"{lakehouse[0]['abfs_path']}"
gold_path = f"{lakehouse[0]['abfs_path']}"
source = f"{silver_path}/Tables/silver/"
destination = f"{gold_path}/Tables/gold/"

orders = spark.read.format("delta").load(f"{source}orders")
customers = spark.read.format("delta").load(f"{source}customers")
products = spark.read.format("delta").load(f"{source}products")

# products.write.format("delta").mode("overwrite").save(f"{destination}dim_products")

table_user = "dim_user"
target_user = f"{destination}{table_user}"
users = orders.join(customers, "id", "left")
users.write.format("delta").mode("overwrite").save(target_user)

def write_with_retry(df, delta_path, mode="overwrite"):
    df.write.format("delta").mode(mode).save(delta_path)

table_name = "dim_accounts"
target_accounts = f"{destination}{table_name}"
accounts = orders.filter(orders["id"].isNotNull())
write_with_retry(accounts, target_accounts)
"""


def _pair(table: str, schema: str) -> tuple[str | None, str]:
    return schema, table


def test_code_lineage_keeps_only_sources_each_write_uses() -> None:
    lineage = extract_notebook_code_lineage(_NOTEBOOK)
    assert lineage is not None
    by_target = {
        _pair(target.table, target.schema or ""): {
            _pair(source.table, source.schema or "") for source in sources
        }
        for target, sources in lineage.items()
    }
    assert by_target == {
        ("gold", "dim_user"): {("silver", "orders"), ("silver", "customers")},
        ("gold", "dim_accounts"): {("silver", "orders")},
    }


def test_commented_write_and_unused_load_are_absent() -> None:
    lineage = extract_notebook_code_lineage(_NOTEBOOK)
    assert lineage is not None
    tables = {target.table for target in lineage}
    assert "dim_products" not in tables
    used = {source.table for sources in lineage.values() for source in sources}
    assert "products" not in used


def test_write_behind_a_parameter_default_is_kept() -> None:
    # A pipeline can override the parameter cell, so either branch may run.
    source = """
full_load = False
df = spark.read.table("bronze_orders")
if full_load:
    df.write.mode("overwrite").saveAsTable("silver_orders")
else:
    df.write.mode("append").saveAsTable("silver_orders_delta")
"""
    lineage = extract_notebook_code_lineage(source)
    assert lineage is not None
    assert {target.table for target in lineage} == {
        "silver_orders",
        "silver_orders_delta",
    }


def test_intermediate_write_is_a_source_of_the_next_write() -> None:
    source = """
source = f"{silver_path}/Tables/silver/"
destination = f"{gold_path}/Tables/gold/"
orders = spark.read.format("delta").load(f"{source}orders")
customers = spark.read.format("delta").load(f"{source}customers")
mid = orders.withColumn("x", orders["id"])
mid.write.format("delta").save(f"{destination}gold_mid")
final = mid.join(customers, "id")
final.write.format("delta").save(f"{destination}gold_final")
"""
    lineage = extract_notebook_code_lineage(source)
    assert lineage is not None
    final = lineage[CodeTable(table="gold_final", schema="gold")]
    assert CodeTable(table="orders", schema="silver") in final
    assert CodeTable(table="customers", schema="silver") in final
    assert CodeTable(table="gold_mid", schema="gold") in final


def test_config_loop_keeps_each_write_on_its_own_source() -> None:
    # One helper copies each config entry. The Spark plan still credits the
    # previous silver table to the next write; the source text does not.
    source = """
source = f"{bronze}/Tables/dbo/"
destination = f"{silver}/Tables/silver/"

def process_full_load_table(table_name, source, destination, select_expr):
    source_path = f"{source}{table_name}"
    target_table = f"{destination}silver_{table_name}"
    df = spark.read.format("delta").load(source_path)
    df = df.withColumn("SourceSystem", lit("SRC"))
    df = df.selectExpr(*select_expr)
    df.write.format("delta").mode("overwrite").save(target_table)

configs = [
    {"table_name": "orders", "select_expr": ["id as Id"]},
    {"table_name": "customers", "select_expr": ["id as Id"]},
]

for config in configs:
    process_full_load_table(
        table_name=config["table_name"],
        source=source,
        destination=destination,
        select_expr=config["select_expr"],
    )
"""
    lineage = extract_notebook_code_lineage(source)
    assert lineage is not None
    assert lineage[CodeTable("silver_orders", "silver")] == {CodeTable("orders", "dbo")}
    assert lineage[CodeTable("silver_customers", "silver")] == {
        CodeTable("customers", "dbo")
    }

    orders = SparkTableRef(WS, LH, "orders", "dbo")
    customers = SparkTableRef(WS, LH, "customers", "dbo")
    silver_orders = SparkTableRef(WS, LH, "silver_orders", "silver")
    silver_customers = SparkTableRef(WS, LH, "silver_customers", "silver")
    reconciled = reconcile_spark_lineage(
        lineage,
        {
            silver_orders: {orders},
            silver_customers: {customers, silver_orders},
        },
        lambda name: name,
    )
    assert reconciled[silver_customers] == {customers}


def test_unparseable_source_leaves_plan_lineage_unchanged() -> None:
    assert extract_notebook_code_lineage("def broken(:") is None


def _onelake(path: str) -> str:
    return f"abfss://{WS}@onelake.dfs.fabric.microsoft.com/{LH}/{path}"


def _plan(output: str, reads: list[str]) -> str:
    scans = "\n".join(
        f"Location: InMemoryFileIndex[{_onelake(path)}]" for path in reads
    )
    return f"""== Physical Plan ==
(1) SaveIntoDataSourceCommand
Arguments: [path={_onelake(output)}], Overwrite
(2) Scan json
{scans}
"""


def test_reconcile_drops_plan_sources_the_code_does_not_use() -> None:
    # The first plan loaded every table before dim_user was written, which is
    # how a Spark plan reports unused loads as sources of that write.
    execution = extract_spark_lineage(
        [
            _plan(
                "Tables/gold/dim_user",
                [
                    "Tables/silver/orders/_delta_log/0.json",
                    "Tables/silver/customers/_delta_log/0.json",
                    "Tables/silver/products/_delta_log/0.json",
                ],
            ),
            _plan(
                "Tables/gold/dim_accounts",
                ["Tables/silver/orders/_delta_log/0.json"],
            ),
            _plan(
                "Tables/gold/dim_products",
                ["Tables/silver/products/_delta_log/0.json"],
            ),
        ]
    )
    code = extract_notebook_code_lineage(_NOTEBOOK)
    assert code is not None
    reconciled = reconcile_spark_lineage(code, execution, lambda name: name)

    def inputs(table: str) -> set[str]:
        output = SparkTableRef(workspace_id=WS, item_id=LH, table=table, schema="gold")
        return {ref.table for ref in reconciled[output]}

    assert inputs("dim_user") == {"orders", "customers"}
    assert inputs("dim_accounts") == {"orders"}
    assert all(ref.table != "dim_products" for ref in reconciled)


def _emit_dim_user(
    *, reconcile_code: bool, report: FabricOneLakeSourceReport | None = None
) -> DataJobInputOutputClass:
    if report is None:
        report = FabricOneLakeSourceReport()
    orders = SparkTableRef(workspace_id=WS, item_id=LH, table="orders", schema="silver")
    customers = SparkTableRef(
        workspace_id=WS, item_id=LH, table="customers", schema="silver"
    )
    products = SparkTableRef(
        workspace_id=WS, item_id=LH, table="products", schema="silver"
    )
    dim_user = SparkTableRef(
        workspace_id=WS, item_id=LH, table="dim_user", schema="gold"
    )
    known = {
        ref.to_urn("PROD", None) for ref in (orders, customers, products, dim_user)
    }
    client = MagicMock()
    client.list_notebook_spark_sessions.return_value = [
        FabricSparkSession(livy_id="livy-1", application_id="app-1", item_id=NB)
    ]
    client.get_spark_sql_executions.return_value = _executions(
        [
            _plan(
                "Tables/gold/dim_user",
                [
                    "Tables/silver/orders/_delta_log/0.json",
                    "Tables/silver/customers/_delta_log/0.json",
                    "Tables/silver/products/_delta_log/0.json",
                ],
            )
        ]
    )
    client.get_notebook_runs.return_value = []
    emitter = NotebookProcessEmitter(
        platform_instance=None,
        env="PROD",
        execution_history_days=30,
        report=report,
        client=client,
        known_table_urns=known,
        normalize_name=lambda name: name,
        owners_fn=lambda _upn: None,
        reconcile_code=reconcile_code,
    )
    emitted = list(
        emitter.emit(
            [
                PendingNotebook(
                    workspace_id=WS,
                    workspace_name="analytics",
                    notebook_id=NB,
                    display_name="pipeline",
                    description=None,
                    owner_user_principal_name=None,
                    content=_NOTEBOOK,
                    language="python",
                )
            ]
        )
    )
    jobs = [job for job in emitted if isinstance(job, DataJob)]
    assert len(jobs) == 1
    io = jobs[0]._get_aspect(DataJobInputOutputClass)
    assert io is not None
    return io


def test_emitter_uses_code_to_drop_unused_plan_sources() -> None:
    io = _emit_dim_user(reconcile_code=True)
    orders = SparkTableRef(workspace_id=WS, item_id=LH, table="orders", schema="silver")
    customers = SparkTableRef(
        workspace_id=WS, item_id=LH, table="customers", schema="silver"
    )
    products = SparkTableRef(
        workspace_id=WS, item_id=LH, table="products", schema="silver"
    )
    assert io.inputDatasets == sorted(
        [orders.to_urn("PROD", None), customers.to_urn("PROD", None)]
    )
    assert products.to_urn("PROD", None) not in (io.inputDatasets or [])


def test_code_extraction_failure_keeps_plan_table_lineage() -> None:
    products = SparkTableRef(
        workspace_id=WS, item_id=LH, table="products", schema="silver"
    )
    report = FabricOneLakeSourceReport()
    with patch(
        "datahub.ingestion.source.fabric.onelake.notebook_jobs.analyze_notebook_code",
        side_effect=NotebookCodeExtractionError("walk failed"),
    ):
        io = _emit_dim_user(reconcile_code=True, report=report)
    assert report.notebook_code_lineage_extraction_failures == 1
    assert products.to_urn("PROD", None) in (io.inputDatasets or [])
    assert not io.fineGrainedLineages


def test_walk_failure_is_an_extraction_error() -> None:
    with (
        patch(
            "datahub.ingestion.source.fabric.onelake.notebook_code_lineage._Extractor.walk",
            side_effect=KeyError("column"),
        ),
        pytest.raises(NotebookCodeExtractionError),
    ):
        analyze_notebook_code("value = 1\n")


def _columns(
    source: str, columns_of: ColumnsOf | None = None
) -> dict[str, dict[str, set[tuple[str, str]]]]:
    analysis = analyze_notebook_code(source, columns_of=columns_of)
    assert analysis is not None
    return {
        target.table: {
            column: {(ref.table, upstream) for ref, upstream in refs}
            for column, refs in mapping.items()
        }
        for target, mapping in analysis.columns.items()
    }


def test_mapping_dict_renames_columns() -> None:
    source = """
source = f"{bronze}/Tables/dbo/"
destination = f"{silver}/Tables/silver/"
column_mapping = {"ACCOUNTNUM": "AccountNum", "NAME": "Name"}
table = "customers"
raw = (
    spark.read.format("delta").load(f"{source}{table}")
    .withColumn("SourceSystem", F.lit("SRC"))
)
out = raw.select(
    *[F.col(src).alias(dst) for src, dst in column_mapping.items()],
    F.col("SourceSystem"),
)
out.write.format("delta").save(f"{destination}silver_customers")
"""
    assert _columns(source) == {
        "silver_customers": {
            "AccountNum": {("customers", "ACCOUNTNUM")},
            "Name": {("customers", "NAME")},
        }
    }


def test_inline_alias_and_join_star_keep_upstream_columns() -> None:
    source = """
source = f"{bronze}/Tables/dbo/"
destination = f"{silver}/Tables/silver/"
orders = spark.read.format("delta").load(f"{source}orders").select(
    col("ID").alias("OrderId"),
    upper(col("CUST")).alias("CustId"),
)
customers = spark.read.format("delta").load(f"{source}customers").select(
    col("ID").alias("CustId"),
    col("NAME").alias("CustName"),
)
joined = orders.alias("o").join(customers.alias("c"), "CustId").select(
    "o.*",
    "c.CustName",
)
joined.write.format("delta").save(f"{destination}gold_orders")
"""
    assert _columns(source)["gold_orders"] == {
        "OrderId": {("orders", "ID")},
        "CustId": {("orders", "CUST")},
        "CustName": {("customers", "NAME")},
    }


def test_union_pairs_columns_by_position() -> None:
    source = """
source = f"{bronze}/Tables/dbo/"
destination = f"{silver}/Tables/silver/"
orders = spark.read.format("delta").load(f"{source}orders").select(
    col("x").alias("id"),
    col("n").alias("amount"),
)
payments = spark.read.format("delta").load(f"{source}payments").select(
    col("y").alias("key"),
    col("m").alias("total"),
)
out = orders.union(payments)
out.write.format("delta").save(f"{destination}combined")
"""
    assert _columns(source)["combined"] == {
        "id": {("orders", "x"), ("payments", "y")},
        "amount": {("orders", "n"), ("payments", "m")},
    }


def test_column_match_ignores_case_and_keeps_spelling() -> None:
    source = """
source = f"{bronze}/Tables/dbo/"
destination = f"{silver}/Tables/silver/"
orders = spark.read.format("delta").load(f"{source}orders").select(
    col("NAME").alias("NAME"),
    col("ID").alias("ID"),
)
renamed = orders.withColumnRenamed("NAME", "Name").select("name")
kept = orders.drop("name")
renamed.write.format("delta").save(f"{destination}renamed_customers")
kept.write.format("delta").save(f"{destination}kept_customers")
"""
    columns = _columns(source)
    assert columns["renamed_customers"] == {"Name": {("orders", "NAME")}}
    assert columns["kept_customers"] == {"ID": {("orders", "ID")}}


def test_case_sensitive_columns_require_an_exact_name() -> None:
    source = """
source = f"{bronze}/Tables/dbo/"
destination = f"{silver}/Tables/silver/"
orders = spark.read.format("delta").load(f"{source}orders").select(
    col("NAME").alias("NAME"),
)
renamed = orders.withColumnRenamed("NAME", "Name").select("name")
renamed.write.format("delta").save(f"{destination}customers")
"""
    analysis = analyze_notebook_code(source, case_sensitive_columns=True)
    assert analysis is not None
    assert analysis.columns == {}


def test_union_by_name_keeps_distinct_column_names() -> None:
    source = """
source = f"{bronze}/Tables/dbo/"
destination = f"{silver}/Tables/silver/"
orders = spark.read.format("delta").load(f"{source}orders").select(
    col("x").alias("id"),
    col("n").alias("amount"),
)
payments = spark.read.format("delta").load(f"{source}payments").select(
    col("y").alias("key"),
    col("m").alias("total"),
)
out = orders.unionByName(payments)
out.write.format("delta").save(f"{destination}combined")
"""
    assert _columns(source)["combined"] == {
        "id": {("orders", "x")},
        "amount": {("orders", "n")},
        "key": {("payments", "y")},
        "total": {("payments", "m")},
    }


def test_helper_mapping_and_dataframe_subscript() -> None:
    source = """
source = f"{bronze}/Tables/dbo/"
destination = f"{silver}/Tables/silver/"

def load_table(table_name, column_mapping, add_metadata=False):
    df = spark.read.format("delta").load(f"{source}{table_name}")
    if add_metadata:
        df = df.withColumn("LoadedAt", F.current_timestamp())
    return df.select(
        *[F.col(src).alias(dst) for src, dst in column_mapping.items()],
        *([F.col("LoadedAt")] if add_metadata else []),
    )

party_map = {"NAME": "Name", "RECID": "PartyId"}
party = load_table("party", party_map, add_metadata=True)
customers = spark.read.format("delta").load(f"{source}customers")
named = customers.select(
    F.upper(customers["accountnum"]).alias("AccountNum"),
    customers["name"],
)
party.write.format("delta").save(f"{destination}silver_party")
named.write.format("delta").save(f"{destination}silver_customers")
"""
    analysis = analyze_notebook_code(source)
    assert analysis is not None
    assert (
        CodeTable("party", "dbo")
        in analysis.tables[CodeTable("silver_party", "silver")]
    )
    columns = _columns(source)
    assert columns["silver_party"] == {
        "Name": {("party", "NAME")},
        "PartyId": {("party", "RECID")},
    }
    assert "LoadedAt" not in columns["silver_party"]
    assert columns["silver_customers"] == {
        "AccountNum": {("customers", "accountnum")},
        "name": {("customers", "name")},
    }


def test_unevaluated_argument_does_not_reuse_the_outer_name() -> None:
    source = """
source = f"{bronze}/Tables/dbo/"
destination = f"{silver}/Tables/silver/"
table_name = "customers"

def load(table_name):
    return spark.read.format("delta").load(f"{source}{table_name}")

unknown = load(get_name())
unknown.write.format("delta").save(f"{destination}from_call")
known = load(table_name)
known.write.format("delta").save(f"{destination}from_name")
"""
    analysis = analyze_notebook_code(source)
    assert analysis is not None
    assert (
        CodeTable("customers", "dbo")
        not in analysis.tables[CodeTable("from_call", "silver")]
    )
    assert (
        CodeTable("customers", "dbo")
        in analysis.tables[CodeTable("from_name", "silver")]
    )


def test_saved_select_list_prefixes_columns_from_each_source() -> None:
    # dim-style notebooks build the select list first, then apply it, then
    # carry those prefixed columns through alias.* to the write.
    source = """
source = f"{silver}/Tables/silver/"
destination = f"{gold}/Tables/gold/"
people = spark.read.format("delta").load(f"{source}people")
accounts = spark.read.format("delta").load(f"{source}accounts")
joined = people.alias("p").join(accounts.alias("a"), "id", "left")
person_cols = ["PersonParty"]
account_cols = ["Email"]
select_exprs = (
    [F.col(f"p.{c}").alias(f"person_{c}") for c in person_cols]
    + [F.col(f"a.{c}").alias(f"account_{c}") for c in account_cols]
)
dim_user = joined.select(*select_exprs)
dim_user = dim_user.alias("du").select(F.col("du.*"))
dim_user = dim_user.withColumn("rn", F.lit(1)).drop("rn")
dim_user.write.format("delta").save(f"{destination}dim_user")
"""
    assert _columns(source)["dim_user"] == {
        "person_PersonParty": {("people", "PersonParty")},
        "account_Email": {("accounts", "Email")},
    }


def test_aliased_column_list_prefixes_the_output_name() -> None:
    source = """
source = f"{silver}/Tables/silver/"
destination = f"{gold}/Tables/gold/"
cols = ["Email"]
users = spark.read.format("delta").load(f"{source}users").alias("su")
out = users.select(*[F.col(f"su.{c}").alias(f"user_{c}") for c in cols])
out.write.format("delta").save(f"{destination}dim_user")
"""
    assert _columns(source) == {"dim_user": {"user_Email": {("users", "Email")}}}


def test_window_columns_are_not_sources_of_the_windowed_column() -> None:
    source = """
source = f"{bronze}/Tables/dbo/"
destination = f"{silver}/Tables/silver/"
events = spark.read.format("delta").load(f"{source}events").alias("e")
by_ts = Window.partitionBy(F.col("e.grp")).orderBy(F.col("e.ts").asc())
out = (
    events.select(
        F.col("e.grp").alias("grp"),
        F.col("e.ts").alias("ts"),
        F.col("e.val").alias("val"),
    )
    .withColumn("seq", F.row_number().over(by_ts))
    .withColumn("version_no", F.col("val") + F.col("seq"))
    .withColumn("grp_max", F.max(F.col("val")).over(Window.partitionBy(F.col("grp"))))
)
out.write.format("delta").save(f"{destination}events_out")
"""
    assert _columns(source)["events_out"] == {
        "grp": {("events", "grp")},
        "ts": {("events", "ts")},
        "val": {("events", "val")},
        "version_no": {("events", "val")},
        "grp_max": {("events", "val")},
    }


def test_helper_returning_a_column_is_followed_through_each_call() -> None:
    source = """
source = f"{bronze}/Tables/dbo/"
destination = f"{silver}/Tables/silver/"

def to_decimal(col_name):
    return F.regexp_replace(F.col(col_name).cast("string"), ",", ".").cast("decimal")

orders = spark.read.format("delta").load(f"{source}orders").alias("o")
out = orders.select(
    to_decimal("o.price").alias("price"),
    (to_decimal("o.net") + to_decimal("o.tax")).alias("gross"),
)
out = out.withColumn("price_x2", F.col("price") * F.lit(2))
out.write.format("delta").save(f"{destination}priced_orders")
"""
    assert _columns(source)["priced_orders"] == {
        "price": {("orders", "price")},
        "gross": {("orders", "net"), ("orders", "tax")},
        "price_x2": {("orders", "price")},
    }


_JOIN_SOURCE = """
source = f"{bronze}/Tables/dbo/"
destination = f"{silver}/Tables/silver/"
orders = spark.read.format("delta").load(f"{source}orders")
customers = spark.read.format("delta").load(f"{source}customers")
joined = orders.alias("o").join(
    customers.alias("c"), F.col("o.cust_id") == F.col("c.id"), "left"
)
out = joined.select(
    F.col("order_no").alias("OrderNo"),
    F.col("cust_name").alias("CustName"),
    F.col("region").alias("Region"),
)
out.write.format("delta").save(f"{destination}order_report")
"""


def _schemas(**tables: list[str] | None) -> ColumnsOf:
    return lambda table: tables.get(table.table)


def test_unqualified_columns_after_a_join_resolve_from_the_schemas() -> None:
    columns = _columns(
        _JOIN_SOURCE,
        _schemas(
            orders=["order_no", "cust_id", "region"], customers=["id", "cust_name"]
        ),
    )
    assert columns["order_report"] == {
        "OrderNo": {("orders", "order_no")},
        "CustName": {("customers", "cust_name")},
        "Region": {("orders", "region")},
    }


def test_unqualified_columns_after_a_join_need_the_schemas() -> None:
    assert "order_report" not in _columns(_JOIN_SOURCE)


def test_unqualified_column_goes_to_the_one_side_with_an_unknown_schema() -> None:
    # customers has no schema, but orders is known not to have cust_name.
    columns = _columns(_JOIN_SOURCE, _schemas(orders=["order_no", "cust_id", "region"]))
    assert columns["order_report"]["CustName"] == {("customers", "cust_name")}
    # Neither side's schema is known for a column both could own: not guessed.
    columns = _columns(_JOIN_SOURCE, _schemas())
    assert "order_report" not in columns


def test_join_key_named_in_using_is_fed_by_both_sides() -> None:
    source = """
source = f"{bronze}/Tables/dbo/"
destination = f"{silver}/Tables/silver/"
orders = spark.read.format("delta").load(f"{source}orders")
customers = spark.read.format("delta").load(f"{source}customers")
out = orders.join(customers, "id").select(F.col("id").alias("Id"))
out.write.format("delta").save(f"{destination}keyed")
"""
    columns = _columns(source, _schemas(orders=["id"], customers=["id"]))
    assert columns["keyed"] == {"Id": {("orders", "id"), ("customers", "id")}}


def test_columns_resolver_leaves_a_name_two_tables_share_unresolved() -> None:
    def ref(item_id: str, table: str = "orders") -> SparkTableRef:
        return SparkTableRef(
            workspace_id="ws", item_id=item_id, table=table, schema="dbo"
        )

    schemas = {ref("lh1"): ["a"], ref("lh2"): ["b"]}
    report = ref("lh3", "report")
    execution = {report: {ref("lh1")}}
    columns_of = columns_resolver(
        execution, lambda name: name.lower(), lambda r: schemas.get(r)
    )
    assert columns_of(CodeTable("orders", "dbo")) == ["a"]
    execution[report].add(ref("lh2"))
    columns_of = columns_resolver(
        execution, lambda name: name.lower(), lambda r: schemas.get(r)
    )
    assert columns_of(CodeTable("orders", "dbo")) is None


def test_code_reconciliation_is_off_unless_enabled() -> None:
    io = _emit_dim_user(reconcile_code=False)
    products = SparkTableRef(
        workspace_id=WS, item_id=LH, table="products", schema="silver"
    )
    assert products.to_urn("PROD", None) in (io.inputDatasets or [])
    assert not io.fineGrainedLineages


_COLUMN_NOTEBOOK = """
source = f"{bronze}/Tables/dbo/"
destination = f"{silver}/Tables/silver/"
column_mapping = {"ACCOUNTNUM": "AccountNum", "NAME": "Name"}
table = "customers"
raw = spark.read.format("delta").load(f"{source}{table}")
out = raw.select(*[F.col(src).alias(dst) for src, dst in column_mapping.items()])
out.write.format("delta").save(f"{destination}silver_customers")
"""


def test_reconciled_job_carries_column_lineage() -> None:
    customers = SparkTableRef(
        workspace_id=WS, item_id=LH, table="customers", schema="dbo"
    )
    silver = SparkTableRef(
        workspace_id=WS, item_id=LH, table="silver_customers", schema="silver"
    )
    known = {ref.to_urn("PROD", None) for ref in (customers, silver)}
    client = MagicMock()
    client.list_notebook_spark_sessions.return_value = [
        FabricSparkSession(livy_id="livy-1", application_id="app-1", item_id=NB)
    ]
    client.get_spark_sql_executions.return_value = _executions(
        [
            _plan(
                "Tables/silver/silver_customers",
                ["Tables/dbo/customers/_delta_log/0.json"],
            )
        ]
    )
    client.get_notebook_runs.return_value = []
    emitter = NotebookProcessEmitter(
        platform_instance=None,
        env="PROD",
        execution_history_days=30,
        report=FabricOneLakeSourceReport(),
        client=client,
        known_table_urns=known,
        normalize_name=lambda name: name,
        owners_fn=lambda _upn: None,
        reconcile_code=True,
    )
    jobs = [
        job
        for job in emitter.emit(
            [
                PendingNotebook(
                    workspace_id=WS,
                    workspace_name="analytics",
                    notebook_id=NB,
                    display_name="customers",
                    description=None,
                    owner_user_principal_name=None,
                    content=_COLUMN_NOTEBOOK,
                    language="python",
                )
            ]
        )
        if isinstance(job, DataJob)
    ]
    assert len(jobs) == 1
    io = jobs[0]._get_aspect(DataJobInputOutputClass)
    assert io is not None and io.fineGrainedLineages
    downstream = silver.to_urn("PROD", None)
    upstream = customers.to_urn("PROD", None)
    assert {
        (entry.downstreams[0], tuple(sorted(entry.upstreams or [])))
        for entry in io.fineGrainedLineages
    } == {
        (
            make_schema_field_urn(downstream, "AccountNum"),
            (make_schema_field_urn(upstream, "ACCOUNTNUM"),),
        ),
        (
            make_schema_field_urn(downstream, "Name"),
            (make_schema_field_urn(upstream, "NAME"),),
        ),
    }


# Paths come from a helper defined in a notebook pulled in with %run, so the
# analyzer cannot read its body. The last two arguments name the table.
_HELPER_PATH_WRITE = """
%run common_helpers

workspace_id = env.getVariable('workspace_id')
lakehouse_id = env.getVariable('silver_lakehouse_id')
target_schema = 'dbo'
target_table = 'orders'
source_path = build_path(workspace_id, lakehouse_id, 'raw', 'orders_feed')
target_path = build_path(workspace_id, lakehouse_id, target_schema, target_table)
df = spark.read.format('delta').load(source_path)
df.write.format('delta').mode('overwrite').save(target_path)
"""


def test_helper_built_path_resolves_to_schema_and_table() -> None:
    analysis = analyze_notebook_code(_HELPER_PATH_WRITE)
    assert analysis is not None
    assert analysis.tables == {
        CodeTable(table="orders", schema="dbo"): {
            CodeTable(table="orders_feed", schema="raw")
        }
    }


def test_reconcile_drops_outputs_the_helper_path_does_not_write() -> None:
    # Spark plans from a shared session also report another notebook's write to
    # dim.orders. This notebook writes only dbo.orders, so that edge is dropped.
    analysis = analyze_notebook_code(_HELPER_PATH_WRITE)
    assert analysis is not None
    execution = {
        SparkTableRef(workspace_id=WS, item_id=LH, table="orders", schema="dbo"): {
            SparkTableRef(
                workspace_id=WS, item_id=LH, table="orders_feed", schema="raw"
            )
        },
        SparkTableRef(workspace_id=WS, item_id=LH, table="orders", schema="dim"): {
            SparkTableRef(workspace_id=WS, item_id=LH, table="orders", schema="dbo")
        },
    }
    reconciled = reconcile_spark_lineage(analysis.tables, execution, str.lower)
    assert list(reconciled) == [
        SparkTableRef(workspace_id=WS, item_id=LH, table="orders", schema="dbo")
    ]


_COPY = """
src = spark.read.format('delta').load('Tables/silver/orders')
src.write.format('delta').mode('overwrite').save('Tables/gold/orders_copy')
"""
_COPY_DROPPING = """
src = spark.read.format('delta').load('Tables/silver/orders')
src.drop('legacy').write.format('delta').mode('overwrite').save('Tables/gold/orders_copy')
"""
_COPY_SELECTING = """
src = spark.read.format('delta').load('Tables/silver/orders')
src.select('id').write.format('delta').mode('overwrite').save('Tables/gold/orders_copy')
"""
_SILVER_ORDERS = CodeTable(table="orders", schema="silver")
_GOLD_COPY = CodeTable(table="orders_copy", schema="gold")


def test_unprojected_write_is_recorded_as_a_copy() -> None:
    analysis = analyze_notebook_code(_COPY)
    assert analysis is not None
    copied = analysis.passthrough[_GOLD_COPY]
    assert copied.table == _SILVER_ORDERS
    assert not copied.dropped


def test_dropped_columns_are_not_part_of_the_copy() -> None:
    analysis = analyze_notebook_code(_COPY_DROPPING)
    assert analysis is not None
    assert analysis.passthrough[_GOLD_COPY].dropped == {"legacy"}


def test_select_is_not_a_copy() -> None:
    analysis = analyze_notebook_code(_COPY_SELECTING)
    assert analysis is not None
    assert _GOLD_COPY not in analysis.passthrough


def _emit_copy(
    content: str, table_columns: dict[str, list[str]]
) -> tuple[str, str, list]:
    source = SparkTableRef(workspace_id=WS, item_id=LH, table="orders", schema="silver")
    target = SparkTableRef(
        workspace_id=WS, item_id=LH, table="orders_copy", schema="gold"
    )
    source_urn, target_urn = source.to_urn("PROD", None), target.to_urn("PROD", None)
    client = MagicMock()
    client.list_notebook_spark_sessions.return_value = [
        FabricSparkSession(livy_id="livy-1", application_id="app-1", item_id=NB)
    ]
    client.get_spark_sql_executions.return_value = _executions(
        [_plan("Tables/gold/orders_copy", ["Tables/silver/orders/_delta_log/0.json"])]
    )
    client.get_notebook_runs.return_value = []
    emitter = NotebookProcessEmitter(
        platform_instance=None,
        env="PROD",
        execution_history_days=30,
        report=FabricOneLakeSourceReport(),
        client=client,
        known_table_urns={source_urn, target_urn},
        normalize_name=lambda name: name,
        owners_fn=lambda _upn: None,
        reconcile_code=True,
        table_columns={
            source_urn: table_columns["source"],
            target_urn: table_columns["target"],
        },
    )
    emitted = list(
        emitter.emit(
            [
                PendingNotebook(
                    workspace_id=WS,
                    workspace_name="analytics",
                    notebook_id=NB,
                    display_name="copy",
                    description=None,
                    owner_user_principal_name=None,
                    content=content,
                    language="python",
                )
            ]
        )
    )
    io = next(job for job in emitted if isinstance(job, DataJob))._get_aspect(
        DataJobInputOutputClass
    )
    assert io is not None
    return source_urn, target_urn, io.fineGrainedLineages or []


def test_copied_table_gets_same_name_column_lineage() -> None:
    source_urn, target_urn, fine_grained = _emit_copy(
        _COPY_DROPPING,
        {"source": ["id", "Name", "legacy"], "target": ["id", "name", "load_ts"]},
    )
    # Names match without regard to case, the dropped column is left out, and a
    # target column the source lacks stays unmapped.
    assert {
        (tuple(entry.upstreams or []), tuple(entry.downstreams or []))
        for entry in fine_grained
    } == {
        (
            (make_schema_field_urn(source_urn, column),),
            (make_schema_field_urn(target_urn, target),),
        )
        for column, target in (("id", "id"), ("Name", "name"))
    }


def test_copy_without_ingested_schemas_has_no_column_lineage() -> None:
    _, _, fine_grained = _emit_copy(_COPY, {"source": ["id"], "target": []})
    assert fine_grained == []


_UNQUALIFIED_JOIN = """
orders = spark.read.format('delta').load('Tables/silver/orders')
customers = spark.read.format('delta').load('Tables/silver/customers')
joined = orders.alias('o').join(
    customers.alias('c'), F.col('o.cust_id') == F.col('c.id'), 'left'
)
report = joined.select(F.col('cust_name').alias('CustName'))
report.write.format('delta').mode('overwrite').save('Tables/gold/order_report')
"""


def _emit_unqualified_join(table_columns: dict[str, list[str]]) -> list:
    refs = {
        name: SparkTableRef(workspace_id=WS, item_id=LH, table=name, schema=schema)
        for name, schema in (
            ("orders", "silver"),
            ("customers", "silver"),
            ("order_report", "gold"),
        )
    }
    urns = {name: ref.to_urn("PROD", None) for name, ref in refs.items()}
    client = MagicMock()
    client.list_notebook_spark_sessions.return_value = [
        FabricSparkSession(livy_id="livy-1", application_id="app-1", item_id=NB)
    ]
    client.get_spark_sql_executions.return_value = _executions(
        [
            _plan(
                "Tables/gold/order_report",
                [
                    "Tables/silver/orders/_delta_log/0.json",
                    "Tables/silver/customers/_delta_log/0.json",
                ],
            )
        ]
    )
    client.get_notebook_runs.return_value = []
    emitter = NotebookProcessEmitter(
        platform_instance=None,
        env="PROD",
        execution_history_days=30,
        report=FabricOneLakeSourceReport(),
        client=client,
        known_table_urns=set(urns.values()),
        normalize_name=lambda name: name,
        owners_fn=lambda _upn: None,
        reconcile_code=True,
        table_columns={urns[name]: cols for name, cols in table_columns.items()},
    )
    emitted = list(
        emitter.emit(
            [
                PendingNotebook(
                    workspace_id=WS,
                    workspace_name="analytics",
                    notebook_id=NB,
                    display_name="report",
                    description=None,
                    owner_user_principal_name=None,
                    content=_UNQUALIFIED_JOIN,
                    language="python",
                )
            ]
        )
    )
    io = next(job for job in emitted if isinstance(job, DataJob))._get_aspect(
        DataJobInputOutputClass
    )
    assert io is not None
    return [
        (
            tuple(entry.upstreams or []),
            tuple(entry.downstreams or []),
        )
        for entry in io.fineGrainedLineages or []
    ] + [urns["customers"], urns["order_report"]]


def test_emitter_resolves_unqualified_join_columns_from_ingested_schemas() -> None:
    *fine_grained, customers_urn, report_urn = _emit_unqualified_join(
        {
            "orders": ["order_no", "cust_id"],
            "customers": ["id", "cust_name"],
            "order_report": ["CustName"],
        }
    )
    assert fine_grained == [
        (
            (make_schema_field_urn(customers_urn, "cust_name"),),
            (make_schema_field_urn(report_urn, "CustName"),),
        )
    ]


def test_emitter_without_ingested_schemas_cannot_place_unqualified_columns() -> None:
    *fine_grained, _customers_urn, _report_urn = _emit_unqualified_join({})
    assert fine_grained == []
