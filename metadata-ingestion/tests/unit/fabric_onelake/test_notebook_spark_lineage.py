"""Lineage recovered from executed Spark physical plans."""

import base64
from datetime import datetime, timezone
from typing import List, Optional, Tuple
from unittest.mock import MagicMock

import pytest

from datahub.ingestion.source.fabric.common.models import (
    FabricJobInstance,
    ItemJobStatus,
)
from datahub.ingestion.source.fabric.common.urn_generator import make_onelake_urn
from datahub.ingestion.source.fabric.onelake.client import (
    _SPARK_SQL_MAX_PAGES,
    _SPARK_SQL_PAGE_SIZE,
    OneLakeClient,
)
from datahub.ingestion.source.fabric.onelake.notebook_spark_lineage import (
    SparkTableRef,
    extract_spark_lineage,
)
from datahub.ingestion.source.fabric.onelake.report import FabricOneLakeClientReport
from datahub.ingestion.source.fabric.onelake.source import FabricOneLakeSource

WS = "11111111-1111-1111-1111-111111111111"
LH = "22222222-2222-2222-2222-222222222222"


def _onelake(path: str) -> str:
    return f"abfss://{WS}@onelake.dfs.fabric.microsoft.com/{LH}/{path}"


# A write (SaveIntoDataSourceCommand exposes the sink via path=) that reads two
# silver tables, plus an internal Spark warmup path on the capacity's own
# storage host that must be ignored.
_PLAN = f"""== Physical Plan ==
Execute SaveIntoDataSourceCommand (1)
   +- Project (4)

(2) SaveIntoDataSourceCommand
Arguments: DeltaDataSource, [overwriteschema=true, path={_onelake("Tables/gold/gold_dim")}], Overwrite

(5) Scan json
Location: InMemoryFileIndex[{_onelake("Tables/silver/silver_a/_delta_log/00000000000000000000.json")}]

(6) Scan json
Location: InMemoryFileIndex[{_onelake("Tables/silver/silver_b/_delta_log/00000000000000000000.json")}]

(7) Scan parquet
Location: abfss://9a80d3dc@spark2triprodne.dfs.core.windows.net/app-logs/lakehouse-warmup/DummyDeltaTable/_delta_log
"""


_GOLD_DIM = SparkTableRef(workspace_id=WS, item_id=LH, table="gold_dim", schema="gold")


def test_extract_spark_lineage_maps_output_to_its_inputs() -> None:
    lineage = extract_spark_lineage([_PLAN])

    assert set(lineage) == {_GOLD_DIM}
    assert lineage[_GOLD_DIM] == {
        SparkTableRef(workspace_id=WS, item_id=LH, table="silver_a", schema="silver"),
        SparkTableRef(workspace_id=WS, item_id=LH, table="silver_b", schema="silver"),
    }


def test_extract_spark_lineage_ignores_non_onelake_paths() -> None:
    lineage = extract_spark_lineage([_PLAN])
    all_tables = {ref.table for inputs in lineage.values() for ref in inputs} | {
        ref.table for ref in lineage
    }
    assert "DummyDeltaTable" not in all_tables


def test_files_path_reads_are_not_modelled_as_inputs() -> None:
    # /Files/ is unstructured OneLake storage, not a table, so a read from it
    # is not lineage even though it lives on the OneLake host.
    plan = f"""== Physical Plan ==
(1) SaveIntoDataSourceCommand
Arguments: [path={_onelake("Tables/gold/gold_dim")}], Overwrite
(2) Scan csv
Location: InMemoryFileIndex[{_onelake("Files/raw/dropzone/orders.csv")}]
"""
    assert extract_spark_lineage([plan]) == {_GOLD_DIM: set()}


def test_write_to_non_onelake_host_is_not_an_output() -> None:
    # The only write sink is on scratch storage, so the execution has no
    # OneLake output and contributes no lineage.
    plan = f"""== Physical Plan ==
(1) SaveIntoDataSourceCommand
Arguments: [path=abfss://cap@scratch.dfs.core.windows.net/tmp/staging], Overwrite
(2) Scan json
Location: InMemoryFileIndex[{_onelake("Tables/silver/silver_a/_delta_log/0.json")}]
"""
    assert extract_spark_lineage([plan]) == {}


def test_sequential_pipelines_do_not_cross_contaminate() -> None:
    # Two self-contained executions: X<-A then Y<-B. The result must be precise,
    # not the cross-product {A,B} -> {X,Y} a whole-run union would produce. The
    # reset-after-write rule keeps them separate even in one run.
    plan_x = f"""(1) SaveIntoDataSourceCommand
Arguments: [path={_onelake("Tables/gold/x")}], Overwrite
(2) Scan json
Location: InMemoryFileIndex[{_onelake("Tables/silver/a/_delta_log/0.json")}]
"""
    plan_y = f"""(1) SaveIntoDataSourceCommand
Arguments: [path={_onelake("Tables/gold/y")}], Overwrite
(2) Scan json
Location: InMemoryFileIndex[{_onelake("Tables/silver/b/_delta_log/0.json")}]
"""
    lineage = extract_spark_lineage([plan_x, plan_y])

    assert lineage == {
        SparkTableRef(workspace_id=WS, item_id=LH, table="x", schema="gold"): {
            SparkTableRef(workspace_id=WS, item_id=LH, table="a", schema="silver")
        },
        SparkTableRef(workspace_id=WS, item_id=LH, table="y", schema="gold"): {
            SparkTableRef(workspace_id=WS, item_id=LH, table="b", schema="silver")
        },
    }


def test_read_in_earlier_execution_attaches_to_later_write() -> None:
    # The real-world pattern: read A in one execution, then write X in a later
    # execution whose plan references a cached relation, not A's path. Strict
    # per-execution grouping would drop A -> X; order-aware attribution recovers
    # it from the preceding read.
    plan_read = f"""(1) Scan json
Location: InMemoryFileIndex[{_onelake("Tables/silver/a/_delta_log/0.json")}]
"""
    plan_write = f"""(1) SaveIntoDataSourceCommand
Arguments: [path={_onelake("Tables/gold/x")}], Overwrite
(2) InMemoryTableScan
"""
    lineage = extract_spark_lineage([plan_read, plan_write])

    assert lineage == {
        SparkTableRef(workspace_id=WS, item_id=LH, table="x", schema="gold"): {
            SparkTableRef(workspace_id=WS, item_id=LH, table="a", schema="silver")
        },
    }


def test_write_consumes_preceding_reads_then_resets() -> None:
    # read A -> write X -> read B -> write Y. X must get A only and Y must get B
    # only; the reset after X's write stops A leaking into Y.
    plan_read_a = f"""(1) Scan json
Location: InMemoryFileIndex[{_onelake("Tables/silver/a/_delta_log/0.json")}]
"""
    plan_write_x = f"""(1) SaveIntoDataSourceCommand
Arguments: [path={_onelake("Tables/gold/x")}], Overwrite
"""
    plan_read_b = f"""(1) Scan json
Location: InMemoryFileIndex[{_onelake("Tables/silver/b/_delta_log/0.json")}]
"""
    plan_write_y = f"""(1) SaveIntoDataSourceCommand
Arguments: [path={_onelake("Tables/gold/y")}], Overwrite
"""
    lineage = extract_spark_lineage(
        [plan_read_a, plan_write_x, plan_read_b, plan_write_y]
    )

    assert lineage == {
        SparkTableRef(workspace_id=WS, item_id=LH, table="x", schema="gold"): {
            SparkTableRef(workspace_id=WS, item_id=LH, table="a", schema="silver")
        },
        SparkTableRef(workspace_id=WS, item_id=LH, table="y", schema="gold"): {
            SparkTableRef(workspace_id=WS, item_id=LH, table="b", schema="silver")
        },
    }


def test_write_target_is_not_also_counted_as_input() -> None:
    # A delta write reads the target's own _delta_log; it must stay output-only.
    plan = f"""== Physical Plan ==
(1) SaveIntoDataSourceCommand
Arguments: [path={_onelake("Tables/gold/gold_dim")}], Append

(2) Scan json
Location: InMemoryFileIndex[{_onelake("Tables/gold/gold_dim/_delta_log/0.json")}]
"""
    assert extract_spark_lineage([plan]) == {_GOLD_DIM: set()}


def test_read_only_execution_yields_no_lineage() -> None:
    # No write command -> no transformation to model.
    plan = f"""(1) Scan json
Location: InMemoryFileIndex[{_onelake("Tables/silver/a/_delta_log/0.json")}]
"""
    assert extract_spark_lineage([plan]) == {}


def test_schemaless_lakehouse_table_output() -> None:
    plan = f"""(1) SaveIntoDataSourceCommand
Arguments: [path={_onelake("Tables/orders")}], Overwrite
"""
    assert extract_spark_lineage([plan]) == {
        SparkTableRef(workspace_id=WS, item_id=LH, table="orders", schema=None): set()
    }


def test_ref_to_urn_matches_connector_dataset_urn() -> None:
    ref = SparkTableRef(workspace_id=WS, item_id=LH, table="gold_dim", schema="gold")
    assert ref.to_urn(env="PROD", platform_instance=None) == make_onelake_urn(
        workspace_id=WS,
        item_id=LH,
        table_name="gold_dim",
        schema_name="gold",
        env="PROD",
        platform_instance=None,
    )


def test_ref_to_urn_applies_name_normalization() -> None:
    # convert_urns_to_lowercase: a plan's `dim_User` must normalize to the same
    # URN the source registered for the ingested `dim_user` table.
    ref = SparkTableRef(workspace_id=WS, item_id=LH, table="dim_User", schema="Gold")
    assert ref.to_urn("PROD", None, str.lower) == make_onelake_urn(
        workspace_id=WS,
        item_id=LH,
        table_name="dim_user",
        schema_name="gold",
        env="PROD",
        platform_instance=None,
    )


def test_empty_and_blank_plans_yield_nothing() -> None:
    assert extract_spark_lineage(["", None]) == {}  # type: ignore[list-item]


def _response(payload: object) -> MagicMock:
    response = MagicMock()
    response.json.return_value = payload
    return response


def test_list_spark_sessions_filters_by_window_and_parses_fields() -> None:
    client = OneLakeClient.__new__(OneLakeClient)

    def get(endpoint: str, params: object = None) -> MagicMock:
        return _response(
            {
                "value": [
                    {
                        "sparkApplicationId": "app-recent",
                        "livyId": "livy-recent",
                        "state": "Succeeded",
                        "startDateTime": "2026-10-12T07:00:00Z",
                        "endDateTime": "2026-10-12T07:40:00Z",
                        "item": {"itemId": "nb-1"},
                    },
                    {
                        "sparkApplicationId": "app-old",
                        "livyId": "livy-old",
                        "startDateTime": "2026-01-01T00:00:00Z",
                    },
                    {"state": "Succeeded"},  # no app/livy id -> skipped
                ]
            }
        )

    client.get = get  # type: ignore[method-assign]

    sessions = client.list_notebook_spark_sessions(
        "ws-1", "nb-1", datetime(2026, 10, 1, tzinfo=timezone.utc)
    )

    assert [s.application_id for s in sessions] == ["app-recent"]
    assert sessions[0].livy_id == "livy-recent"
    assert sessions[0].item_id == "nb-1"
    assert sessions[0].state == "Succeeded"


def test_list_spark_sessions_skips_python_notebook_sessions() -> None:
    client = OneLakeClient.__new__(OneLakeClient)
    client.onelake_report = FabricOneLakeClientReport()
    client.get = MagicMock(  # type: ignore[method-assign]
        return_value=_response(
            {
                "value": [
                    {
                        "sparkApplicationId": "app-spark",
                        "livyId": "livy-spark",
                        "jobType": "SparkSession",
                    },
                    {
                        "sparkApplicationId": "app-python",
                        "livyId": "livy-python",
                        "jobType": "JupyterSession",
                    },
                    {"sparkApplicationId": "app-unknown", "livyId": "livy-unknown"},
                ]
            }
        )
    )

    sessions = client.list_notebook_spark_sessions(
        "ws-1", "nb-1", datetime(2026, 10, 1, tzinfo=timezone.utc)
    )

    assert [s.application_id for s in sessions] == ["app-spark", "app-unknown"]
    assert client.onelake_report.python_notebook_sessions_skipped == 1


def test_get_spark_sql_plans_extracts_plan_descriptions() -> None:
    client = OneLakeClient.__new__(OneLakeClient)
    client.get = MagicMock(  # type: ignore[method-assign]
        return_value=_response(
            [
                {"id": 0, "planDescription": "== Physical Plan ==\nA"},
                {"id": 1},  # no planDescription -> skipped
                {"id": 2, "planDescription": "== Physical Plan ==\nB"},
            ]
        )
    )

    plans = client.get_spark_sql_plans("ws-1", "nb-1", "livy-1", "app-1").plans

    assert plans == ["== Physical Plan ==\nA", "== Physical Plan ==\nB"]


def test_get_spark_sql_plans_orders_by_execution_id() -> None:
    # The SQL API returns executions newest-first; order-aware lineage needs them
    # chronological, so the client must sort by execution id ascending.
    client = OneLakeClient.__new__(OneLakeClient)
    client.get = MagicMock(  # type: ignore[method-assign]
        return_value=_response(
            [
                {"id": 2, "planDescription": "write"},
                {"id": 0, "planDescription": "read-a"},
                {"id": 1, "planDescription": "read-b"},
            ]
        )
    )

    plans = client.get_spark_sql_plans("ws-1", "nb-1", "livy-1", "app-1").plans

    assert plans == ["read-a", "read-b", "write"]


def test_get_spark_sql_plans_pages_past_the_default_limit() -> None:
    # The SQL endpoint returns a bare array capped at 20 by default; late write
    # executions only appear once paging advances past the first page. A full
    # page must trigger another fetch; a short page ends it.
    full_page = [
        {"id": i, "planDescription": f"page0-{i}"} for i in range(_SPARK_SQL_PAGE_SIZE)
    ]
    short_page = [{"id": 999, "planDescription": "page1-write"}]
    client = OneLakeClient.__new__(OneLakeClient)
    client.get = MagicMock(  # type: ignore[method-assign]
        side_effect=[_response(full_page), _response(short_page)]
    )

    result = client.get_spark_sql_plans("ws-1", "nb-1", "livy-1", "app-1")
    plans = result.plans

    assert not result.truncated
    assert len(plans) == _SPARK_SQL_PAGE_SIZE + 1
    assert plans[-1] == "page1-write"
    offsets = [call.kwargs["params"]["offset"] for call in client.get.call_args_list]
    assert offsets == ["0", str(_SPARK_SQL_PAGE_SIZE)]


def test_get_spark_sql_plans_stops_when_a_page_repeats() -> None:
    # A proxy that ignores `offset` would otherwise be paged until the cap.
    full_page = [
        {"id": i, "planDescription": f"plan-{i}"} for i in range(_SPARK_SQL_PAGE_SIZE)
    ]
    client = OneLakeClient.__new__(OneLakeClient)
    client.get = MagicMock(return_value=_response(full_page))  # type: ignore[method-assign]

    plans = client.get_spark_sql_plans("ws-1", "nb-1", "livy-1", "app-1").plans

    assert len(plans) == _SPARK_SQL_PAGE_SIZE
    assert client.get.call_count == 2


def test_list_spark_sessions_tolerates_an_item_that_is_not_an_object() -> None:
    client = OneLakeClient.__new__(OneLakeClient)
    client.get = MagicMock(  # type: ignore[method-assign]
        return_value=_response(
            {
                "value": [
                    {
                        "sparkApplicationId": "app-1",
                        "livyId": "livy-1",
                        "startDateTime": "2026-10-12T07:00:00.1234567Z",
                        "item": "nb-1",
                    }
                ]
            }
        )
    )

    sessions = client.list_notebook_spark_sessions(
        "ws-1", "nb-1", datetime(2026, 10, 1, tzinfo=timezone.utc)
    )

    assert [s.item_id for s in sessions] == ["nb-1"]


def test_reads_of_a_catalog_write_are_not_credited_to_the_next_path_write() -> None:
    read_a = f"""== Physical Plan ==
(1) Scan json
Location: InMemoryFileIndex[{_onelake("Tables/silver/silver_a/_delta_log/0.json")}]
"""
    catalog_write = f"""== Physical Plan ==
(1) AppendData
(2) Scan json
Location: InMemoryFileIndex[{_onelake("Tables/silver/silver_b/_delta_log/0.json")}]
"""
    path_write = f"""== Physical Plan ==
(1) SaveIntoDataSourceCommand
Arguments: [path={_onelake("Tables/gold/gold_dim")}], Overwrite
(2) Scan json
Location: InMemoryFileIndex[{_onelake("Tables/silver/silver_c/_delta_log/0.json")}]
"""

    lineage = extract_spark_lineage([read_a, catalog_write, path_write])

    assert lineage == {
        _GOLD_DIM: {
            SparkTableRef(
                workspace_id=WS, item_id=LH, table="silver_c", schema="silver"
            )
        }
    }


def test_get_spark_sql_plans_reports_the_page_cap() -> None:
    def page(n: int) -> MagicMock:
        start = n * _SPARK_SQL_PAGE_SIZE
        return _response(
            [
                {"id": i, "planDescription": f"plan-{i}"}
                for i in range(start, start + _SPARK_SQL_PAGE_SIZE)
            ]
        )

    client = OneLakeClient.__new__(OneLakeClient)
    client.get = MagicMock(  # type: ignore[method-assign]
        side_effect=[page(n) for n in range(_SPARK_SQL_MAX_PAGES)]
    )

    result = client.get_spark_sql_plans("ws-1", "nb-1", "livy-1", "app-1")

    assert result.truncated
    assert len(result.plans) == _SPARK_SQL_MAX_PAGES * _SPARK_SQL_PAGE_SIZE


def test_list_spark_sessions_keeps_a_session_with_an_unreadable_start() -> None:
    client = OneLakeClient.__new__(OneLakeClient)
    client.get = MagicMock(  # type: ignore[method-assign]
        return_value=_response(
            {
                "value": [
                    {
                        "sparkApplicationId": "app-1",
                        "livyId": "livy-1",
                        "startDateTime": "not-a-timestamp",
                    },
                    {
                        "sparkApplicationId": "app-2",
                        "livyId": "livy-2",
                        "startDateTime": "2026-10-12T07:00:00Z",
                    },
                ]
            }
        )
    )

    sessions = client.list_notebook_spark_sessions(
        "ws-1", "nb-1", datetime(2026, 10, 1, tzinfo=timezone.utc)
    )

    assert [s.application_id for s in sessions] == ["app-1", "app-2"]


@pytest.mark.parametrize(
    "path",
    [
        pytest.param(_onelake("Files/Tables/raw/orders/x.parquet"), id="files_folder"),
        pytest.param(
            f"abfss://my_workspace@onelake.dfs.fabric.microsoft.com/{LH}/Tables/dbo/orders",
            id="named_workspace",
        ),
    ],
)
def test_paths_that_are_not_lakehouse_tables_are_not_linked(path: str) -> None:
    plan = f"""== Physical Plan ==
(1) SaveIntoDataSourceCommand
Arguments: [path={path}], Overwrite
(2) Scan json
Location: InMemoryFileIndex[{_onelake("Tables/silver/silver_a/_delta_log/0.json")}]
"""

    assert extract_spark_lineage([plan]) == {}


@pytest.mark.parametrize(
    "internal", ["_change_data/cdc-0.snappy.parquet", "deletion_vector_ab12.bin"]
)
def test_delta_internal_folders_of_a_schemaless_table_are_not_a_table(
    internal: str,
) -> None:
    # Read as <schema>/<table>, `orders/_change_data` would name a table
    # `_change_data` in a schema `orders`.
    plan = f"""== Physical Plan ==
(1) SaveIntoDataSourceCommand
Arguments: [path={_onelake("Tables/gold/gold_dim")}], Overwrite
(2) Scan parquet
Location: InMemoryFileIndex[{_onelake("Tables/orders/" + internal)}]
"""

    assert extract_spark_lineage([plan]) == {
        _GOLD_DIM: {
            SparkTableRef(workspace_id=WS, item_id=LH, table="orders", schema=None)
        }
    }


def test_notebook_runs_keep_going_past_an_unreadable_start_time() -> None:
    def run(run_id: str, start: str) -> FabricJobInstance:
        return FabricJobInstance(
            id=run_id,
            item_id="nb-1",
            workspace_id="ws-1",
            status=ItemJobStatus.COMPLETED,
            start_time_utc=start,
        )

    client = OneLakeClient.__new__(OneLakeClient)
    client.list_item_job_instances = MagicMock(  # type: ignore[method-assign]
        return_value=iter(
            [
                run("bad", "not-a-timestamp"),
                # The API returns JSON as-is, so a non-string start can reach here.
                run("number", 1760252400),  # type: ignore[arg-type]
                run("recent", "2026-10-12T07:00:00Z"),
                run("old", "2026-01-01T00:00:00Z"),
            ]
        )
    )

    runs = client.get_notebook_runs(
        "ws-1", "nb-1", datetime(2026, 10, 1, tzinfo=timezone.utc)
    )

    assert [r.id for r in runs] == ["bad", "number", "recent"]


def _catalog_namespace(*parts: str) -> str:
    # Fabric's catalog namespace: lowercase, unpadded base32hex of the parts.
    return base64.b32hexencode("%".join(parts).encode()).decode().lower().rstrip("=")


def _catalog_write_plans(namespace: str) -> List[str]:
    read = f"""== Physical Plan ==
* Project (2)
+- * ColumnarToRow (1)

(1) Scan parquet
Location: PreparedDeltaFileIndex [{_onelake("Tables/silver/orders")}]
"""
    # saveAsTable runs as a replace that names the table, then an overwrite of
    # the staged table that names nothing.
    replace = f"""== Physical Plan ==
AtomicReplaceTableAsSelect (1)


(1) AtomicReplaceTableAsSelect
Arguments: org.apache.spark.sql.delta.catalog.DeltaCatalog@7597f89b, {namespace}.gold_orders, Project [id#1 AS id#2], [provider=delta]
"""
    overwrite = """== Physical Plan ==
OverwriteByExpressionExecV1 (1)


(1) OverwriteByExpressionExecV1
Arguments: org.apache.spark.sql.delta.catalog.AbstractDeltaCatalog$StagedDeltaTableV2@7eb1e55d, Project [id#1 AS id#2]
"""
    return [read, replace, overwrite]


def _resolver(workspace_name: str, item_name: str) -> Optional[Tuple[str, str]]:
    return (WS, LH) if (workspace_name, item_name) == ("sales", "lh_gold") else None


def test_catalog_write_is_resolved_to_the_named_table() -> None:
    plans = _catalog_write_plans(
        _catalog_namespace("default", "sales", "lh_gold", "gold")
    )

    lineage = extract_spark_lineage(plans, _resolver)

    assert lineage == {
        SparkTableRef(WS, LH, "gold_orders", "gold"): {
            SparkTableRef(WS, LH, "orders", "silver")
        }
    }


def test_catalog_write_to_a_schemaless_lakehouse() -> None:
    plans = _catalog_write_plans(_catalog_namespace("default", "sales", "lh_gold"))

    lineage = extract_spark_lineage(plans, _resolver)

    assert list(lineage) == [SparkTableRef(WS, LH, "gold_orders", None)]


def test_catalog_write_to_an_unknown_item_is_skipped() -> None:
    plans = _catalog_write_plans(
        _catalog_namespace("default", "other", "lh_gold", "gold")
    )

    assert extract_spark_lineage(plans, _resolver) == {}


def test_catalog_write_without_a_resolver_is_skipped() -> None:
    plans = _catalog_write_plans(
        _catalog_namespace("default", "sales", "lh_gold", "gold")
    )

    assert extract_spark_lineage(plans) == {}


def test_source_resolves_item_names_and_refuses_shared_ones() -> None:
    source = FabricOneLakeSource.__new__(FabricOneLakeSource)
    other_ws = "33333333-3333-3333-3333-333333333333"
    source._workspace_display_names = {WS: "Sales", other_ws: "Ops"}
    source._lakehouse_names = {
        (WS, LH): "LH_Gold",
        (other_ws, "a"): "lh_dup",
        (other_ws, "b"): "lh_dup",
    }

    resolve = source._catalog_item_resolver()

    assert resolve("sales", "lh_gold") == (WS, LH)
    assert resolve("ops", "lh_dup") is None
    assert resolve("sales", "missing") is None


def test_catalog_write_under_an_execute_header_is_resolved() -> None:
    namespace = _catalog_namespace("default", "sales", "lh_gold", "gold")
    plan = f"""== Physical Plan ==
Execute CreateDataSourceTableAsSelectCommand (1)


(1) Execute CreateDataSourceTableAsSelectCommand
Arguments: `{namespace}`.`gold_orders`, ErrorIfExists, [id]
"""

    lineage = extract_spark_lineage([plan], _resolver)

    assert list(lineage) == [SparkTableRef(WS, LH, "gold_orders", "gold")]
