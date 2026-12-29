import base64
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Dict, List

import pytest
import time_machine

from datahub.ingestion.run.pipeline import Pipeline
from datahub.ingestion.source.fabric.common.models import (
    FabricJobInstance,
    FabricSparkSession,
    FabricWorkspace,
    ItemJobStatus,
    SparkSqlPlans,
)
from datahub.ingestion.source.fabric.onelake.client import OneLakeClient
from datahub.ingestion.source.fabric.onelake.models import (
    FabricLakehouse,
    FabricTable,
)
from datahub.ingestion.source.fabric.onelake.notebooks import FabricNotebook
from datahub.testing import mce_helpers

FROZEN_TIME = datetime(2024, 1, 15, 12, 0, 0, tzinfo=timezone.utc)

WS = "11111111-1111-1111-1111-111111111111"
LH = "22222222-2222-2222-2222-222222222222"
NB_ORDERS = "33333333-3333-3333-3333-333333333333"
NB_SCORES = "44444444-4444-4444-4444-444444444444"

_TABLES = ["raw_orders", "orders_clean", "orders_daily", "customers", "scores"]


def _path(table: str) -> str:
    return f"abfss://{WS}@onelake.dfs.fabric.microsoft.com/{LH}/Tables/dbo/{table}"


def _write_plan(output: str, source: str) -> str:
    return (
        "== Physical Plan ==\n"
        "(1) SaveIntoDataSourceCommand\n"
        f"Arguments: [path={_path(output)}], Overwrite\n"
        "(2) Scan parquet\n"
        f"Location: PreparedDeltaFileIndex[{_path(source)}]\n"
    )


def _read_plan(source: str) -> str:
    return (
        "== Physical Plan ==\n"
        "(1) Scan parquet\n"
        f"Location: PreparedDeltaFileIndex[{_path(source)}]\n"
    )


# The orders notebook writes two tables, the second from the first (job -> job),
# and its second write reads a cached relation, so raw_orders reaches
# orders_daily only through orders_clean. The scores notebook reads in one
# execution and writes in the next.
_PLANS: Dict[str, List[str]] = {
    "app-orders": [
        _write_plan("orders_clean", "raw_orders"),
        _write_plan("orders_daily", "orders_clean"),
    ],
    "app-scores": [_read_plan("customers"), _write_plan("scores", "customers")],
}


def _iso(delta: timedelta) -> str:
    return (FROZEN_TIME - delta).strftime("%Y-%m-%dT%H:%M:%S.%f0Z")


def _run(
    run_id: str, notebook_id: str, status: str, hours_ago: int
) -> FabricJobInstance:
    return FabricJobInstance(
        id=run_id,
        item_id=notebook_id,
        workspace_id=WS,
        status=status,
        start_time_utc=_iso(timedelta(hours=hours_ago)),
        end_time_utc=_iso(timedelta(hours=hours_ago, minutes=-5)),
        invoke_type="Scheduled",
        failure_reason=("Spark job failed" if status == ItemJobStatus.FAILED else None),
    )


_RUNS: Dict[str, List[FabricJobInstance]] = {
    NB_ORDERS: [
        _run("run-orders-2", NB_ORDERS, ItemJobStatus.FAILED, 2),
        _run("run-orders-1", NB_ORDERS, ItemJobStatus.COMPLETED, 26),
    ],
    NB_SCORES: [_run("run-scores-1", NB_SCORES, ItemJobStatus.COMPLETED, 3)],
}


def _definition(source: str) -> dict:
    return {
        "definition": {
            "format": "fabricGitSource",
            "parts": [
                {
                    "path": "notebook-content.py",
                    "payload": base64.b64encode(source.encode()).decode("ascii"),
                    "payloadType": "InlineBase64",
                }
            ],
        }
    }


class _FakeOneLake:
    """Stands in for the Fabric REST API behind OneLakeClient."""

    def list_workspaces(self, *args: object, **kwargs: object) -> list:
        return [FabricWorkspace(id=WS, name="analytics")]

    def list_lakehouses(self, workspace_id: str) -> list:
        return [
            FabricLakehouse(id=LH, name="sales_lake", workspace_id=WS, type="Lakehouse")
        ]

    def list_lakehouse_tables(
        self, workspace_id: str, lakehouse_id: str, **kwargs: object
    ) -> list:
        return [
            FabricTable(name=t, schema_name="dbo", item_id=LH, workspace_id=WS)
            for t in _TABLES
        ]

    def list_notebooks(self, workspace_id: str) -> list:
        return [
            FabricNotebook(id=NB_ORDERS, display_name="orders", workspace_id=WS),
            FabricNotebook(id=NB_SCORES, display_name="scores", workspace_id=WS),
        ]

    def get_notebook_definition(self, workspace_id: str, notebook_id: str) -> dict:
        return _definition("df = spark.read.table(source)\n")

    def list_notebook_spark_sessions(
        self, workspace_id: str, notebook_id: str, lookback_window_start: datetime
    ) -> list:
        app = "app-orders" if notebook_id == NB_ORDERS else "app-scores"
        return [
            FabricSparkSession(
                livy_id=f"livy-{app}",
                application_id=app,
                item_id=notebook_id,
                state="Succeeded",
                start_time_utc=_iso(timedelta(hours=26)),
            )
        ]

    def get_spark_sql_plans(
        self, workspace_id: str, notebook_id: str, livy_id: str, application_id: str
    ) -> SparkSqlPlans:
        return SparkSqlPlans(plans=_PLANS[application_id])

    def get_notebook_runs(
        self, workspace_id: str, notebook_id: str, lookback_window_start: datetime
    ) -> list:
        return _RUNS[notebook_id]


@time_machine.travel(FROZEN_TIME, tick=False)
@pytest.mark.integration
@pytest.mark.parametrize(
    "incremental_lineage", [False, True], ids=["full_lineage", "incremental_lineage"]
)
def test_fabric_onelake_notebook_jobs(
    pytestconfig: pytest.Config,
    monkeypatch: pytest.MonkeyPatch,
    incremental_lineage: bool,
) -> None:
    fake = _FakeOneLake()
    for name in (
        "list_workspaces",
        "list_lakehouses",
        "list_lakehouse_tables",
        "list_notebooks",
        "get_notebook_definition",
        "list_notebook_spark_sessions",
        "get_spark_sql_plans",
        "get_notebook_runs",
    ):
        monkeypatch.setattr(
            OneLakeClient,
            name,
            lambda _self, *a, _n=name, **kw: getattr(fake, _n)(*a, **kw),
        )
    monkeypatch.setattr(OneLakeClient, "list_warehouses", lambda *a, **kw: [])
    monkeypatch.setattr(OneLakeClient, "list_folders", lambda *a, **kw: {})
    monkeypatch.setattr(
        OneLakeClient, "is_lakehouse_schemas_enabled", lambda *a, **kw: False
    )
    monkeypatch.setattr(OneLakeClient, "list_shortcuts", lambda *a, **kw: [])

    with tempfile.TemporaryDirectory() as tmp_dir:
        output_file = Path(tmp_dir) / "output.json"
        pipeline = Pipeline.create(
            {
                "source": {
                    "type": "fabric-onelake",
                    "config": {
                        "credential": {
                            "authentication_method": "service_principal",
                            "client_id": "test-client",
                            "client_secret": "test-secret",
                            "tenant_id": "test-tenant",
                        },
                        # Columns, views and usage come from the SQL endpoint,
                        # which this test does not cover.
                        "sql_endpoint": {"enabled": False},
                        "extract_schema": {"enabled": False},
                        "extract_views": False,
                        "usage": {"include_usage_statistics": False},
                        "include_notebooks": True,
                        "notebook_execution": {"enabled": True},
                        "incremental_lineage": incremental_lineage,
                    },
                },
                "sink": {"type": "file", "config": {"filename": str(output_file)}},
            }
        )
        pipeline.run()
        pipeline.raise_from_status()
        report = pipeline.source.get_report()
        assert not report.warnings, list(report.warnings)
        assert not report.failures, list(report.failures)

        suffix = "incremental" if incremental_lineage else "full"
        mce_helpers.check_golden_file(
            pytestconfig,
            output_path=str(output_file),
            golden_path=str(
                Path(__file__).parent
                / "golden"
                / f"test_fabric_onelake_notebook_jobs_{suffix}_golden.json"
            ),
        )
