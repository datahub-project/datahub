"""Notebook process emission: per-table jobs, job->job chaining, run DPIs."""

from typing import Optional, Set
from unittest.mock import MagicMock

from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.fabric.common.models import (
    FabricJobInstance,
    FabricSparkSession,
    ItemJobStatus,
    SparkSqlExecution,
)
from datahub.ingestion.source.fabric.onelake.notebook_jobs import (
    NotebookProcessEmitter,
    PendingNotebook,
)
from datahub.ingestion.source.fabric.onelake.notebook_spark_lineage import SparkTableRef
from datahub.ingestion.source.fabric.onelake.report import FabricOneLakeSourceReport
from datahub.metadata.schema_classes import (
    DataJobInputOutputClass,
    DataProcessInstanceRelationshipsClass,
    DataTransformLogicClass,
    QueryLanguageClass,
)
from datahub.sdk.dataflow import DataFlow
from datahub.sdk.datajob import DataJob
from datahub.sdk.dataset import Dataset


def _executions(plans: list) -> list:
    return [SparkSqlExecution(plan=plan) for plan in plans]


WS = "11111111-1111-1111-1111-111111111111"
LH = "22222222-2222-2222-2222-222222222222"
NB = "33333333-3333-3333-3333-333333333333"


def _onelake(path: str) -> str:
    return f"abfss://{WS}@onelake.dfs.fabric.microsoft.com/{LH}/{path}"


# Two chronological executions in one notebook: silver_a -> gold_mid, then
# gold_mid -> gold_final. gold_mid is both an output and the input of a later
# output, which is exactly the intra-notebook job->job dependency.
_PLAN_MID = f"""== Physical Plan ==
(1) SaveIntoDataSourceCommand
Arguments: [path={_onelake("Tables/gold/gold_mid")}], Overwrite
(2) Scan json
Location: InMemoryFileIndex[{_onelake("Tables/silver/silver_a/_delta_log/0.json")}]
"""
_PLAN_FINAL = f"""== Physical Plan ==
(1) SaveIntoDataSourceCommand
Arguments: [path={_onelake("Tables/gold/gold_final")}], Overwrite
(2) Scan json
Location: InMemoryFileIndex[{_onelake("Tables/gold/gold_mid/_delta_log/0.json")}]
"""


def _ref(table: str, schema: str) -> SparkTableRef:
    return SparkTableRef(workspace_id=WS, item_id=LH, table=table, schema=schema)


def _emit() -> list:
    silver_a = _ref("silver_a", "silver")
    gold_mid = _ref("gold_mid", "gold")
    gold_final = _ref("gold_final", "gold")
    known = {ref.to_urn("PROD", None) for ref in (silver_a, gold_mid, gold_final)}

    client = MagicMock()
    client.list_notebook_spark_sessions.return_value = [
        FabricSparkSession(livy_id="livy-1", application_id="app-1", item_id=NB)
    ]
    client.get_spark_sql_executions.return_value = _executions([_PLAN_MID, _PLAN_FINAL])
    client.get_notebook_runs.return_value = [
        FabricJobInstance(
            id="run-1",
            item_id=NB,
            workspace_id=WS,
            status=ItemJobStatus.COMPLETED,
            start_time_utc="2026-10-12T07:00:00Z",
            end_time_utc="2026-10-12T07:05:00Z",
        )
    ]

    emitter = NotebookProcessEmitter(
        platform_instance=None,
        env="PROD",
        execution_history_days=30,
        report=FabricOneLakeSourceReport(),
        client=client,
        known_table_urns=known,
        normalize_name=lambda name: name,
        owners_fn=lambda _upn: None,
    )
    nb = PendingNotebook(
        workspace_id=WS,
        workspace_name="analytics",
        notebook_id=NB,
        display_name="pipeline",
        description=None,
        owner_user_principal_name=None,
        content=None,
        language="python",
    )
    return list(emitter.emit([nb]))


def test_sibling_job_producing_an_input_is_chained_as_input_datajob() -> None:
    emitted = _emit()
    jobs = {dj.urn.job_id: dj for dj in emitted if isinstance(dj, DataJob)}

    assert set(jobs) == {f"{LH}.gold.gold_mid", f"{LH}.gold.gold_final"}

    mid_io = jobs[f"{LH}.gold.gold_mid"]._get_aspect(DataJobInputOutputClass)
    assert mid_io is not None
    # silver_a is a plain upstream table (not produced by a notebook job).
    assert mid_io.inputDatajobs is None

    final_io = jobs[f"{LH}.gold.gold_final"]._get_aspect(DataJobInputOutputClass)
    assert final_io is not None
    # gold_mid is produced by the sibling job, so it chains job->job.
    assert final_io.inputDatajobs == [str(jobs[f"{LH}.gold.gold_mid"].urn)]


# The same output table written under two different identifier casings across
# executions, each crediting a different input. They normalize to one URN/job.
_PLAN_UPPER = f"""== Physical Plan ==
(1) SaveIntoDataSourceCommand
Arguments: [path={_onelake("Tables/gold/Gold_Out")}], Overwrite
(2) Scan json
Location: InMemoryFileIndex[{_onelake("Tables/silver/in_a/_delta_log/0.json")}]
"""
_PLAN_LOWER = f"""== Physical Plan ==
(1) SaveIntoDataSourceCommand
Arguments: [path={_onelake("Tables/gold/gold_out")}], Overwrite
(2) Scan json
Location: InMemoryFileIndex[{_onelake("Tables/silver/in_b/_delta_log/0.json")}]
"""


def _emit_case_variants() -> list:
    out = _ref("gold_out", "gold")
    in_a = _ref("in_a", "silver")
    in_b = _ref("in_b", "silver")
    known = {ref.to_urn("PROD", None, str.lower) for ref in (out, in_a, in_b)}

    client = MagicMock()
    client.list_notebook_spark_sessions.return_value = [
        FabricSparkSession(livy_id="livy-1", application_id="app-1", item_id=NB)
    ]
    client.get_spark_sql_executions.return_value = _executions(
        [_PLAN_UPPER, _PLAN_LOWER]
    )
    client.get_notebook_runs.return_value = []

    emitter = NotebookProcessEmitter(
        platform_instance=None,
        env="PROD",
        execution_history_days=30,
        report=FabricOneLakeSourceReport(),
        client=client,
        known_table_urns=known,
        # Case-insensitive platform: the source lowercases table names.
        normalize_name=str.lower,
        owners_fn=lambda _upn: None,
    )
    nb = PendingNotebook(
        workspace_id=WS,
        workspace_name="analytics",
        notebook_id=NB,
        display_name="pipeline",
        description=None,
        owner_user_principal_name=None,
        content=None,
        language="python",
    )
    return list(emitter.emit([nb]))


def test_case_variant_outputs_merge_into_one_job_unioning_inputs() -> None:
    emitted = _emit_case_variants()
    jobs = [dj for dj in emitted if isinstance(dj, DataJob)]
    # The two casings of the same output table collapse to a single job...
    assert len(jobs) == 1
    io = jobs[0]._get_aspect(DataJobInputOutputClass)
    assert io is not None
    in_a = _ref("in_a", "silver").to_urn("PROD", None, str.lower)
    in_b = _ref("in_b", "silver").to_urn("PROD", None, str.lower)
    # ...and its inputs are the union of both plans, not overwritten.
    assert set(io.inputDatasets) == {in_a, in_b}


def test_run_attaches_as_dpi_to_every_job_not_the_flow() -> None:
    emitted = _emit()
    flow = next(e for e in emitted if isinstance(e, DataFlow))
    job_urns = {str(dj.urn) for dj in emitted if isinstance(dj, DataJob)}

    templates = {
        wu.metadata.aspect.parentTemplate
        for wu in emitted
        if isinstance(wu, MetadataWorkUnit)
        and isinstance(wu.metadata, MetadataChangeProposalWrapper)
        and isinstance(wu.metadata.aspect, DataProcessInstanceRelationshipsClass)
    }

    assert templates == job_urns
    assert str(flow.urn) not in templates


def _emit_with(
    client: MagicMock,
    known: Optional[Set[str]] = None,
    include_source: bool = False,
    content: Optional[str] = None,
    language: str = "python",
) -> tuple:
    report = FabricOneLakeSourceReport()
    if known is None:
        known = {
            _ref(t, "gold").to_urn("PROD", None) for t in ("gold_mid", "gold_final")
        }
    emitter = NotebookProcessEmitter(
        platform_instance=None,
        env="PROD",
        execution_history_days=30,
        include_source=include_source,
        report=report,
        client=client,
        known_table_urns=known,
        normalize_name=lambda name: name,
        owners_fn=lambda _upn: None,
    )
    nb = PendingNotebook(
        workspace_id=WS,
        workspace_name="analytics",
        notebook_id=NB,
        display_name="pipeline",
        description=None,
        owner_user_principal_name=None,
        content=content,
        language=language,
    )
    return list(emitter.emit([nb])), report


def _plans_client() -> MagicMock:
    client = MagicMock()
    client.list_notebook_spark_sessions.return_value = [
        FabricSparkSession(livy_id="livy-1", application_id="app-1", item_id=NB)
    ]
    client.get_spark_sql_executions.return_value = _executions([_PLAN_MID, _PLAN_FINAL])
    client.get_notebook_runs.return_value = []
    return client


_NOTEBOOK_SOURCE = (
    'df = spark.read.table("silver_a")\n'
    'conn = "Server=x;password=hunter2"\n'
    'df.write.saveAsTable("gold_mid")\n'
)


def test_jobs_carry_masked_notebook_source_when_enabled() -> None:
    known = {
        _ref(t, s).to_urn("PROD", None)
        for t, s in (
            ("silver_a", "silver"),
            ("gold_mid", "gold"),
            ("gold_final", "gold"),
        )
    }
    emitted, _report = _emit_with(
        _plans_client(), known=known, include_source=True, content=_NOTEBOOK_SOURCE
    )
    jobs = [dj for dj in emitted if isinstance(dj, DataJob)]
    assert len(jobs) == 2
    for job in jobs:
        logic = job._get_aspect(DataTransformLogicClass)
        assert logic is not None
        statement = logic.transforms[0].queryStatement
        assert statement is not None
        assert 'saveAsTable("gold_mid")' in statement.value
        assert "hunter2" not in statement.value
        # GraphQL's QueryLanguage enum only has SQL; anything else breaks lineage queries.
        assert statement.language == QueryLanguageClass.SQL


def test_jobs_omit_notebook_source_by_default() -> None:
    known = {
        _ref(t, s).to_urn("PROD", None)
        for t, s in (
            ("silver_a", "silver"),
            ("gold_mid", "gold"),
            ("gold_final", "gold"),
        )
    }
    emitted, _report = _emit_with(
        _plans_client(), known=known, content=_NOTEBOOK_SOURCE
    )
    jobs = [dj for dj in emitted if isinstance(dj, DataJob)]
    assert jobs
    assert all(job._get_aspect(DataTransformLogicClass) is None for job in jobs)


def test_output_not_in_catalog_produces_no_job() -> None:
    # The notebook writes a table that was never ingested (e.g. filtered out by
    # patterns), so no job/dataset is fabricated for it.
    client = MagicMock()
    client.list_notebook_spark_sessions.return_value = [
        FabricSparkSession(livy_id="livy-1", application_id="app-1", item_id=NB)
    ]
    client.get_spark_sql_executions.return_value = _executions(
        [
            f"""== Physical Plan ==
(1) SaveIntoDataSourceCommand
Arguments: [path={_onelake("Tables/gold/orphan")}], Overwrite
(2) Scan json
Location: InMemoryFileIndex[{_onelake("Tables/gold/gold_mid/_delta_log/0.json")}]
"""
        ]
    )
    client.get_notebook_runs.return_value = []

    emitted, _report = _emit_with(client)
    assert not [e for e in emitted if isinstance(e, DataJob)]


_PLAN_SCHEMALESS = f"""== Physical Plan ==
(1) SaveIntoDataSourceCommand
Arguments: [path={_onelake("Tables/orders")}], Overwrite
(2) Scan json
Location: InMemoryFileIndex[{_onelake("Tables/silver/src/_delta_log/0.json")}]
"""


def test_schemaless_output_job_id_matches_the_dbo_dataset_urn() -> None:
    # A schemaless table (Tables/orders) resolves to the dbo-defaulted dataset
    # URN, so its job id must carry dbo too. Otherwise the same table seen as
    # Tables/orders vs Tables/dbo/orders would split into two jobs with separate
    # run histories.
    orders = SparkTableRef(workspace_id=WS, item_id=LH, table="orders", schema=None)
    src = _ref("src", "silver")
    known = {ref.to_urn("PROD", None) for ref in (orders, src)}

    client = MagicMock()
    client.list_notebook_spark_sessions.return_value = [
        FabricSparkSession(livy_id="livy-1", application_id="app-1", item_id=NB)
    ]
    client.get_spark_sql_executions.return_value = _executions([_PLAN_SCHEMALESS])
    client.get_notebook_runs.return_value = []

    emitted, _report = _emit_with(client, known=known)
    jobs = [dj for dj in emitted if isinstance(dj, DataJob)]
    assert len(jobs) == 1
    assert jobs[0].urn.job_id == f"{LH}.dbo.orders"


def test_queued_and_malformed_runs_are_skipped_without_aborting() -> None:
    # NotStarted runs have no timestamps/result (empty shells) and a malformed
    # timestamp must not abort the remaining runs. Only the good run emits.
    client = MagicMock()
    client.list_notebook_spark_sessions.return_value = []
    client.get_notebook_runs.return_value = [
        FabricJobInstance(
            id="queued",
            item_id=NB,
            workspace_id=WS,
            status=ItemJobStatus.NOT_STARTED,
        ),
        FabricJobInstance(
            id="bad",
            item_id=NB,
            workspace_id=WS,
            status=ItemJobStatus.COMPLETED,
            start_time_utc="not-a-timestamp",
            end_time_utc="also-bad",
        ),
        FabricJobInstance(
            id="good",
            item_id=NB,
            workspace_id=WS,
            status=ItemJobStatus.COMPLETED,
            start_time_utc="2026-10-12T07:00:00Z",
            end_time_utc="2026-10-12T07:05:00Z",
        ),
    ]

    emitted, report = _emit_with(client)
    rel_mcps = [
        wu
        for wu in emitted
        if isinstance(wu, MetadataWorkUnit)
        and isinstance(wu.metadata, MetadataChangeProposalWrapper)
        and isinstance(wu.metadata.aspect, DataProcessInstanceRelationshipsClass)
    ]
    # Only the good run produced a DPI (one target: the DataFlow).
    assert len(rel_mcps) == 1
    # The malformed run was reported, not raised.
    assert len(report.warnings) >= 1


def test_spark_api_failure_still_emits_the_dataflow() -> None:
    # The Spark monitoring API is best-effort: when it is unavailable the
    # notebook must still surface as a DataFlow rather than crash ingestion.
    client = MagicMock()
    client.list_notebook_spark_sessions.side_effect = RuntimeError("spark down")
    client.get_notebook_runs.side_effect = RuntimeError("scheduler down")

    emitted, report = _emit_with(client)

    assert [e for e in emitted if isinstance(e, DataFlow)]
    assert not [e for e in emitted if isinstance(e, DataJob)]
    assert len(report.warnings) >= 1


def test_runs_fall_back_to_the_dataflow_when_no_lineage_resolves() -> None:
    # A session exists but its plans are gone, so no per-table jobs resolve;
    # the run history then attaches to the DataFlow instead of to jobs.
    client = MagicMock()
    client.list_notebook_spark_sessions.return_value = [
        FabricSparkSession(livy_id="livy-1", application_id="app-1", item_id=NB)
    ]
    client.get_spark_sql_executions.side_effect = RuntimeError("history expired")
    client.get_notebook_runs.return_value = [
        FabricJobInstance(
            id="run-1",
            item_id=NB,
            workspace_id=WS,
            status=ItemJobStatus.COMPLETED,
            start_time_utc="2026-10-12T07:00:00Z",
            end_time_utc="2026-10-12T07:05:00Z",
        )
    ]

    emitted, _report = _emit_with(client)
    flow = next(e for e in emitted if isinstance(e, DataFlow))

    assert not [e for e in emitted if isinstance(e, DataJob)]
    templates = {
        wu.metadata.aspect.parentTemplate
        for wu in emitted
        if isinstance(wu, MetadataWorkUnit)
        and isinstance(wu.metadata, MetadataChangeProposalWrapper)
        and isinstance(wu.metadata.aspect, DataProcessInstanceRelationshipsClass)
    }
    assert templates == {str(flow.urn)}


_FINAL_CELL = "gold_final_df = spark.read.format('delta').load(gold_mid_path)"


def test_other_notebooks_executions_in_a_shared_session_are_dropped() -> None:
    # Both notebooks ran in one Spark application. The first execution is another
    # notebook's cell, so its read of silver_a must not reach gold_final's write.
    client = MagicMock()
    client.list_notebook_spark_sessions.return_value = [
        FabricSparkSession(livy_id="livy-1", application_id="app-1", item_id=NB)
    ]
    client.get_spark_sql_executions.return_value = [
        SparkSqlExecution(
            plan=_PLAN_MID,
            description="Job group for statement 1: silver_only = load_silver()",
        ),
        SparkSqlExecution(
            plan=_PLAN_FINAL,
            description=f"Job group for statement 2: {_FINAL_CELL}",
        ),
    ]
    client.get_notebook_runs.return_value = []

    emitted, report = _emit_with(client, content=_FINAL_CELL + "\n")

    jobs = {dj.urn.job_id: dj for dj in emitted if isinstance(dj, DataJob)}
    assert set(jobs) == {f"{LH}.gold.gold_final"}
    io = jobs[f"{LH}.gold.gold_final"]._get_aspect(DataJobInputOutputClass)
    assert io is not None
    assert all("silver_a" not in urn for urn in io.inputDatasets)
    assert report.notebook_spark_executions_skipped == 1


def test_executions_without_a_cell_description_are_kept() -> None:
    client = MagicMock()
    client.list_notebook_spark_sessions.return_value = [
        FabricSparkSession(livy_id="livy-1", application_id="app-1", item_id=NB)
    ]
    client.get_spark_sql_executions.return_value = [
        SparkSqlExecution(plan=_PLAN_MID),
        SparkSqlExecution(plan=_PLAN_FINAL),
    ]
    client.get_notebook_runs.return_value = []

    emitted, report = _emit_with(client, content=_FINAL_CELL + "\n")

    assert {dj.urn.job_id for dj in emitted if isinstance(dj, DataJob)} == {
        f"{LH}.gold.gold_mid",
        f"{LH}.gold.gold_final",
    }
    assert report.notebook_spark_executions_skipped == 0


_SILVER_LH = "44444444-4444-4444-4444-444444444444"
_MLV_NOTEBOOK = f"""-- Fabric notebook source

-- METADATA ********************

-- META {{
-- META   "dependencies": {{
-- META     "lakehouse": {{
-- META       "default_lakehouse": "{LH}",
-- META       "default_lakehouse_name": "LH_GOLD",
-- META       "default_lakehouse_workspace_id": "{WS}"
-- META     }}
-- META   }}
-- META }}

-- CELL ********************

CREATE MATERIALIZED LAKE VIEW IF NOT EXISTS `fact`.`orders`
AS
SELECT customer_id, order_date_full AS order_date
FROM LH_SILVER.dbo.orders;

-- METADATA ********************

-- META {{
-- META   "language": "sparksql"
-- META }}
"""


def test_materialized_lake_view_definition_gives_the_notebook_a_job() -> None:
    # The notebook ran nothing that writes a table (the view is filled by a
    # separate Fabric refresh), so the plans carry no write. The definition in
    # the source still names the output, its input and the column mapping.
    gold = SparkTableRef(workspace_id=WS, item_id=LH, table="orders", schema="fact")
    silver = SparkTableRef(
        workspace_id=WS, item_id=_SILVER_LH, table="orders", schema="dbo"
    )
    client = MagicMock()
    client.list_notebook_spark_sessions.return_value = []
    client.get_notebook_runs.return_value = []

    emitter = NotebookProcessEmitter(
        platform_instance=None,
        env="PROD",
        execution_history_days=7,
        reconcile_code=True,
        report=FabricOneLakeSourceReport(),
        client=client,
        known_table_urns={gold.to_urn("PROD", None), silver.to_urn("PROD", None)},
        table_columns={
            silver.to_urn("PROD", None): ["customer_id", "order_date_full"],
            gold.to_urn("PROD", None): ["customer_id", "order_date"],
        },
        item_ids={(WS, "lh_silver"): _SILVER_LH},
        normalize_name=lambda name: name.lower(),
        owners_fn=lambda _upn: None,
    )
    nb = PendingNotebook(
        workspace_id=WS,
        workspace_name="analytics",
        notebook_id=NB,
        display_name="NB_GOLD_ORDERS",
        description=None,
        owner_user_principal_name=None,
        content=_MLV_NOTEBOOK,
        language="sql",
    )

    jobs = [e for e in emitter.emit([nb]) if isinstance(e, DataJob)]

    assert [job.urn.job_id for job in jobs] == [f"{LH}.fact.orders"]
    io = jobs[0]._get_aspect(DataJobInputOutputClass)
    assert io is not None
    assert io.inputDatasets == [silver.to_urn("PROD", None)]
    assert io.outputDatasets == [gold.to_urn("PROD", None)]
    mapped = {
        (up.rsplit(",", 1)[-1], down.rsplit(",", 1)[-1])
        for fg in io.fineGrainedLineages or []
        for up in fg.upstreams or []
        for down in fg.downstreams or []
    }
    assert mapped == {
        ("customer_id)", "customer_id)"),
        ("order_date_full)", "order_date)"),
    }


def test_landing_folder_lists_files_of_the_latest_run() -> None:
    folder = "Files/raw/ca_sftp/orders"
    target = _ref("gold_out", "gold")

    def load_plan(*files: str) -> str:
        listed = ", ".join(_onelake(f"{folder}/{name}") for name in files)
        return (
            "== Physical Plan ==\n"
            f"FileScan parquet\nLocation: InMemoryFileIndex[{listed}]\n"
            "(1) SaveIntoDataSourceCommand\n"
            f"Arguments: [path={_onelake('Tables/gold/gold_out')}], Overwrite\n"
        )

    plans = {
        "app-old": load_plan("year=2026/part-0.parquet"),
        "app-new": load_plan("year=2026/part-1.parquet", "year=2026/part-2.parquet"),
    }
    # The newer run is listed first, so the older one must not overwrite it.
    sessions = [
        FabricSparkSession(
            livy_id="livy-new",
            application_id="app-new",
            item_id=NB,
            start_time_utc="2026-10-12T07:00:00Z",
        ),
        FabricSparkSession(
            livy_id="livy-old",
            application_id="app-old",
            item_id=NB,
            start_time_utc="2026-10-11T07:00:00Z",
        ),
    ]
    client = MagicMock()
    client.list_notebook_spark_sessions.return_value = sessions
    client.get_spark_sql_executions.side_effect = lambda _ws, _nb, _livy, app: (
        _executions([plans[app]])
    )
    client.get_notebook_runs.return_value = []

    emitter = NotebookProcessEmitter(
        platform_instance=None,
        env="PROD",
        execution_history_days=30,
        include_file_lineage=True,
        report=FabricOneLakeSourceReport(),
        client=client,
        known_table_urns={target.to_urn("PROD", None)},
        normalize_name=lambda name: name,
        owners_fn=lambda _upn: None,
    )
    nb = PendingNotebook(
        workspace_id=WS,
        workspace_name="analytics",
        notebook_id=NB,
        display_name="pipeline",
        description=None,
        owner_user_principal_name=None,
        content=None,
        language="python",
    )
    folders = [e for e in emitter.emit([nb]) if isinstance(e, Dataset)]

    assert len(folders) == 1
    assert folders[0].custom_properties == {
        "latest_run_start": "2026-10-12T07:00:00+00:00",
        "latest_run_notebook": "pipeline",
        "latest_run_file_count": "2",
        "latest_run_files": "year=2026/part-1.parquet, year=2026/part-2.parquet",
    }
