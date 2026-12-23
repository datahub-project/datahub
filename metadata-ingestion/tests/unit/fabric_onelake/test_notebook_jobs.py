"""Notebook process emission: per-table jobs, job->job chaining, run DPIs."""

from typing import Callable, List, Optional
from unittest.mock import MagicMock

import pytest
import requests

from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.fabric.common.models import (
    FabricJobInstance,
    FabricSparkSession,
    ItemJobStatus,
    SparkSqlPlans,
)
from datahub.ingestion.source.fabric.onelake.notebook_jobs import (
    MAX_SPARK_SESSIONS_PER_NOTEBOOK,
    NotebookProcessEmitter,
    PendingNotebook,
)
from datahub.ingestion.source.fabric.onelake.notebook_spark_lineage import SparkTableRef
from datahub.ingestion.source.fabric.onelake.report import FabricOneLakeSourceReport
from datahub.metadata.schema_classes import (
    DataJobInputOutputClass,
    DataProcessInstanceRelationshipsClass,
)
from datahub.sdk.dataflow import DataFlow
from datahub.sdk.datajob import DataJob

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


# A run that failed before its write cells: it reads, but writes nothing.
_PLAN_READ_ONLY = f"""== Physical Plan ==
(1) Scan json
Location: InMemoryFileIndex[{_onelake("Tables/silver/silver_a/_delta_log/0.json")}]
"""


def _ref(table: str, schema: str) -> SparkTableRef:
    return SparkTableRef(workspace_id=WS, item_id=LH, table=table, schema=schema)


def _emit() -> list:
    client = MagicMock()
    client.list_notebook_spark_sessions.return_value = [
        FabricSparkSession(livy_id="livy-1", application_id="app-1", item_id=NB)
    ]
    client.get_spark_sql_plans.return_value = SparkSqlPlans(
        plans=[_PLAN_MID, _PLAN_FINAL]
    )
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
    client = MagicMock()
    client.list_notebook_spark_sessions.return_value = [
        FabricSparkSession(livy_id="livy-1", application_id="app-1", item_id=NB)
    ]
    client.get_spark_sql_plans.return_value = SparkSqlPlans(
        plans=[_PLAN_UPPER, _PLAN_LOWER]
    )
    client.get_notebook_runs.return_value = []

    emitter = NotebookProcessEmitter(
        platform_instance=None,
        env="PROD",
        execution_history_days=30,
        report=FabricOneLakeSourceReport(),
        client=client,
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


def test_run_attaches_once_to_the_dataflow_not_each_job() -> None:
    # A run executes the whole notebook; copying it onto each per-table job
    # would multiply instances and credit runs to jobs they never wrote.
    emitted = _emit()
    flow = next(e for e in emitted if isinstance(e, DataFlow))
    assert len([e for e in emitted if isinstance(e, DataJob)]) == 2

    templates = [
        wu.metadata.aspect.parentTemplate
        for wu in emitted
        if isinstance(wu, MetadataWorkUnit)
        and isinstance(wu.metadata, MetadataChangeProposalWrapper)
        and isinstance(wu.metadata.aspect, DataProcessInstanceRelationshipsClass)
    ]

    assert templates == [str(flow.urn)]


class _KeptUrns:
    """Records the predicates the emitter asks to keep from stale removal."""

    def __init__(self) -> None:
        self._matchers: List[Callable[[str], bool]] = []

    def __call__(self, matches: Callable[[str], bool]) -> None:
        self._matchers.append(matches)

    def matches(self, urn: str) -> bool:
        return any(m(urn) for m in self._matchers)


def _emit_with(
    client: MagicMock,
    keep_earlier_jobs: bool = False,
    pending: Optional[List[PendingNotebook]] = None,
) -> tuple:
    report = FabricOneLakeSourceReport()
    kept = _KeptUrns()
    emitter = NotebookProcessEmitter(
        platform_instance=None,
        env="PROD",
        execution_history_days=30,
        report=report,
        client=client,
        normalize_name=lambda name: name,
        owners_fn=lambda _upn: None,
        keep_earlier_jobs=keep_earlier_jobs,
        keep_urns=kept,
    )
    nb = PendingNotebook(
        workspace_id=WS,
        workspace_name="analytics",
        notebook_id=NB,
        display_name="pipeline",
        description=None,
        owner_user_principal_name=None,
        language="python",
    )
    return list(emitter.emit(pending or [nb])), report, kept


def test_output_and_input_this_run_did_not_ingest_still_get_a_job() -> None:
    # Table URNs are built from workspace and item GUIDs, so an edge to a table
    # this run did not ingest (filtered, unreadable, or another recipe's) joins
    # up when that table is ingested.
    client = MagicMock()
    client.list_notebook_spark_sessions.return_value = [
        FabricSparkSession(livy_id="livy-1", application_id="app-1", item_id=NB)
    ]
    client.get_spark_sql_plans.return_value = SparkSqlPlans(
        plans=[
            f"""== Physical Plan ==
(1) SaveIntoDataSourceCommand
Arguments: [path={_onelake("Tables/gold/orphan")}], Overwrite
(2) Scan json
Location: InMemoryFileIndex[{_onelake("Tables/gold/gold_mid/_delta_log/0.json")}]
"""
        ]
    )
    client.get_notebook_runs.return_value = []

    emitted, _report, _kept = _emit_with(client)
    [job] = [e for e in emitted if isinstance(e, DataJob)]
    io = job._get_aspect(DataJobInputOutputClass)
    assert io is not None
    assert io.outputDatasets == [_ref("orphan", "gold").to_urn("PROD", None)]
    assert io.inputDatasets == [_ref("gold_mid", "gold").to_urn("PROD", None)]


def test_name_form_paths_are_not_linked() -> None:
    # A lakehouse addressed by name builds a URN no ingested table has.
    named = f"abfss://{WS}@onelake.dfs.fabric.microsoft.com/my_lakehouse.Lakehouse"
    client = MagicMock()
    client.list_notebook_spark_sessions.return_value = [
        FabricSparkSession(livy_id="livy-1", application_id="app-1", item_id=NB)
    ]
    client.get_spark_sql_plans.return_value = SparkSqlPlans(
        plans=[
            f"""== Physical Plan ==
(1) SaveIntoDataSourceCommand
Arguments: [path={named}/Tables/gold/orphan], Overwrite
(2) Scan json
Location: InMemoryFileIndex[{_onelake("Tables/gold/gold_mid/_delta_log/0.json")}]
"""
        ]
    )
    client.get_notebook_runs.return_value = []

    emitted, _report, _kept = _emit_with(client)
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
    client = MagicMock()
    client.list_notebook_spark_sessions.return_value = [
        FabricSparkSession(livy_id="livy-1", application_id="app-1", item_id=NB)
    ]
    client.get_spark_sql_plans.return_value = SparkSqlPlans(plans=[_PLAN_SCHEMALESS])
    client.get_notebook_runs.return_value = []

    emitted, _report, _kept = _emit_with(client)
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

    emitted, report, kept = _emit_with(client)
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

    emitted, report, kept = _emit_with(client)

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
    client.get_spark_sql_plans.side_effect = RuntimeError("history expired")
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

    emitted, _report, _kept = _emit_with(client)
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


def _flow_job_urn(emitted: list) -> str:
    flow = next(e for e in emitted if isinstance(e, DataFlow))
    return f"urn:li:dataJob:({flow.urn},{LH}.gold.previous)"


_SUCCEEDED = FabricSparkSession(
    livy_id="livy-1", application_id="app-1", item_id=NB, state="Succeeded"
)


@pytest.mark.parametrize(
    "sessions, plans",
    [
        pytest.param([], None, id="no_run_in_window"),
        pytest.param(
            [_SUCCEEDED], RuntimeError("history expired"), id="plans_unreadable"
        ),
        pytest.param(
            [_SUCCEEDED],
            SparkSqlPlans(plans=[_PLAN_MID], truncated=True),
            id="plans_truncated",
        ),
        pytest.param(
            [_SUCCEEDED],
            SparkSqlPlans(plans=[_PLAN_READ_ONLY]),
            id="runs_wrote_no_table",
        ),
        pytest.param([_SUCCEEDED], SparkSqlPlans(plans=[]), id="runs_had_no_plans"),
        # The only session stopped early: it wrote gold_mid but may not have
        # reached the outputs earlier runs found.
        *[
            pytest.param(
                [
                    FabricSparkSession(
                        livy_id="livy-1",
                        application_id="app-1",
                        item_id=NB,
                        state=state,
                    )
                ],
                SparkSqlPlans(plans=[_PLAN_MID]),
                id=f"only_session_{state or 'unknown'}",
            )
            for state in ("Failed", "Cancelled", "InProgress", None)
        ],
    ],
)
def test_jobs_from_earlier_runs_are_kept_when_the_window_is_incomplete(
    sessions: list, plans: object
) -> None:
    client = MagicMock()
    client.list_notebook_spark_sessions.return_value = sessions
    if isinstance(plans, Exception):
        client.get_spark_sql_plans.side_effect = plans
    else:
        client.get_spark_sql_plans.return_value = plans
    client.get_notebook_runs.return_value = []

    emitted, report, kept = _emit_with(client)

    assert kept.matches(_flow_job_urn(emitted))


def test_jobs_are_not_kept_when_every_run_was_read() -> None:
    client = MagicMock()
    client.list_notebook_spark_sessions.return_value = [_SUCCEEDED]
    client.get_spark_sql_plans.return_value = SparkSqlPlans(plans=[_PLAN_MID])
    client.get_notebook_runs.return_value = []

    emitted, report, kept = _emit_with(client)

    assert not kept.matches(_flow_job_urn(emitted))


def test_sessions_over_the_budget_keep_earlier_jobs_and_warn() -> None:
    sessions = [
        FabricSparkSession(
            livy_id=f"livy-{i}",
            application_id=f"app-{i}",
            item_id=NB,
            state="Succeeded",
            start_time_utc=f"2026-10-{i + 1:02d}T07:00:00Z",
        )
        for i in range(MAX_SPARK_SESSIONS_PER_NOTEBOOK + 1)
    ]
    client = MagicMock()
    client.list_notebook_spark_sessions.return_value = sessions
    client.get_spark_sql_plans.return_value = SparkSqlPlans(plans=[_PLAN_MID])
    client.get_notebook_runs.return_value = []

    emitted, report, kept = _emit_with(client)

    assert client.get_spark_sql_plans.call_count == MAX_SPARK_SESSIONS_PER_NOTEBOOK
    # The oldest session is the one dropped.
    read_apps = {c.args[3] for c in client.get_spark_sql_plans.call_args_list}
    assert "app-0" not in read_apps
    assert kept.matches(_flow_job_urn(emitted))
    assert [w.title for w in report.warnings] == ["Notebook Spark Sessions Capped"]


def test_jobs_are_kept_under_incremental_lineage() -> None:
    # Incremental lineage adds to earlier edges, so a job this window did not
    # see still describes a real write.
    client = MagicMock()
    client.list_notebook_spark_sessions.return_value = [_SUCCEEDED]
    client.get_spark_sql_plans.return_value = SparkSqlPlans(plans=[_PLAN_MID])
    client.get_notebook_runs.return_value = []

    emitted, report, kept = _emit_with(client, keep_earlier_jobs=True)

    assert kept.matches(_flow_job_urn(emitted))


def _notebook(notebook_id: str, name: str) -> PendingNotebook:
    return PendingNotebook(
        workspace_id=WS,
        workspace_name="analytics",
        notebook_id=notebook_id,
        display_name=name,
        description=None,
        owner_user_principal_name=None,
        language="python",
    )


def test_a_failing_notebook_is_skipped_and_kept_without_stopping_the_rest() -> None:
    other_nb = "44444444-4444-4444-4444-444444444444"
    client = MagicMock()
    client.list_notebook_spark_sessions.return_value = [_SUCCEEDED]
    client.get_notebook_runs.return_value = []

    def plans(_ws: str, notebook_id: str, _livy: str, _app: str) -> SparkSqlPlans:
        if notebook_id == NB:
            # Not a SparkSqlPlans: fails the notebook outside any inner guard.
            return MagicMock(truncated=False, plans=None)
        return SparkSqlPlans(plans=[_PLAN_MID])

    client.get_spark_sql_plans.side_effect = plans

    emitted, report, kept = _emit_with(
        client, pending=[_notebook(NB, "broken"), _notebook(other_nb, "fine")]
    )

    flows = [e for e in emitted if isinstance(e, DataFlow)]
    assert [f.urn.flow_id for f in flows] == [f"{WS}.{other_nb}"]
    assert [e for e in emitted if isinstance(e, DataJob)]
    broken_flow = str(flows[0].urn).replace(other_nb, NB)
    assert kept.matches(broken_flow)
    assert kept.matches(f"urn:li:dataJob:({broken_flow},{LH}.gold.previous)")
    assert any(w.title == "Failed to Emit Notebook Pipeline" for w in report.warnings)


def _http_error(status: int) -> requests.HTTPError:
    response = requests.Response()
    response.status_code = status
    return requests.HTTPError(response=response)


@pytest.mark.parametrize("status", [401, 403])
def test_spark_access_denied_fails_once_and_stops_calling(status: int) -> None:
    other_nb = "44444444-4444-4444-4444-444444444444"
    client = MagicMock()
    client.list_notebook_spark_sessions.side_effect = _http_error(status)
    client.get_notebook_runs.return_value = []

    emitted, report, kept = _emit_with(
        client, pending=[_notebook(NB, "first"), _notebook(other_nb, "second")]
    )

    assert client.list_notebook_spark_sessions.call_count == 1
    assert [f.title for f in report.failures] == [
        "Notebook Spark Monitoring Access Denied"
    ]
    assert not report.warnings
    # Both notebooks keep their earlier jobs and still get a pipeline.
    flows = [str(e.urn) for e in emitted if isinstance(e, DataFlow)]
    assert len(flows) == 2
    assert all(kept.matches(f"urn:li:dataJob:({f},{LH}.gold.previous)") for f in flows)


def test_run_history_access_denied_fails_once_and_stops_calling() -> None:
    other_nb = "44444444-4444-4444-4444-444444444444"
    client = MagicMock()
    client.list_notebook_spark_sessions.return_value = []
    client.get_notebook_runs.side_effect = _http_error(403)

    _emitted, report, _kept = _emit_with(
        client, pending=[_notebook(NB, "first"), _notebook(other_nb, "second")]
    )

    assert client.get_notebook_runs.call_count == 1
    assert [f.title for f in report.failures] == ["Notebook Run History Access Denied"]


def test_unmapped_writes_and_api_requests_are_reported() -> None:
    catalog_write = (
        "== Physical Plan ==\n(1) AppendDataExecV1 spark_catalog.lake.orders\n"
    )
    client = MagicMock()
    client.list_notebook_spark_sessions.return_value = [_SUCCEEDED]
    client.get_spark_sql_plans.return_value = SparkSqlPlans(
        plans=[catalog_write, _PLAN_MID], requests=3
    )
    client.get_notebook_runs.return_value = []

    _emitted, report, _kept = _emit_with(client)

    assert report.notebook_spark_writes_unmapped == 1
    assert list(report.notebooks_with_unmapped_spark_writes) == ["analytics/pipeline"]
    # Session listing + 3 SQL pages + run listing.
    assert report.notebook_execution_api_requests == 5
