from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from http import HTTPStatus
from typing import Callable, Dict, Iterable, List, Optional, Set, Tuple, Union

import requests

from datahub.api.entities.dataprocess.dataprocess_instance import (
    DataProcessInstance,
    InstanceRunResult,
)
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.common.subtypes import (
    DataFlowSubTypes,
    DataJobSubTypes,
)
from datahub.ingestion.source.fabric.common.constants import FABRIC_APP_BASE_URL
from datahub.ingestion.source.fabric.common.models import (
    FabricJobInstance,
    ItemJobStatus,
    WorkspaceKey,
)
from datahub.ingestion.source.fabric.common.urn_generator import (
    DEFAULT_SCHEMA_FOR_SCHEMALESS,
    make_notebook_flow_id,
    make_notebook_flow_urn,
)
from datahub.ingestion.source.fabric.common.utils import (
    make_workspace_key,
    parse_iso_datetime,
)
from datahub.ingestion.source.fabric.onelake.client import OneLakeClient
from datahub.ingestion.source.fabric.onelake.notebook_code_lineage import (
    extract_notebook_code_lineage,
    reconcile_spark_lineage,
)
from datahub.ingestion.source.fabric.onelake.notebook_spark_lineage import (
    SparkTableRef,
    analyze_spark_run,
)
from datahub.ingestion.source.fabric.onelake.report import FabricOneLakeSourceReport
from datahub.metadata.schema_classes import (
    DataJobInputOutputClass,
    DataProcessTypeClass,
)
from datahub.metadata.urns import CorpUserUrn, DataFlowUrn, DataJobUrn
from datahub.sdk.dataflow import DataFlow
from datahub.sdk.datajob import DataJob
from datahub.sdk.entity import Entity

OwnersFn = Callable[[Optional[str]], Optional[List[Tuple[CorpUserUrn, str]]]]


_PLATFORM = "fabric-onelake"

# Fabric run status -> DataHub InstanceRunResult.
_STATUS_TO_RESULT: Dict[str, InstanceRunResult] = {
    ItemJobStatus.COMPLETED: InstanceRunResult.SUCCESS,
    ItemJobStatus.FAILED: InstanceRunResult.FAILURE,
    ItemJobStatus.CANCELLED: InstanceRunResult.SKIPPED,
    ItemJobStatus.DEDUPED: InstanceRunResult.SKIPPED,
}


# Livy session state of a run that finished. Any other state (failed,
# cancelled, still running, an idle-timed-out interactive session) may have
# stopped before some writes, so it cannot prove an earlier job is gone.
_SUCCEEDED_SESSION_STATE = "succeeded"

# Each session costs up to _SPARK_SQL_MAX_PAGES plan requests, so only the
# newest sessions in the window are read; the rest keep their earlier jobs.
MAX_SPARK_SESSIONS_PER_NOTEBOOK = 25


_ACCESS_DENIED = frozenset({HTTPStatus.UNAUTHORIZED, HTTPStatus.FORBIDDEN})


def _is_access_denied(e: Exception) -> bool:
    return (
        isinstance(e, requests.HTTPError)
        and e.response is not None
        and e.response.status_code in _ACCESS_DENIED
    )


def _iso_to_millis(iso_str: str) -> int:
    return int(parse_iso_datetime(iso_str).timestamp() * 1000)


@dataclass
class PendingNotebook:
    """A notebook held back until every workspace's tables have been emitted."""

    workspace_id: str
    workspace_name: str
    notebook_id: str
    display_name: str
    description: Optional[str]
    owner_user_principal_name: Optional[str]
    language: Optional[str]
    # Kept only when notebook_execution.reconcile_code is on.
    content: Optional[str] = None


# Called with a URN predicate; keeps the last run's matching URNs.
KeepUrnsFn = Callable[[Callable[[str], bool]], None]


class NotebookProcessEmitter:
    """Builds notebook DataFlow/DataJob/DPI workunits from deferred notebooks."""

    def __init__(
        self,
        *,
        platform_instance: Optional[str],
        env: str,
        execution_history_days: int,
        reconcile_code: bool = False,
        report: FabricOneLakeSourceReport,
        client: OneLakeClient,
        normalize_name: Callable[[str], str],
        owners_fn: OwnersFn,
        keep_earlier_jobs: bool = False,
        keep_urns: Optional[KeepUrnsFn] = None,
    ) -> None:
        self._platform_instance = platform_instance
        self._env = env
        self._execution_history_days = execution_history_days
        self._reconcile_code = reconcile_code
        self._report = report
        self._client = client
        # Copies matching URNs from the last checkpoint into this run's state,
        # so stale-entity removal does not soft-delete them.
        self._keep_urns = keep_urns
        # Same name normalization the source applies to ingested tables, so
        # Spark-plan URNs match the table URNs regardless of case.
        self._normalize_name = normalize_name
        # Reuse the source's owner builder so ownership modelling stays identical.
        self._owners_fn = owners_fn
        # Incremental lineage adds to what earlier runs wrote instead of
        # replacing it, so a job not seen in this window still holds valid edges.
        self._keep_earlier_jobs = keep_earlier_jobs
        # A 401/403 is the same for every notebook: report it once and stop
        # calling that API, rather than warn per notebook.
        self._spark_access_denied = False
        self._runs_access_denied = False

    def emit(
        self, pending: List[PendingNotebook]
    ) -> Iterable[Union[MetadataWorkUnit, Entity]]:
        for nb in pending:
            try:
                # Materialized so a failure part way through one notebook drops
                # only that notebook, not the notebooks after it.
                workunits = list(self._emit_notebook(nb))
            except Exception as e:
                self._keep_flow_jobs(self._flow_urn(nb))
                self._report.warning(
                    title="Failed to Emit Notebook Pipeline",
                    message=(
                        "Could not build a notebook's pipeline, jobs and runs. "
                        "Skipping it; jobs from earlier runs are kept."
                    ),
                    context=f"workspace={nb.workspace_name}, notebook={nb.display_name}",
                    exc=e,
                    log=False,
                )
                continue
            yield from workunits

    def _flow_urn(self, nb: PendingNotebook) -> str:
        return str(
            make_notebook_flow_urn(
                workspace_id=nb.workspace_id,
                notebook_id=nb.notebook_id,
                platform=_PLATFORM,
                env=self._env,
                platform_instance=self._platform_instance,
            )
        )

    def _emit_notebook(
        self, nb: PendingNotebook
    ) -> Iterable[Union[MetadataWorkUnit, Entity]]:
        workspace_key = make_workspace_key(
            nb.workspace_id, self._platform_instance, self._env
        )
        dataflow = DataFlow(
            platform=_PLATFORM,
            name=make_notebook_flow_id(nb.workspace_id, nb.notebook_id),
            platform_instance=self._platform_instance,
            env=self._env,
            display_name=nb.display_name,
            subtype=DataFlowSubTypes.FABRIC_SPARK_PIPELINE,
            parent_container=workspace_key,
            external_url=(
                f"{FABRIC_APP_BASE_URL}/groups/{nb.workspace_id}"
                f"/synapsenotebooks/{nb.notebook_id}"
            ),
        )
        yield dataflow

        lineage, complete = self._spark_lineage(nb)
        if not complete or self._keep_earlier_jobs:
            self._keep_flow_jobs(str(dataflow.urn))
        if lineage:
            self._report.report_notebook_spark_lineage_extracted()
        # Output-table URN -> the job that writes it, so a job can chain to
        # the sibling job that produces one of its inputs (job -> job).
        output_job_urns = {
            out.to_urn(self._env, self._platform_instance, self._normalize_name): str(
                DataJobUrn.create_from_ids(
                    job_id=self._job_id(out),
                    data_flow_urn=str(dataflow.urn),
                )
            )
            for out in lineage
        }
        # Deterministic order (by job id) so repeated runs emit identically.
        for output in sorted(lineage, key=self._job_id):
            yield from self._emit_output_job(
                nb,
                dataflow,
                workspace_key,
                output,
                lineage[output],
                output_job_urns,
            )

        yield from self._emit_runs(nb, dataflow)

    def _emit_output_job(
        self,
        nb: PendingNotebook,
        dataflow: DataFlow,
        workspace_key: WorkspaceKey,
        output: SparkTableRef,
        input_urns: List[str],
        output_job_urns: Dict[str, str],
    ) -> Iterable[Union[MetadataWorkUnit, Entity]]:
        output_urn = output.to_urn(
            self._env, self._platform_instance, self._normalize_name
        )
        # An input that is itself a notebook output is written by a sibling job,
        # giving a job -> job edge alongside the dataset edge.
        this_job_urn = output_job_urns.get(output_urn)
        input_datajobs = sorted(
            output_job_urns[in_urn]
            for in_urn in input_urns
            if in_urn in output_job_urns and output_job_urns[in_urn] != this_job_urn
        )
        io_aspect = DataJobInputOutputClass(
            inputDatasets=input_urns,
            outputDatasets=[output_urn],
            inputDatajobs=input_datajobs or None,
        )

        external_url = (
            f"{FABRIC_APP_BASE_URL}/groups/{nb.workspace_id}"
            f"/synapsenotebooks/{nb.notebook_id}"
        )
        custom_properties = {"notebook_id": nb.notebook_id}
        if nb.language:
            custom_properties["language"] = nb.language

        datajob = DataJob(
            name=self._job_id(output),
            flow=dataflow,
            display_name=f"{nb.display_name} -> {self._output_label(output)}",
            description=nb.description,
            subtype=DataJobSubTypes.FABRIC_SPARK_JOB,
            external_url=external_url,
            custom_properties=custom_properties,
            extra_aspects=[io_aspect],
            # The SDK coerces (userPrincipalName, ownershipType) string tuples
            # into owner URNs at runtime; its stub only advertises urn inputs.
            owners=self._owners_fn(nb.owner_user_principal_name),
        )
        datajob._set_container(workspace_key)
        yield datajob

    @staticmethod
    def _output_label(output: SparkTableRef) -> str:
        return f"{output.schema}.{output.table}" if output.schema else output.table

    def _job_id(self, output: SparkTableRef) -> str:
        """A per-output job id, unique within the notebook's DataFlow.

        Built the same way the output URN is, so the id is stable across runs
        regardless of the case a given plan reported and regardless of whether
        the Spark path carried the schema: a schemaless table defaults to the
        same ``dbo`` schema ``make_onelake_urn`` uses, so ``Tables/orders`` and
        ``Tables/dbo/orders`` map to one job (and one run history), not two.
        """
        table = self._normalize_name(output.table)
        schema = (
            self._normalize_name(output.schema)
            if output.schema
            else DEFAULT_SCHEMA_FOR_SCHEMALESS
        )
        return f"{output.item_id}.{schema}.{table}"

    def _keep_flow_jobs(self, flow_urn: str) -> None:
        # Jobs come only from Spark plans in the lookback window. A notebook that
        # did not run in it, or whose plans could not be read, would otherwise
        # lose the jobs earlier runs emitted.
        # The flow is matched too, for a notebook that failed before emitting it.
        prefix = f"urn:li:dataJob:({flow_urn},"
        if self._keep_urns is not None:
            self._keep_urns(lambda urn: urn == flow_urn or urn.startswith(prefix))

    def _spark_lineage(
        self, nb: PendingNotebook
    ) -> Tuple[Dict[SparkTableRef, List[str]], bool]:
        """Resolve per-output-table lineage from the executed Spark plans.

        Returns each written table mapped to the sorted URNs of its upstream
        tables, and whether the window was read in full: no run in the window,
        or a failed session or plan fetch, leaves it incomplete. Edges are kept
        whether or not this run ingested the tables, as table URNs are built
        from workspace and item GUIDs and join up when the tables are ingested.
        """
        if self._spark_access_denied:
            return {}, False
        lookback_start = datetime.now(timezone.utc) - timedelta(
            days=self._execution_history_days
        )
        try:
            self._report.notebook_execution_api_requests += 1
            sessions = self._client.list_notebook_spark_sessions(
                nb.workspace_id, nb.notebook_id, lookback_start
            )
        except Exception as e:
            if _is_access_denied(e):
                self._deny_spark_access(e)
                return {}, False
            self._report.warning(
                title="Failed to Fetch Notebook Spark Sessions",
                message="Could not retrieve Spark run history for lineage. Skipping.",
                context=f"workspace={nb.workspace_name}, notebook={nb.display_name}",
                exc=e,
                log=False,
            )
            return {}, False

        complete = True
        if len(sessions) > MAX_SPARK_SESSIONS_PER_NOTEBOOK:
            self._report.warning(
                title="Notebook Spark Sessions Capped",
                message=(
                    "A notebook has more Spark sessions in the lookback window "
                    "than are read, so only the newest are used for lineage. "
                    "Jobs from earlier runs are kept."
                ),
                context=(
                    f"workspace={nb.workspace_name}, notebook={nb.display_name}, "
                    f"sessions={len(sessions)}"
                ),
                log=False,
            )
            sessions = sorted(
                sessions, key=lambda s: s.start_time_utc or "", reverse=True
            )[:MAX_SPARK_SESSIONS_PER_NOTEBOOK]
            complete = False
        # Only a run that finished can show which outputs a notebook no longer
        # writes; partial runs still contribute the edges they did reach.
        if not any(
            (session.state or "").casefold() == _SUCCEEDED_SESSION_STATE
            for session in sessions
        ):
            complete = False

        # Accumulate output->inputs across every run in the window; each run may
        # execute only some cells, so lineage is the union over all of them.
        raw: Dict[SparkTableRef, Set[SparkTableRef]] = {}
        unmapped_writes = 0
        for session in sessions:
            self._report.report_notebook_spark_session_scanned()
            try:
                plans = self._client.get_spark_sql_plans(
                    nb.workspace_id,
                    nb.notebook_id,
                    session.livy_id,
                    session.application_id,
                )
            except Exception as e:
                # Counted as one request: the failed page.
                self._report.notebook_execution_api_requests += 1
                if _is_access_denied(e):
                    self._deny_spark_access(e)
                    return {}, False
                self._report.warning(
                    title="Failed to Fetch Spark SQL Plans",
                    message="Could not retrieve a Spark run's SQL plans. Skipping.",
                    context=f"notebook={nb.display_name}, app={session.application_id}",
                    exc=e,
                    log=False,
                )
                complete = False
                continue
            self._report.notebook_execution_api_requests += plans.requests
            if plans.truncated:
                self._report.warning(
                    title="Spark SQL Plans Truncated",
                    message=(
                        "A Spark run has more SQL executions than are read, so its "
                        "later writes may be missing. Jobs from earlier runs are kept."
                    ),
                    context=f"notebook={nb.display_name}, app={session.application_id}",
                    log=False,
                )
                complete = False
            run_lineage = analyze_spark_run(plans.plans)
            unmapped_writes += run_lineage.unmapped_writes
            for output, inputs in run_lineage.edges.items():
                raw.setdefault(output, set()).update(inputs)

        if unmapped_writes:
            self._report.report_notebook_spark_writes_unmapped(
                f"{nb.workspace_name}/{nb.display_name}", unmapped_writes
            )

        # Plans credit every earlier read to the next write. The notebook
        # source says which of those reads each write actually uses.
        if self._reconcile_code and nb.content and nb.language in (None, "python"):
            # Reconciliation only narrows plan lineage, so any failure (for
            # example RecursionError on a very long method chain) keeps the
            # plan lineage rather than failing the notebook or the run.
            try:
                code_lineage = extract_notebook_code_lineage(nb.content)
                if code_lineage is None:
                    self._report.report_notebook_code_unparseable(nb.display_name)
                elif code_lineage and raw:
                    result = reconcile_spark_lineage(
                        code_lineage, raw, self._normalize_name
                    )
                    narrowed = sum(
                        1
                        for output in result.attributed
                        if result.lineage[output] != raw[output]
                    )
                    not_attributed = sorted(
                        f"{output.schema}.{output.table}"
                        if output.schema
                        else output.table
                        for output in result.lineage
                        if output not in result.attributed
                    )
                    raw = result.lineage
                    self._report.report_notebook_code_reconciled(
                        nb.display_name, narrowed, not_attributed
                    )
            except Exception as e:
                self._report.warning(
                    title="Notebook Code Lineage Failed",
                    message=(
                        "Could not read the notebook source to narrow its lineage. "
                        "The Spark plan lineage is used unchanged."
                    ),
                    context=f"notebook={nb.display_name}",
                    exc=e,
                    log=False,
                )

        # Case/space variants of one output table normalize to a single URN and
        # job id, so merge their input sets by that URN. Otherwise each variant
        # emits the same job and the later emission overwrites the earlier,
        # dropping the inputs that were only seen under the other casing.
        merged: Dict[str, Tuple[SparkTableRef, Set[SparkTableRef]]] = {}
        for output, inputs in raw.items():
            output_urn = output.to_urn(
                self._env, self._platform_instance, self._normalize_name
            )
            _, acc = merged.setdefault(output_urn, (output, set()))
            acc.update(inputs)

        lineage: Dict[SparkTableRef, List[str]] = {}
        for output_urn, (output, inputs) in merged.items():
            input_urns = {
                ref.to_urn(self._env, self._platform_instance, self._normalize_name)
                for ref in inputs
            }
            lineage[output] = sorted(input_urns - {output_urn})
        # Runs that wrote nothing (failed before the write cells, or ran only
        # some cells) say nothing about the jobs earlier runs found, so they
        # must not let stale-entity removal drop those jobs.
        return lineage, complete and bool(lineage)

    def _deny_spark_access(self, e: Exception) -> None:
        self._spark_access_denied = True
        self._report.failure(
            title="Notebook Spark Monitoring Access Denied",
            message=(
                "The Spark monitoring API refused the request, so no notebook "
                "lineage is read this run. Jobs from earlier runs are kept. "
                "Grant the identity access to the notebooks' workspaces."
            ),
            exc=e,
        )

    def _emit_runs(
        self, nb: PendingNotebook, dataflow: DataFlow
    ) -> Iterable[MetadataWorkUnit]:
        if self._runs_access_denied:
            return
        try:
            lookback_start = datetime.now(timezone.utc) - timedelta(
                days=self._execution_history_days
            )
            self._report.notebook_execution_api_requests += 1
            runs = self._client.get_notebook_runs(
                nb.workspace_id,
                nb.notebook_id,
                lookback_start,
            )
        except Exception as e:
            if _is_access_denied(e):
                self._runs_access_denied = True
                self._report.failure(
                    title="Notebook Run History Access Denied",
                    message=(
                        "The Job Scheduler API refused the request, so no "
                        "notebook run history is read this run."
                    ),
                    exc=e,
                )
                return
            self._report.warning(
                title="Failed to Fetch Notebook Runs",
                message="Could not retrieve notebook run history. Skipping.",
                context=f"workspace={nb.workspace_name}, notebook={nb.display_name}",
                exc=e,
                log=False,
            )
            return

        # A Fabric run executes the whole notebook and the Job Scheduler reports
        # one status per run, not per table, so the run belongs to the DataFlow.
        # Copying it onto every per-table job would multiply instances by the
        # number of outputs and credit runs to jobs they never wrote.
        for run in runs:
            if run.status == ItemJobStatus.NOT_STARTED:
                # Queued runs have no timestamps and no result mapping, so a DPI
                # would be an empty shell. Mirror the Fabric Data Factory source
                # and skip them.
                continue
            try:
                # Materialize before yielding so a malformed run (e.g. a bad
                # timestamp) is skipped whole, and one bad run never aborts the
                # remaining runs or notebooks.
                run_wus = list(self._emit_run(run, dataflow.urn))
            except Exception as e:
                self._report.warning(
                    title="Failed to Emit Notebook Run",
                    message="Could not emit a notebook run instance. Skipping.",
                    context=(
                        f"workspace={nb.workspace_name}, "
                        f"notebook={nb.display_name}, run={run.id}"
                    ),
                    exc=e,
                    log=False,
                )
                continue
            yield from run_wus
            self._report.report_notebook_run_scanned()

    def _emit_run(
        self, run: FabricJobInstance, flow_urn: DataFlowUrn
    ) -> Iterable[MetadataWorkUnit]:
        custom_properties: Dict[str, str] = {
            "run_id": run.id,
            "workspace_id": run.workspace_id,
            "notebook_id": run.item_id,
        }
        if run.invoke_type is not None:
            custom_properties["invoke_type"] = run.invoke_type
        if run.failure_reason:
            custom_properties["failure_reason"] = run.failure_reason

        start_ts = _iso_to_millis(run.start_time_utc) if run.start_time_utc else None
        result = _STATUS_TO_RESULT.get(run.status)
        dpi = DataProcessInstance(
            id=run.id,
            orchestrator=_PLATFORM,
            cluster=self._env or "PROD",
            template_urn=flow_urn,
            type=DataProcessTypeClass.BATCH_SCHEDULED,
            properties=custom_properties,
            data_platform_instance=self._platform_instance,
        )
        for mcp in dpi.generate_mcp(
            created_ts_millis=start_ts, materialize_iolets=False
        ):
            yield mcp.as_workunit()
        if start_ts:
            for mcp in dpi.start_event_mcp(start_timestamp_millis=start_ts):
                yield mcp.as_workunit()
        if result is not None and run.end_time_utc:
            for mcp in dpi.end_event_mcp(
                end_timestamp_millis=_iso_to_millis(run.end_time_utc),
                result=result,
                result_type=_PLATFORM,
                start_timestamp_millis=start_ts,
            ):
                yield mcp.as_workunit()
