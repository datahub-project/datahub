import logging
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import (
    Callable,
    Dict,
    Iterable,
    List,
    Mapping,
    Optional,
    Sequence,
    Set,
    Tuple,
    Union,
)

from datahub.api.entities.dataprocess.dataprocess_instance import (
    DataProcessInstance,
    InstanceRunResult,
)
from datahub.emitter.mce_builder import make_schema_field_urn
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.common.subtypes import (
    DataFlowSubTypes,
    DataJobSubTypes,
)
from datahub.ingestion.source.fabric.common.constants import FABRIC_APP_BASE_URL
from datahub.ingestion.source.fabric.common.models import (
    FabricJobInstance,
    FabricSparkSession,
    ItemJobStatus,
    WorkspaceKey,
)
from datahub.ingestion.source.fabric.common.urn_generator import (
    DEFAULT_SCHEMA_FOR_SCHEMALESS,
    make_notebook_flow_id,
)
from datahub.ingestion.source.fabric.common.utils import (
    make_workspace_key,
    parse_iso_datetime,
)
from datahub.ingestion.source.fabric.onelake.client import OneLakeClient
from datahub.ingestion.source.fabric.onelake.notebook_column_lineage import (
    extract_column_lineage,
)
from datahub.ingestion.source.fabric.onelake.notebook_spark_lineage import (
    CatalogResolver,
    SparkTableRef,
    extract_spark_lineage,
)
from datahub.ingestion.source.fabric.onelake.report import FabricOneLakeSourceReport
from datahub.metadata.schema_classes import (
    DataJobInputOutputClass,
    DataProcessTypeClass,
    FineGrainedLineageClass,
    FineGrainedLineageDownstreamTypeClass,
    FineGrainedLineageUpstreamTypeClass,
)
from datahub.metadata.urns import CorpUserUrn, DataFlowUrn, DataJobUrn
from datahub.sdk.dataflow import DataFlow
from datahub.sdk.datajob import DataJob
from datahub.sdk.entity import Entity
from datahub.specific.datajob import DataJobPatchBuilder

# Output column -> (upstream dataset URN, upstream column) pairs.
_ColumnSources = Dict[str, Set[Tuple[str, str]]]

OwnersFn = Callable[[Optional[str]], Optional[List[Tuple[CorpUserUrn, str]]]]

logger = logging.getLogger(__name__)

_PLATFORM = "fabric-onelake"

# Fabric run status -> DataHub InstanceRunResult.
_STATUS_TO_RESULT: Dict[str, InstanceRunResult] = {
    ItemJobStatus.COMPLETED: InstanceRunResult.SUCCESS,
    ItemJobStatus.FAILED: InstanceRunResult.FAILURE,
    ItemJobStatus.CANCELLED: InstanceRunResult.SKIPPED,
    ItemJobStatus.DEDUPED: InstanceRunResult.SKIPPED,
}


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


class NotebookProcessEmitter:
    """Builds notebook DataFlow/DataJob/DPI workunits from deferred notebooks."""

    def __init__(
        self,
        *,
        platform_instance: Optional[str],
        env: str,
        execution_history_days: int,
        report: FabricOneLakeSourceReport,
        client: OneLakeClient,
        normalize_name: Callable[[str], str],
        owners_fn: OwnersFn,
        keep_earlier_jobs: bool = False,
        resolve_catalog: Optional[CatalogResolver] = None,
        pipeline_steps: Optional[Mapping[Tuple[str, str], Sequence[str]]] = None,
        pipeline_steps_complete: bool = True,
        include_column_lineage: bool = False,
    ) -> None:
        self._platform_instance = platform_instance
        self._env = env
        self._execution_history_days = execution_history_days
        self._report = report
        self._client = client
        # Same name normalization the source applies to ingested tables, so
        # Spark-plan URNs match the table URNs regardless of case.
        self._normalize_name = normalize_name
        # Reuse the source's owner builder so ownership modelling stays identical.
        self._owners_fn = owners_fn
        # Incremental lineage adds to what earlier runs wrote instead of
        # replacing it, so a job not seen in this window still holds valid edges.
        self._keep_earlier_jobs = keep_earlier_jobs
        # Maps a Spark catalog write's workspace and item names to their ids.
        self._resolve_catalog = resolve_catalog
        # (workspace id, notebook id) -> Fabric Data Factory steps that run it.
        self._pipeline_steps = pipeline_steps or {}
        # When a pipeline could not be read, replacing a job's lineage would
        # drop the links an earlier run wrote to that pipeline's steps.
        self._pipeline_steps_complete = pipeline_steps_complete
        self._include_column_lineage = include_column_lineage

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
            DataFlowUrn.create_from_ids(
                orchestrator=_PLATFORM,
                flow_id=make_notebook_flow_id(nb.workspace_id, nb.notebook_id),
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

        lineage, columns, complete = self._spark_lineage(nb)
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
                columns.get(output, {}),
            )

        yield from self._emit_runs(nb, dataflow, output_job_urns)

    def _emit_output_job(
        self,
        nb: PendingNotebook,
        dataflow: DataFlow,
        workspace_key: WorkspaceKey,
        output: SparkTableRef,
        input_urns: List[str],
        output_job_urns: Dict[str, str],
        column_sources: _ColumnSources,
    ) -> Iterable[Union[MetadataWorkUnit, Entity]]:
        output_urn = output.to_urn(
            self._env, self._platform_instance, self._normalize_name
        )
        # An input that is itself a notebook output is written by a sibling job,
        # giving a job -> job edge alongside the dataset edge.
        this_job_urn = output_job_urns.get(output_urn)
        input_datajobs = sorted(
            {
                job_urn
                for in_urn in input_urns
                if (job_urn := output_job_urns.get(in_urn)) is not None
                and job_urn != this_job_urn
            }
            # The pipeline steps that run the notebook start this job.
            | set(self._pipeline_steps.get((nb.workspace_id, nb.notebook_id), ()))
        )
        fine_grained = self._fine_grained_lineage(
            output_urn, set(input_urns), column_sources
        )
        io_aspect = DataJobInputOutputClass(
            inputDatasets=input_urns,
            outputDatasets=[output_urn],
            inputDatajobs=input_datajobs or None,
            fineGrainedLineages=fine_grained or None,
        )
        extra_aspects = [io_aspect] if self._pipeline_steps_complete else []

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
            extra_aspects=extra_aspects,
            # The SDK coerces (userPrincipalName, ownershipType) string tuples
            # into owner URNs at runtime; its stub only advertises urn inputs.
            owners=self._owners_fn(nb.owner_user_principal_name),
        )
        datajob._set_container(workspace_key)
        yield datajob
        if not self._pipeline_steps_complete:
            patch = DataJobPatchBuilder(str(datajob.urn))
            for in_urn in input_urns:
                patch.add_input_dataset(in_urn)
            patch.add_output_dataset(output_urn)
            for job_urn in input_datajobs:
                patch.add_input_datajob(job_urn)
            for column in fine_grained:
                patch.add_fine_grained_lineage(column)
            for mcp in patch.build():
                yield MetadataWorkUnit(
                    id=f"{datajob.urn}-{mcp.aspectName}-patch", mcp_raw=mcp
                )

    def _fine_grained_lineage(
        self,
        output_urn: str,
        input_urns: Set[str],
        column_sources: _ColumnSources,
    ) -> List[FineGrainedLineageClass]:
        # Only columns of tables the job already lists as inputs, so the
        # column edges never name a table the table-level lineage does not.
        lineage: List[FineGrainedLineageClass] = []
        for column in sorted(column_sources):
            upstreams = sorted(
                make_schema_field_urn(urn, source_column)
                for urn, source_column in column_sources[column]
                if urn in input_urns
            )
            if not upstreams:
                continue
            lineage.append(
                FineGrainedLineageClass(
                    upstreamType=FineGrainedLineageUpstreamTypeClass.FIELD_SET,
                    upstreams=upstreams,
                    downstreamType=FineGrainedLineageDownstreamTypeClass.FIELD,
                    downstreams=[make_schema_field_urn(output_urn, column)],
                )
            )
        if lineage:
            self._report.report_notebook_column_lineage(len(lineage))
        return lineage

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
        self._report.keep_from_stale_removal(
            f"notebook-jobs:{flow_urn}",
            lambda urn: urn == flow_urn or urn.startswith(prefix),
        )

    def _read_session_columns(
        self,
        nb: PendingNotebook,
        session: FabricSparkSession,
        plans: List[str],
        resolve_catalog: Optional[CatalogResolver],
        raw_columns: Dict[SparkTableRef, Dict[str, Set[Tuple[SparkTableRef, str]]]],
        hidden_columns: Dict[SparkTableRef, int],
    ) -> None:
        try:
            session_columns, hidden = extract_column_lineage(plans, resolve_catalog)
        except Exception as e:
            # Column lineage is extra: the run's table lineage stands.
            self._report.warning(
                title="Failed to Read Spark Column Lineage",
                message="Could not trace a Spark run's columns. Its table "
                "lineage is kept.",
                context=f"notebook={nb.display_name}, app={session.application_id}",
                exc=e,
                log=False,
            )
            return
        for output, by_column in session_columns.items():
            table_columns = raw_columns.setdefault(output, {})
            for column, sources in by_column.items():
                table_columns.setdefault(column, set()).update(sources)
        for output, count in hidden.items():
            hidden_columns[output] = max(hidden_columns.get(output, 0), count)

    def _spark_lineage(
        self, nb: PendingNotebook
    ) -> Tuple[
        Dict[SparkTableRef, List[str]], Dict[SparkTableRef, _ColumnSources], bool
    ]:
        """Resolve per-output-table lineage from the executed Spark plans.

        Returns each written table mapped to the sorted URNs of its upstream
        tables, each written table's columns mapped to their upstream columns
        (when column lineage is on), and whether the window was read in full:
        no run in the window,
        or a failed session or plan fetch, leaves it incomplete. Edges are kept
        whether or not this run ingested the tables, as table URNs are built
        from workspace and item GUIDs and join up when the tables are ingested.
        """
        lookback_start = datetime.now(timezone.utc) - timedelta(
            days=self._execution_history_days
        )
        try:
            sessions = self._client.list_notebook_spark_sessions(
                nb.workspace_id, nb.notebook_id, lookback_start
            )
        except Exception as e:
            self._report.warning(
                title="Failed to Fetch Notebook Spark Sessions",
                message="Could not retrieve Spark run history for lineage. Skipping.",
                context=f"workspace={nb.workspace_name}, notebook={nb.display_name}",
                exc=e,
                log=False,
            )
            return {}, {}, False

        # Accumulate output->inputs across every run in the window; each run may
        # execute only some cells, so lineage is the union over all of them.
        raw: Dict[SparkTableRef, Set[SparkTableRef]] = {}
        raw_columns: Dict[SparkTableRef, Dict[str, Set[Tuple[SparkTableRef, str]]]] = {}
        hidden_columns: Dict[SparkTableRef, int] = {}
        complete = bool(sessions)
        unresolved: Set[Tuple[str, str]] = set()
        resolve_catalog: Optional[CatalogResolver] = None
        if self._resolve_catalog is not None:
            known = self._resolve_catalog

            def resolve_catalog(
                workspace_name: str, item_name: str
            ) -> Optional[Tuple[str, str]]:
                ids = known(workspace_name, item_name)
                if ids is None:
                    unresolved.add((workspace_name, item_name))
                return ids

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
                self._report.warning(
                    title="Failed to Fetch Spark SQL Plans",
                    message="Could not retrieve a Spark run's SQL plans. Skipping.",
                    context=f"notebook={nb.display_name}, app={session.application_id}",
                    exc=e,
                    log=False,
                )
                complete = False
                continue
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
            for output, inputs in extract_spark_lineage(
                plans.plans, resolve_catalog
            ).items():
                raw.setdefault(output, set()).update(inputs)
            if self._include_column_lineage:
                self._read_session_columns(
                    nb,
                    session,
                    plans.plans,
                    resolve_catalog,
                    raw_columns,
                    hidden_columns,
                )

        if unresolved:
            # A write whose target is unknown may be one an earlier run's job
            # holds, so those jobs are kept rather than removed as stale.
            complete = False
            self._report.warning(
                title="Spark Catalog Write Not Resolved",
                message="A notebook wrote to a lakehouse this run did not list, so "
                "that write has no lineage. Jobs from earlier runs are kept.",
                context=f"notebook={nb.display_name}, targets="
                + ", ".join(f"{w}/{i}" for w, i in sorted(unresolved)),
                log=False,
            )

        # Column ids are exact, so a table a column comes from is an input even
        # when the order-aware table attribution reset before reaching it.
        for output, by_column in raw_columns.items():
            raw.setdefault(output, set()).update(
                ref for sources in by_column.values() for ref, _ in sources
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

        hidden_by_urn: Dict[str, Tuple[SparkTableRef, int]] = {}
        for output, count in hidden_columns.items():
            urn = output.to_urn(
                self._env, self._platform_instance, self._normalize_name
            )
            ref, seen = hidden_by_urn.get(urn, (output, 0))
            hidden_by_urn[urn] = (ref, max(seen, count))
        if hidden_by_urn:
            self._report.warning(
                title="Spark Plan Columns Not Printed",
                message="Spark prints only the first spark.sql.debug.maxToStringFields "
                "columns of a write (25 by default), so the rest have no column "
                "lineage. Raise that setting in the notebook's Spark environment.",
                context=f"notebook={nb.display_name}, tables="
                + ", ".join(
                    f"{self._output_label(ref)} (+{count})"
                    for ref, count in sorted(
                        hidden_by_urn.values(), key=lambda kv: self._job_id(kv[0])
                    )
                ),
                log=False,
            )

        # Columns are merged onto the same canonical output ref the table
        # lineage uses, so case variants of one table share one job.
        columns: Dict[SparkTableRef, _ColumnSources] = {}
        for output, by_column in raw_columns.items():
            output_urn = output.to_urn(
                self._env, self._platform_instance, self._normalize_name
            )
            if output_urn not in merged:
                continue
            output_columns = columns.setdefault(merged[output_urn][0], {})
            # Column names are normalized the way the source names schema
            # fields, so the edges land on the ingested columns.
            for column, sources in by_column.items():
                output_columns.setdefault(self._normalize_name(column), set()).update(
                    (
                        ref.to_urn(
                            self._env, self._platform_instance, self._normalize_name
                        ),
                        self._normalize_name(source_column),
                    )
                    for ref, source_column in sources
                )
        return lineage, columns, complete

    def _emit_runs(
        self,
        nb: PendingNotebook,
        dataflow: DataFlow,
        output_job_urns: Dict[str, str],
    ) -> Iterable[MetadataWorkUnit]:
        try:
            lookback_start = datetime.now(timezone.utc) - timedelta(
                days=self._execution_history_days
            )
            runs = self._client.get_notebook_runs(
                nb.workspace_id,
                nb.notebook_id,
                lookback_start,
            )
        except Exception as e:
            self._report.warning(
                title="Failed to Fetch Notebook Runs",
                message="Could not retrieve notebook run history. Skipping.",
                context=f"workspace={nb.workspace_name}, notebook={nb.display_name}",
                exc=e,
                log=False,
            )
            return

        # The run is recorded against every per-table job; fall back to the
        # DataFlow when no per-table lineage was resolved.
        targets: List[Union[DataJobUrn, DataFlowUrn]] = [
            DataJobUrn.from_string(job_urn)
            for job_urn in sorted(set(output_job_urns.values()))
        ] or [dataflow.urn]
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
                run_wus = list(self._emit_run(run, targets))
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
        self,
        run: FabricJobInstance,
        template_urns: List[Union[DataJobUrn, DataFlowUrn]],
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
        for template_urn in template_urns:
            dpi = DataProcessInstance(
                id=self._run_dpi_id(template_urn, run.id),
                orchestrator=_PLATFORM,
                cluster=self._env or "PROD",
                template_urn=template_urn,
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

    @staticmethod
    def _run_dpi_id(template_urn: Union[DataJobUrn, DataFlowUrn], run_id: str) -> str:
        # The DPI urn is derived from this id, so namespace by job when the run
        # attaches to a per-table DataJob to keep each job's instance distinct.
        if isinstance(template_urn, DataJobUrn):
            return f"{template_urn.job_id}.{run_id}"
        return run_id
