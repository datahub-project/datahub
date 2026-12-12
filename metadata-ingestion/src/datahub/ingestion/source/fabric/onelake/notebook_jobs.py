"""Emit Fabric notebooks as a data process (DataFlow + DataJob) with lineage.

A notebook reads and writes OneLake tables, so it is modelled as a pipeline
(DataFlow, subtype "Fabric Spark Pipeline"). Every table it writes becomes its
own DataJob (subtype "Fabric Spark Job") carrying that table's upstreams
resolved from the executed Spark plans, so lineage is table->job->table rather
than one job with a cross-product of every table read and written. A job whose
input is another output of the same notebook chains job->job via inputDatajobs.
The Job Scheduler reports one status per whole-notebook run, so each run becomes
a DataProcessInstance of every per-table job (or of the DataFlow when no
per-table lineage was resolved).
"""

import logging
import re
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import (
    Callable,
    Dict,
    FrozenSet,
    Iterable,
    List,
    Optional,
    Set,
    Tuple,
    Union,
)

import datahub.emitter.mce_builder as builder
from datahub.api.entities.dataprocess.dataprocess_instance import (
    DataProcessInstance,
    InstanceRunResult,
)
from datahub.emitter.mcp_builder import ContainerKey
from datahub.ingestion.agent.redact import scrub_text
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
    SparkSqlExecution,
    WorkspaceKey,
)
from datahub.ingestion.source.fabric.common.urn_generator import (
    DEFAULT_SCHEMA_FOR_SCHEMALESS,
    make_notebook_flow_id,
    make_onelake_file_name,
)
from datahub.ingestion.source.fabric.common.utils import (
    make_workspace_key,
    parse_iso_datetime,
)
from datahub.ingestion.source.fabric.onelake.client import OneLakeClient
from datahub.ingestion.source.fabric.onelake.notebook_code_lineage import (
    NotebookCodeAnalysis,
    NotebookCodeExtractionError,
    analyze_notebook_code,
    columns_resolver,
    reconcile_column_lineage,
    reconcile_passthrough,
    reconcile_spark_lineage,
)
from datahub.ingestion.source.fabric.onelake.notebook_spark_lineage import (
    SparkTableRef,
    extract_landing_files,
    extract_spark_lineage,
)
from datahub.ingestion.source.fabric.onelake.notebook_sql_lineage import (
    DefaultLakehouse,
    SqlTableName,
    analyze_notebook_sql,
    parse_notebook_sql_source,
)
from datahub.ingestion.source.fabric.onelake.report import FabricOneLakeSourceReport
from datahub.metadata.schema_classes import (
    DataJobInputOutputClass,
    DataProcessTypeClass,
    DataTransformClass,
    DataTransformLogicClass,
    FineGrainedLineageClass,
    FineGrainedLineageDownstreamTypeClass,
    FineGrainedLineageUpstreamTypeClass,
    QueryLanguageClass,
    QueryStatementClass,
)
from datahub.metadata.urns import CorpUserUrn, DataFlowUrn, DataJobUrn
from datahub.sdk.dataflow import DataFlow
from datahub.sdk.datajob import DataJob
from datahub.sdk.dataset import Dataset
from datahub.sdk.entity import Entity
from datahub.utilities.sentinels import unset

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


# Spark prefixes each job group with "Job group for statement N:". The statement
# number is per application, so it cannot identify a notebook; the code can.
_JOB_GROUP_PREFIX = re.compile(r"^\s*Job group for statement \d+:\s*")
# Enough of a cell to be specific, short enough to survive Spark truncating
# long job groups.
_CELL_MATCH_CHARS = 40


def _normalize_code(text: str) -> str:
    return re.sub(r"\s+", " ", text).strip()


def _cell_code(description: Optional[str]) -> Optional[str]:
    if not description:
        return None
    code = _normalize_code(_JOB_GROUP_PREFIX.sub("", description, count=1))
    return code or None


@dataclass
class _JobLineage:
    """Resolved upstream datasets, plus column renames when the code names them."""

    input_urns: List[str] = field(default_factory=list)
    columns: Dict[str, Set[Tuple[str, str]]] = field(default_factory=dict)


@dataclass
class _LatestFileRun:
    """The most recent run that read files from one landing folder."""

    run_start: datetime
    notebook: str
    files: List[str]


# Bounds the properties aspect of a folder read by a very large batch.
_MAX_LISTED_FILES = 100


@dataclass
class PendingNotebook:
    """A notebook deferred for process emission after all tables are ingested.

    Deferred because notebook table references resolve against tables that may
    live in a different workspace, so the registry must be fully populated
    first (mirrors the deferred shortcut-dataset pass).
    """

    workspace_id: str
    workspace_name: str
    notebook_id: str
    display_name: str
    description: Optional[str]
    owner_user_principal_name: Optional[str]
    content: Optional[str]
    language: Optional[str]


class NotebookProcessEmitter:
    """Builds notebook DataFlow/DataJob/DPI workunits from deferred notebooks."""

    def __init__(
        self,
        *,
        platform_instance: Optional[str],
        env: str,
        execution_history_days: int,
        reconcile_code: bool = False,
        case_sensitive_columns: bool = False,
        include_file_lineage: bool = False,
        include_source: bool = False,
        report: FabricOneLakeSourceReport,
        client: OneLakeClient,
        known_table_urns: Set[str],
        normalize_name: Callable[[str], str],
        owners_fn: OwnersFn,
        table_columns: Optional[Dict[str, List[str]]] = None,
        item_ids: Optional[Dict[Tuple[str, str], str]] = None,
        item_container_keys: Optional[Dict[Tuple[str, str], ContainerKey]] = None,
    ) -> None:
        self._platform_instance = platform_instance
        self._env = env
        self._execution_history_days = execution_history_days
        self._reconcile_code = reconcile_code
        self._case_sensitive_columns = case_sensitive_columns
        self._include_file_lineage = include_file_lineage
        self._include_source = include_source
        self._pending_file_refs: Dict[str, SparkTableRef] = {}
        self._latest_file_runs: Dict[str, _LatestFileRun] = {}
        self._report = report
        self._client = client
        self._known_table_urns = known_table_urns
        self._table_columns = table_columns or {}
        # (workspace id, lower-cased lakehouse name) -> lakehouse id, to resolve
        # the lakehouse a SQL statement names.
        self._item_ids = item_ids or {}
        self._item_container_keys = item_container_keys or {}
        # Same name normalization the source applied when registering ingested
        # tables, so Spark-plan URNs match the known set regardless of case.
        self._normalize_name = normalize_name
        # Reuse the source's owner builder so ownership modelling stays identical.
        self._owners_fn = owners_fn

    def emit(
        self, pending: List[PendingNotebook]
    ) -> Iterable[Union[MetadataWorkUnit, Entity]]:
        for nb in pending:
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

            lineage = self._spark_lineage(nb)
            if lineage:
                self._report.report_notebook_spark_lineage_extracted()
            # Output-table URN -> the job that writes it, so a job can chain to
            # the sibling job that produces one of its inputs (job -> job).
            output_job_urns = {
                out.to_urn(
                    self._env, self._platform_instance, self._normalize_name
                ): str(
                    DataJobUrn.create_from_ids(
                        job_id=self._job_id(out),
                        data_flow_urn=str(dataflow.urn),
                    )
                )
                for out in lineage
            }
            # Deterministic order (by job id) so repeated runs emit identically.
            acyclic_input_jobs = self._acyclic_sibling_jobs(lineage, output_job_urns)
            for output in sorted(lineage, key=self._job_id):
                output_urn = output.to_urn(
                    self._env, self._platform_instance, self._normalize_name
                )
                yield from self._emit_output_job(
                    nb,
                    dataflow,
                    workspace_key,
                    output,
                    lineage[output],
                    acyclic_input_jobs.get(output_urn, []),
                )

            yield from self._emit_runs(nb, dataflow, output_job_urns)

        # Folders are emitted once after every notebook, so a folder read by
        # several notebooks carries the single latest run across them.
        yield from self._emit_file_datasets()

    def _acyclic_sibling_jobs(
        self,
        lineage: Dict[SparkTableRef, _JobLineage],
        output_job_urns: Dict[str, str],
    ) -> Dict[str, List[str]]:
        """Build sibling `inputDatajobs` edges without introducing cycles."""
        # Track accepted upstream job URNs per job URN so we can reject any
        # edge that would create a cycle (e.g. A -> B -> C -> A).
        accepted: Dict[str, Set[str]] = {}
        result: Dict[str, List[str]] = {}

        def _reaches(start: str, target: str) -> bool:
            stack = [start]
            seen: Set[str] = set()
            while stack:
                node = stack.pop()
                if node == target:
                    return True
                if node in seen:
                    continue
                seen.add(node)
                stack.extend(accepted.get(node, ()))
            return False

        for output in sorted(lineage, key=self._job_id):
            output_urn = output.to_urn(
                self._env, self._platform_instance, self._normalize_name
            )
            this_job = output_job_urns.get(output_urn)
            if this_job is None:
                continue
            upstream_jobs: List[str] = []
            for in_urn in lineage[output].input_urns:
                up_job = output_job_urns.get(in_urn)
                if up_job is None or up_job == this_job:
                    continue
                if _reaches(up_job, this_job):
                    continue
                accepted.setdefault(this_job, set()).add(up_job)
                upstream_jobs.append(up_job)
            result[output_urn] = sorted(set(upstream_jobs))
        return result

    def _emit_output_job(
        self,
        nb: PendingNotebook,
        dataflow: DataFlow,
        workspace_key: WorkspaceKey,
        output: SparkTableRef,
        resolved: _JobLineage,
        input_datajobs: List[str],
    ) -> Iterable[Union[MetadataWorkUnit, Entity]]:
        input_urns = resolved.input_urns
        output_urn = output.to_urn(
            self._env, self._platform_instance, self._normalize_name
        )
        io_aspect = DataJobInputOutputClass(
            inputDatasets=input_urns,
            outputDatasets=[output_urn],
            inputDatajobs=input_datajobs or None,
            fineGrainedLineages=self._fine_grained(output_urn, resolved.columns),
        )

        external_url = (
            f"{FABRIC_APP_BASE_URL}/groups/{nb.workspace_id}"
            f"/synapsenotebooks/{nb.notebook_id}"
        )
        custom_properties = {"notebook_id": nb.notebook_id}
        if nb.language:
            custom_properties["language"] = nb.language

        extra_aspects: List[Union[DataJobInputOutputClass, DataTransformLogicClass]] = [
            io_aspect
        ]
        if self._include_source and nb.content:
            extra_aspects.append(self._transform_logic(nb.content))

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

    @staticmethod
    def _transform_logic(content: str) -> DataTransformLogicClass:
        # Same credential masking as the notebook dataset's viewLogic. The language
        # is always SQL: the GraphQL QueryLanguage enum has no UNKNOWN value, so
        # emitting it makes every lineage query that touches the job fail. Same
        # workaround as the stored procedure sources.
        return DataTransformLogicClass(
            transforms=[
                DataTransformClass(
                    queryStatement=QueryStatementClass(
                        value=scrub_text(content, set()),
                        language=QueryLanguageClass.SQL,
                    )
                )
            ]
        )

    @staticmethod
    def _output_label(output: SparkTableRef) -> str:
        return f"{output.schema}.{output.table}" if output.schema else output.table

    def _keep_ref(self, ref: SparkTableRef, ref_urn: str) -> bool:
        if ref_urn in self._known_table_urns:
            return True
        if self._include_file_lineage and ref.is_file:
            self._pending_file_refs.setdefault(ref_urn, ref)
            return True
        return False

    def _record_latest_files(
        self,
        nb: PendingNotebook,
        session: FabricSparkSession,
        executions: List[SparkSqlExecution],
    ) -> None:
        if not self._include_file_lineage or not session.start_time_utc:
            return
        run_start = parse_iso_datetime(session.start_time_utc)
        landing = extract_landing_files([e.plan for e in executions])
        for folder, files in landing.items():
            urn = folder.to_urn(
                self._env, self._platform_instance, self._normalize_name
            )
            current = self._latest_file_runs.get(urn)
            if current is not None and current.run_start >= run_start:
                continue
            self._latest_file_runs[urn] = _LatestFileRun(
                run_start=run_start,
                notebook=nb.display_name,
                files=sorted(files),
            )

    def _latest_run_properties(self, urn: str) -> Optional[Dict[str, str]]:
        run = self._latest_file_runs.get(urn)
        if run is None:
            return None
        listed = run.files[:_MAX_LISTED_FILES]
        if len(run.files) > len(listed):
            listed.append(f"... {len(run.files) - len(listed)} more")
        return {
            "latest_run_start": run.run_start.isoformat(),
            "latest_run_notebook": run.notebook,
            "latest_run_file_count": str(len(run.files)),
            "latest_run_files": ", ".join(listed),
        }

    def _emit_file_datasets(self) -> Iterable[Dataset]:
        """Emit lightweight Dataset entities for OneLake `/Files/` paths seen in plans."""
        for urn, ref in sorted(self._pending_file_refs.items()):
            yield Dataset(
                platform=_PLATFORM,
                name=make_onelake_file_name(
                    workspace_id=ref.workspace_id,
                    item_id=ref.item_id,
                    file_path=self._normalize_name(ref.table),
                ),
                platform_instance=self._platform_instance,
                env=self._env,
                display_name=ref.table,
                parent_container=self._item_container_keys.get(
                    (ref.workspace_id, ref.item_id), unset
                ),
                subtype="Folder",
                custom_properties=self._latest_run_properties(urn),
            )
        self._pending_file_refs.clear()

    def _job_id(self, output: SparkTableRef) -> str:
        """A per-output job id, unique within the notebook's DataFlow.

        Built the same way the output URN is, so the id is stable across runs
        regardless of the case a given plan reported and regardless of whether
        the Spark path carried the schema: a schemaless table defaults to the
        same ``dbo`` schema ``make_onelake_urn`` uses, so ``Tables/orders`` and
        ``Tables/dbo/orders`` map to one job (and one run history), not two.
        """
        table = self._normalize_name(output.table)
        if output.is_file:
            return f"{output.item_id}.{table}"
        schema = (
            self._normalize_name(output.schema)
            if output.schema
            else DEFAULT_SCHEMA_FOR_SCHEMALESS
        )
        return f"{output.item_id}.{schema}.{table}"

    def _add_copied_columns(
        self,
        output_urn: str,
        copied: Tuple[SparkTableRef, FrozenSet[str]],
        columns: Dict[str, Set[Tuple[str, str]]],
    ) -> None:
        """Pair the columns a notebook copies unchanged, by name.

        The code only says the table was copied, so the names come from the
        schemas ingested for both tables. Columns the code already traced
        (renamed or computed) keep that lineage.
        """
        source, dropped = copied
        source_urn = source.to_urn(
            self._env, self._platform_instance, self._normalize_name
        )
        source_columns = self._table_columns.get(source_urn)
        output_columns = self._table_columns.get(output_urn)
        if not source_columns or not output_columns:
            return
        fold = (
            (lambda name: name)
            if self._case_sensitive_columns
            else (lambda name: name.casefold())
        )
        source_by_name = {fold(name): name for name in source_columns}
        skipped = {fold(self._normalize_name(name)) for name in dropped}
        traced = {fold(name) for name in columns}
        for column in output_columns:
            key = fold(column)
            if key in skipped or key in traced or key not in source_by_name:
                continue
            columns[column] = {(source_urn, source_by_name[key])}

    def _fine_grained(
        self, output_urn: str, columns: Dict[str, Set[Tuple[str, str]]]
    ) -> Optional[List[FineGrainedLineageClass]]:
        entries: List[FineGrainedLineageClass] = []
        for downstream, upstreams in sorted(columns.items()):
            upstream_urns = sorted(
                {
                    builder.make_schema_field_urn(dataset_urn, column)
                    for dataset_urn, column in upstreams
                }
            )
            if not upstream_urns:
                continue
            entries.append(
                FineGrainedLineageClass(
                    upstreamType=FineGrainedLineageUpstreamTypeClass.FIELD_SET,
                    downstreamType=FineGrainedLineageDownstreamTypeClass.FIELD,
                    upstreams=upstream_urns,
                    downstreams=[builder.make_schema_field_urn(output_urn, downstream)],
                )
            )
        return entries or None

    def _own_executions(
        self, nb: PendingNotebook, executions: List[SparkSqlExecution]
    ) -> List[SparkSqlExecution]:
        """Keep the executions that ran this notebook's cells.

        Notebooks run in one Spark application (for example a pipeline run) share
        a single SQL sequence, and lineage credits each write with the reads before
        it. Without this filter, one notebook's write inherits every other
        notebook's reads and writes. Each execution's job group holds the code of
        the cell that ran it, so an execution is this notebook's when that code
        appears in the notebook. Executions without a job group cannot be placed,
        so they are kept as before.
        """
        if not nb.content:
            return executions
        notebook_text = _normalize_code(nb.content)
        own: List[SparkSqlExecution] = []
        for execution in executions:
            code = _cell_code(execution.description)
            if code is None or code[:_CELL_MATCH_CHARS] in notebook_text:
                own.append(execution)
            else:
                self._report.report_notebook_spark_execution_skipped()
        return own

    def _spark_lineage(self, nb: PendingNotebook) -> Dict[SparkTableRef, _JobLineage]:
        """Resolve per-output-table lineage from the executed Spark plans.

        Returns each written table (that was itself ingested in this run) mapped
        to the sorted URNs of its upstream tables. Only edges to tables ingested
        in this run are kept (no ghost datasets); a GUID-built URN that does not
        match an ingested table is dropped.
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
            sessions = []

        # Accumulate output->inputs across every run in the window; each run may
        # execute only some cells, so lineage is the union over all of them.
        raw: Dict[SparkTableRef, Set[SparkTableRef]] = {}
        for session in sessions:
            self._report.report_notebook_spark_session_scanned()
            try:
                executions = self._client.get_spark_sql_executions(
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
                continue
            own = self._own_executions(nb, executions)
            self._record_latest_files(nb, session, own)
            for output, inputs in extract_spark_lineage(
                [e.plan for e in own],
                include_files=self._include_file_lineage,
                workspace_id=nb.workspace_id,
            ).items():
                raw.setdefault(output, set()).update(inputs)

        # Plans credit every earlier read to the next write. The notebook
        # source says which of those reads each write actually uses, and which
        # source column each output column was renamed from.
        code_columns: Dict[
            SparkTableRef, Dict[str, Set[Tuple[SparkTableRef, str]]]
        ] = {}
        code_copies: Dict[SparkTableRef, Tuple[SparkTableRef, FrozenSet[str]]] = {}
        if self._reconcile_code and nb.content and nb.language in (None, "python"):
            code: Optional[NotebookCodeAnalysis] = None
            try:
                code = analyze_notebook_code(
                    nb.content,
                    case_sensitive_columns=self._case_sensitive_columns,
                    columns_of=columns_resolver(
                        raw,
                        self._normalize_name,
                        lambda ref: self._table_columns.get(
                            ref.to_urn(
                                self._env, self._platform_instance, self._normalize_name
                            )
                        ),
                    ),
                )
            except NotebookCodeExtractionError as exc:
                self._report.report_notebook_code_lineage_failed()
                self._report.warning(
                    title="Failed to Extract Notebook Code Lineage",
                    message=(
                        "Could not read the notebook source for lineage. "
                        "Keeping Spark-plan table lineage."
                    ),
                    context=f"notebook={nb.display_name}",
                    exc=exc,
                    log=False,
                )
            if code is not None and code.tables:
                reconciled = reconcile_spark_lineage(
                    code.tables, raw, self._normalize_name
                )
                if reconciled:
                    logger.debug(
                        "Reconciled notebook %s lineage from source text (%s output table(s))",
                        nb.display_name,
                        len(reconciled),
                    )
                    raw = reconciled
                    code_columns = reconcile_column_lineage(
                        code.columns, raw, self._normalize_name
                    )
                    code_copies = reconcile_passthrough(
                        code.passthrough, raw, self._normalize_name
                    )

        if self._reconcile_code and nb.content:
            self._apply_sql_lineage(nb, raw, code_columns)

        # Case/space variants of one output table normalize to a single URN and
        # job id, so merge their input sets by that URN. Otherwise each variant
        # emits the same job and the later emission overwrites the earlier,
        # dropping the inputs that were only seen under the other casing.
        merged: Dict[
            str,
            Tuple[SparkTableRef, Set[SparkTableRef], Dict[str, Set[Tuple[str, str]]]],
        ] = {}
        for output, inputs in raw.items():
            output_urn = output.to_urn(
                self._env, self._platform_instance, self._normalize_name
            )
            _, acc, cols = merged.setdefault(output_urn, (output, set(), {}))
            acc.update(inputs)
            for downstream, upstreams in code_columns.get(output, {}).items():
                # Same normalization as schema fields, so a code name
                # ``person_PersonParty`` matches the ingested ``person_personparty``.
                resolved = cols.setdefault(self._normalize_name(downstream), set())
                for ref, column in upstreams:
                    dataset_urn = ref.to_urn(
                        self._env, self._platform_instance, self._normalize_name
                    )
                    resolved.add((dataset_urn, self._normalize_name(column)))
            copied = code_copies.get(output)
            if copied is not None:
                self._add_copied_columns(output_urn, copied, cols)

        lineage: Dict[SparkTableRef, _JobLineage] = {}
        for output_urn, (output, inputs, columns) in merged.items():
            if not self._keep_ref(output, output_urn):
                continue
            kept_inputs = {
                ref_urn
                for ref in inputs
                if (
                    ref_urn := ref.to_urn(
                        self._env, self._platform_instance, self._normalize_name
                    )
                )
                != output_urn
                and self._keep_ref(ref, ref_urn)
            }
            kept_columns = {
                downstream: {
                    (dataset_urn, column)
                    for dataset_urn, column in upstreams
                    if dataset_urn in kept_inputs
                }
                for downstream, upstreams in columns.items()
            }
            lineage[output] = _JobLineage(
                input_urns=sorted(kept_inputs),
                columns={
                    downstream: refs
                    for downstream, refs in kept_columns.items()
                    if refs
                },
            )
        return lineage

    def _apply_sql_lineage(
        self,
        nb: PendingNotebook,
        raw: Dict[SparkTableRef, Set[SparkTableRef]],
        code_columns: Dict[SparkTableRef, Dict[str, Set[Tuple[SparkTableRef, str]]]],
    ) -> None:
        """Add lineage for tables the notebook's SQL defines or fills.

        The statement text names the exact inputs and column mapping, so it
        replaces anything the Spark plans reported for the same table. Names
        that do not resolve to an ingested lakehouse are left for the known-table
        filter to drop.
        """
        assert nb.content is not None
        source = parse_notebook_sql_source(nb.content)
        if not source.statements:
            return
        default = source.default_lakehouse

        def to_ref(table: SqlTableName) -> Optional[SparkTableRef]:
            return self._sql_table_ref(nb, default, table)

        def columns_of(table: SqlTableName) -> Optional[List[str]]:
            ref = to_ref(table)
            if ref is None:
                return None
            return self._table_columns.get(
                ref.to_urn(self._env, self._platform_instance, self._normalize_name)
            )

        def on_parse_error(error: Exception) -> None:
            self._report.warning(
                title="Failed to Parse Notebook SQL",
                message=(
                    "Could not parse a SQL statement in the notebook source for "
                    "lineage. Skipping it."
                ),
                context=f"notebook={nb.display_name}",
                exc=error,
                log=False,
            )

        for write in analyze_notebook_sql(
            source, columns_of=columns_of, on_parse_error=on_parse_error
        ):
            output = to_ref(write.output)
            if output is None:
                continue
            output_urn = output.to_urn(
                self._env, self._platform_instance, self._normalize_name
            )
            for existing in [
                ref
                for ref in raw
                if ref.to_urn(self._env, self._platform_instance, self._normalize_name)
                == output_urn
            ]:
                del raw[existing]
                code_columns.pop(existing, None)
            raw[output] = {ref for t in write.inputs if (ref := to_ref(t)) is not None}
            columns: Dict[str, Set[Tuple[SparkTableRef, str]]] = {}
            for column, upstreams in write.columns.items():
                refs = {
                    (ref, up_column)
                    for table, up_column in upstreams
                    if (ref := to_ref(table)) is not None
                }
                if refs:
                    columns[column] = refs
            if columns:
                code_columns[output] = columns

    def _sql_table_ref(
        self,
        nb: PendingNotebook,
        default: Optional[DefaultLakehouse],
        table: SqlTableName,
    ) -> Optional[SparkTableRef]:
        workspace_id = (
            default.workspace_id
            if default and default.workspace_id
            else nb.workspace_id
        )
        if (
            default
            and default.id
            and default.name
            and default.name.lower() == table.lakehouse
        ):
            item_id: Optional[str] = default.id
        else:
            item_id = self._item_ids.get((workspace_id, table.lakehouse))
        if item_id is None:
            return None
        return SparkTableRef(
            workspace_id=workspace_id,
            item_id=item_id,
            table=table.table,
            schema=table.schema,
        )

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
