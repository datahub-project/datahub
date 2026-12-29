import copy
import itertools
import logging
import types
import zlib
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from functools import partial
from typing import (
    AbstractSet,
    Callable,
    Dict,
    Iterable,
    Iterator,
    List,
    Mapping,
    Optional,
    Set,
    Tuple,
    Type,
)

from google.api_core.exceptions import NotFound
from google.cloud.aiplatform import PipelineJob
from google.cloud.aiplatform_v1.types import (
    PipelineJob as PipelineJobType,
    PipelineTaskDetail,
)

import datahub.emitter.mce_builder as builder
from datahub.emitter.mce_builder import UNKNOWN_USER, get_sys_time
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.common.subtypes import MLAssetSubTypes
from datahub.ingestion.source.vertexai.vertexai_builder import (
    VertexAIExternalURLBuilder,
    VertexAINameFormatter,
    VertexAIURIParser,
    VertexAIUrnBuilder,
)
from datahub.ingestion.source.vertexai.vertexai_config import VertexAIConfig
from datahub.ingestion.source.vertexai.vertexai_constants import (
    DAG_EXECUTION_SCHEMA_TITLE,
    EXECUTION_VERSION_CREATED_AT_OR_AFTER,
    EXECUTION_VERSION_CREATED_BEFORE,
    EXECUTION_VERSION_FACT_KEY,
    EXTRA_ROOT_DETAILS,
    EXTRA_ROOT_DETAILS_TITLE,
    IMPORTER_EXECUTION_SCHEMA_TITLE,
    KUBEFLOW_TIMESTAMP_SUFFIX_PATTERN,
    LINEAGE_FLUSH_PENDING_LINKS,
    LINEAGE_MAX_LINKS_PER_PATCH,
    MODEL_OUTPUT_NO_VERSION,
    MODEL_OUTPUT_NO_VERSION_TITLE,
    ORDER_BY_CREATE_TIME_DESC,
    PIPELINE_BILLING_LABEL,
    TASK_RUN_FAILED_JOB_RECORDS,
    TASK_RUN_FAILED_JOBS,
    TASK_RUN_JOB_SEPARATOR,
    TASK_RUN_MAIN_JOB,
    TASK_RUN_MAIN_JOB_RECORD,
    UNMATCHED_DETAILS,
    UNMATCHED_DETAILS_TITLE,
    UNMATCHED_SAMPLE_SIZE,
    UPDATE_TIME_FIELD,
    VERTEX_MODEL_SCHEMA_TITLE,
    WINDOW_OVERLAP,
    DetailCalls,
    DurationUnit,
    LabelFormat,
    ResourceCategory,
    ResourceKinds,
    ResourceReads,
)
from datahub.ingestion.source.vertexai.vertexai_models import (
    ArtifactRefKind,
    FlowRun,
    HeldTaskRun,
    ModelRef,
    ModelUsageTracker,
    PipelineContainerKey,
    PipelineMetadata,
    PipelineProperties,
    PipelineRunRecord,
    PipelineTaskArtifacts,
    PipelineTaskMetadata,
    PipelineTaskRunMetadata,
    RefRole,
    ScopeLinks,
    StepKind,
    TaskRunRef,
    YieldCommonAspectsProtocol,
)
from datahub.ingestion.source.vertexai.vertexai_pipeline_tree import (
    PipelineStep,
    RunTree,
    TaskRun,
    build_run_tree,
    build_step_tree,
)
from datahub.ingestion.source.vertexai.vertexai_report import VertexAISourceReport
from datahub.ingestion.source.vertexai.vertexai_result_type_utils import (
    RunOutcome,
    is_cache_hit,
    pipeline_run_outcome,
    task_run_outcome,
)
from datahub.ingestion.source.vertexai.vertexai_scope import (
    CarryForward,
    DetailReader,
    DetailResult,
    Scope,
    StoppedScopes,
)
from datahub.ingestion.source.vertexai.vertexai_state import (
    VertexAIPairState,
    VertexAIStateHandler,
)
from datahub.ingestion.source.vertexai.vertexai_utils import (
    ListedMessages,
    VertexCaller,
    artifact_uri,
    browse_path_first,
    build_listed,
    call_vertex,
    gen_edge_aspects,
    gen_resource_subfolder_container,
    get_actor_from_labels,
    get_by_name,
    in_flight,
    log_progress,
    output_edges_workunit,
    rate_limited_gapic_iter,
    time_filter,
)
from datahub.metadata.schema_classes import (
    AuditStampClass,
    BrowsePathEntryClass,
    BrowsePathsV2Class,
    DataProcessInstancePropertiesClass,
    DataProcessInstanceRelationshipsClass,
    DataProcessInstanceRunEventClass,
    DataProcessInstanceRunResultClass,
    DataProcessRunStatusClass,
    StatusClass,
)
from datahub.metadata.urns import CorpUserUrn, DataFlowUrn, DataJobUrn
from datahub.sdk.dataflow import DataFlow
from datahub.sdk.datajob import DataJob
from datahub.specific.datajob import DataJobPatchBuilder
from datahub.utilities.time import datetime_to_ts_millis, ts_millis_to_datetime

logger = logging.getLogger(__name__)


def _first_set_millis(*times: Optional[datetime]) -> Optional[int]:
    """The first time that is set and not zero, or None when none is."""
    for candidate in times:
        millis = datetime_to_ts_millis(candidate) if candidate else 0
        if millis:
            return millis
    return None


def _changed_millis(run: PipelineJob) -> int:
    # Not the SDK's update_time property, which fetches the run again.
    return _first_set_millis(run.gca_resource.update_time) or 0


@dataclass(frozen=True)
class ReadRun:
    """What the saved time needs to know of a run, which itself can be large."""

    name: str
    changed_millis: int
    billing_id: str

    @classmethod
    def of(cls, run: PipelineJob) -> "ReadRun":
        return cls(
            name=run.name,
            changed_millis=_changed_millis(run),
            billing_id=run.labels.get(PIPELINE_BILLING_LABEL, ""),
        )


@dataclass(frozen=True)
class PackedRun:
    """A listed run, small enough to keep one of every run of a region."""

    # Without its spec and task details.
    message: bytes
    # Compressed.
    spec: bytes
    # As listed: parsed again, they can come in another order.
    labels: Dict[str, str]


def pack_run(run: PipelineJob, specs: Dict[bytes, bytes]) -> PackedRun:
    """Runs with equal specs share the one in `specs`."""
    message = PipelineJobType.pb(PipelineJobType(run.gca_resource))
    # Images and code. The connector does not read them, and they can be all that
    # differs between two runs.
    message.pipeline_spec.fields.pop("deploymentSpec", None)
    message.ClearField("job_detail")
    spec = zlib.compress(message.pipeline_spec.SerializeToString(deterministic=True))
    message.ClearField("pipeline_spec")
    return PackedRun(
        message=message.SerializeToString(),
        spec=specs.setdefault(spec, spec),
        labels=dict(run.gca_resource.labels),
    )


def unpack_run(cls: Type[PipelineJob], packed: PackedRun) -> PipelineJob:
    message = PipelineJobType.deserialize(packed.message)
    spec = PipelineJobType.pb(message).pipeline_spec
    spec.ParseFromString(zlib.decompress(packed.spec))
    return next(build_listed(cls, ListedMessages(protos=[message], credentials=None)))


@dataclass
class ListedRun:
    """What is kept of a listed run."""

    resource_name: str
    changed_millis: int
    create_millis: int
    in_flight: bool
    # The name of the run when the id cannot be computed.
    pipeline_id: str
    # From the list, then from the run's own read.
    packed: PackedRun


@dataclass
class PipelineWindow:
    """How the pipeline runs of one project and region are read, and what came of it."""

    # Where the window starts; None when no progress is saved.
    start_millis: Optional[int]
    # The start then matters only for what is saved.
    reads_all: bool = False
    # What the last ingestion saved for this project and region.
    prior: Optional[VertexAIPairState] = None
    # Each listed run once, the one that changed last first.
    listed: List[ListedRun] = field(default_factory=list)
    # Set when the runs were listed without a filter.
    full_list: Optional[List[ListedRun]] = None
    # Host clock before the first page.
    requested_millis: int = 0
    # From the list: a run read later on its own can show a newer change.
    listed_max_millis: Optional[int] = None
    # By run resource name, each run read this ingestion.
    read: Dict[str, ReadRun] = field(default_factory=dict)
    # Runs asked for by name: gone from Vertex AI, or not read for another reason.
    not_found: Set[str] = field(default_factory=set)
    unreadable: Set[str] = field(default_factory=set)
    # Runs whose read fails the same way each time.
    lost_for_good: List[ReadRun] = field(default_factory=list)
    # Oldest listed change of a run the next ingestion has to read again.
    hold_min_millis: Optional[int] = None
    # Run resource name to billing id, for the runs that have not ended.
    in_flight: Dict[str, str] = field(default_factory=dict)
    # Billing ids of the runs behind `hold_min_millis`.
    held_billing_ids: Set[str] = field(default_factory=set)
    # What the runs that are not in `full_list` show of their pipelines.
    flow_runs: List[FlowRun] = field(default_factory=list)
    # Ids of the runs read only because a step of theirs may have made a model version.
    rechecked: Set[str] = field(default_factory=set)

    def covers(self, run: ListedRun) -> bool:
        changed = run.changed_millis or run.create_millis
        return self.start_millis is None or not changed or changed >= self.start_millis

    def hold(self, run: ReadRun) -> None:
        changed = run.changed_millis
        if changed:
            self.hold_min_millis = min(changed, self.hold_min_millis or changed)
            self.held_billing_ids.add(run.billing_id)

    def hold_runs_of(self, billing_ids: AbstractSet[str]) -> None:
        """Those in flight are read again by name."""
        for name, run in self.read.items():
            if (
                run.billing_id in billing_ids
                and name not in self.in_flight
                and run.name not in self.rechecked
            ):
                self.hold(run)

    def billing_ids_read_again(self) -> Set[str]:
        """Of the runs that the next ingestion reads again."""
        return self.held_billing_ids.union(self.in_flight.values())

    def passed_by(self, saved_millis: int, runs: Iterable[ReadRun]) -> List[ReadRun]:
        """The runs the next ingestion leaves out unless they change: its window starts
        an overlap before the saved time. Without a run read only to compare its steps,
        which an earlier ingestion passed by."""
        start_millis = saved_millis - int(WINDOW_OVERLAP.total_seconds() * 1000)
        return [
            run
            for run in runs
            if run.changed_millis < start_millis and run.name not in self.rechecked
        ]


def run_ids_of_steps(task_run_urns: Iterable[str], project_id: str) -> Set[str]:
    """The ids of the pipeline runs that these steps belong to, without a step whose URN
    names another project or no run. A run id has no underscore."""
    prefix = builder.make_data_process_instance_urn(
        f"{project_id}.{ResourceKinds.PIPELINE_TASK_RUN}."
    )
    return {
        urn[len(prefix) :].split("_", 1)[0]
        for urn in task_run_urns
        if urn.startswith(prefix) and "_" in urn[len(prefix) :]
    }


def _rechecks_after_read(
    entries: Dict[str, List[str]], asked: List[str], window: PipelineWindow
) -> Dict[str, List[str]]:
    """The entries as the model step finds them, or as they stay when it does not run."""
    # An error of ours in such a run holds the model step back, and would do so on
    # every ingestion.
    lost = {run.name for run in window.lost_for_good}
    # One failure can stop these reads for the region, so what waits for the run that
    # failed comes last next time.
    unread = run_ids(window.unreadable)
    failed = next((run_id for run_id in asked if run_id in unread), None)
    return {
        urn: [] if lost.intersection(ids) else ids
        for urn, ids in sorted(entries.items(), key=lambda entry: failed in entry[1])
    }


def run_ids(names: Iterable[str]) -> Set[str]:
    return {name.rsplit("/", 1)[-1] for name in names}


def cover_steps(runs: Iterable[FlowRun]) -> Dict[str, List[FlowRun]]:
    """By flow URN, the first of `runs` that together show all its steps."""
    covering: Dict[str, List[FlowRun]] = {}
    shown: Set[str] = set()
    for run in runs:
        if run.flow_urn not in covering or not run.step_urns <= shown:
            covering.setdefault(run.flow_urn, []).append(run)
            shown |= run.step_urns
    return covering


@dataclass
class SeenPipelines:
    """What the runs of one project and region show of its pipelines."""

    by_flow: Dict[str, List[FlowRun]]
    # Whether every run was listed, so a pipeline not in here has no run there.
    every_run_listed: bool = False
    # Every run was listed, and not one has a compiled name: that proves nothing,
    # because the display names they fall back to can be edited.
    no_run_named: bool = False

    def add(self, runs: Iterable[FlowRun]) -> None:
        known = itertools.chain(*self.by_flow.values(), runs)
        self.by_flow = cover_steps(
            sorted(known, key=lambda run: run.create_millis, reverse=True)
        )

    @property
    def urns(self) -> Set[str]:
        steps = (run.step_urns for runs in self.by_flow.values() for run in runs)
        return set(self.by_flow).union(*steps)

    @property
    def run_names(self) -> Dict[str, List[str]]:
        return {flow: [run.name for run in runs] for flow, runs in self.by_flow.items()}


@dataclass(frozen=True, order=True)
class _NewestModelOutput:
    end_millis: int
    names_no_version: bool
    run_name: str


@dataclass
class _TaskLinks:
    input_datasets: Dict[str, None] = field(default_factory=dict)
    output_datasets: Dict[str, None] = field(default_factory=dict)
    upstream_jobs: Dict[str, None] = field(default_factory=dict)


class _PendingTaskLineage:
    """Task lineage links not yet sent, per task URN, in first-seen order.

    Each call of get_workunits makes its own, so phase-1 threads share none.
    """

    def __init__(self) -> None:
        self.tasks: Dict[str, _TaskLinks] = {}
        self.count = 0

    def add(self, task: PipelineTaskMetadata) -> None:
        links = self.tasks.setdefault(str(task.urn.urn()), _TaskLinks())
        self._add(links.input_datasets, task.input_dataset_urns or [])
        self._add(links.output_datasets, task.output_dataset_urns or [])
        self._add(links.upstream_jobs, (str(urn) for urn in task.upstreams or []))

    def _add(self, pending: Dict[str, None], urns: Iterable[str]) -> None:
        for urn in urns:
            if urn not in pending:
                pending[urn] = None
                self.count += 1

    def clear(self) -> None:
        self.tasks = {}
        self.count = 0


class VertexAIPipelineExtractor:
    def __init__(
        self,
        config: VertexAIConfig,
        client: types.ModuleType,
        urn_builder: VertexAIUrnBuilder,
        name_formatter: VertexAINameFormatter,
        url_builder: VertexAIExternalURLBuilder,
        uri_parser: VertexAIURIParser,
        get_project_id_fn: Callable[[], str],
        yield_common_aspects_fn: YieldCommonAspectsProtocol,
        model_usage_tracker: ModelUsageTracker,
        platform: str,
        report: VertexAISourceReport,
        get_scope_fn: Callable[[], Scope],
        stopped_scopes: StoppedScopes,
        carry_forward: CarryForward,
        caller: VertexCaller,
        state_handler: VertexAIStateHandler,
    ):
        self.config = config
        self.client = client
        self.urn_builder = urn_builder
        self.name_formatter = name_formatter
        self.url_builder = url_builder
        self.uri_parser = uri_parser
        self._get_project_id = get_project_id_fn
        self._yield_common_aspects = yield_common_aspects_fn
        self.model_usage_tracker = model_usage_tracker
        self.platform = platform
        self.report = report
        self._get_scope = get_scope_fn
        self._stopped = stopped_scopes
        self._carry = carry_forward
        self._read_detail = DetailReader(report, stopped_scopes, get_scope_fn)
        self._caller = caller
        self._state_handler = state_handler
        # The window of the project and region read last.
        self.window: Optional[PipelineWindow] = None
        self._emitted_pipeline_urns: Set[str] = set()
        self._emitted_task_urns: Set[str] = set()
        # Per project, region and pipeline task, for the "Model output names no
        # version" entry: a fixed task is not reported for its older runs, and a
        # fix in one project does not hide another's.
        self._newest_model_outputs: Dict[str, _NewestModelOutput] = {}
        # Billing id of a run whose task details were read -> task id -> task run
        # URN. The training extractor's job records are joined to it once both
        # have been read.
        self.backing_job_parents: Dict[str, Dict[str, str]] = {}
        self._lineage_patch_numbers = itertools.count()

    def clear_backing_job_parents(self) -> None:
        self.backing_job_parents.clear()

    def _job_properties(self, detail: PipelineTaskDetail) -> Dict[str, str]:
        # A cache hit's detail copies the earlier run's jobs, which that run owns.
        if is_cache_hit(detail):
            return {}
        container = detail.executor_detail.container_detail
        # Without the job records, a record URN would name an entity never written.
        names_records = self.config.links_pipeline_backed_jobs
        properties: Dict[str, str] = {}
        if container.main_job:
            properties[TASK_RUN_MAIN_JOB] = container.main_job
            if names_records:
                properties[TASK_RUN_MAIN_JOB_RECORD] = self._job_record_urn(
                    container.main_job
                )
        if container.failed_main_jobs:
            properties[TASK_RUN_FAILED_JOBS] = TASK_RUN_JOB_SEPARATOR.join(
                container.failed_main_jobs
            )
            if names_records:
                properties[TASK_RUN_FAILED_JOB_RECORDS] = TASK_RUN_JOB_SEPARATOR.join(
                    self._job_record_urn(name) for name in container.failed_main_jobs
                )
        return properties

    def _job_record_urn(self, job_resource_name: str) -> str:
        return self.urn_builder.make_training_job_urn(
            job_resource_name.rsplit("/", 1)[-1]
        )

    @staticmethod
    def _pipeline_spec(pipeline: PipelineJob) -> Mapping[str, object]:
        resource = pipeline.gca_resource
        if isinstance(resource, PipelineJobType):
            # An absent Struct reads as None.
            return resource.pipeline_spec or {}
        return {}

    def _compiled_name(self, pipeline: PipelineJob) -> Optional[str]:
        pipeline_info = self._pipeline_spec(pipeline).get("pipelineInfo")
        name = pipeline_info.get("name") if isinstance(pipeline_info, Mapping) else None
        return name if isinstance(name, str) and name else None

    def _get_stable_pipeline_id(self, pipeline: PipelineJob) -> str:
        """
        Prefer pipeline_spec.pipelineInfo.name (set at compile time, unaffected by
        display_name edits) over display_name. Falls back to display_name with the
        Kubeflow timestamp suffix stripped for non-Kubeflow pipelines (e.g. AutoML).
        """
        compiled_name = self._compiled_name(pipeline)
        if compiled_name:
            return compiled_name

        name = pipeline.display_name or pipeline.name
        return KUBEFLOW_TIMESTAMP_SUFFIX_PATTERN.sub("", name)

    def _flow_urn(self, pipeline: PipelineJob) -> DataFlowUrn:
        return DataFlowUrn.create_from_ids(
            orchestrator=self.platform,
            env=self.config.env,
            flow_id=self._get_stable_pipeline_id(pipeline),
            platform_instance=self.config.platform_instance,
        )

    @staticmethod
    def _step_urn(flow_urn: DataFlowUrn, path: str) -> DataJobUrn:
        return DataJobUrn.create_from_ids(data_flow_urn=flow_urn.urn(), job_id=path)

    def _flow_run(self, run: PipelineJob) -> Optional[FlowRun]:
        """None when the pipeline has no URN. A run whose steps cannot be read keeps
        its whole pipeline as stored."""
        try:
            flow_urn = self._flow_urn(run)
        except Exception:
            self._keep_pipeline(run)
            return None
        try:
            steps = [
                str(self._step_urn(flow_urn, path).urn())
                for path in build_step_tree(self._pipeline_spec(run))
            ]
        except Exception:
            self._keep_pipeline(run)
            steps = []
        return FlowRun(
            name=run.resource_name,
            create_millis=_first_set_millis(run.create_time) or 0,
            flow_urn=str(flow_urn.urn()),
            step_urns=frozenset(steps),
        )

    def seen_pipelines(
        self, listed: Optional[List[ListedRun]], read: Iterable[FlowRun] = ()
    ) -> SeenPipelines:
        """`listed`: every run of the project and region, or None when only the runs
        in `read` are known."""
        no_run_named = bool(listed) and not any(
            map(self._compiled_name, self._unpacked(listed))
        )
        flow_runs = map(self._flow_run, self._unpacked(listed))
        seen = SeenPipelines(
            by_flow=cover_steps(run for run in flow_runs if run is not None),
            every_run_listed=listed is not None and not no_run_named,
            no_run_named=no_run_named,
        )
        seen.add(read)
        return seen

    def _unpacked(self, listed: Optional[List[ListedRun]]) -> Iterator[PipelineJob]:
        """One at a time: a project can list many thousands of runs."""
        for run in listed or []:
            yield unpack_run(self.client.PipelineJob, run.packed)

    def list_pipelines(self) -> SeenPipelines:
        return self.seen_pipelines(self._list_runs(None))

    def find_run(self, name: str) -> Optional[FlowRun]:
        """What a saved run shows, or None when it cannot be read or is gone."""
        run = self.read_run_by_name(PipelineWindow(start_millis=None), name)
        return self._flow_run(run) if run is not None else None

    def _read_pipeline_task_details(
        self, pipeline: PipelineJob
    ) -> DetailResult[List[PipelineTaskDetail]]:
        # No job_detail in the listing: fetch the job here, not via task_details.
        def read() -> List[PipelineTaskDetail]:
            job = call_vertex(
                pipeline.api_client.get_pipeline_job,
                self._caller,
                kind=DetailCalls.PIPELINE_LOOKUP,
                name=pipeline.resource_name,
            )
            # The SDK's task_details did this sync: a run that finished after it was
            # listed is then written with its final state and times.
            pipeline._gca_resource = job
            return list(job.job_detail.task_details)

        return self._read_detail(DetailCalls.PIPELINE_LOOKUP, read, item=pipeline.name)

    def _keep_pipeline(self, pipeline: PipelineJob) -> None:
        try:
            flow_urn = str(self._flow_urn(pipeline))
            container_urn = self._get_pipeline_container(
                self._get_stable_pipeline_id(pipeline)
            ).as_urn()
        except Exception as e:
            # Without a stable id the job's flow and folder have no URN, so every
            # earlier pipeline is kept, as for a lost pipelines read.
            logger.warning(
                f"Cannot compute the stable id of pipeline {pipeline.name}",
                exc_info=True,
            )
            lost = replace(
                self._get_scope(), kind=DetailCalls.PIPELINE_BUILD, item=pipeline.name
            )
            self._carry.keep_all_flows(lost, cause=e)
            self._carry.keep_all_containers(lost, cause=e, experiments=False)
            return
        self._carry.keep_flow(flow_urn)
        self._carry.keep_urn(container_urn)

    def _get_pipeline_container(self, pipeline_name: str) -> PipelineContainerKey:
        return PipelineContainerKey(
            project_id=self._get_project_id(),
            platform=self.platform,
            instance=self.config.platform_instance,
            env=self.config.env,
            pipeline_name=pipeline_name,
        )

    def _gen_pipeline_container(
        self, pipeline_name: str, container_key: PipelineContainerKey
    ) -> Iterable[MetadataWorkUnit]:
        yield from gen_resource_subfolder_container(
            project_id=self._get_project_id(),
            platform=self.platform,
            platform_instance=self.config.platform_instance,
            env=self.config.env,
            resource_category=ResourceCategory.PIPELINES,
            container_key=container_key,
            name=pipeline_name,
            sub_types=[MLAssetSubTypes.FOLDER],
        )

    def _list_runs(self, filter_str: Optional[str]) -> List[ListedRun]:
        """Each listed run once, the one that changed last first."""
        runs: Dict[str, ListedRun] = {}
        # Most runs are of the same few pipelines.
        specs: Dict[bytes, bytes] = {}
        for run in rate_limited_gapic_iter(
            self.client.PipelineJob,
            self._caller,
            kind=ResourceReads.PIPELINES,
            # A create time never changes, so a run that changes while pages are
            # read keeps its place and is not skipped.
            order_by=ORDER_BY_CREATE_TIME_DESC,
            filter_str=filter_str,
        ):
            known = runs.get(run.resource_name)
            if known is not None and _changed_millis(run) <= known.changed_millis:
                continue
            try:
                pipeline_id = self._get_stable_pipeline_id(run)
            except Exception:
                # Reported when the run is read, as a pipeline of its own.
                pipeline_id = run.resource_name
            runs[run.resource_name] = ListedRun(
                resource_name=run.resource_name,
                changed_millis=_changed_millis(run),
                create_millis=_first_set_millis(run.create_time) or 0,
                in_flight=in_flight(run),
                pipeline_id=pipeline_id,
                packed=pack_run(run, specs),
            )
        return sorted(runs.values(), key=lambda run: run.changed_millis, reverse=True)

    def _read_window(self) -> PipelineWindow:
        """Lists the runs of the project and region: those changed since the saved
        time, or all of them when none is saved."""
        scope = self._get_scope()
        project_id, region = scope.project, scope.region or ""
        reads_all = not self._state_handler.skips_unchanged()
        window = PipelineWindow(
            start_millis=None,
            reads_all=reads_all,
            requested_millis=get_sys_time(),
        )
        filter_str = None
        if self._state_handler.saves_progress():
            window.prior = self._state_handler.pair_prior(project_id, region)
            saved = window.prior.pipeline_time_millis if window.prior else None
            if saved is None:
                window.start_millis = self._state_handler.first_window_start(
                    project_id, region, window.requested_millis
                )
            else:
                start = ts_millis_to_datetime(saved) - WINDOW_OVERLAP
                window.start_millis = datetime_to_ts_millis(start)
                if window.start_millis > 0 and not window.reads_all:
                    filter_str = time_filter(UPDATE_TIME_FIELD, start)
        window.listed = self._list_runs(filter_str)
        if filter_str is None:
            window.full_list = window.listed
        if window.listed:
            window.listed_max_millis = window.listed[0].changed_millis or None
        return window

    def _choose_runs(self, window: PipelineWindow) -> List[Tuple[ListedRun, bool]]:
        """The listed runs to read, each with whether it writes its pipeline. Those
        that do come first, the last changed one of all, so of each pipeline the
        last changed run that can be read writes it."""
        listed = window.listed
        if window.reads_all or window.full_list is None:
            return [(run, True) for run in listed]
        newest: Dict[str, ListedRun] = {}
        for run in listed:
            newest.setdefault(run.pipeline_id, run)
        writers = {run.resource_name for run in listed if window.covers(run)}
        writers.update(run.resource_name for run in newest.values())
        return [
            *((run, True) for run in listed if run.resource_name in writers),
            *(
                (run, False)
                for run in listed
                if run.resource_name not in writers and run.in_flight
            ),
        ]

    def read_run_by_name(
        self,
        window: PipelineWindow,
        name: str,
        kind: str = DetailCalls.PIPELINE_LOOKUP,
    ) -> Optional[PipelineJob]:
        def read() -> Optional[PipelineJob]:
            try:
                return get_by_name(
                    self.client.PipelineJob,
                    self._caller,
                    kind=kind,
                    name=name,
                )
            except NotFound:
                window.not_found.add(name)
                return None

        run = self._read_detail(kind, read, item=name.rsplit("/", 1)[-1]).value
        if run is None and name not in window.not_found:
            window.unreadable.add(name)
        return run

    def get_workunits(self) -> Iterable[MetadataWorkUnit]:
        logger.info("Fetching PipelineJobs from Vertex AI")

        self.window = None
        window = self.window = self._read_window()
        chosen = self._choose_runs(window)

        pending = _PendingTaskLineage()
        specs: Dict[bytes, bytes] = {}
        try:
            for job_count, (listed, writes_pipeline) in enumerate(chosen, start=1):
                log_progress(job_count, None, "PipelineJobs")
                pipeline = unpack_run(self.client.PipelineJob, listed.packed)
                logger.debug(f"Fetching pipeline ({pipeline.name})")
                details = self._read_pipeline_task_details(pipeline)
                if window.full_list is None:
                    self._note_flow_run(window, pipeline)
                elif details.value is not None:
                    listed.packed = pack_run(pipeline, specs)
                yield from self._gen_run_workunits(
                    window,
                    pipeline,
                    details,
                    pending,
                    writes_pipeline=writes_pipeline,
                    labels=listed.packed.labels if details.value is None else None,
                )
            read = {run.resource_name for run, _ in chosen}
            yield from self._gen_saved_in_flight_runs(window, read, pending)
            if self.config.include_models and not window.reads_all:
                yield from self._gen_rechecked_runs(window, read, pending)
        except Exception:
            # Runs read before the failure keep their lineage.
            yield from self._gen_task_lineage(pending)
            raise
        yield from self._gen_task_lineage(pending)

    def _gen_saved_in_flight_runs(
        self,
        window: PipelineWindow,
        read: Set[str],
        pending: _PendingTaskLineage,
    ) -> Iterable[MetadataWorkUnit]:
        """Reads by name, until they end, the runs the last ingestion left in flight."""
        saved = window.prior.runs_in_flight if window.prior else {}
        for name, billing_id in saved.items():
            if name in read:
                continue
            if window.reads_all:
                # Left to the first ingestion that skips unchanged runs.
                window.in_flight[name] = billing_id
                continue
            run = self.read_run_by_name(window, name)
            if run is not None:
                yield from self._gen_run_read_by_name(window, run, pending)
            elif name in window.unreadable:
                window.in_flight[name] = billing_id

    def _gen_rechecked_runs(
        self, window: PipelineWindow, read: Set[str], pending: _PendingTaskLineage
    ) -> Iterable[MetadataWorkUnit]:
        """Reads by name the runs whose steps may have made a model version, so that the
        model step can compare them."""
        entries = window.prior.rechecks if window.prior else None
        if not entries:
            return
        scope = self._get_scope()
        asked = run_ids(
            itertools.chain(read, window.read, window.not_found, window.unreadable)
        )
        ids = [
            run_id
            for run_id in dict.fromkeys(itertools.chain(*entries.values()))
            if run_id not in asked
        ]
        window.rechecked.update(ids)
        try:
            for run_id in ids:
                run = self.read_run_by_name(
                    window,
                    f"projects/{scope.project}/locations/{scope.region}/pipelineJobs/{run_id}",
                    kind=DetailCalls.PIPELINE_RECHECK,
                )
                if run is None:
                    continue
                try:
                    yield from self._gen_run_read_by_name(window, run, pending)
                except Exception:
                    window.lost_for_good.append(ReadRun.of(run))
                    raise
        finally:
            saved = self._state_handler.pair_running(scope.project, scope.region or "")
            saved.rechecks = _rechecks_after_read(entries, ids, window)

    def _gen_run_read_by_name(
        self, window: PipelineWindow, run: PipelineJob, pending: _PendingTaskLineage
    ) -> Iterable[MetadataWorkUnit]:
        self._note_flow_run(window, run)
        details = list(run.gca_resource.job_detail.task_details)
        yield from self._gen_run_workunits(
            window,
            run,
            DetailResult(value=details, keep_previous=False),
            pending,
            writes_pipeline=False,
        )

    def _note_flow_run(self, window: PipelineWindow, run: PipelineJob) -> None:
        flow_run = self._flow_run(run)
        if flow_run is not None:
            window.flow_runs.append(flow_run)

    def _gen_run_workunits(
        self,
        window: PipelineWindow,
        pipeline: PipelineJob,
        details: DetailResult[List[PipelineTaskDetail]],
        pending: _PendingTaskLineage,
        *,
        writes_pipeline: bool,
        labels: Optional[Dict[str, str]] = None,
    ) -> Iterable[MetadataWorkUnit]:
        run = ReadRun.of(pipeline)
        if in_flight(pipeline):
            window.in_flight[pipeline.resource_name] = run.billing_id
        if details.keep_previous:
            window.hold(run)
            self._keep_pipeline(pipeline)
            return
        pipeline_meta = self._read_detail(
            DetailCalls.PIPELINE_BUILD,
            partial(self._get_pipeline_metadata, pipeline, details.value or []),
            item=pipeline.name,
        ).value
        lookup_lost = details.value is None
        if not lookup_lost:
            window.read[pipeline.resource_name] = run
        if (lookup_lost or pipeline_meta is None) and not in_flight(pipeline):
            window.lost_for_good.append(run)
        if pipeline_meta is None:
            self._keep_pipeline(pipeline)
            return
        if labels is not None:
            pipeline_meta.labels = labels
        yield from self._get_pipeline_workunits(
            pipeline,
            pipeline_meta,
            pending,
            lookup_lost=lookup_lost,
            writes_pipeline=writes_pipeline,
        )
        if pending.count >= LINEAGE_FLUSH_PENDING_LINKS:
            yield from self._gen_task_lineage(pending)

    def _leaves_as_stored(self, urn: str) -> bool:
        """Whether DataHub has an entity that a run which is not the last changed
        one of its pipeline must not overwrite. Such an entity is kept."""
        assert self.window is not None
        stateful = self.config.stateful_ingestion
        # With stale removal off, its last state is no longer kept up to date.
        stored = (
            self._carry.last_urns()
            if stateful is not None and stateful.remove_stale_metadata
            else None
        )
        prior = self.window.prior
        written_before = prior is not None and prior.pipeline_time_millis is not None
        if not (written_before if stored is None else urn in stored):
            return False
        self._carry.keep_urn(urn)
        return True

    def report_model_outputs_without_version(self) -> None:
        for task, newest in self._newest_model_outputs.items():
            if newest.names_no_version:
                self.report.report_pipeline_tasks_model_output_without_version()
                self.report.info(
                    title=MODEL_OUTPUT_NO_VERSION_TITLE,
                    message=MODEL_OUTPUT_NO_VERSION,
                    context=f"{task}, newest pipeline run with a model output={newest.run_name}",
                    log=False,
                )

    def _note_model_outputs(self, pipeline: PipelineMetadata) -> None:
        if not self.config.include_models or (
            # Noted when it was first read; a later run may have corrected the step.
            self.window is not None and pipeline.name in self.window.rechecked
        ):
            return
        # A loop runs a step several times in one pipeline run: judge them together.
        ends: Dict[str, int] = {}
        outputs: Dict[str, List[ModelRef]] = {}
        for task_run in pipeline.task_runs:
            end_millis = _first_set_millis(task_run.run.detail.end_time)
            models = [
                held.ref.model
                for held in task_run.artifacts.refs
                if held.role == RefRole.OUTPUT and held.ref.model is not None
            ]
            if end_millis is not None and models:
                path = task_run.run.step.path
                ends[path] = max(end_millis, ends.get(path, end_millis))
                outputs.setdefault(path, []).extend(models)
        for path, models in outputs.items():
            task = f"{self._get_scope().context()}, task={pipeline.urn.flow_id}/{path}"
            found = _NewestModelOutput(
                end_millis=ends[path],
                names_no_version=any(model.version_id is None for model in models),
                run_name=pipeline.name,
            )
            newest = self._newest_model_outputs.get(task)
            if newest is None or found > newest:
                self._newest_model_outputs[task] = found

    def _get_pipeline_workunits(
        self,
        pipeline_job: PipelineJob,
        pipeline_meta: PipelineMetadata,
        pending: _PendingTaskLineage,
        *,
        lookup_lost: bool,
        writes_pipeline: bool,
    ) -> Iterable[MetadataWorkUnit]:
        """
        Emit stable DataFlow/DataJob entities only once,
        create DataProcessInstances for each run, and hold its lineage in `pending`.
        A run that does not write its pipeline adds only what DataHub does not have.
        """
        dataflow_urn = pipeline_meta.urn
        pipeline_urn_str = str(dataflow_urn.urn())
        stable_pipeline_id = self._get_stable_pipeline_id(pipeline_job)
        pipeline_container_key = self._get_pipeline_container(stable_pipeline_id)

        if pipeline_urn_str not in self._emitted_pipeline_urns:
            logger.debug(
                f"Emitting stable DataFlow for pipeline: {pipeline_job.display_name or pipeline_job.name}"
            )
            if writes_pipeline or not self._leaves_as_stored(
                pipeline_container_key.as_urn()
            ):
                yield from self._gen_pipeline_container(
                    stable_pipeline_id, pipeline_container_key
                )
            if writes_pipeline or not self._leaves_as_stored(pipeline_urn_str):
                yield from self._get_pipeline_mcps(
                    pipeline_meta, pipeline_container_key
                )
                self._emitted_pipeline_urns.add(pipeline_urn_str)
        else:
            logger.debug(
                f"Skipping DataFlow (already emitted): {pipeline_job.display_name or pipeline_job.name}"
            )

        # Listed message, not the start_time and end_time properties, which fetch.
        resource = pipeline_job.gca_resource
        run_created = _first_set_millis(
            pipeline_job.create_time, resource.start_time, resource.end_time
        )
        if run_created is None:
            self.report.report_run_skipped_without_time()
        else:
            yield from self._gen_pipeline_run_instance(
                pipeline_job, pipeline_meta, run_created
            )

        billing_id = (pipeline_meta.labels or {}).get(PIPELINE_BILLING_LABEL)
        # A run whose steps were not read cannot be a fallback producer.
        if billing_id and run_created is not None and not lookup_lost:
            self.model_usage_tracker.record_pipeline_run(
                PipelineRunRecord(
                    run_urn=self._pipeline_run_urn(pipeline_job.name),
                    billing_id=billing_id,
                )
            )

        tasks_by_path = {task.path: task for task in pipeline_meta.tasks}
        for task in pipeline_meta.tasks:
            task_urn_str = str(task.urn.urn())

            if task_urn_str not in self._emitted_task_urns:
                if not writes_pipeline and self._leaves_as_stored(task_urn_str):
                    continue
                logger.debug(f"Emitting stable DataJob for task: {task.path}")
                yield from self._gen_pipeline_task_datajob(
                    task, dataflow_urn, pipeline_container_key, tasks_by_path
                )
                self._emitted_task_urns.add(task_urn_str)
                if task.parent_path is not None:
                    self.report.report_pipeline_nested_step_written()
            else:
                logger.debug(f"Skipping DataJob (already emitted): {task.path}")

        # Held even when no task qualifies, so a job of this run counts as task
        # not found rather than run not read.
        run_parents = (
            self.backing_job_parents.setdefault(billing_id, {})
            if billing_id and self.config.links_pipeline_backed_jobs and not lookup_lost
            else None
        )
        self._note_model_outputs(pipeline_meta)
        for task_run in pipeline_meta.task_runs:
            yield from self._gen_pipeline_task_run_instance(
                task_run,
                pipeline_meta,
                tasks_by_path,
                has_pipeline_run_record=run_created is not None,
                run_parents=run_parents,
            )

        # A run whose details were lost must not write the links the spec implies.
        if not lookup_lost:
            for task in pipeline_meta.tasks:
                pending.add(task)

    def _gen_pipeline_run_instance(
        self,
        pipeline_job: PipelineJob,
        pipeline_meta: PipelineMetadata,
        created_millis: int,
    ) -> Iterable[MetadataWorkUnit]:
        dpi_urn = self._pipeline_run_urn(pipeline_job.name)

        resource = pipeline_job.gca_resource

        yield MetadataChangeProposalWrapper(
            entityUrn=dpi_urn,
            aspect=DataProcessInstancePropertiesClass(
                name=pipeline_job.display_name or pipeline_job.name,
                created=AuditStampClass(
                    time=created_millis,
                    actor=get_actor_from_labels(pipeline_meta.labels) or UNKNOWN_USER,
                ),
                externalUrl=self.url_builder.make_pipeline_url(pipeline_job.name),
                customProperties={
                    "resource_name": pipeline_job.resource_name,
                    "region": pipeline_meta.region or "",
                },
            ),
        ).as_workunit()

        yield from self._yield_common_aspects(
            entity_urn=dpi_urn,
            subtype=MLAssetSubTypes.VERTEX_PIPELINE_RUN,
            include_container=False,
        )

        yield MetadataChangeProposalWrapper(
            entityUrn=dpi_urn,
            aspect=DataProcessInstanceRelationshipsClass(
                upstreamInstances=[],
                parentTemplate=str(pipeline_meta.urn.urn()),
            ),
        ).as_workunit()

        yield from self._gen_run_events(
            dpi_urn,
            start_time=resource.start_time,
            end_time=resource.end_time,
            outcome=pipeline_run_outcome(resource.state),
        )

    @staticmethod
    def _gen_run_events(
        dpi_urn: str,
        *,
        start_time: Optional[datetime],
        end_time: Optional[datetime],
        outcome: Optional[RunOutcome],
        attempt: Optional[int] = None,
    ) -> Iterable[MetadataWorkUnit]:
        start_millis = _first_set_millis(start_time)
        end_millis = _first_set_millis(end_time)
        # An end time without an outcome is a state we cannot map, so no result.
        writes_end = outcome is not None and end_millis is not None
        # GMS stores run events by timestamp and URN, so an end event at the same
        # time would overwrite the start event.
        start_is_end = writes_end and start_millis == end_millis
        if start_millis is not None and not start_is_end:
            yield MetadataChangeProposalWrapper(
                entityUrn=dpi_urn,
                aspect=DataProcessInstanceRunEventClass(
                    status=DataProcessRunStatusClass.STARTED,
                    timestampMillis=start_millis,
                ),
            ).as_workunit()
        if outcome is None or end_millis is None:
            return
        yield MetadataChangeProposalWrapper(
            entityUrn=dpi_urn,
            aspect=DataProcessInstanceRunEventClass(
                status=DataProcessRunStatusClass.COMPLETE,
                timestampMillis=end_millis,
                result=DataProcessInstanceRunResultClass(
                    type=outcome.result, nativeResultType=outcome.native
                ),
                durationMillis=(
                    end_millis - start_millis if start_millis is not None else None
                ),
                attempt=attempt,
            ),
        ).as_workunit()

    def _gen_pipeline_task_datajob(
        self,
        task: PipelineTaskMetadata,
        dataflow_urn: DataFlowUrn,
        container_key: PipelineContainerKey,
        tasks_by_path: Mapping[str, PipelineTaskMetadata],
    ) -> Iterable[MetadataWorkUnit]:
        datajob = DataJob(
            name=task.path,
            display_name=task.shown_name,
            flow_urn=str(dataflow_urn),
            platform_instance=self.config.platform_instance,
        )

        datajob._set_container(container_key)
        self._append_container_step_browse_path(datajob, task, tasks_by_path)

        yield from browse_path_first(datajob)

        # The SDK DataJob writes the container and platform instance.
        yield from self._yield_common_aspects(
            entity_urn=datajob.urn.urn(),
            subtype=MLAssetSubTypes.VERTEX_PIPELINE_TASK,
            include_container=False,
            include_platform=False,
        )

        yield MetadataChangeProposalWrapper(
            entityUrn=datajob.urn.urn(),
            aspect=StatusClass(removed=False),
        ).as_workunit()

    @staticmethod
    def _step_browse_entries(
        task: PipelineTaskMetadata, tasks_by_path: Mapping[str, PipelineTaskMetadata]
    ) -> List[BrowsePathEntryClass]:
        """Ancestor container steps of `task`, outermost first."""
        ancestors: List[PipelineTaskMetadata] = []
        parent_path = task.parent_path
        while parent_path is not None:
            parent = tasks_by_path[parent_path]
            ancestors.append(parent)
            parent_path = parent.parent_path
        return [
            BrowsePathEntryClass(id=str(a.urn.urn()), urn=str(a.urn.urn()))
            for a in reversed(ancestors)
        ]

    def _append_container_step_browse_path(
        self,
        datajob: DataJob,
        task: PipelineTaskMetadata,
        tasks_by_path: Mapping[str, PipelineTaskMetadata],
    ) -> None:
        entries = self._step_browse_entries(task, tasks_by_path)
        if not entries:
            return
        browse_paths = datajob._get_aspect(BrowsePathsV2Class)
        assert browse_paths is not None
        # Must run after _set_container, which replaces the whole path.
        datajob._set_aspect(BrowsePathsV2Class(path=[*browse_paths.path, *entries]))

    def _pipeline_run_urn(self, pipeline_name: str) -> str:
        return builder.make_data_process_instance_urn(
            self.name_formatter.format_pipeline_run_id(pipeline_name)
        )

    def _task_run_urn(self, pipeline_name: str, run_path: str) -> str:
        return builder.make_data_process_instance_urn(
            self.name_formatter.format_pipeline_task_run_id(
                entity_id=f"{pipeline_name}_{run_path}"
            )
        )

    def _count_unusable_refs(self, refs: List[TaskRunRef]) -> None:
        # Counted here, not when the artifacts are read: a pipeline kept after an
        # error never gets here.
        for held in refs:
            if held.ref.kind == ArtifactRefKind.NOT_A_MODEL:
                self.report.report_artifact_refs_not_a_model()
            elif held.ref.kind == ArtifactRefKind.UNPARSEABLE:
                self.report.report_artifact_refs_unparseable()

    def _gen_pipeline_task_run_instance(
        self,
        task_run: PipelineTaskRunMetadata,
        pipeline: PipelineMetadata,
        tasks_by_path: Mapping[str, PipelineTaskMetadata],
        has_pipeline_run_record: bool,
        run_parents: Optional[Dict[str, str]],
    ) -> Iterable[MetadataWorkUnit]:
        run = task_run.run
        detail = run.detail
        create_millis = _first_set_millis(
            detail.create_time, detail.start_time, detail.end_time
        )
        # Unreachable while is_started requires start_time.
        if create_millis is None:
            self.report.report_run_skipped_without_time()
            return
        dpi_urn = self._task_run_urn(pipeline.name, run.run_path)
        self._count_unusable_refs(task_run.artifacts.refs)
        parent_instance: Optional[str]
        if run.parent_run_path is not None:
            parent_instance = self._task_run_urn(pipeline.name, run.parent_run_path)
        elif has_pipeline_run_record:
            parent_instance = self._pipeline_run_urn(pipeline.name)
        else:
            parent_instance = None
        job_properties = self._job_properties(detail)

        yield MetadataChangeProposalWrapper(
            entityUrn=dpi_urn,
            aspect=DataProcessInstancePropertiesClass(
                name=run.step.shown_name,
                created=AuditStampClass(
                    time=create_millis,
                    actor=get_actor_from_labels(pipeline.labels)
                    or builder.UNKNOWN_USER,
                ),
                externalUrl=self.url_builder.make_pipeline_url(pipeline.name),
                customProperties=job_properties,
            ),
        ).as_workunit()

        if run_parents is not None and job_properties:
            run_parents[str(detail.task_id)] = dpi_urn

        yield from self._yield_common_aspects(
            entity_urn=dpi_urn,
            subtype=MLAssetSubTypes.VERTEX_PIPELINE_TASK_RUN,
            include_container=False,
        )

        yield MetadataChangeProposalWrapper(
            entityUrn=dpi_urn,
            aspect=DataProcessInstanceRelationshipsClass(
                upstreamInstances=[
                    self._task_run_urn(pipeline.name, upstream_run_path)
                    for upstream_run_path in run.upstream_run_paths
                ],
                parentTemplate=str(tasks_by_path[run.step.path].urn.urn()),
                parentInstance=parent_instance,
            ),
        ).as_workunit()

        yield from self._gen_run_events(
            dpi_urn,
            start_time=detail.start_time,
            end_time=detail.end_time,
            outcome=task_run_outcome(detail),
            # Vertex copies the earlier run's failed jobs into a cached detail.
            attempt=(
                1
                if is_cache_hit(detail)
                else len(detail.executor_detail.container_detail.failed_main_jobs) + 1
            ),
        )

        if any(
            ref.ref.kind in (ArtifactRefKind.MODEL, ArtifactRefKind.VERTEX_DATASET)
            for ref in task_run.artifacts.refs
        ):
            # Its edges name model versions and Vertex datasets, so they are written
            # once the model step has written those.
            tracker = self.model_usage_tracker
            is_new = tracker.hold(
                HeldTaskRun(
                    run_urn=dpi_urn,
                    pipeline_run_urn=self._pipeline_run_urn(pipeline.name),
                    start_millis=_first_set_millis(detail.start_time),
                    end_millis=_first_set_millis(detail.end_time),
                    input_dataset_urns=tuple(task_run.artifacts.input_dataset_urns),
                    output_dataset_urns=tuple(task_run.artifacts.output_dataset_urns),
                    refs=tuple(task_run.artifacts.refs),
                ),
                pipeline.resource_name,
            )
            self.report.report_model_links_task_run_held(
                is_new, tracker.scope.held.count
            )
            return

        yield from gen_edge_aspects(
            dpi_urn,
            set(task_run.artifacts.input_dataset_urns),
            set(task_run.artifacts.output_dataset_urns),
            write_empty=False,
        )

    def gen_held_task_run_aspects(
        self, scope: ScopeLinks, write: bool, datasets_lost_for_now: bool
    ) -> Iterable[MetadataWorkUnit]:
        """Writes each held run's input and output aspects. With `write` off, or for a
        run that `_keeps_stored_aspects`, it is skipped and its references count as not written."""
        for run in scope.held.runs():
            skipped = not write or self._keeps_stored_aspects(
                scope, run, datasets_lost_for_now
            )
            input_urns = set(run.input_dataset_urns)
            output_urns = set(run.output_dataset_urns)
            facts: Dict[str, str] = {}
            for held in run.refs:
                edges = input_urns if held.role == RefRole.INPUT else output_urns
                if held.ref.kind == ArtifactRefKind.MODEL:
                    assert held.ref.model is not None
                    if (
                        not skipped
                        and held.ref.model.model_id in scope.lost_model_ids
                        and self.model_usage_tracker.in_scope(held.ref.model)
                    ):
                        self.report.report_model_refs_version_list_lost()
                        continue
                    if skipped:
                        self.report.report_model_refs_not_written_this_run()
                        continue
                    self._link_model_ref(
                        scope, run, held, held.ref.model, input_urns, output_urns, facts
                    )
                elif held.ref.kind == ArtifactRefKind.VERTEX_DATASET:
                    dataset = held.ref.dataset
                    assert dataset is not None
                    if (
                        skipped
                        or not self.model_usage_tracker.in_scope(dataset)
                        or dataset.dataset_id not in scope.written_dataset_ids
                    ):
                        self.report.report_vertex_dataset_refs_not_written_this_run()
                    else:
                        self.report.report_vertex_dataset_refs_linked()
                        edges.add(self.urn_builder.make_dataset_urn(dataset.dataset_id))
            if skipped:
                self.report.report_external_dataset_refs_not_written_this_run(
                    len(input_urns) + len(output_urns)
                )
            else:
                # Written even when empty, so a stored edge to a version this run no
                # longer links is replaced.
                yield from gen_edge_aspects(
                    run.run_urn, input_urns, output_urns, write_empty=True
                )
                record = scope.held.properties_of(run.run_urn)
                if facts and record is not None:
                    yield self._execution_facts_workunit(run.run_urn, record, facts)
            scope.joined_runs += 1

        # A model kept for now has versions not read, so a labelled run may still have
        # produced one of them; its stored output stays as it is. A model lost for good
        # does not hold it back.
        if write and not (scope.kept_model_ids - scope.lost_model_ids):
            yield from self._gen_pipeline_run_producer_edges(scope)

    def _keeps_stored_aspects(
        self, scope: ScopeLinks, run: HeldTaskRun, datasets_lost_for_now: bool
    ) -> bool:
        tracker = self.model_usage_tracker
        for held in run.refs:
            model = held.ref.model
            if (
                model is not None
                and model.model_id in scope.kept_model_ids
                and model.model_id not in scope.lost_model_ids
                and tracker.in_scope(model)
            ):
                return True
            dataset = held.ref.dataset
            if (
                dataset is not None
                and tracker.in_scope(dataset)
                and dataset.dataset_id not in scope.written_dataset_ids
                and (
                    dataset.dataset_id in scope.kept_dataset_ids
                    or datasets_lost_for_now
                )
            ):
                return True
        return False

    def _link_model_ref(
        self,
        scope: ScopeLinks,
        run: HeldTaskRun,
        held: TaskRunRef,
        model: ModelRef,
        input_urns: Set[str],
        output_urns: Set[str],
        facts: Dict[str, str],
    ) -> None:
        """Adds the version a model reference names to the side of the run it links
        on, if it links at all. Counts the outcome either way."""
        if run.execution and held.role == RefRole.OUTPUT:
            self._link_execution_output(run, model, output_urns, facts)
            return
        tracker = self.model_usage_tracker
        # An untyped output is the step's own only when the version's creation time
        # says so.
        untyped_output = held.role == RefRole.OUTPUT and not held.typed_model_output
        version = tracker.resolve_model_ref(model)
        if version is None:
            # An alias or `default` that no written version holds, on a model this
            # ingestion did write; any other miss is a model it did not write.
            if (
                tracker.in_scope(model)
                and model.version_id is None
                and model.model_id in scope.written_model_ids
            ):
                if untyped_output:
                    self.report.report_model_refs_untyped_output_unresolved()
                else:
                    self.report.report_model_refs_alias_not_held()
            else:
                self.report.report_model_refs_not_written_this_run()
            return
        if (
            held.role == RefRole.OUTPUT
            and scope.producers.get(version.urn) == run.run_urn
        ):
            self.report.report_model_links_producer_task_run()
            output_urns.add(version.urn)
            return
        made_before_step = (
            version.create_millis is not None
            and run.start_millis is not None
            and version.create_millis < run.start_millis
        )
        if untyped_output and not made_before_step:
            self.report.report_model_refs_untyped_output_unresolved()
            return
        # An alias moves, and Vertex AI keeps no history of where it pointed, so a
        # holder made after the step started is not known to be the version it used.
        if model.version_id is None and not made_before_step:
            self.report.report_model_refs_alias_newer_than_step()
            return
        # A typed output of a version not made before the step started may be the
        # step's own work, so it is not known to be a use.
        if held.role == RefRole.OUTPUT and not made_before_step:
            self.report.report_model_refs_typed_output_unresolved()
            return
        self.report.report_model_links_user()
        input_urns.add(version.urn)

    def _link_execution_output(
        self,
        run: HeldTaskRun,
        model: ModelRef,
        output_urns: Set[str],
        facts: Dict[str, str],
    ) -> None:
        """An experiment execution's output links only to the exact version it names,
        and never as that version's producer. The fact compares the version's create
        time with the execution's; it is left out when either is missing."""
        tracker = self.model_usage_tracker
        if model.version_id is None and tracker.in_scope(model):
            self.report.report_model_refs_experiment_output_unpinned()
            return
        version = tracker.resolve_model_ref(model)
        if version is None:
            self.report.report_model_refs_not_written_this_run()
            return
        self.report.report_model_links_experiment_output()
        output_urns.add(version.urn)
        if version.create_millis is None or run.start_millis is None:
            return
        key = EXECUTION_VERSION_FACT_KEY.format(
            model_id=version.model_id, version_id=version.version_id
        )
        facts[key] = (
            EXECUTION_VERSION_CREATED_BEFORE
            if version.create_millis < run.start_millis
            else EXECUTION_VERSION_CREATED_AT_OR_AFTER
        )

    @staticmethod
    def _execution_facts_workunit(
        run_urn: str, record: DataProcessInstancePropertiesClass, facts: Dict[str, str]
    ) -> MetadataWorkUnit:
        # A copy of the record phase 1 wrote, so nothing it holds is lost.
        properties = copy.deepcopy(record)
        properties.customProperties = {**properties.customProperties, **facts}
        return MetadataChangeProposalWrapper(
            entityUrn=run_urn, aspect=properties
        ).as_workunit()

    def _gen_pipeline_run_producer_edges(
        self, scope: ScopeLinks
    ) -> Iterable[MetadataWorkUnit]:
        # A run that a written version names by its label is written even when it
        # produces nothing this time, so an edge from an earlier ingestion is replaced.
        named_runs = (
            scope.pipeline_runs.get(version.billing_id or "")
            for version in scope.written_versions.values()
        )
        versions_by_run: Dict[str, Set[str]] = {
            record.run_urn: set() for record in named_runs if record is not None
        }
        for version_urn, producer_urn in scope.producers.items():
            if producer_urn in versions_by_run:
                versions_by_run[producer_urn].add(version_urn)
        for run_urn, version_urns in versions_by_run.items():
            yield output_edges_workunit(run_urn, version_urns)

    def _gen_task_lineage(
        self, pending: _PendingTaskLineage
    ) -> Iterable[MetadataWorkUnit]:
        """Send the pending links as add patches, whatever `incremental_lineage` says.

        A task keeps the links of all its runs, and a link stays after a pipeline
        stops using a table. A task with no links gets no patch.
        """
        patches_sent = 0
        links_sent = 0
        for task_urn, links in pending.tasks.items():
            adds: List[Tuple[Callable[[DataJobPatchBuilder, str], object], str]] = [
                *(
                    (DataJobPatchBuilder.add_input_dataset, urn)
                    for urn in links.input_datasets
                ),
                *(
                    (DataJobPatchBuilder.add_output_dataset, urn)
                    for urn in links.output_datasets
                ),
                *(
                    (DataJobPatchBuilder.add_input_datajob, urn)
                    for urn in links.upstream_jobs
                ),
            ]
            links_sent += len(adds)
            for start in range(0, len(adds), LINEAGE_MAX_LINKS_PER_PATCH):
                patch_builder = DataJobPatchBuilder(task_urn)
                for add, urn in adds[start : start + LINEAGE_MAX_LINKS_PER_PATCH]:
                    add(patch_builder, urn)
                for patch_mcp in patch_builder.build():
                    patches_sent += 1
                    yield MetadataWorkUnit(
                        id=f"{task_urn}-{patch_mcp.aspectName}-{next(self._lineage_patch_numbers)}",
                        mcp_raw=patch_mcp,
                        # Else a step left as stored gets a new, shorter browse path.
                        is_primary_source=task_urn in self._emitted_task_urns,
                    )
        pending.clear()
        self.report.report_pipeline_lineage_sent(patches=patches_sent, links=links_sent)

    def _collect_task_run_refs(
        self, task_detail: PipelineTaskDetail, step_kind: StepKind
    ) -> PipelineTaskArtifacts:
        """The input and output dataset URNs of a task run, and its Vertex AI references.

        A wrapper step collects no references: it passes on what its children use.
        Only artifacts are read, by URI or, when that is empty, by the resource name
        in their metadata: the `output:*` strings of an execution echo references and
        are no evidence of a model or dataset.
        """
        input_urns: List[str] = []
        output_urns: List[str] = []
        refs: List[TaskRunRef] = []
        for role, entries, urns in (
            (RefRole.INPUT, task_detail.inputs, input_urns),
            (RefRole.OUTPUT, task_detail.outputs, output_urns),
        ):
            for entry in entries.values():
                for artifact in entry.artifacts:
                    uri = artifact_uri(artifact)
                    if not uri:
                        continue
                    ref = self.uri_parser.parse_artifact_ref(uri)
                    if ref.kind == ArtifactRefKind.EXTERNAL:
                        urns.extend(self.uri_parser.dataset_urns_from_artifact_uri(uri))
                    elif step_kind != StepKind.WRAPPER:
                        # An importer uses the model or dataset it imports; it never makes one.
                        ref_role = (
                            RefRole.INPUT
                            if step_kind == StepKind.IMPORTER
                            and ref.kind
                            in (ArtifactRefKind.MODEL, ArtifactRefKind.VERTEX_DATASET)
                            else role
                        )
                        refs.append(
                            TaskRunRef(
                                ref=ref,
                                role=ref_role,
                                typed_model_output=(
                                    ref_role == RefRole.OUTPUT
                                    and artifact.schema_title
                                    == VERTEX_MODEL_SCHEMA_TITLE
                                ),
                            )
                        )
        return PipelineTaskArtifacts(
            input_dataset_urns=input_urns, output_dataset_urns=output_urns, refs=refs
        )

    @staticmethod
    def _step_kind(run: TaskRun, parent_paths: Set[str]) -> StepKind:
        schema_title = run.detail.execution.schema_title
        if run.step.path in parent_paths or schema_title == DAG_EXECUTION_SCHEMA_TITLE:
            return StepKind.WRAPPER
        if schema_title == IMPORTER_EXECUTION_SCHEMA_TITLE:
            return StepKind.IMPORTER
        return StepKind.LEAF

    def _read_task_runs(
        self,
        pipeline: PipelineJob,
        pipeline_urn: DataFlowUrn,
        tree: RunTree,
        steps: Mapping[str, PipelineStep],
    ) -> List[PipelineTaskRunMetadata]:
        parent_paths = {
            step.parent_path for step in steps.values() if step.parent_path is not None
        }
        task_runs: List[PipelineTaskRunMetadata] = []
        for run in tree.runs:
            logger.debug(
                f"reading task run ({run.run_path}) in pipeline ({pipeline.name})"
            )
            step_kind = self._step_kind(run, parent_paths)
            read_artifacts = self._read_detail(
                DetailCalls.PIPELINE_TASK_ARTIFACTS,
                partial(self._collect_task_run_refs, run.detail, step_kind),
                item=f"{pipeline_urn.flow_id}/{pipeline.name}/{run.run_path}",
            )
            if (
                read_artifacts.value is None
                and self.window is not None
                and pipeline.name in self.window.rechecked
            ):
                self.window.lost_for_good.append(ReadRun.of(pipeline))
            artifacts = read_artifacts.value or PipelineTaskArtifacts()
            task_runs.append(PipelineTaskRunMetadata(run=run, artifacts=artifacts))
        return task_runs

    def _report_details_without_run(
        self,
        pipeline: PipelineJob,
        *,
        title: str,
        message: str,
        count: Callable[[int], None],
        label: str,
        details: List[str],
    ) -> None:
        """Count `details` and write one warning naming a sample of them."""
        if not details:
            return
        count(len(details))
        self.report.warning(
            title=title,
            message=message,
            context=(
                f"pipeline={pipeline.name}, {label}={len(details)}, "
                f"sample={details[:UNMATCHED_SAMPLE_SIZE]}"
            ),
        )

    def _get_pipeline_tasks_metadata(
        self,
        pipeline_urn: DataFlowUrn,
        steps: Mapping[str, PipelineStep],
        task_runs: List[PipelineTaskRunMetadata],
    ) -> List[PipelineTaskMetadata]:
        runs_by_step: Dict[str, List[PipelineTaskRunMetadata]] = {}
        for task_run in task_runs:
            runs_by_step.setdefault(task_run.run.step.path, []).append(task_run)

        tasks: List[PipelineTaskMetadata] = list()
        for step in steps.values():
            step_runs = runs_by_step.get(step.path, [])
            tasks.append(
                PipelineTaskMetadata(
                    path=step.path,
                    shown_name=step.shown_name,
                    parent_path=step.parent_path,
                    urn=self._step_urn(pipeline_urn, step.path),
                    upstreams=[
                        self._step_urn(pipeline_urn, upstream_path)
                        for upstream_path in step.upstream_paths
                    ],
                    input_dataset_urns=list(
                        dict.fromkeys(
                            urn
                            for step_run in step_runs
                            for urn in step_run.artifacts.input_dataset_urns
                        )
                    ),
                    output_dataset_urns=list(
                        dict.fromkeys(
                            urn
                            for step_run in step_runs
                            for urn in step_run.artifacts.output_dataset_urns
                        )
                    ),
                )
            )
        return tasks

    def _get_pipeline_metadata(
        self, pipeline: PipelineJob, task_details: List[PipelineTaskDetail]
    ) -> PipelineMetadata:
        stable_id = self._get_stable_pipeline_id(pipeline)
        dataflow_urn = self._flow_urn(pipeline)
        steps = build_step_tree(self._pipeline_spec(pipeline))
        tree = build_run_tree(steps, task_details, run_name=pipeline.name)
        self.report.report_pipeline_loop_passes(tree.loop_passes)
        self.report.report_pipeline_task_runs_skipped_not_started(tree.not_started)
        self._report_details_without_run(
            pipeline,
            title=UNMATCHED_DETAILS_TITLE,
            message=UNMATCHED_DETAILS,
            count=self.report.report_pipeline_task_details_without_step,
            label="unmatched",
            details=tree.unmatched,
        )
        self._report_details_without_run(
            pipeline,
            title=EXTRA_ROOT_DETAILS_TITLE,
            message=EXTRA_ROOT_DETAILS,
            count=self.report.report_pipeline_task_details_extra_roots,
            label="extra",
            details=tree.extra_roots,
        )
        task_runs = self._read_task_runs(pipeline, dataflow_urn, tree, steps)
        tasks = self._get_pipeline_tasks_metadata(dataflow_urn, steps, task_runs)

        pipeline_meta = PipelineMetadata(
            name=pipeline.name,
            display_name=stable_id,
            resource_name=pipeline.resource_name,
            urn=dataflow_urn,
            tasks=tasks,
            task_runs=task_runs,
        )
        pipeline_meta.resource_name = pipeline.resource_name
        pipeline_meta.labels = pipeline.labels
        pipeline_meta.create_time = pipeline.create_time
        pipeline_meta.region = pipeline.location
        # Read from the listed resource: the SDK's update_time property fetches
        # the job again.
        update_time = pipeline.gca_resource.update_time
        if update_time:
            pipeline_meta.update_time = update_time
            if pipeline.create_time:
                pipeline_meta.duration = timedelta(
                    milliseconds=datetime_to_ts_millis(update_time)
                    - datetime_to_ts_millis(pipeline.create_time)
                )
        return pipeline_meta

    def _format_pipeline_duration(self, td: timedelta) -> str:
        days = td.days
        hours, remainder = divmod(td.seconds, 3600)
        minutes, seconds = divmod(remainder, 60)
        milliseconds = td.microseconds // 1000

        parts: List[str] = []
        if days:
            parts.append(f"{days}{DurationUnit.DAYS}")
        if hours:
            parts.append(f"{hours}{DurationUnit.HOURS}")
        if minutes:
            parts.append(f"{minutes}{DurationUnit.MINUTES}")
        if seconds:
            parts.append(f"{seconds}{DurationUnit.SECONDS}")
        if milliseconds:
            parts.append(f"{milliseconds}{DurationUnit.MILLISECONDS}")
        return " ".join(parts) if parts else f"0{DurationUnit.SECONDS}"

    def _get_pipeline_properties(
        self, pipeline: PipelineMetadata
    ) -> PipelineProperties:
        return PipelineProperties(
            resource_name=pipeline.resource_name if pipeline.resource_name else "",
            create_time=(
                pipeline.create_time.isoformat() if pipeline.create_time else ""
            ),
            update_time=(
                pipeline.update_time.isoformat() if pipeline.update_time else ""
            ),
            duration=(
                self._format_pipeline_duration(pipeline.duration)
                if pipeline.duration
                else ""
            ),
            location=(pipeline.region if pipeline.region else ""),
            labels=LabelFormat.ITEM_SEPARATOR.join(
                [
                    f"{k}{LabelFormat.KEY_VALUE_SEPARATOR}{v}"
                    for k, v in pipeline.labels.items()
                ]
            )
            if pipeline.labels
            else "",
        )

    def _get_pipeline_mcps(
        self, pipeline: PipelineMetadata, container_key: PipelineContainerKey
    ) -> Iterable[MetadataWorkUnit]:
        owner = get_actor_from_labels(pipeline.labels)

        # display_name holds the stable pipeline id that the task URNs use.
        dataflow = DataFlow(
            platform=self.platform,
            name=pipeline.display_name,
            display_name=pipeline.display_name,
            env=self.config.env,
            platform_instance=self.config.platform_instance,
            custom_properties=self._get_pipeline_properties(
                pipeline
            ).to_custom_properties(),
            owners=[CorpUserUrn.from_string(owner)] if owner else None,
            external_url=self.url_builder.make_pipeline_url(
                pipeline_name=pipeline.name
            ),
            parent_container=container_key,  # Pass ContainerKey itself, not URN string
        )

        yield from browse_path_first(dataflow)

        yield MetadataChangeProposalWrapper(
            entityUrn=dataflow.urn.urn(),
            aspect=StatusClass(removed=False),
        ).as_workunit()

        yield from self._yield_common_aspects(
            entity_urn=dataflow.urn.urn(),
            subtype=MLAssetSubTypes.VERTEX_PIPELINE,
            include_platform=False,
            include_container=False,  # DataFlow already sets container via parent_container parameter
        )
