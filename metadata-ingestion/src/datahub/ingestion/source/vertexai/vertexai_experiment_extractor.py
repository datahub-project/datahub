import logging
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from functools import partial
from typing import (
    Any,
    Callable,
    Dict,
    Iterable,
    List,
    Mapping,
    Optional,
    TypeVar,
    Union,
)

from google.api_core.exceptions import NotFound
from google.cloud.aiplatform import (
    CustomJob,
    ExperimentRun,
    initializer as vertex_initializer,
)
from google.cloud.aiplatform.metadata import (
    constants as metadata_constants,
    utils as metadata_utils,
)
from google.cloud.aiplatform.metadata.artifact import Artifact
from google.cloud.aiplatform.metadata.context import Context as MetadataContext
from google.cloud.aiplatform.metadata.execution import (
    Execution as MetadataExecution,
)
from google.cloud.aiplatform.metadata.experiment_resources import Experiment
from google.cloud.aiplatform_v1.types import Event

import datahub.emitter.mce_builder as builder
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.mcp_builder import ExperimentKey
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
    LEGACY_RUN_EXECUTIONS,
    LEGACY_RUN_EXECUTIONS_TITLE,
    DetailCalls,
    MLMetadataDefaults,
    ResourceCategory,
    ResourceReads,
    ResourceTypes,
)
from datahub.ingestion.source.vertexai.vertexai_models import (
    ArtifactRefKind,
    ExperimentMetadata,
    ExperimentRunMetadata,
    HeldTaskRun,
    ModelUsageTracker,
    PipelineTaskArtifacts,
    RefRole,
    RunTimestamps,
    TaskRunRef,
    YieldCommonAspectsProtocol,
    project_number_from_resource_name,
)
from datahub.ingestion.source.vertexai.vertexai_report import VertexAISourceReport
from datahub.ingestion.source.vertexai.vertexai_result_type_utils import (
    get_execution_result_status,
    is_status_for_run_event_class,
)
from datahub.ingestion.source.vertexai.vertexai_scope import (
    CarryForward,
    DetailReader,
    Scope,
    StoppedScopes,
    scope_context,
)
from datahub.ingestion.source.vertexai.vertexai_state import VertexAIStateHandler
from datahub.ingestion.source.vertexai.vertexai_utils import (
    VertexCaller,
    artifact_uri,
    call_vertex,
    filter_by_update_time,
    gen_resource_subfolder_container,
    get_actor_from_labels,
    log_checkpoint_time,
    log_progress,
    rate_limited_gapic_list,
    sort_by_update_time,
)
from datahub.metadata.schema_classes import (
    AuditStampClass,
    ContainerClass,
    DataProcessInstanceInputClass,
    DataProcessInstanceOutputClass,
    DataProcessInstancePropertiesClass,
    DataProcessInstanceRelationshipsClass,
    DataProcessInstanceRunEventClass,
    DataProcessInstanceRunResultClass,
    DataProcessRunStatusClass,
    EdgeClass,
    MLHyperParamClass,
    MLMetricClass,
    MLTrainingRunPropertiesClass,
    RunResultTypeClass,
)
from datahub.utilities.time import datetime_to_ts_millis

logger = logging.getLogger(__name__)

T = TypeVar("T")

_RUN_CALL_KINDS = (
    DetailCalls.EXPERIMENT_RUN_EXECUTIONS,
    DetailCalls.EXPERIMENT_RUN_LOGGED_JOBS,
    DetailCalls.EXPERIMENT_RUN_DETAIL,
)


# A Vertex Experiment Preview run has no executions or logged jobs to read.
_LEGACY_RUN_CALL_KINDS = (DetailCalls.EXPERIMENT_RUN_DETAIL,)


@dataclass
class _RunState:
    state: str
    params: List[MLHyperParamClass]
    metrics: List[MLMetricClass]


@dataclass
class _RunReads:
    executions: List[MetadataExecution]
    logged_jobs: List[CustomJob]
    state: _RunState


@dataclass
class _ExecutionArtifacts:
    inputs: List[Artifact]
    outputs: List[Artifact]


class VertexAIExperimentExtractor:
    def __init__(
        self,
        config: VertexAIConfig,
        urn_builder: VertexAIUrnBuilder,
        name_formatter: VertexAINameFormatter,
        url_builder: VertexAIExternalURLBuilder,
        uri_parser: VertexAIURIParser,
        get_project_id_fn: Callable[[], str],
        yield_common_aspects_fn: YieldCommonAspectsProtocol,
        model_usage_tracker: ModelUsageTracker,
        platform: str,
        report: VertexAISourceReport,
        state_handler: VertexAIStateHandler,
        get_scope_fn: Callable[[], Scope],
        stopped_scopes: StoppedScopes,
        carry_forward: CarryForward,
        caller: VertexCaller,
    ):
        self.config = config
        self.urn_builder = urn_builder
        self.name_formatter = name_formatter
        self.url_builder = url_builder
        self.uri_parser = uri_parser
        self._get_project_id = get_project_id_fn
        self._yield_common_aspects = yield_common_aspects_fn
        self.model_usage_tracker = model_usage_tracker
        self.platform = platform
        self.report = report
        self.state_handler = state_handler
        self._caller = caller
        self._legacy_warned = False
        self._get_scope = get_scope_fn
        self._stopped = stopped_scopes
        self._read_detail = DetailReader(report, stopped_scopes, get_scope_fn)
        self._carry = carry_forward

        self.experiments: Optional[List[ExperimentMetadata]] = None

    def _metadata_store_parent(self, experiment: Optional[Experiment] = None) -> str:
        if experiment is not None:
            ctx = experiment._metadata_context
            return f"projects/{ctx.project}/locations/{ctx.location}/metadataStores/default"
        return (
            vertex_initializer.global_config.common_location_path()
            + "/metadataStores/default"
        )

    def _list_experiments_rate_limited(self) -> List[Experiment]:
        filter_str = metadata_utils._make_filter_string(
            schema_title=metadata_constants.SYSTEM_EXPERIMENT
        )
        try:
            contexts = rate_limited_gapic_list(
                MetadataContext,
                self._caller,
                kind=ResourceReads.EXPERIMENTS,
                parent=self._metadata_store_parent(),
                filter_str=filter_str,
            )
        except NotFound:
            # Vertex AI creates the default Metadata Store lazily on first use of
            # ML Metadata, so a 404 here means the project has no experiments, and
            # earlier experiments are really gone.
            self.report.info(
                title="Vertex AI Metadata Store not found",
                message=(
                    "Skipping experiment extraction because the project has no "
                    "default Vertex AI ML Metadata Store. This is expected for "
                    "projects that have never logged an Experiment or run a "
                    "Vertex AI Pipeline."
                ),
                context=scope_context(self._get_scope()),
            )
            return []
        experiments = []
        for ctx in contexts:
            is_experiment = self._read_detail(
                DetailCalls.EXPERIMENT_CONTEXT,
                partial(self._is_experiment_context, ctx),
                item=ctx.name,
            )
            if is_experiment.value is None:
                self._carry.keep_urn(self._experiment_key(ctx.name).as_urn())
            if is_experiment.value:
                exp = Experiment.__new__(Experiment)
                exp._metadata_context = ctx
                experiments.append(exp)
        return experiments

    def _is_experiment_context(self, ctx: MetadataContext) -> bool:
        # A context with no metadata struct is a plain experiment.
        return metadata_constants.TENSORBOARD_CUSTOM_JOB_EXPERIMENT_FIELD not in (
            ctx.gca_resource.metadata or {}
        )

    def _experiment_key(self, experiment_name: str) -> ExperimentKey:
        return ExperimentKey(
            platform=self.platform,
            instance=self.config.platform_instance,
            env=self.config.env,
            id=self.name_formatter.format_experiment_id(experiment_name),
        )

    def _list_experiment_runs_rate_limited(
        self, experiment: Experiment
    ) -> List[ExperimentRun]:
        parent = self._metadata_store_parent(experiment)
        run_context_filter = metadata_utils._make_filter_string(
            schema_title=metadata_constants.SYSTEM_EXPERIMENT_RUN,
            parent_contexts=[experiment.resource_name],
        )
        run_exec_filter = metadata_utils._make_filter_string(
            schema_title=metadata_constants.SYSTEM_RUN,
            in_context=[experiment.resource_name],
        )
        nodes: List[Union[MetadataContext, MetadataExecution]] = [
            *rate_limited_gapic_list(
                MetadataContext,
                self._caller,
                kind=ResourceReads.EXPERIMENTS,
                parent=parent,
                filter_str=run_context_filter,
            ),
            *rate_limited_gapic_list(
                MetadataExecution,
                self._caller,
                kind=ResourceReads.EXPERIMENTS,
                parent=parent,
                filter_str=run_exec_filter,
            ),
        ]
        inited = (self._init_run(node, experiment) for node in nodes)
        return [run for run in inited if run is not None]

    def _init_run(
        self, node: Union[MetadataContext, MetadataExecution], experiment: Experiment
    ) -> Optional[ExperimentRun]:
        run = ExperimentRun.__new__(ExperimentRun)
        is_legacy = isinstance(node, MetadataExecution)

        def init() -> bool:
            # lookup_tensorboard_run=False: otherwise, for a run with no TensorBoard
            # run, the SDK creates one in the experiment's backing TensorBoard, or
            # clears the experiment's link to it if that TensorBoard was deleted.
            if is_legacy:
                self._set_run_without_metrics(run, node, experiment)
                run._metadata_metric_artifact = self._read_legacy_metrics_artifact(run)
            else:
                run._initialize_experiment_run(
                    node, experiment, lookup_tensorboard_run=False
                )
            return True

        # For a legacy run the metrics read is the only remote call left in
        # init, so it has its own call kind and a stop does not reach current runs.
        result = self._read_detail(
            DetailCalls.EXPERIMENT_RUN_LEGACY_METRICS
            if is_legacy
            else DetailCalls.EXPERIMENT_RUN_INIT,
            init,
            item=f"{experiment.name}/{node.display_name}",
        )
        if result.keep_previous:
            return None
        if result.value is None:
            if not is_legacy:
                return None
            self._set_run_without_metrics(run, node, experiment)
        return run

    def _read_legacy_metrics_artifact(self, run: ExperimentRun) -> Artifact:
        # Not run._v1_get_metric_artifact(): no per-attempt timeout, no limiter.
        sdk_artifact: Any = Artifact
        artifact = sdk_artifact._empty_constructor(
            project=run.project, location=run.location, credentials=run.credentials
        )
        proto = call_vertex(
            artifact.api_client.get_artifact,
            self._caller,
            kind=DetailCalls.EXPERIMENT_RUN_LEGACY_METRICS,
            name=(
                MLMetadataDefaults.METADATA_STORE_PATH_TEMPLATE.format(
                    project_id=run.project,
                    region=run.location,
                    metadata_store=MLMetadataDefaults.DEFAULT_METADATA_STORE,
                )
                + f"/artifacts/{run._metadata_node.name}-metrics"
            ),
        )
        if proto.schema_title != metadata_constants.SYSTEM_METRICS:
            raise NotFound("Experiment run not found.")
        artifact._gca_resource = proto
        return artifact

    @staticmethod
    def _set_run_without_metrics(
        run: ExperimentRun,
        node: Union[MetadataContext, MetadataExecution],
        experiment: Experiment,
    ) -> None:
        run._experiment = experiment
        run._run_name = node.display_name
        run._metadata_node = node  # type: ignore[assignment]
        run._largest_step = None
        run._backing_tensorboard_run = None
        run._metadata_metric_artifact = None  # type: ignore[assignment]

    def get_experiment_workunits(self) -> Iterable[MetadataWorkUnit]:
        logger.info("Fetching Experiments from Vertex AI")

        last_checkpoint_millis = self.state_handler.get_last_update_time(
            ResourceTypes.EXPERIMENT
        )
        if last_checkpoint_millis:
            log_checkpoint_time(last_checkpoint_millis, "Experiment")

        experiments = self._list_experiments_rate_limited()
        filtered = [
            e
            for e in experiments
            if self.config.experiment_name_pattern.allowed(e.name)
        ]

        experiment_metadata = [
            ExperimentMetadata(
                experiment=e,
                name=e.name,
                update_time=getattr(e, "update_time", None),
            )
            for e in filtered
        ]
        sort_by_update_time(experiment_metadata)

        if last_checkpoint_millis:
            experiment_metadata = filter_by_update_time(
                experiment_metadata,
                last_checkpoint_millis,
                resource_type="experiments",
            )

        if self.config.max_experiments is not None:
            experiment_metadata = experiment_metadata[: self.config.max_experiments]
        self.experiments = experiment_metadata

        logger.info(f"Processing {len(self.experiments)} experiments")
        total = len(self.experiments)
        for i, experiment_meta in enumerate(self.experiments, start=1):
            if experiment_meta.update_time:
                self.state_handler.update_resource_timestamp(
                    ResourceTypes.EXPERIMENT,
                    int(experiment_meta.update_time.timestamp() * 1000),
                )

            log_progress(i, total, "experiments")
            yield from self._gen_experiment_workunits(experiment_meta)

    def get_experiment_run_workunits(self) -> Iterable[MetadataWorkUnit]:
        if self.experiments is None:
            logger.info("Fetching Experiments from Vertex AI")
            raw_experiments = self._list_experiments_rate_limited()
            filtered_experiments = [
                e
                for e in raw_experiments
                if self.config.experiment_name_pattern.allowed(e.name)
            ]
            experiment_metadata = [
                ExperimentMetadata(
                    experiment=e,
                    name=e.name,
                    update_time=getattr(e, "update_time", None),
                )
                for e in filtered_experiments
            ]
            experiment_metadata.sort(
                key=lambda e: (
                    e.update_time or datetime.min.replace(tzinfo=timezone.utc)
                ),
                reverse=True,
            )
            self.experiments = experiment_metadata
            logger.info(f"Retrieved {len(self.experiments)} experiments")

        last_checkpoint_millis = self.state_handler.get_last_update_time(
            ResourceTypes.EXPERIMENT_RUN
        )
        if last_checkpoint_millis:
            log_checkpoint_time(last_checkpoint_millis, "ExperimentRun")

        for experiment_meta in self.experiments:
            logger.info(
                f"Fetching ExperimentRuns for experiment {experiment_meta.name}"
            )
            runs = self._read_detail(
                ResourceReads.EXPERIMENTS,
                partial(
                    self._list_experiment_runs_rate_limited, experiment_meta.experiment
                ),
                item=experiment_meta.name,
            )
            if runs.value is None:
                continue

            run_metadata = [
                ExperimentRunMetadata(
                    run=r,
                    name=r.name,
                    update_time=getattr(r, "update_time", None),
                    experiment_name=experiment_meta.name,
                )
                for r in runs.value
            ]
            sort_by_update_time(run_metadata)

            if last_checkpoint_millis:
                run_metadata = filter_by_update_time(
                    run_metadata,
                    last_checkpoint_millis,
                    resource_type="experiment runs",
                )

            if self.config.max_runs_per_experiment is not None:
                run_metadata = run_metadata[: self.config.max_runs_per_experiment]

            for i, run_meta in enumerate(run_metadata, start=1):
                if run_meta.update_time:
                    self.state_handler.update_resource_timestamp(
                        ResourceTypes.EXPERIMENT_RUN,
                        int(run_meta.update_time.timestamp() * 1000),
                    )
                log_progress(i, None, f"runs for experiment {experiment_meta.name}")
                yield from self._gen_experiment_run_mcps(experiment_meta, run_meta)

    def _gen_experiment_workunits(
        self, experiment_meta: ExperimentMetadata
    ) -> Iterable[MetadataWorkUnit]:
        experiment = experiment_meta.experiment
        yield from gen_resource_subfolder_container(
            project_id=self._get_project_id(),
            platform=self.platform,
            platform_instance=self.config.platform_instance,
            env=self.config.env,
            resource_category=ResourceCategory.EXPERIMENTS,
            container_key=self._experiment_key(experiment.name),
            name=experiment.name,
            sub_types=[MLAssetSubTypes.VERTEX_EXPERIMENT],
            extra_properties={
                "name": experiment.name,
                "resourceName": experiment.resource_name,
                "dashboardURL": experiment.dashboard_url
                if experiment.dashboard_url
                else "",
            },
            external_url=self.url_builder.make_experiment_url(experiment.name),
        )

    @staticmethod
    def _run_metrics(run: ExperimentRun) -> Dict[str, Union[float, int, str]]:
        if not run._is_legacy_experiment_run():
            return run.get_metrics()
        if run._metadata_metric_artifact is None:
            return {}
        try:
            return run.get_metrics()
        except KeyError:
            # The SDK reads the artifact's metadata Struct with [], which
            # raises when the artifact has none.
            return {}

    @staticmethod
    def _run_params(run: ExperimentRun) -> Mapping[str, object]:
        if run._is_legacy_experiment_run():
            # The SDK's get_params raises KeyError when the execution has no
            # metadata struct.
            return run._metadata_node.to_dict().get("metadata") or {}
        return run.get_params()

    def _read_run_state(self, run: ExperimentRun) -> _RunState:
        return _RunState(
            state=run.get_state(),
            params=[
                MLHyperParamClass(name=k, value=str(v))
                for k, v in self._run_params(run).items()
            ],
            metrics=[
                MLMetricClass(name=k, value=str(v))
                for k, v in self._run_metrics(run).items()
            ],
        )

    def _read_logged_custom_jobs(self, run: ExperimentRun) -> List[CustomJob]:
        # The SDK only sets this key for runs that logged a custom job, and
        # fails on every other run.
        node = getattr(run, "_metadata_node", None)
        metadata = getattr(node, "metadata", None)
        if (
            isinstance(metadata, Mapping)
            and metadata_constants._CUSTOM_JOB_KEY not in metadata
        ):
            return []
        return self._get_logged_custom_jobs(run)

    def _get_logged_custom_jobs(self, run: ExperimentRun) -> List[CustomJob]:
        # Not run.get_logged_custom_jobs(), which fetches (see call_vertex).
        sdk_job: Any = CustomJob
        jobs: List[CustomJob] = []
        for entry in run._metadata_node.metadata[metadata_constants._CUSTOM_JOB_KEY]:
            name = entry[metadata_constants._CUSTOM_JOB_RESOURCE_NAME]
            resource = sdk_job._empty_constructor(
                credentials=run.credentials, resource_name=name
            )
            gapic_job = call_vertex(
                resource.api_client.get_custom_job,
                self._caller,
                kind=DetailCalls.EXPERIMENT_RUN_LOGGED_JOBS,
                name=name,
            )
            jobs.append(
                sdk_job._construct_sdk_resource_from_gapic(
                    gapic_job, credentials=run.credentials
                )
            )
        return jobs

    def _read_run_executions(
        self, experiment: Experiment, run: ExperimentRun
    ) -> List[MetadataExecution]:
        # Not run.get_executions(), which fetches (see call_vertex).
        return rate_limited_gapic_list(
            MetadataExecution,
            self._caller,
            kind=DetailCalls.EXPERIMENT_RUN_EXECUTIONS,
            parent=self._metadata_store_parent(experiment),
            filter_str=metadata_utils._make_filter_string(
                in_context=[run.resource_name]
            ),
        )

    def _read_execution_artifacts(
        self, execution: MetadataExecution
    ) -> _ExecutionArtifacts:
        # One query split by event type, not get_input_artifacts() and the like.
        subgraph = call_vertex(
            execution.api_client.query_execution_inputs_and_outputs,
            self._caller,
            kind=DetailCalls.EXPERIMENT_RUN_ARTIFACTS,
            execution=execution.resource_name,
        )
        by_name = {artifact.name: artifact for artifact in subgraph.artifacts}
        sdk_artifact: Any = Artifact

        def of_type(event_type: int) -> List[Artifact]:
            artifacts: List[Artifact] = []
            for event in subgraph.events:
                if event.type_ != event_type:
                    continue
                artifact = sdk_artifact._empty_constructor(
                    project=execution.project,
                    location=execution.location,
                    credentials=execution.credentials,
                )
                artifact._gca_resource = by_name[event.artifact]
                artifacts.append(artifact)
            return artifacts

        return _ExecutionArtifacts(
            inputs=of_type(Event.Type.INPUT), outputs=of_type(Event.Type.OUTPUT)
        )

    def _logged_training_job_urns(self, custom_jobs: List[CustomJob]) -> List[str]:
        """Return DataProcessInstance URNs for any CustomJobs logged to this run."""
        return [
            builder.make_data_process_instance_urn(
                self.name_formatter.format_job_name(entity_id=job.name)
            )
            for job in custom_jobs
        ]

    def _get_run_timestamps(self, executions: List[MetadataExecution]) -> RunTimestamps:
        if len(executions) == 1:
            create_time = executions[0].create_time
            update_time = executions[0].gca_resource.update_time
            if create_time and update_time:
                duration = (
                    update_time.timestamp() * 1000 - create_time.timestamp() * 1000
                )
                return RunTimestamps(
                    created_time_ms=int(create_time.timestamp() * 1000),
                    duration_ms=int(duration),
                )
        return RunTimestamps()

    def _get_run_result_status(self, status: str) -> Union[str, RunResultTypeClass]:
        """Convert experiment run status to DataHub RunResultType."""
        if status == "COMPLETE":
            return RunResultTypeClass.SUCCESS
        elif status == "FAILED":
            return RunResultTypeClass.FAILURE
        elif status == "RUNNING":
            return "RUNNING"
        else:
            return "UNKNOWN"

    def _make_custom_properties_for_run(
        self,
        experiment: Experiment,
        run: ExperimentRun,
        executions: List[MetadataExecution],
    ) -> Dict[str, str]:
        properties: Dict[str, str] = dict()
        properties["externalUrl"] = self.url_builder.make_experiment_run_url(
            experiment, run
        )
        for exec in executions:
            exec_name = exec.name
            properties[f"created time ({exec_name})"] = str(exec.create_time)
            properties[f"update time ({exec_name})"] = str(
                exec.gca_resource.update_time
            )
        return properties

    def _make_custom_properties_for_execution(
        self, artifacts: _ExecutionArtifacts
    ) -> Dict[str, str]:
        properties: Dict[str, str] = dict()
        for input in artifacts.inputs:
            input_name = getattr(input, "name", "")
            properties[f"input artifact ({input_name})"] = getattr(input, "uri", "")
        for output in artifacts.outputs:
            output_name = getattr(output, "name", "")
            properties[f"output artifact ({output_name})"] = getattr(output, "uri", "")

        return properties

    def _collect_execution_links(
        self, artifacts: _ExecutionArtifacts
    ) -> PipelineTaskArtifacts:
        """The dataset URNs of an execution's artifacts, and the models and Vertex AI
        datasets they name, which the join resolves to what this ingestion wrote."""
        links = PipelineTaskArtifacts()
        for role, entries, urns in (
            (RefRole.INPUT, artifacts.inputs, links.input_dataset_urns),
            (RefRole.OUTPUT, artifacts.outputs, links.output_dataset_urns),
        ):
            for artifact in entries:
                uri = artifact_uri(artifact)
                if not uri:
                    continue
                urns.extend(self.uri_parser.dataset_urns_from_artifact_uri(uri))
                ref = self.uri_parser.parse_artifact_ref(uri)
                if ref.kind in (ArtifactRefKind.MODEL, ArtifactRefKind.VERTEX_DATASET):
                    links.refs.append(
                        TaskRunRef(ref=ref, role=role, typed_model_output=False)
                    )
        return links

    def _gen_run_execution(
        self, execution: MetadataExecution, run: ExperimentRun, exp: Experiment
    ) -> Iterable[MetadataWorkUnit]:
        create_time = execution.create_time
        # Listed message, not the SDK's update_time property, which fetches.
        update_time = execution.gca_resource.update_time
        duration: Optional[int] = None
        if create_time and update_time:
            duration = datetime_to_ts_millis(update_time) - datetime_to_ts_millis(
                create_time
            )
        result_status: Union[str, RunResultTypeClass] = get_execution_result_status(
            execution.state
        )
        execution_urn = builder.make_data_process_instance_urn(
            self.name_formatter.format_run_execution_name(execution.name)
        )

        read_artifacts = self._read_detail(
            DetailCalls.EXPERIMENT_RUN_ARTIFACTS,
            lambda: self._read_execution_artifacts(execution),
            item=f"{exp.name}/{run.name}/{execution.name}",
        )
        if read_artifacts.keep_previous:
            return
        artifacts = read_artifacts.value or _ExecutionArtifacts(inputs=[], outputs=[])
        links = self._collect_execution_links(artifacts)

        properties = DataProcessInstancePropertiesClass(
            name=execution.name,
            created=AuditStampClass(
                time=datetime_to_ts_millis(create_time) if create_time else 0,
                actor=get_actor_from_labels(getattr(execution, "labels", None))
                or builder.UNKNOWN_USER,
            ),
            externalUrl=self.url_builder.make_artifact_url(experiment=exp, run=run),
            customProperties=self._make_custom_properties_for_execution(artifacts),
        )
        yield MetadataChangeProposalWrapper(
            entityUrn=execution_urn, aspect=properties
        ).as_workunit()

        yield from self._yield_common_aspects(
            entity_urn=execution_urn,
            subtype=MLAssetSubTypes.VERTEX_EXECUTION,
            include_container=False,
        )

        if is_status_for_run_event_class(result_status) and duration:
            yield MetadataChangeProposalWrapper(
                entityUrn=execution_urn,
                aspect=DataProcessInstanceRunEventClass(
                    status=DataProcessRunStatusClass.COMPLETE,
                    timestampMillis=datetime_to_ts_millis(create_time)
                    if create_time
                    else 0,
                    result=DataProcessInstanceRunResultClass(
                        type=result_status,
                        nativeResultType=self.platform,
                    ),
                    durationMillis=int(duration),
                ),
            ).as_workunit()

        yield MetadataChangeProposalWrapper(
            entityUrn=execution_urn,
            aspect=DataProcessInstanceRelationshipsClass(
                upstreamInstances=[self.urn_builder.make_experiment_run_urn(exp, run)],
                parentInstance=self.urn_builder.make_experiment_run_urn(exp, run),
            ),
        ).as_workunit()

        if links.refs:
            self._hold_execution(execution, execution_urn, exp, run, links, properties)
            return

        # A lost read keeps the stored edges.
        if read_artifacts.value is None:
            return
        # Written even when empty, so a stored edge the artifacts no longer name goes.
        yield MetadataChangeProposalWrapper(
            entityUrn=execution_urn,
            aspect=DataProcessInstanceInputClass(
                inputs=[],
                inputEdges=[
                    EdgeClass(destinationUrn=urn) for urn in links.input_dataset_urns
                ],
            ),
        ).as_workunit()
        yield MetadataChangeProposalWrapper(
            entityUrn=execution_urn,
            aspect=DataProcessInstanceOutputClass(
                outputs=[],
                outputEdges=[
                    EdgeClass(destinationUrn=urn) for urn in links.output_dataset_urns
                ],
            ),
        ).as_workunit()

    def _hold_execution(
        self,
        execution: MetadataExecution,
        execution_urn: str,
        exp: Experiment,
        run: ExperimentRun,
        links: PipelineTaskArtifacts,
        properties: DataProcessInstancePropertiesClass,
    ) -> None:
        """Its edges name model versions or Vertex AI datasets, so the join writes them
        once the model step has written those."""
        tracker = self.model_usage_tracker
        # Artifacts name the project by its number, which a model or dataset reference
        # needs to be in scope even when no model is listed.
        tracker.learn_project_number(
            project_number_from_resource_name(execution.resource_name)
        )
        create_time = execution.create_time
        tracker.scope.execution_properties[execution_urn] = properties
        is_new = tracker.hold_task_run(
            HeldTaskRun(
                run_urn=execution_urn,
                pipeline_run_urn=self.urn_builder.make_experiment_run_urn(exp, run),
                start_millis=datetime_to_ts_millis(create_time)
                if create_time
                else None,
                end_millis=None,
                input_dataset_urns=tuple(links.input_dataset_urns),
                output_dataset_urns=tuple(links.output_dataset_urns),
                refs=tuple(links.refs),
                execution=True,
            )
        )
        if is_new:
            self.report.report_model_links_task_runs_held()
        self.report.report_model_links_task_runs_held_peak(len(tracker.scope.held_runs))

    def _read_run(
        self, experiment: Experiment, run: ExperimentRun
    ) -> Optional[_RunReads]:
        """The run's details, or None when the stored run is kept. Only a
        temporary failure keeps it, and then its remaining reads are not made."""
        item = f"{experiment.name}/{run.name}"
        is_legacy = run._is_legacy_experiment_run()
        if self._stopped.any_transient(
            self._get_scope(), _LEGACY_RUN_CALL_KINDS if is_legacy else _RUN_CALL_KINDS
        ):
            self.report.report_item_kept_after_stop()
            return None
        executions: List[MetadataExecution] = []
        logged_jobs: List[CustomJob] = []
        if not is_legacy:
            read = self._read_detail(
                DetailCalls.EXPERIMENT_RUN_EXECUTIONS,
                lambda: self._read_run_executions(experiment, run),
                item=item,
            )
            if read.keep_previous:
                return None
            executions = read.value or []
            jobs = self._read_detail(
                DetailCalls.EXPERIMENT_RUN_LOGGED_JOBS,
                lambda: self._read_logged_custom_jobs(run),
                item=item,
            )
            if jobs.keep_previous:
                return None
            logged_jobs = jobs.value or []
        state = self._read_detail(
            DetailCalls.EXPERIMENT_RUN_DETAIL,
            lambda: self._read_run_state(run),
            item=item,
        )
        if state.keep_previous:
            return None
        if is_legacy:
            self.report.info(
                title=LEGACY_RUN_EXECUTIONS_TITLE,
                message=LEGACY_RUN_EXECUTIONS,
                context=scope_context(replace(self._get_scope(), item=item)),
                log=not self._legacy_warned,
            )
            self._legacy_warned = True
        return _RunReads(
            executions=executions,
            logged_jobs=logged_jobs,
            state=state.value or _RunState(state="", params=[], metrics=[]),
        )

    def _gen_experiment_run_mcps(
        self, experiment_meta: ExperimentMetadata, run_meta: ExperimentRunMetadata
    ) -> Iterable[MetadataWorkUnit]:
        experiment = experiment_meta.experiment
        run = run_meta.run
        experiment_key = self._experiment_key(experiment.name)
        run_urn = self.urn_builder.make_experiment_run_urn(experiment, run)
        reads = self._read_run(experiment, run)
        if reads is None:
            return
        executions = reads.executions
        run_state = reads.state
        timestamps = self._get_run_timestamps(executions)
        run_result_type = self._get_run_result_status(run_state.state)

        for execution in executions:
            yield from self._gen_run_execution(
                execution=execution, exp=experiment, run=run
            )

        training_job_urns = self._logged_training_job_urns(reads.logged_jobs)
        if training_job_urns:
            yield MetadataChangeProposalWrapper(
                entityUrn=run_urn,
                aspect=DataProcessInstanceRelationshipsClass(
                    upstreamInstances=training_job_urns,
                    parentInstance=experiment_key.as_urn(),
                ),
            ).as_workunit()

        yield MetadataChangeProposalWrapper(
            entityUrn=run_urn,
            aspect=DataProcessInstancePropertiesClass(
                name=run.name,
                created=AuditStampClass(
                    time=timestamps.created_time_ms
                    if timestamps.created_time_ms
                    else 0,
                    actor=get_actor_from_labels(getattr(run, "labels", None))
                    or builder.UNKNOWN_USER,
                ),
                externalUrl=self.url_builder.make_experiment_run_url(experiment, run),
                customProperties=self._make_custom_properties_for_run(
                    experiment, run, executions
                ),
            ),
        ).as_workunit()

        yield MetadataChangeProposalWrapper(
            entityUrn=run_urn,
            aspect=ContainerClass(container=experiment_key.as_urn()),
        ).as_workunit()

        yield MetadataChangeProposalWrapper(
            entityUrn=run_urn,
            aspect=MLTrainingRunPropertiesClass(
                hyperParams=run_state.params,
                trainingMetrics=run_state.metrics,
                externalUrl=self.url_builder.make_experiment_run_url(experiment, run),
                id=f"{experiment.name}-{run.name}",
            ),
        ).as_workunit()

        yield from self._yield_common_aspects(
            entity_urn=run_urn,
            subtype=MLAssetSubTypes.VERTEX_EXPERIMENT_RUN,
            include_container=False,
        )

        if is_status_for_run_event_class(run_result_type):
            yield MetadataChangeProposalWrapper(
                entityUrn=run_urn,
                aspect=DataProcessInstanceRunEventClass(
                    status=DataProcessRunStatusClass.COMPLETE,
                    timestampMillis=timestamps.created_time_ms
                    if timestamps.created_time_ms
                    else 0,
                    result=DataProcessInstanceRunResultClass(
                        type=run_result_type,
                        nativeResultType=self.platform,
                    ),
                    durationMillis=timestamps.duration_ms
                    if timestamps.duration_ms
                    else None,
                ),
            ).as_workunit()
