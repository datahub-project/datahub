import logging
import types
from dataclasses import dataclass, field, replace
from typing import (
    AbstractSet,
    Callable,
    Dict,
    Iterable,
    List,
    Mapping,
    Optional,
    Set,
    Union,
)

from google.cloud.aiplatform.base import VertexAiResourceNoun
from google.cloud.aiplatform.models import Model, VersionInfo
from google.cloud.aiplatform.training_jobs import _TrainingJob
from google.cloud.aiplatform_v1.types import TrainingPipeline

import datahub.emitter.mce_builder as builder
from datahub.emitter.mce_builder import get_sys_time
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
    CREATE_TIME_FIELD,
    JOB_PIPELINE_TASK_RUN,
    PIPELINE_BACKING_JOB_NAME,
    PIPELINE_BILLING_LABEL,
    TRAINING_JOBS_LEFT_OUT,
    TRAINING_JOBS_LEFT_OUT_TITLE,
    TRAINING_JOBS_LIMIT_FIRST,
    TRAINING_JOBS_SKIPPED_LATER,
    TRAINING_SCRIPT_MODULE,
    DatasetTypes,
    DetailCalls,
    ResourceCategory,
    ResourceKinds,
    ResourceReads,
    TrainingJobTypes,
)
from datahub.ingestion.source.vertexai.vertexai_models import (
    AutoMLJobConfig,
    DatasetCustomProperties,
    LineageMetadata,
    MLMetrics,
    ModelUsageTracker,
    TrainingJobCustomProperties,
    TrainingJobMetadata,
    TrainingJobURNsAndEdges,
    YieldCommonAspectsProtocol,
    project_number_from_resource_name,
)
from datahub.ingestion.source.vertexai.vertexai_report import VertexAISourceReport
from datahub.ingestion.source.vertexai.vertexai_result_type_utils import (
    UNKNOWN_STATUS,
    get_custom_job_result_type,
    get_job_result_status,
    is_status_for_run_event_class,
)
from datahub.ingestion.source.vertexai.vertexai_scope import (
    CarryForward,
    DetailReader,
    DetailResult,
    ErrorKind,
    Scope,
    StoppedScopes,
    scope_context,
)
from datahub.ingestion.source.vertexai.vertexai_state import VertexAIStateHandler
from datahub.ingestion.source.vertexai.vertexai_utils import (
    VertexCaller,
    build_listed,
    call_vertex,
    get_actor_from_labels,
    in_flight,
    list_labelled_model_versions,
    list_messages,
    log_progress,
    rate_limited_gapic_iter,
    time_filter,
)
from datahub.metadata.schema_classes import (
    AuditStampClass,
    DataProcessInstanceInputClass,
    DataProcessInstanceOutputClass,
    DataProcessInstancePropertiesClass,
    DataProcessInstanceRelationshipsClass,
    DataProcessInstanceRunEventClass,
    DataProcessInstanceRunResultClass,
    DataProcessRunStatusClass,
    DatasetPropertiesClass,
    EdgeClass,
    MLHyperParamClass,
    MLMetricClass,
    MLTrainingRunPropertiesClass,
    RunResultTypeClass,
    TimeStampClass,
)
from datahub.utilities.time import datetime_to_ts_millis, ts_millis_to_datetime

logger = logging.getLogger(__name__)


@dataclass
class JobLookup:
    result_type: Union[str, RunResultTypeClass]
    # When the run event is stamped; None means the job gets no run event.
    event_millis: Optional[int]
    duration_millis: Optional[int]


@dataclass(frozen=True)
class _HeldJob:
    job: VertexAiResourceNoun
    billing_id: str
    task_id: str


def _created_millis(job: VertexAiResourceNoun) -> int:
    created = job.gca_resource.create_time
    return datetime_to_ts_millis(created) if created else 0


def _custom_type(pipeline: TrainingPipeline) -> str:
    """The SDK class that starts such a pipeline. The three share one schema."""
    pools = (pipeline.training_task_inputs or {}).get("workerPoolSpecs") or [{}]
    pool = pools[0] or {}
    if "containerSpec" in pool:
        return TrainingJobTypes.CUSTOM_CONTAINER_TRAINING_JOB
    package = pool.get("pythonPackageSpec") or {}
    if package.get("pythonModule", TRAINING_SCRIPT_MODULE) == TRAINING_SCRIPT_MODULE:
        return TrainingJobTypes.CUSTOM_TRAINING_JOB
    return TrainingJobTypes.CUSTOM_PYTHON_PACKAGE_TRAINING_JOB


@dataclass(frozen=True)
class TakenJobs:
    jobs: List[VertexAiResourceNoun]
    # Jobs inside the window that are past the limit.
    left_out: int


@dataclass
class JobWindow:
    """How the training jobs of one project and region are read, AutoML jobs
    excepted, and what came of it."""

    # Host clock before the first list.
    requested_millis: int
    # The create time the window starts at; None when no progress is saved.
    start_millis: Optional[int] = None
    # The start then matters only for what is saved.
    reads_all: bool = False
    # The newest create time that an earlier ingestion listed, and with this one.
    newest_known_millis: Optional[int] = None
    newest_listed_millis: Optional[int] = None
    # Create times of the jobs that the next ingestion has to read again.
    holding_millis: List[int] = field(default_factory=list)
    # Runs of backing jobs that were kept as they were, to link by a later ingestion.
    kept_billing_ids: Set[str] = field(default_factory=set)

    def listed_before(self, job: VertexAiResourceNoun) -> bool:
        return (
            self.newest_known_millis is not None
            and _created_millis(job) <= self.newest_known_millis
        )

    def take(
        self, jobs: Iterable[VertexAiResourceNoun], limit: Optional[int]
    ) -> TakenJobs:
        """The jobs inside the window, those that no ingestion listed before first.

        No more than `limit` of each of the two are held while the list is read. A
        negative limit counts from the end of the list, so then all are held."""
        new: List[VertexAiResourceNoun] = []
        relisted: List[VertexAiResourceNoun] = []
        inside = newest = 0
        for job in jobs:
            created = _created_millis(job)
            if (
                self.start_millis is not None
                and not self.reads_all
                # A job without a create time cannot be placed, so it is read.
                and (created or self.start_millis) < self.start_millis
            ):
                continue
            inside += 1
            newest = max(newest, created)
            kept = relisted if self.listed_before(job) else new
            if limit is None or limit < 0 or len(kept) < limit:
                kept.append(job)
        if inside and self.start_millis is not None:
            # A job can start between two lists, so a time after the first says
            # nothing about the others.
            newest = min(newest, self.requested_millis)
            self.newest_listed_millis = max(self.newest_listed_millis or 0, newest)
        return TakenJobs(
            jobs=(new + relisted)[:limit],
            left_out=0 if limit is None else max(0, inside - limit),
        )

    def hold(self, job: VertexAiResourceNoun, in_progress: bool = False) -> None:
        # An older job in progress is not followed until it ends.
        if self.start_millis is not None and (
            _created_millis(job) >= self.start_millis
            or (self.reads_all and not in_progress)
        ):
            self.holding_millis.append(_created_millis(job))


@dataclass
class OutputModel:
    model: Model
    version: VersionInfo


class VertexAITrainingExtractor:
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
        get_job_lineage_from_ml_metadata_fn: Callable[
            [VertexAiResourceNoun], Optional[DetailResult[Optional[LineageMetadata]]]
        ],
        get_scope_fn: Callable[[], Scope],
        platform: str,
        report: VertexAISourceReport,
        state_handler: VertexAIStateHandler,
        model_usage_tracker: ModelUsageTracker,
        stopped_scopes: StoppedScopes,
        carry_forward: CarryForward,
        caller: VertexCaller,
    ):
        self.config = config
        self.client = client
        self.urn_builder = urn_builder
        self.name_formatter = name_formatter
        self.url_builder = url_builder
        self.uri_parser = uri_parser
        self._get_project_id = get_project_id_fn
        self._yield_common_aspects = yield_common_aspects_fn
        self._get_job_lineage_from_ml_metadata = get_job_lineage_from_ml_metadata_fn
        self._get_scope = get_scope_fn
        self._stopped = stopped_scopes
        self._carry = carry_forward
        self._read_detail = DetailReader(report, stopped_scopes, get_scope_fn)
        self.platform = platform
        self.report = report
        self.state_handler = state_handler
        self.model_usage_tracker = model_usage_tracker
        self._caller = caller

        self.datasets: Optional[Dict[str, VertexAiResourceNoun]] = None
        self._training_pipelines: Optional[Dict[str, List[VertexAiResourceNoun]]] = None
        # Listed CustomJobs that Vertex ran for a pipeline task, waiting to be
        # joined to their task run.
        self._held_jobs: List[_HeldJob] = []
        self.window: Optional[JobWindow] = None

    def reset_regional_caches(self) -> None:
        """Clear the cached datasets and training pipelines, which are region-specific."""
        self.datasets = None
        self._training_pipelines = None

    def _allowed_types(self) -> List[str]:
        """The job types to read. The three custom training pipeline types count as
        one, because Vertex AI does not list them apart."""
        pattern = self.config.training_job_type_pattern
        allowed = [name for name in TrainingJobTypes.all() if pattern.allowed(name)]
        custom = [n for n in allowed if n in TrainingJobTypes.CUSTOM_TRAINING_PIPELINES]
        return [name for name in allowed if name not in custom[1:]]

    def _list_training_pipelines_once(self) -> Dict[str, List[VertexAiResourceNoun]]:
        """The region's TrainingPipelines, read by one list request and split by
        their task definition into the allowed kinds (keyed by class name)."""
        if self._training_pipelines is None:
            classes = {
                class_name: getattr(self.client, class_name)
                for class_name in self._allowed_types()
                if class_name != TrainingJobTypes.CUSTOM_JOB
            }
            # Called only for an allowed kind, so `classes` is never empty.
            listed = list_messages(
                next(iter(classes.values())),
                self._caller,
                kind=ResourceReads.TRAINING_JOBS,
            )
            self._training_pipelines = {
                class_name: list(build_listed(cls, listed))
                for class_name, cls in classes.items()
            }
        return self._training_pipelines

    def _open_window(self) -> JobWindow:
        window = JobWindow(
            requested_millis=get_sys_time(),
            reads_all=not self.state_handler.skips_unchanged(),
        )
        if not self.state_handler.saves_progress():
            return window
        scope = self._get_scope()
        project_id, region = scope.project, scope.region or ""
        prior = self.state_handler.pair_prior(project_id, region)
        if prior is not None:
            window.start_millis = prior.job_window_start_millis
            window.newest_listed_millis = prior.newest_job_create_millis
            if not window.reads_all:
                window.newest_known_millis = prior.newest_job_create_millis
        if window.start_millis is None:
            window.start_millis = self.state_handler.first_window_start(
                project_id, region, window.requested_millis
            )
        return window

    def _list_custom_jobs(self, window: JobWindow) -> Iterable[VertexAiResourceNoun]:
        start = window.start_millis
        return rate_limited_gapic_iter(
            getattr(self.client, TrainingJobTypes.CUSTOM_JOB),
            self._caller,
            kind=ResourceReads.TRAINING_JOBS,
            filter_str=(
                time_filter(CREATE_TIME_FIELD, ts_millis_to_datetime(start))
                if start and not window.reads_all
                else None
            ),
        )

    def get_workunits(self) -> Iterable[MetadataWorkUnit]:
        """Main entry point for training job extraction."""
        window = self.window = self._open_window()
        for class_name in self._allowed_types():
            kind = (
                "/".join(TrainingJobTypes.CUSTOM_TRAINING_PIPELINES)
                if class_name in TrainingJobTypes.CUSTOM_TRAINING_PIPELINES
                else class_name
            )
            logger.info(f"Fetching {kind}s from Vertex AI")

            listed: Iterable[VertexAiResourceNoun] = (
                self._list_custom_jobs(window)
                if class_name == TrainingJobTypes.CUSTOM_JOB
                else self._list_training_pipelines_once()[class_name]
            )
            # AutoML jobs are read in full every time: only from these does the
            # connector learn which job made a model and which datasets jobs read.
            windowed = not class_name.startswith("AutoML")
            max_jobs = self.config.max_training_jobs_per_type
            reader = window if windowed else JobWindow(window.requested_millis)
            taken = reader.take(listed, max_jobs)

            holds_backing_jobs = (
                self.config.links_pipeline_backed_jobs
                and class_name == TrainingJobTypes.CUSTOM_JOB
            )
            if taken.left_out:
                message = TRAINING_JOBS_LEFT_OUT
                if windowed:
                    message += (
                        TRAINING_JOBS_LIMIT_FIRST
                        if window.reads_all
                        else TRAINING_JOBS_SKIPPED_LATER
                    )
                else:
                    self._keep_named_datasets(listed)
                self.report.warning(
                    title=TRAINING_JOBS_LEFT_OUT_TITLE,
                    message=message,
                    context=replace(self._get_scope(), kind=kind).context(),
                )
                self.report.report_training_jobs_skipped_by_cap(taken.left_out)
            for job_count, job in enumerate(taken.jobs, start=1):
                log_progress(job_count, max_jobs, kind)
                if windowed and in_flight(job):
                    window.hold(job, in_progress=True)
                held_job = self._as_held_job(job) if holds_backing_jobs else None
                if held_job is not None:
                    self._held_jobs.append(held_job)
                else:
                    yield from self._get_training_job_mcps(job)

    @staticmethod
    def _as_held_job(job: VertexAiResourceNoun) -> Optional[_HeldJob]:
        """The job, if a pipeline task ran it: it carries the billing label, and its
        display name is the backing-job name with that same billing id."""
        billing_id = (getattr(job, "labels", None) or {}).get(PIPELINE_BILLING_LABEL)
        name = PIPELINE_BACKING_JOB_NAME.match(job.display_name or "")
        if name is None or name.group(1) != billing_id:
            return None
        return _HeldJob(job=job, billing_id=name.group(1), task_id=name.group(2))

    def gen_backing_job_records(
        self,
        parents: Mapping[str, Mapping[str, str]],
        *,
        read_again: AbstractSet[str],
        pipelines_lost: bool,
        run_not_read: List[str],
        task_not_found: List[str],
    ) -> Iterable[MetadataWorkUnit]:
        """Write each held job under the task run that ran it, then forget the held jobs.

        `parents` maps a pipeline run's billing id to its task ids and their task run URNs.
        The display names of held jobs whose run is not in `parents` are added to
        `run_not_read`, and of those whose task is not in their run to `task_not_found`,
        unless an earlier ingestion listed them.
        `read_again` holds the billing ids of the runs that the next ingestion reads
        again; with `pipelines_lost` that is also every run not in `parents`.
        """
        held, self._held_jobs = self._held_jobs, []
        for held_job in held:
            assert self.window is not None
            tasks = parents.get(held_job.billing_id)
            may_link_later = held_job.billing_id in read_again or (
                pipelines_lost and tasks is None
            )
            if may_link_later:
                self.window.hold(held_job.job)
            if (
                self.window.listed_before(held_job.job)
                and held_job.task_id not in (tasks or {})
                and not (may_link_later and tasks is None)
            ):
                self.report.report_backing_job_relisted()
                continue
            if tasks is None:
                self.report.report_backing_job_skipped_run_not_read()
                run_not_read.append(held_job.job.gca_resource.display_name)
                continue
            task_run_urn = tasks.get(held_job.task_id)
            if task_run_urn is None:
                self.report.report_backing_job_skipped_task_not_found()
                task_not_found.append(held_job.job.gca_resource.display_name)
                continue
            job = held_job.job
            written = False
            for workunit in self._get_training_job_mcps(job, task_run_urn=task_run_urn):
                written = True
                yield workunit
            # A job kept as it was (a stop, an unreadable detail) writes nothing
            # and is not linked.
            if written:
                self.report.report_backing_job_linked()
            else:
                self.window.kept_billing_ids.add(held_job.billing_id)

    def _get_training_job_mcps(
        self, job: VertexAiResourceNoun, task_run_urn: Optional[str] = None
    ) -> Iterable[MetadataWorkUnit]:
        """Write a training job; with `task_run_urn`, a job record under that task run."""
        job_config = (
            self._parse_automl_config(job) if self._is_automl_job(job) else None
        )
        call_kinds = self._job_call_kinds(job_config)
        if task_run_urn is not None:
            # A job record reads its state from the listing: no lookup call to stop.
            call_kinds.remove(DetailCalls.TRAINING_JOB_LOOKUP)
        if self._stopped.any_transient(self._get_scope(), call_kinds):
            self.report.report_item_kept_after_stop()
            self._keep_previous_job(job, job_config)
            return
        lookup = (
            self._look_up_job(job)
            if task_run_urn is None
            else self._read_listed_job(job)
        )
        if lookup.keep_previous:
            self._keep_previous_job(job, job_config)
            return
        job_meta: TrainingJobMetadata = self._get_training_job_metadata(job, job_config)
        if job_meta.keep_previous:
            self._keep_previous_job(job, job_config)
            return
        external_urns = self.uri_parser.extract_external_uris_from_job(job)
        job_meta.external_input_urns = external_urns.input_urns
        job_meta.external_output_urns = external_urns.output_urns
        yield from self._gen_training_job_mcps(job_meta, lookup, task_run_urn)
        yield from self._get_input_dataset_mcps(job_meta)
        yield from self._gen_output_model_mcps(job_meta)

    def _job_call_kinds(self, job_config: Optional[AutoMLJobConfig]) -> List[str]:
        kinds = [
            DetailCalls.TRAINING_JOB_LOOKUP,
            DetailCalls.ML_METADATA,
            DetailCalls.ML_METADATA_ARTIFACTS,
        ]
        if job_config:
            if job_config.inputDataConfig and job_config.inputDataConfig.datasetId:
                kinds.append(DetailCalls.TRAINING_DATASETS)
            upload = job_config.modelToUpload
            if upload and upload.name and upload.versionId:
                kinds.append(DetailCalls.AUTOML_OUTPUT_MODEL)
        return kinds

    def _keep_previous_job(
        self, job: VertexAiResourceNoun, job_config: Optional[AutoMLJobConfig]
    ) -> None:
        if self.window is not None and not self._is_automl_job(job):
            self.window.hold(job)
        # The job itself is a process instance, which stale removal never deletes.
        dataset_id = (
            job_config.inputDataConfig.datasetId
            if job_config and job_config.inputDataConfig
            else None
        )
        if dataset_id:
            self._carry.keep_urn(self.urn_builder.make_dataset_urn(dataset_id))
            self.model_usage_tracker.scope.kept_dataset_ids.add(dataset_id)
        self._track_listed_output_model(job, job_config, dataset_id)

    def _keep_named_datasets(self, jobs: Iterable[VertexAiResourceNoun]) -> None:
        """Keeps the datasets that these AutoML jobs name and Vertex AI still has."""
        for job in jobs:
            dataset = self._search_dataset(
                job.gca_resource.input_data_config.dataset_id
            )
            if dataset is not None:
                self._carry.keep_urn(self.urn_builder.make_dataset_urn(dataset.name))

    def _track_listed_output_model(
        self,
        job: VertexAiResourceNoun,
        job_config: Optional[AutoMLJobConfig],
        dataset_id: Optional[str],
    ) -> None:
        """A kept job still names its output model in its own listing, so the
        model step writes that model with its trained-by link. A model the step
        does not write (deleted, or a version gone) gets no lineage-only write."""
        upload = job_config.modelToUpload if job_config else None
        if not (upload and upload.name and upload.versionId):
            return
        # The SDK resolves "<id>@<version or alias>" to the model "<id>".
        model_id = upload.name.rsplit("/", 1)[-1].split("@", 1)[0]
        model_urn = self.urn_builder.make_ml_model_version_urn(
            self.name_formatter.format_model_name(entity_id=model_id),
            upload.versionId,
        )
        job_urn = builder.make_data_process_instance_urn(
            self.name_formatter.format_job_name(entity_id=job.name)
        )
        self.model_usage_tracker.track_model_training_job(model_urn, job_urn)
        self.model_usage_tracker.track_kept_job_of_version(model_urn, job_urn)
        # As a clean read: training data only when the dataset list holds it.
        dataset = self._search_dataset(dataset_id) if dataset_id else None
        if dataset is not None:
            self.model_usage_tracker.track_model_training_data(
                model_urn, self.urn_builder.make_dataset_urn(dataset.name)
            )
        self.model_usage_tracker.skip_pending_lineage([model_urn])
        # Skipped lineage never reaches the model step's keep of linked models.
        self._carry.keep_urn(model_urn)
        self._carry.keep_model_group(
            self.urn_builder.make_ml_model_group_urn_for_id(model_id)
        )

    def _gen_output_model_mcps(
        self, job_meta: TrainingJobMetadata
    ) -> Iterable[MetadataWorkUnit]:
        """
        Track lineage between training jobs and their output models.
        Note: Model metadata is emitted by the model extractor during Model.list().
        This only tracks the training job relationship for later inclusion in model properties.
        """
        if job_meta.output_model and job_meta.output_model_version:
            job = job_meta.job
            job_urn = builder.make_data_process_instance_urn(
                self.name_formatter.format_job_name(entity_id=job.name)
            )

            model_name = self.name_formatter.format_model_name(
                entity_id=job_meta.output_model.name
            )
            model_urn = self.urn_builder.make_ml_model_urn(
                job_meta.output_model_version, model_name=model_name
            )
            model_group_urn = self.urn_builder.make_ml_model_group_urn(
                job_meta.output_model
            )

            # Track training job relationships (will be emitted when model is processed)
            self.model_usage_tracker.track_model_training_job(model_urn, job_urn)
            self.model_usage_tracker.track_model_group_training_job(
                model_group_urn, job_urn
            )

        return
        yield

    def _look_up_job(self, job: VertexAiResourceNoun) -> DetailResult[JobLookup]:
        def read() -> JobLookup:
            result_type = get_job_result_status(job)
            duration = self._get_job_duration_millis(job)
            return JobLookup(
                result_type=result_type,
                # A duration means the job has a create time.
                event_millis=(
                    datetime_to_ts_millis(job.create_time)
                    if duration is not None
                    else None
                ),
                duration_millis=duration,
            )

        return self._read_detail(DetailCalls.TRAINING_JOB_LOOKUP, read, item=job.name)

    @staticmethod
    def _read_listed_job(job: VertexAiResourceNoun) -> DetailResult[JobLookup]:
        # The listed resource holds the state and times; the SDK's `state` would
        # call GetCustomJob for each job.
        resource = job.gca_resource
        event_millis: Optional[int] = None
        duration_millis: Optional[int] = None
        if resource.end_time and resource.start_time and resource.create_time:
            event_millis = datetime_to_ts_millis(resource.create_time)
            duration_millis = datetime_to_ts_millis(resource.end_time) - event_millis
        elif resource.end_time:
            # An attempt that ended without starting: its end, with no duration.
            event_millis = datetime_to_ts_millis(resource.end_time)
        return DetailResult(
            value=JobLookup(
                result_type=get_custom_job_result_type(resource.state),
                event_millis=event_millis,
                duration_millis=duration_millis,
            ),
            keep_previous=False,
        )

    def _get_job_duration_millis(self, job: VertexAiResourceNoun) -> Optional[int]:
        create_time = job.create_time
        duration = None
        if (
            isinstance(job, _TrainingJob)
            and job.create_time
            and job.gca_resource.end_time
        ):
            end_time = job.gca_resource.end_time
            duration = datetime_to_ts_millis(end_time) - datetime_to_ts_millis(
                create_time
            )

        return int(duration) if duration else None

    def _build_training_job_urns_and_edges(
        self, job_meta: TrainingJobMetadata
    ) -> TrainingJobURNsAndEdges:
        dataset_urn = (
            self.urn_builder.make_dataset_urn(job_meta.input_dataset.name)
            if job_meta.input_dataset
            else None
        )

        model_urn = (
            self.urn_builder.make_ml_model_urn(
                model_version=job_meta.output_model_version,
                model_name=self.name_formatter.format_model_name(
                    entity_id=job_meta.output_model.name
                ),
            )
            if job_meta.output_model and job_meta.output_model_version
            else None
        )

        input_edges = [
            EdgeClass(destinationUrn=u) for u in (job_meta.external_input_urns or [])
        ]
        output_edges = [
            EdgeClass(destinationUrn=u) for u in (job_meta.external_output_urns or [])
        ]

        return TrainingJobURNsAndEdges(
            dataset_urn=dataset_urn,
            model_urn=model_urn,
            input_edges=input_edges,
            output_edges=output_edges,
        )

    def _extract_hyperparams_and_metrics(
        self, job_meta: TrainingJobMetadata
    ) -> MLMetrics:
        hyperparams: List[MLHyperParamClass] = []
        metrics: List[MLMetricClass] = []

        if self.config.extract_execution_metrics and job_meta.lineage:
            hyperparams = job_meta.lineage.hyperparams
            metrics = job_meta.lineage.metrics

            if hyperparams:
                logger.info(
                    f"Extracted {len(hyperparams)} hyperparameters from ML Metadata for job {job_meta.job.display_name}"
                )
            if metrics:
                logger.info(
                    f"Extracted {len(metrics)} metrics from ML Metadata for job {job_meta.job.display_name}"
                )

        return MLMetrics(hyperparams=hyperparams, metrics=metrics)

    def _gen_training_job_mcps(
        self,
        job_meta: TrainingJobMetadata,
        lookup: DetailResult[JobLookup],
        task_run_urn: Optional[str] = None,
    ) -> Iterable[MetadataWorkUnit]:
        job = job_meta.job
        job_id = self.name_formatter.format_job_name(entity_id=job.name)
        job_urn = builder.make_data_process_instance_urn(job_id)

        result_type = lookup.value.result_type if lookup.value else UNKNOWN_STATUS
        event_millis = lookup.value.event_millis if lookup.value else None
        duration = lookup.value.duration_millis if lookup.value else None

        created_time = datetime_to_ts_millis(job.create_time) if job.create_time else 0

        urns_and_edges = self._build_training_job_urns_and_edges(job_meta)
        dataset_urn = urns_and_edges.dataset_urn
        model_urn = urns_and_edges.model_urn
        external_input_edges = urns_and_edges.input_edges
        external_output_edges = urns_and_edges.output_edges

        if dataset_urn and model_urn:
            self.model_usage_tracker.track_model_training_data(model_urn, dataset_urn)

        ml_metrics = self._extract_hyperparams_and_metrics(job_meta)
        hyperparams = ml_metrics.hyperparams
        metrics = ml_metrics.metrics

        job_type = job.__class__.__name__
        if job_type in TrainingJobTypes.CUSTOM_TRAINING_PIPELINES:
            job_type = _custom_type(job.gca_resource)
        custom_properties = TrainingJobCustomProperties(
            job_type=job_type,
        ).to_custom_properties()
        if task_run_urn is not None:
            custom_properties[JOB_PIPELINE_TASK_RUN] = task_run_urn

        yield MetadataChangeProposalWrapper(
            entityUrn=job_urn,
            aspect=DataProcessInstancePropertiesClass(
                name=job.display_name,
                created=AuditStampClass(
                    time=created_time,
                    actor=get_actor_from_labels(getattr(job, "labels", None))
                    or builder.UNKNOWN_USER,
                ),
                externalUrl=self.url_builder.make_job_url(job.name),
                customProperties=custom_properties,
            ),
        ).as_workunit()

        yield MetadataChangeProposalWrapper(
            entityUrn=job_urn,
            aspect=MLTrainingRunPropertiesClass(
                externalUrl=self.url_builder.make_job_url(job.name),
                id=job.name,
                hyperParams=hyperparams if hyperparams else None,
                trainingMetrics=metrics if metrics else None,
            ),
        ).as_workunit()

        yield from self._yield_common_aspects(
            entity_urn=job_urn,
            subtype=MLAssetSubTypes.VERTEX_TRAINING_JOB,
            resource_category=ResourceCategory.TRAINING_JOBS,
            include_container=task_run_urn is None,
        )

        if task_run_urn is not None:
            yield MetadataChangeProposalWrapper(
                entityUrn=job_urn,
                aspect=DataProcessInstanceRelationshipsClass(
                    upstreamInstances=[], parentInstance=task_run_urn
                ),
            ).as_workunit()

        if dataset_urn or external_input_edges:
            yield MetadataChangeProposalWrapper(
                entityUrn=job_urn,
                aspect=DataProcessInstanceInputClass(
                    inputs=[],
                    inputEdges=(
                        ([EdgeClass(destinationUrn=dataset_urn)] if dataset_urn else [])
                        + external_input_edges
                    ),
                ),
            ).as_workunit()

        if model_urn or external_output_edges:
            yield MetadataChangeProposalWrapper(
                entityUrn=job_urn,
                aspect=DataProcessInstanceOutputClass(
                    outputs=[],
                    outputEdges=(
                        ([EdgeClass(destinationUrn=model_urn)] if model_urn else [])
                        + external_output_edges
                    ),
                ),
            ).as_workunit()

        if is_status_for_run_event_class(result_type) and event_millis is not None:
            yield MetadataChangeProposalWrapper(
                entityUrn=job_urn,
                aspect=DataProcessInstanceRunEventClass(
                    status=DataProcessRunStatusClass.COMPLETE,
                    timestampMillis=event_millis,
                    result=DataProcessInstanceRunResultClass(
                        type=result_type,
                        nativeResultType=self.platform,
                    ),
                    durationMillis=duration,
                ),
            ).as_workunit()

    def _list_datasets(self) -> Dict[str, VertexAiResourceNoun]:
        classes = [getattr(self.client.datasets, dtype) for dtype in DatasetTypes.all()]
        listed = list_messages(
            classes[0], self._caller, kind=DetailCalls.TRAINING_DATASETS
        )
        return {ds.name: ds for cls in classes for ds in build_listed(cls, listed)}

    def _ensure_datasets_cached(self) -> None:
        """Fetch and cache all datasets from Vertex AI, once per region."""
        if self.datasets is None:
            logger.info("Fetching Datasets from Vertex AI (once per region)")
            listed = self._read_detail.region_list(
                DetailCalls.TRAINING_DATASETS,
                self._list_datasets,
                ResourceKinds.DATASET,
                self._carry,
            )
            self.datasets = listed.value or {}
            logger.info(f"Cached {len(self.datasets)} datasets")

    def _search_dataset(self, dataset_id: str) -> Optional[VertexAiResourceNoun]:
        self._ensure_datasets_cached()
        assert self.datasets is not None
        return self.datasets.get(dataset_id)

    def _get_input_dataset_mcps(
        self, job_meta: TrainingJobMetadata
    ) -> Iterable[MetadataWorkUnit]:
        """Cache all datasets from Vertex AI and yield dataset workunits for this job."""
        self._ensure_datasets_cached()
        yield from self._get_dataset_workunits_from_job_metadata(job_meta)

    def _get_dataset_workunits_from_job_metadata(
        self, job_meta: TrainingJobMetadata
    ) -> Iterable[MetadataWorkUnit]:
        ds = job_meta.input_dataset

        if ds:
            dataset_urn = self.urn_builder.make_dataset_urn(ds.name)
            # A task artifact may name the project by its number, which the model
            # step learns only when it lists a model.
            self.model_usage_tracker.learn_project_number(
                project_number_from_resource_name(ds.resource_name)
            )

            dataset_props = DatasetPropertiesClass(
                name=ds.display_name,
                created=(
                    TimeStampClass(time=datetime_to_ts_millis(ds.create_time))
                    if ds.create_time
                    else None
                ),
                customProperties=DatasetCustomProperties(
                    resource_name=ds.resource_name,
                ).to_custom_properties(),
                qualifiedName=ds.resource_name,
            )

            if hasattr(ds, "description") and ds.description:
                dataset_props.description = ds.description

            yield MetadataChangeProposalWrapper(
                entityUrn=dataset_urn,
                aspect=dataset_props,
            ).as_workunit()
            # Marked once its properties are built, so a task run links only to a
            # dataset this run writes.
            self.model_usage_tracker.scope.written_dataset_ids.add(ds.name)

            yield from self._yield_common_aspects(
                entity_urn=dataset_urn,
                subtype=MLAssetSubTypes.VERTEX_DATASET,
                resource_category=ResourceCategory.DATASETS,
            )

    def _search_model_version(
        self, model: Model, model_version_str: str
    ) -> Optional[VersionInfo]:
        for listed in list_labelled_model_versions(
            model, self._caller, kind=DetailCalls.AUTOML_OUTPUT_MODEL
        ):
            if listed.version.version_id == model_version_str:
                return listed.version
        return None

    def _is_automl_job(self, job: VertexAiResourceNoun) -> bool:
        return any(
            automl_type in job.__class__.__name__
            for automl_type in ["AutoML", "AutoMl", "Automl"]
        )

    def _parse_automl_config(
        self, job: VertexAiResourceNoun
    ) -> Optional[AutoMLJobConfig]:
        try:
            return AutoMLJobConfig(**job.to_dict())
        except (TypeError, ValueError) as e:
            scope = self._get_scope()
            self.report.warning(
                title="AutoML job config could not be parsed",
                message="The job config could not be parsed, so its input dataset and output model links are not read. The job is written without them, or kept as it was when it cannot be written without them. The Vertex AI datasets still listed in the job's region are kept for this run.",
                context=scope_context(replace(scope, item=job.name), e),
                exc=e,
            )
            self._stopped.lost(
                replace(scope, kind=DetailCalls.AUTOML_JOB_CONFIG),
                ErrorKind.ITEM_LASTING,
                e,
            )
            # Which dataset the job names is unknown, but it is in the job's region,
            # so none that the region still lists may be removed as stale.
            self._ensure_datasets_cached()
            for dataset_id in self.datasets or {}:
                self._carry.keep_urn(self.urn_builder.make_dataset_urn(dataset_id))
            return None

    def _look_up_output_model(
        self, job: VertexAiResourceNoun, model_name: str, model_version_str: str
    ) -> DetailResult[Optional[OutputModel]]:
        def read() -> Optional[OutputModel]:
            # Not Model(model_name=...), whose constructor fetches (see call_vertex).
            resource = Model._empty_constructor(resource_name=model_name)
            gapic_model = call_vertex(
                resource.api_client.get_model,
                self._caller,
                kind=DetailCalls.AUTOML_OUTPUT_MODEL,
                name=model_name,
            )
            model: Model = Model._construct_sdk_resource_from_gapic(
                gapic_model, credentials=resource.credentials
            )
            model_version = self._search_model_version(model, model_version_str)
            if model and model_version:
                return OutputModel(model=model, version=model_version)
            return None

        return self._read_detail(DetailCalls.AUTOML_OUTPUT_MODEL, read, item=job.name)

    def _get_training_job_metadata(
        self, job: VertexAiResourceNoun, job_config: Optional[AutoMLJobConfig]
    ) -> TrainingJobMetadata:
        job_meta = TrainingJobMetadata(job=job)

        if (
            self.config.extract_execution_metrics
            or self.config.use_ml_metadata_for_lineage
        ):
            lineage_result = self._get_job_lineage_from_ml_metadata(job)
            if lineage_result:
                if lineage_result.keep_previous:
                    job_meta.keep_previous = True
                    return job_meta
                job_meta.lineage = lineage_result.value

        if self._is_automl_job(job):
            if job_config is None:
                return job_meta

            if job_config.inputDataConfig and job_config.inputDataConfig.datasetId:
                dataset_id = job_config.inputDataConfig.datasetId
                logger.info(
                    f"Found input dataset (id: {dataset_id}) for training job ({job.display_name})"
                )

                input_ds = self._search_dataset(dataset_id)
                if self._stopped.any_transient(
                    self._get_scope(), [DetailCalls.TRAINING_DATASETS]
                ):
                    job_meta.keep_previous = True
                    return job_meta
                if input_ds:
                    logger.info(
                        f"Found the name of input dataset ({input_ds.display_name}) with dataset id ({dataset_id})"
                    )
                    job_meta.input_dataset = input_ds

            if (
                job_config.modelToUpload
                and job_config.modelToUpload.name
                and job_config.modelToUpload.versionId
            ):
                output_result = self._look_up_output_model(
                    job,
                    job_config.modelToUpload.name,
                    job_config.modelToUpload.versionId,
                )
                if output_result.keep_previous:
                    job_meta.keep_previous = True
                    return job_meta
                if output_result.value:
                    logger.info(
                        f"Found output model (name:{output_result.value.model.display_name} id:{job_config.modelToUpload.versionId}) "
                        f"for training job: {job.display_name}"
                    )
                    job_meta.output_model = output_result.value.model
                    job_meta.output_model_version = output_result.value.version
        else:
            if job_meta.lineage:
                if job_meta.lineage.input_urns:
                    job_meta.external_input_urns = job_meta.lineage.input_urns
                    logger.info(
                        f"Extracted {len(job_meta.lineage.input_urns)} input URNs from ML Metadata for job {job.display_name}"
                    )

                if job_meta.lineage.output_urns:
                    job_meta.external_output_urns = job_meta.lineage.output_urns
                    logger.info(
                        f"Extracted {len(job_meta.lineage.output_urns)} output URNs from ML Metadata for job {job.display_name}"
                    )
            elif self.config.use_ml_metadata_for_lineage:
                logger.debug(
                    f"No lineage metadata found for CustomJob {job.display_name}. "
                    "Ensure job logs to ML Metadata for lineage tracking."
                )

        return job_meta
