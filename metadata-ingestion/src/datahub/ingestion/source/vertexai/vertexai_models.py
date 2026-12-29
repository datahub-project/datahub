import json
import logging
import threading
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import (
    AbstractSet,
    Annotated,
    Dict,
    FrozenSet,
    Iterable,
    Iterator,
    List,
    Literal,
    Optional,
    Protocol,
    Set,
    Tuple,
    Union,
)

from google.cloud.aiplatform import Endpoint, Experiment, ExperimentRun, Model
from google.cloud.aiplatform.base import VertexAiResourceNoun
from google.cloud.aiplatform.models import VersionInfo
from pydantic import BaseModel, ConfigDict, Field, PrivateAttr, SkipValidation

from datahub.emitter.mcp_builder import ProjectIdKey
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.vertexai.vertexai_constants import (
    DEFAULT_MODEL_ALIAS,
    PROJECT_NUMBER_PREFIX,
    MLMetadataDefaults,
    ResourceCategory,
    ResourceCategoryType,
)
from datahub.ingestion.source.vertexai.vertexai_pipeline_tree import TaskRun
from datahub.metadata.schema_classes import (
    DataProcessInstancePropertiesClass,
    EdgeClass,
    MLHyperParamClass,
    MLMetricClass,
    MLModelGroupPropertiesClass,
    MLModelPropertiesClass,
    TrainingDataClass,
)
from datahub.metadata.urns import DataFlowUrn, DataJobUrn, MlModelUrn
from datahub.utilities.file_backed_collections import (
    ConnectionWrapper,
    FileBackedDict,
)
from datahub.utilities.str_enum import StrEnum
from datahub.utilities.urns.urn import guess_entity_type

logger = logging.getLogger(__name__)


class ArtifactRefKind(StrEnum):
    MODEL = "MODEL"
    VERTEX_DATASET = "VERTEX_DATASET"
    EXTERNAL = "EXTERNAL"
    NOT_A_MODEL = "NOT_A_MODEL"
    UNPARSEABLE = "UNPARSEABLE"


# Frozen dataclasses rather than pydantic: one is held per task run.
@dataclass(frozen=True, slots=True)
class ModelRef:
    project: str  # project ID or number, as written
    region: str
    model_id: str
    version_id: Optional[str]
    alias: Optional[str]


@dataclass(frozen=True, slots=True)
class VertexDatasetRef:
    project: str
    region: str
    dataset_id: str


@dataclass(frozen=True, slots=True)
class ArtifactRef:
    kind: ArtifactRefKind
    model: Optional[ModelRef] = None
    dataset: Optional[VertexDatasetRef] = None


class StepKind(StrEnum):
    LEAF = "LEAF"
    IMPORTER = "IMPORTER"
    WRAPPER = "WRAPPER"


class RefRole(StrEnum):
    INPUT = "INPUT"
    OUTPUT = "OUTPUT"


@dataclass(frozen=True, slots=True)
class TaskRunRef:
    ref: ArtifactRef
    role: RefRole
    # True only for an output typed google.VertexModel, a producer's strongest evidence.
    typed_model_output: bool


@dataclass(frozen=True, slots=True)
class HeldTaskRun:
    run_urn: str
    pipeline_run_urn: str
    start_millis: Optional[int]
    end_millis: Optional[int]
    input_dataset_urns: Tuple[str, ...]
    output_dataset_urns: Tuple[str, ...]
    refs: Tuple[TaskRunRef, ...]
    # An experiment execution: it links to the versions it names but never
    # produces one, so it is not a producer candidate.
    execution: bool = False


@dataclass(frozen=True)
class PipelineRunRecord:
    run_urn: str
    billing_id: str


@dataclass(frozen=True)
class WrittenVersion:
    urn: str
    model_id: str
    version_id: str
    aliases: Tuple[str, ...]
    billing_id: Optional[str]
    create_millis: Optional[int]

    def made_since(self, millis: int) -> bool:
        return (self.create_millis or 0) >= millis


@dataclass(frozen=True)
class ProducerPick:
    producer_urn: Optional[str]
    # Only when there is no producer.
    reason: Optional[
        Literal[
            "run_not_read",
            "ambiguous",
            "no_label_no_candidate",
            # The one step that fits may not be the only one: older runs were not read.
            "guess_not_confirmed",
        ]
    ] = None
    # The steps an ambiguous pick could not choose between.
    tied: FrozenSet[str] = frozenset()
    # Every step read today that may have made a version without a label.
    fitting: FrozenSet[str] = frozenset()


# A join reads held runs a page at a time, so a large scope is never loaded whole.
_HELD_RUNS_PAGE = 1000


def _output_model_ids(run: HeldTaskRun) -> Set[str]:
    if run.execution:
        return set()
    return {
        held.ref.model.model_id
        for held in run.refs
        if held.role == RefRole.OUTPUT and held.ref.model is not None
    }


@dataclass
class _HeldRunTables:
    db: ConnectionWrapper
    # (sequence, run) by run URN. The sequence keeps the order runs were held:
    # rowids are only assigned when the cache flushes.
    runs: FileBackedDict[Tuple[int, HeldTaskRun]]
    # (sequence, model id, run URN) for each model a run names as an output.
    outputs: FileBackedDict[Tuple[int, str, str]]
    # The record phase 1 wrote for each held experiment execution; the join adds
    # its version facts to a copy of it.
    properties: FileBackedDict[DataProcessInstancePropertiesClass]

    @classmethod
    def open(cls) -> "_HeldRunTables":
        db = ConnectionWrapper()
        return cls(
            db=db,
            runs=FileBackedDict(
                shared_connection=db,
                tablename="held_runs",
                extra_columns={
                    "seq": lambda value: value[0],
                    # An execution is never a candidate for its run's producer.
                    "pipeline_run_urn": lambda value: (
                        None if value[1].execution else value[1].pipeline_run_urn
                    ),
                },
            ),
            outputs=FileBackedDict(
                shared_connection=db,
                tablename="held_outputs",
                extra_columns={
                    "seq": lambda value: value[0],
                    "model_id": lambda value: value[1],
                    "run_urn": lambda value: value[2],
                },
            ),
            properties=FileBackedDict(
                shared_connection=db,
                tablename="execution_properties",
                serializer=lambda value: json.dumps(value.to_obj()),
                deserializer=lambda value: DataProcessInstancePropertiesClass.from_obj(
                    json.loads(value)
                ),
            ),
        )


class HeldRuns:
    """The task runs a project and region holds until its model step has written,
    in a temporary SQLite file so their number does not grow memory. The file is
    opened by the first held run and removed by close(). Phase 1 holds runs from
    worker threads, so every access takes the lock."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._tables: Optional[_HeldRunTables] = None
        self._sequence = 0
        self.count = 0

    def _open(self) -> _HeldRunTables:
        if self._tables is None:
            self._tables = _HeldRunTables.open()
        return self._tables

    def put(self, run: HeldTaskRun) -> bool:
        """Holds the run; False when it replaced a copy held under the same URN, which
        then moves to the end."""
        with self._lock:
            tables = self._open()
            earlier = tables.runs.get(run.run_urn)
            if earlier is not None:
                for model_id in _output_model_ids(earlier[1]):
                    del tables.outputs[f"{model_id}\n{run.run_urn}"]
            self._sequence += 1
            tables.runs[run.run_urn] = (self._sequence, run)
            for model_id in _output_model_ids(run):
                tables.outputs[f"{model_id}\n{run.run_urn}"] = (
                    self._sequence,
                    model_id,
                    run.run_urn,
                )
            if earlier is None:
                self.count += 1
            return earlier is None

    def for_pipeline_run(self, pipeline_run_urn: str) -> List[HeldTaskRun]:
        with self._lock:
            if self._tables is None:
                return []
            runs = self._tables.runs
            return [
                runs.deserializer(row["value"])[1]
                for row in runs.sql_query(
                    f"SELECT value FROM {runs.tablename} WHERE pipeline_run_urn = ? ORDER BY seq",
                    (pipeline_run_urn,),
                )
            ]

    def with_output_model(self, model_id: str) -> List[HeldTaskRun]:
        with self._lock:
            if self._tables is None:
                return []
            runs, outputs = self._tables.runs, self._tables.outputs
            return [
                runs.deserializer(row["value"])[1]
                for row in outputs.sql_query(
                    f"SELECT r.value FROM {outputs.tablename} o"
                    f" JOIN {runs.tablename} r ON r.key = o.run_urn"
                    " WHERE o.model_id = ? ORDER BY o.seq",
                    (model_id,),
                    refs=[runs],
                )
            ]

    def runs(self) -> Iterator[HeldTaskRun]:
        """Every held run, in the order held."""
        after = 0
        while True:
            with self._lock:
                if self._tables is None:
                    return
                runs = self._tables.runs
                page: List[Tuple[int, HeldTaskRun]] = [
                    runs.deserializer(row["value"])
                    for row in runs.sql_query(
                        f"SELECT value FROM {runs.tablename} WHERE seq > ? ORDER BY seq LIMIT ?",
                        (after, _HELD_RUNS_PAGE),
                    )
                ]
            if not page:
                return
            after = page[-1][0]
            for _, run in page:
                yield run

    def put_properties(
        self, run_urn: str, properties: DataProcessInstancePropertiesClass
    ) -> None:
        with self._lock:
            self._open().properties[run_urn] = properties

    def properties_of(
        self, run_urn: str
    ) -> Optional[DataProcessInstancePropertiesClass]:
        with self._lock:
            if self._tables is None:
                return None
            return self._tables.properties.get(run_urn)

    def close(self) -> None:
        with self._lock:
            tables, self._tables = self._tables, None
        if tables is not None:
            try:
                tables.db.close()
            except Exception:
                logger.warning(
                    "Could not remove the held task runs file", exc_info=True
                )


@dataclass
class ScopeLinks:
    """What one project and region holds back for the join after its model step."""

    project_id: str = ""
    region: str = ""
    # Learned from a listed model's resource name; artifact URIs may name the project by it.
    project_number: Optional[str] = None
    # Held runs live in a temporary file, so scopes compare on their other fields.
    held: HeldRuns = field(default_factory=HeldRuns, compare=False)
    pipeline_runs: Dict[str, PipelineRunRecord] = field(default_factory=dict)
    written_versions: Dict[Tuple[str, str], WrittenVersion] = field(
        default_factory=dict
    )
    written_model_ids: Set[str] = field(default_factory=set)
    # Aliases are unique within a model, so (model id, alias) names one version.
    versions_by_alias: Dict[Tuple[str, str], WrittenVersion] = field(
        default_factory=dict
    )
    written_dataset_ids: Set[str] = field(default_factory=set)
    # From a version URN to the URN of the run that produced it.
    producers: Dict[str, str] = field(default_factory=dict)
    kept_model_ids: Set[str] = field(default_factory=set)
    # Kept models whose version list is lost to a lasting error of Google's, as a stop skipped it or not.
    lost_model_ids: Set[str] = field(default_factory=set)
    kept_dataset_ids: Set[str] = field(default_factory=set)
    # Held runs the join has finished, written or kept as stored.
    joined_runs: int = 0


def project_number_from_resource_name(name: str) -> Optional[str]:
    match = PROJECT_NUMBER_PREFIX.match(name)
    return match.group("number") if match else None


class GapicListRequest(BaseModel):
    parent: str
    filter: Optional[str] = None
    order_by: Optional[str] = None


class YieldCommonAspectsProtocol(Protocol):
    """Protocol for the yield_common_aspects function signature."""

    def __call__(
        self,
        entity_urn: str,
        subtype: str,
        include_container: bool = True,
        include_platform: bool = True,
        resource_category: Optional[ResourceCategoryType] = None,
        include_subtypes: bool = True,
    ) -> Iterable[MetadataWorkUnit]:
        pass


class VertexAIResourceCategoryKey(ProjectIdKey):
    """Container key for Vertex AI resource categories (Models, Training Jobs, etc.)."""

    category: ResourceCategoryType


class ModelGroupKey(ProjectIdKey):
    """Container key for a Vertex AI model group."""

    model_group_name: str


@dataclass(frozen=True)
class FlowRun:
    """What one pipeline run shows of its pipeline."""

    name: str
    create_millis: int
    flow_urn: str
    step_urns: FrozenSet[str]


class PipelineContainerKey(ProjectIdKey):
    """Container key for a Vertex AI pipeline."""

    pipeline_name: str

    def parent_key(self) -> Optional[VertexAIResourceCategoryKey]:
        return VertexAIResourceCategoryKey(
            project_id=self.project_id,
            platform=self.platform,
            instance=self.instance,
            env=self.env,
            category=ResourceCategory.PIPELINES,
        )


class ExecutionMetadata(BaseModel):
    """Metadata for an execution."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    execution_name: str
    hyperparams: List[MLHyperParamClass] = Field(default_factory=list)
    metrics: List[MLMetricClass] = Field(default_factory=list)
    custom_properties: Dict[str, str] = Field(default_factory=dict)


class LineageMetadata(BaseModel):
    """Metadata for lineage tracking."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    input_urns: List[str] = Field(
        default_factory=list
    )  # Can be DatasetUrn or MlModelUrn
    output_urns: List[str] = Field(
        default_factory=list
    )  # Can be DatasetUrn or MlModelUrn
    hyperparams: List[MLHyperParamClass] = Field(default_factory=list)
    metrics: List[MLMetricClass] = Field(default_factory=list)

    def merge(self, other: "LineageMetadata") -> None:
        self.input_urns.extend(other.input_urns)
        self.output_urns.extend(other.output_urns)
        self.hyperparams.extend(other.hyperparams)
        self.metrics.extend(other.metrics)

    def deduplicate(self) -> None:
        self.input_urns = list(set(self.input_urns))
        self.output_urns = list(set(self.output_urns))
        hyperparam_dict = {hp.name: hp for hp in self.hyperparams}
        self.hyperparams = list(hyperparam_dict.values())
        metric_dict = {m.name: m for m in self.metrics}
        self.metrics = list(metric_dict.values())


class MLMetadataConfig(BaseModel):
    """Configuration for ML Metadata service."""

    project_id: str
    region: str
    metadata_store: str = "default"
    enable_lineage_extraction: bool = True
    enable_metrics_extraction: bool = True
    max_executions_per_job: Optional[int] = None
    max_execution_search_limit: int = MLMetadataDefaults.MAX_EXECUTION_SEARCH_RESULTS

    def get_parent_path(self) -> str:
        return MLMetadataDefaults.METADATA_STORE_PATH_TEMPLATE.format(
            project_id=self.project_id,
            region=self.region,
            metadata_store=self.metadata_store,
        )


class TrainingJobMetadata(BaseModel):
    """Metadata for a Vertex AI training job.

    Note: Google Cloud SDK types use SkipValidation to allow both real objects
    and test mocks while preserving type hints for IDE support.
    """

    model_config = ConfigDict(arbitrary_types_allowed=True, extra="forbid")

    job: Annotated[VertexAiResourceNoun, SkipValidation()]
    input_dataset: Optional[Annotated[VertexAiResourceNoun, SkipValidation()]] = None
    output_model: Optional[Annotated[Model, SkipValidation()]] = None
    output_model_version: Optional[Annotated[VersionInfo, SkipValidation()]] = None
    external_input_urns: Optional[List[str]] = None
    external_output_urns: Optional[List[str]] = None
    # A detail was unreadable for now: the job is not written, its previous version stays.
    keep_previous: bool = False
    lineage: Optional[LineageMetadata] = None


class ModelMetadata(BaseModel):
    """Metadata for a Vertex AI model.

    Note: Google Cloud SDK types use SkipValidation to allow both real objects
    and test mocks while preserving type hints for IDE support.
    """

    model_config = ConfigDict(arbitrary_types_allowed=True, extra="forbid")

    model: Annotated[Model, SkipValidation()]
    model_version: Annotated[VersionInfo, SkipValidation()]
    training_job_urn: Optional[str] = None
    training_data_urns: Optional[List[str]] = None
    endpoints: Optional[List[Annotated[Endpoint, SkipValidation()]]] = None


class ExperimentMetadata(BaseModel):
    """Metadata for a Vertex AI experiment.

    Note: Google Cloud SDK types use SkipValidation to allow both real objects
    and test mocks while preserving type hints for IDE support.
    """

    model_config = ConfigDict(arbitrary_types_allowed=True)

    experiment: Annotated[Experiment, SkipValidation()]
    name: str
    update_time: Optional[datetime] = None


class ExperimentRunMetadata(BaseModel):
    """Metadata for a Vertex AI experiment run.

    Note: Google Cloud SDK types use SkipValidation to allow both real objects
    and test mocks while preserving type hints for IDE support.
    """

    model_config = ConfigDict(arbitrary_types_allowed=True)

    run: Annotated[ExperimentRun, SkipValidation()]
    name: str
    update_time: Optional[datetime] = None
    experiment_name: str


class PipelineTaskArtifacts(BaseModel):
    """Artifacts (datasets and Vertex AI references) for a pipeline task."""

    input_dataset_urns: List[str] = Field(default_factory=list)
    output_dataset_urns: List[str] = Field(default_factory=list)
    refs: List[TaskRunRef] = Field(default_factory=list)


class PipelineTaskMetadata(BaseModel):
    """Metadata for a step of a Vertex AI pipeline."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    path: str
    shown_name: str
    parent_path: Optional[str]
    urn: DataJobUrn
    upstreams: Optional[List[DataJobUrn]] = None
    # Artifacts of every run of the step in this pipeline run, for its lineage.
    input_dataset_urns: Optional[List[str]] = None
    output_dataset_urns: Optional[List[str]] = None


class PipelineTaskRunMetadata(BaseModel):
    """A run of a step and the artifacts of its own task detail."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    run: Annotated[TaskRun, SkipValidation()]
    artifacts: PipelineTaskArtifacts


class PipelineMetadata(BaseModel):
    """Metadata for a Vertex AI pipeline."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    name: str
    display_name: str
    resource_name: str
    tasks: List[PipelineTaskMetadata]
    task_runs: List[PipelineTaskRunMetadata]
    urn: DataFlowUrn
    id: Optional[str] = None
    labels: Optional[Dict[str, str]] = None
    create_time: Optional[datetime] = None
    update_time: Optional[datetime] = None
    duration: Optional[timedelta] = None
    region: Optional[str] = None


class RunTimestamps(BaseModel):
    """Timestamps for an experiment run."""

    created_time_ms: Optional[int] = Field(
        None, description="Created timestamp in milliseconds"
    )
    duration_ms: Optional[int] = Field(None, description="Duration in milliseconds")


class PipelineProperties(BaseModel):
    """Properties for pipeline custom properties."""

    resource_name: str = ""
    create_time: str = ""
    update_time: str = ""
    duration: str = ""
    location: str = ""
    labels: str = ""

    def to_custom_properties(self) -> Dict[str, str]:
        """Convert to custom properties dict."""
        return {k: v for k, v in self.model_dump().items() if v}


class ModelEvaluationCustomProperties(BaseModel):
    """Custom properties for model evaluation."""

    evaluation_id: str = Field(alias="evaluationId")
    model_name: str = Field(alias="modelName")
    model_resource_name: str = Field(alias="modelResourceName")

    model_config = ConfigDict(populate_by_name=True)

    def to_custom_properties(self) -> Dict[str, str]:
        """Convert to custom properties dict using camelCase keys."""
        return {
            "evaluationId": self.evaluation_id,
            "modelName": self.model_name,
            "modelResourceName": self.model_resource_name,
        }


class TrainingJobCustomProperties(BaseModel):
    """Custom properties for training jobs."""

    job_type: str = Field(alias="jobType")

    model_config = ConfigDict(populate_by_name=True)

    def to_custom_properties(self) -> Dict[str, str]:
        """Convert to custom properties dict."""
        return {"jobType": self.job_type}


class DatasetCustomProperties(BaseModel):
    """Custom properties for datasets."""

    resource_name: str = Field(alias="resourceName")

    model_config = ConfigDict(populate_by_name=True)

    def to_custom_properties(self) -> Dict[str, str]:
        """Convert to custom properties dict."""
        return {"resourceName": self.resource_name}


class EndpointDeploymentCustomProperties(BaseModel):
    """Custom properties for endpoint deployments."""

    display_name: str = Field(alias="displayName")

    model_config = ConfigDict(populate_by_name=True)

    def to_custom_properties(self) -> Dict[str, str]:
        """Convert to custom properties dict."""
        return {"displayName": self.display_name}


class MLModelCustomProperties(BaseModel):
    """Custom properties for ML models."""

    version_id: str = Field(alias="versionId")
    resource_name: str = Field(alias="resourceName")

    model_config = ConfigDict(populate_by_name=True)

    def to_custom_properties(self) -> Dict[str, str]:
        """Convert to custom properties dict."""
        return {
            "versionId": self.version_id,
            "resourceName": self.resource_name,
        }


class ArtifactURNs(BaseModel):
    """Input and output artifact URNs."""

    input_urns: List[str] = Field(default_factory=list)
    output_urns: List[str] = Field(default_factory=list)


class TrainingJobURNsAndEdges(BaseModel):
    """URNs and edges for training job inputs and outputs."""

    dataset_urn: Optional[str] = None
    model_urn: Optional[str] = None
    input_edges: List[EdgeClass] = Field(default_factory=list)
    output_edges: List[EdgeClass] = Field(default_factory=list)

    model_config = ConfigDict(arbitrary_types_allowed=True)


class MLMetrics(BaseModel):
    """Hyperparameters and metrics extracted from ML Metadata."""

    hyperparams: List[MLHyperParamClass] = Field(default_factory=list)
    metrics: List[MLMetricClass] = Field(default_factory=list)

    model_config = ConfigDict(arbitrary_types_allowed=True)


class InputDataConfig(BaseModel):
    """Input data configuration for AutoML training jobs."""

    datasetId: Optional[str] = Field(None, alias="datasetId")

    model_config = ConfigDict(populate_by_name=True)


class ModelToUpload(BaseModel):
    """Model upload configuration for AutoML training jobs."""

    name: Optional[str] = None
    versionId: Optional[str] = None

    model_config = ConfigDict(populate_by_name=True)


class AutoMLJobConfig(BaseModel):
    """Configuration for AutoML training jobs parsed from job.to_dict()."""

    inputDataConfig: Optional[InputDataConfig] = None
    modelToUpload: Optional[ModelToUpload] = None

    model_config = ConfigDict(populate_by_name=True, extra="ignore")


@dataclass
class StoredModelAspects:
    """What DataHub already holds for a model version or model group; None for
    an aspect it does not hold."""

    properties: Optional[Union[MLModelPropertiesClass, MLModelGroupPropertiesClass]]
    training_data: Optional[TrainingDataClass]


class ModelLineageRelationships(BaseModel):
    """Lineage relationships for a single model or model group."""

    training_jobs: List[str] = Field(default_factory=list)
    training_data_urns: List[str] = Field(default_factory=list)

    def add_training_job(self, job_urn: str) -> None:
        if job_urn not in self.training_jobs:
            self.training_jobs.append(job_urn)

    def set_training_job(self, job_urn: str) -> None:
        """Set the single training job (for models with one training job)."""
        if not self.training_jobs or job_urn not in self.training_jobs:
            self.training_jobs = [job_urn]

    def add_training_data(self, dataset_urn: str) -> None:
        if dataset_urn not in self.training_data_urns:
            self.training_data_urns.append(dataset_urn)


def model_version_base(urn: str) -> Optional[str]:
    """The model name of a model version URN, whose name ends in an underscore
    and a numeric version ID; None for any other URN."""
    if guess_entity_type(urn) != MlModelUrn.ENTITY_TYPE:
        return None
    base, _, version = MlModelUrn.from_string(urn).name.rpartition("_")
    return base if version.isdecimal() else None


class ModelUsageTracker(BaseModel):
    """Tracks ML Model and ML Model Group lineage relationships with DataJobs."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    relationships: Dict[str, ModelLineageRelationships] = Field(default_factory=dict)
    emitted_urns: Set[str] = Field(default_factory=set)
    skipped_lineage_urns: Set[str] = Field(default_factory=set)
    version_urns_by_model: Dict[str, Set[str]] = Field(default_factory=dict)
    # A clean read links a group to a job only once it finds the job's output
    # version; a kept job's link waits until the model step writes that version.
    kept_jobs_by_version: Dict[str, Set[str]] = Field(default_factory=dict)
    # Without a started scope, held runs go to an empty one nobody joins.
    scope: ScopeLinks = Field(default_factory=ScopeLinks)
    # Phase 1 holds pipeline task runs and experiment executions from two threads.
    _lock: threading.Lock = PrivateAttr(default_factory=threading.Lock)

    def start_scope(self, project_id: str, region: str) -> None:
        self.scope.held.close()
        self.scope = ScopeLinks(project_id=project_id, region=region)

    def hold_task_run(self, run: HeldTaskRun) -> bool:
        """Holds the run; False when it replaced one held under the same URN. A paged
        listing can return a run twice, and two copies of one step would tie as producers."""
        with self._lock:
            return self.scope.held.put(run)

    def hold(self, run: HeldTaskRun, resource_name: str) -> bool:
        """Holds a run read in phase 1. Its artifacts may name Vertex resources by the
        project number, so the scope learns it from the run's own resource name even
        when no model or dataset was read to learn it."""
        self.learn_project_number(project_number_from_resource_name(resource_name))
        return self.hold_task_run(run)

    def record_pipeline_run(self, record: PipelineRunRecord) -> None:
        with self._lock:
            self.scope.pipeline_runs[record.billing_id] = record

    def learn_project_number(self, number: Optional[str]) -> None:
        if number is not None:
            with self._lock:
                self.scope.project_number = number

    def record_written_version(self, version: WrittenVersion) -> None:
        with self._lock:
            scope = self.scope
            scope.written_versions[(version.model_id, version.version_id)] = version
            scope.written_model_ids.add(version.model_id)
            # A listing that wrote the model's versions settles a lost listing of it, in either order.
            if version.model_id in scope.lost_model_ids:
                scope.lost_model_ids.discard(version.model_id)
                scope.kept_model_ids.discard(version.model_id)
            for alias in version.aliases:
                scope.versions_by_alias[(version.model_id, alias)] = version

    def in_scope(self, ref: Union[ModelRef, VertexDatasetRef]) -> bool:
        return ref.region == self.scope.region and ref.project in (
            self.scope.project_id,
            self.scope.project_number,
        )

    def resolve_model_ref(self, ref: ModelRef) -> Optional[WrittenVersion]:
        """The version a reference names, if it is in scope and was written: by its
        version ID, by the version holding its alias, or by the holder of `default`."""
        if not self.in_scope(ref):
            return None
        if ref.version_id is not None:
            return self.scope.written_versions.get((ref.model_id, ref.version_id))
        alias = ref.alias or DEFAULT_MODEL_ALIAS
        return self.scope.versions_by_alias.get((ref.model_id, alias))

    def _producer_candidates(
        self,
        version: WrittenVersion,
        runs: Iterable[HeldTaskRun],
        *,
        timed: bool = False,
    ) -> List[HeldTaskRun]:
        """Runs whose output names the version.

        A typed model output beats an untyped one, which counts only for a step whose
        run contains the version's creation. With `timed`, typed outputs need that
        too, so one that fails it does not block an untyped one that passes.
        """

        def names_version(run: HeldTaskRun, typed: bool) -> bool:
            for held in run.refs:
                if (
                    held.role == RefRole.OUTPUT
                    and held.typed_model_output == typed
                    and held.ref.kind == ArtifactRefKind.MODEL
                    and held.ref.model is not None
                ):
                    resolved = self.resolve_model_ref(held.ref.model)
                    if resolved is not None and resolved.urn == version.urn:
                        return True
            return False

        typed_runs = [
            run
            for run in runs
            if names_version(run, typed=True)
            and (not timed or self._created_within(version, run))
        ]
        if typed_runs:
            return typed_runs
        return [
            run
            for run in runs
            if names_version(run, typed=False) and self._created_within(version, run)
        ]

    @staticmethod
    def _created_within(version: WrittenVersion, run: HeldTaskRun) -> bool:
        return (
            version.create_millis is not None
            and run.start_millis is not None
            and run.end_millis is not None
            and run.start_millis <= version.create_millis <= run.end_millis
        )

    def pick_producer(
        self,
        version: WrittenVersion,
        window_start_millis: Optional[int] = None,
        shown: AbstractSet[str] = frozenset(),
    ) -> ProducerPick:
        """The step or run that made the version. With `window_start_millis`, only the
        runs that changed since then were read: a step then counts by its times alone
        only for a version made since then, or when it is one of the `shown` steps."""
        if version.billing_id is not None:
            record = self.scope.pipeline_runs.get(version.billing_id)
            if record is None:
                return ProducerPick(None, "run_not_read")
            candidates = self._producer_candidates(
                version, self.scope.held.for_pipeline_run(record.run_urn)
            )
            if len(candidates) > 1:
                candidates = [c for c in candidates if self._created_within(version, c)]
            if len(candidates) == 1:
                return ProducerPick(candidates[0].run_urn)
            return ProducerPick(record.run_urn)

        candidates = self._producer_candidates(
            version,
            self.scope.held.with_output_model(version.model_id),
            timed=True,
        )
        fitting = frozenset(run.run_urn for run in candidates)
        if len(candidates) == 1:
            if (
                window_start_millis is None
                or version.made_since(window_start_millis)
                or fitting <= shown
            ):
                return ProducerPick(candidates[0].run_urn, fitting=fitting)
            return ProducerPick(None, "guess_not_confirmed", fitting=fitting)
        if candidates:
            return ProducerPick(None, "ambiguous", tied=fitting, fitting=fitting)
        return ProducerPick(None, "no_label_no_candidate")

    def unjoined_runs(self) -> int:
        return self.scope.held.count - self.scope.joined_runs

    def end_scope(self) -> None:
        self.scope.held.close()
        self.scope = ScopeLinks()

    def _get_or_create_relationships(self, urn: str) -> ModelLineageRelationships:
        if urn not in self.relationships:
            self.relationships[urn] = ModelLineageRelationships()
            model_name = model_version_base(urn)
            if model_name is not None:
                self.version_urns_by_model.setdefault(model_name, set()).add(urn)
        return self.relationships[urn]

    def track_model_group_training_job(
        self, model_group_urn: str, training_job_urn: str
    ) -> None:
        self._get_or_create_relationships(model_group_urn).add_training_job(
            training_job_urn
        )

    def track_kept_job_of_version(self, model_urn: str, training_job_urn: str) -> None:
        self.kept_jobs_by_version.setdefault(model_urn, set()).add(training_job_urn)

    def kept_jobs_of_version(self, model_urn: str) -> Set[str]:
        return self.kept_jobs_by_version.get(model_urn, set())

    def track_model_training_job(self, model_urn: str, training_job_urn: str) -> None:
        self._get_or_create_relationships(model_urn).set_training_job(training_job_urn)

    def track_model_training_data(self, model_urn: str, dataset_urn: str) -> None:
        self._get_or_create_relationships(model_urn).add_training_data(dataset_urn)

    def get_model_training_data(self, model_urn: str) -> List[str]:
        return (
            self.relationships[model_urn].training_data_urns
            if model_urn in self.relationships
            else []
        )

    def get_model_group_training_jobs(self, model_group_urn: str) -> List[str]:
        return (
            self.relationships[model_group_urn].training_jobs
            if model_group_urn in self.relationships
            else []
        )

    def get_model_training_job(self, model_urn: str) -> Optional[str]:
        if model_urn in self.relationships:
            jobs = self.relationships[model_urn].training_jobs
            return jobs[0] if jobs else None
        return None

    def mark_emitted(self, urn: str) -> None:
        """Mark a URN as having been emitted (to avoid duplicates in incremental mode)."""
        self.emitted_urns.add(urn)

    def skip_pending_lineage(self, urns: List[str]) -> None:
        """Keep tracking these URNs' links but never report them as pending."""
        self.skipped_lineage_urns.update(urns)

    def skip_pending_lineage_of_model(self, model_name: str, group_urn: str) -> None:
        """Skips the tracked links of every version of a model and of its group."""
        tracked = [group_urn, *self.version_urns_by_model.get(model_name, ())]
        self.skip_pending_lineage([urn for urn in tracked if urn in self.relationships])

    def get_pending_lineage_urns(self) -> List[str]:
        """
        Get all URNs with tracked lineage that haven't been emitted yet.
        Used in incremental mode to emit lineage updates for models that weren't re-processed.
        """
        return [
            urn
            for urn in self.relationships
            if urn not in self.emitted_urns
            and urn not in self.skipped_lineage_urns
            and (
                self.relationships[urn].training_jobs
                or self.relationships[urn].training_data_urns
            )
        ]
