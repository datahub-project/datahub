import contextlib
import importlib
import json
from contextlib import nullcontext
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import (
    Any,
    Callable,
    Dict,
    Iterator,
    List,
    Optional,
    Sequence,
    Tuple,
    Type,
    Union,
)
from unittest.mock import MagicMock, Mock, PropertyMock, patch

import google.cloud.aiplatform as aiplatform
import requests
from google.api_core.exceptions import RetryError, ServiceUnavailable
from google.auth.credentials import AnonymousCredentials
from google.cloud.aiplatform import (
    AutoMLTabularTrainingJob,
    CustomJob,
    Experiment,
    ExperimentRun,
    Model,
    ModelEvaluation,
    PipelineJob,
    datasets as aiplatform_datasets,
    initializer as vertex_initializer,
)
from google.cloud.aiplatform.base import VertexAiResourceNoun
from google.cloud.aiplatform.metadata import constants as metadata_constants
from google.cloud.aiplatform.metadata.artifact import Artifact as SdkArtifact
from google.cloud.aiplatform.metadata.execution import Execution
from google.cloud.aiplatform.models import Endpoint, VersionInfo
from google.cloud.aiplatform_v1 import PipelineTaskDetail
from google.cloud.aiplatform_v1.types import (
    Artifact,
    CustomJob as CustomJobType,
    DeployedModel,
    Endpoint as EndpointProto,
    Event,
    Execution as ExecutionProto,
    JobState,
    LineageSubgraph,
    PipelineJob as PipelineJobType,
    PipelineState,
)

from datahub._codegen.aspect import _Aspect
from datahub.ingestion.api.source import Source
from datahub.ingestion.run.pipeline import Pipeline
from datahub.ingestion.sink.file import FileSink
from datahub.ingestion.source.vertexai.vertexai_experiment_extractor import (
    VertexAIExperimentExtractor,
    _ExecutionArtifacts,
)
from datahub.ingestion.source.vertexai.vertexai_pipeline_extractor import PackedRun
from datahub.ingestion.source.vertexai.vertexai_report import VertexAISourceReport
from datahub.ingestion.source.vertexai.vertexai_utils import (
    ListedMessages,
    QuotaKey,
    QuotaRetryBudget,
    RateLimiterLike,
    VertexCaller,
)
from datahub.metadata.schema_classes import (
    ExecutionRequestResultClass,
    StructuredExecutionReportClass,
    SystemMetadataClass,
)
from tests.test_helpers.graph_helpers import MockDataHubGraph

PIPELINE_TASKS_FIXTURE_DIR = Path(__file__).parent / "pipeline_tasks"
PIPELINE_MODULE = "datahub.ingestion.source.vertexai.vertexai_pipeline_extractor"
_EXTRACTOR_MODULES = [
    "datahub.ingestion.source.vertexai.vertexai_model_extractor",
    PIPELINE_MODULE,
    "datahub.ingestion.source.vertexai.vertexai_training_extractor",
]

MOCK_CREATE_TIME = datetime(2022, 3, 21, 16, 0, 0, tzinfo=timezone.utc)
MOCK_UPDATE_TIME = datetime(2022, 3, 21, 16, 1, 40, tzinfo=timezone.utc)
MOCK_TASK_START_TIME = datetime(2022, 3, 21, 16, 0, 0, tzinfo=timezone.utc)
MOCK_TASK_END_TIME = datetime(2022, 3, 21, 16, 1, 40, tzinfo=timezone.utc)
# Vertex AI logs an experiment run's execution a few seconds after the model version it records.
MOCK_EXECUTION_CREATE_TIME = MOCK_CREATE_TIME + timedelta(seconds=14)


def gen_mock_model(
    num: int = 1,
    labels: Optional[Dict[str, str]] = None,
    list_model_evaluations_return: Optional[List] = None,
) -> Model:
    mock_model = MagicMock(spec=Model)
    mock_model.name = f"mock_prediction_model_{num}"
    mock_model.create_time = MOCK_CREATE_TIME
    mock_model.update_time = MOCK_UPDATE_TIME
    # The extractor reads the listed message, not the SDK property that fetches again
    mock_model.gca_resource = MagicMock(update_time=MOCK_UPDATE_TIME)
    mock_model.version_id = f"{num}"
    mock_model.display_name = f"mock_prediction_model_{num}_display_name"
    mock_model.description = f"mock_prediction_model_{num}_description"
    mock_model.resource_name = (
        f"projects/123/locations/us-central1/models/{num + 1}{num + 2}{num + 3}"
    )
    # labels is a property descriptor on the real class, so set it on the type
    if labels is not None:
        type(mock_model).labels = PropertyMock(return_value=labels)
    else:
        mock_model.labels = {}

    if list_model_evaluations_return is not None:
        mock_model.list_model_evaluations = Mock(
            return_value=list(list_model_evaluations_return)
        )

    # Mock version proto (fields _read_versions reads from the GAPIC listing)
    mock_version_proto = Mock()
    mock_version_proto.version_id = f"{num}"
    mock_version_proto.version_description = "test version"
    mock_version_proto.version_create_time = MOCK_CREATE_TIME
    mock_version_proto.version_update_time = MOCK_UPDATE_TIME
    mock_version_proto.display_name = f"mock_prediction_model_{num}_display_name"
    mock_version_proto.version_aliases = []
    mock_version_proto.name = f"{mock_model.resource_name}@{num}"

    mock_versioning_registry = Mock()
    mock_versioning_registry.model_resource_name = mock_model.resource_name
    mock_versioning_registry.client.list_model_versions.return_value = OnePagePager(
        [mock_version_proto]
    )

    object.__setattr__(mock_model, "versioning_registry", mock_versioning_registry)

    return mock_model


def sdk_model_class(
    model: Optional[Model] = None, error: Optional[Exception] = None
) -> MagicMock:
    """Stands in for `Model` in the training extractor: GetModel raises `error`,
    else the SDK object built from its reply is `model`, and one built from
    anything else is None."""
    sdk_model = MagicMock()
    get_model = sdk_model._empty_constructor.return_value.api_client.get_model
    if error is not None:
        get_model.side_effect = error
    reply = MagicMock(name="get_model_reply")
    get_model.return_value = reply

    def construct(gapic_model: object, **_: object) -> Optional[Model]:
        return model if gapic_model is reply else None

    sdk_model._construct_sdk_resource_from_gapic.side_effect = construct
    return sdk_model


def run_read_patches() -> List[Any]:
    """Patches that make the extractor read a mock run's executions and logged
    jobs, and a mock execution's artifacts, from the mock's own `get_executions`,
    `get_logged_custom_jobs`, `get_input_artifacts` and `get_output_artifacts`,
    the way a test sets them, instead of through GAPIC clients."""
    return [
        patch.object(
            VertexAIExperimentExtractor,
            "_read_run_executions",
            lambda self, experiment, run: list(run.get_executions()),
        ),
        patch.object(
            VertexAIExperimentExtractor,
            "_get_logged_custom_jobs",
            lambda self, run: list(run.get_logged_custom_jobs()),
        ),
        patch.object(
            VertexAIExperimentExtractor,
            "_read_execution_artifacts",
            lambda self, execution: _ExecutionArtifacts(
                inputs=list(execution.get_input_artifacts()),
                outputs=list(execution.get_output_artifacts()),
            ),
        ),
    ]


def datahub_http_error(status: int) -> requests.exceptions.HTTPError:
    """What get_entities raises when DataHub answers with `status`."""
    response = requests.Response()
    response.status_code = status
    return requests.exceptions.HTTPError(response=response)


class StoredAspectsGraph(MockDataHubGraph):
    """A DataHub that holds `entity_graph` and records each batched read; a read
    raises `read_error` when set. It took every record of the last ingestion."""

    def __init__(
        self, entity_graph: Optional[Dict[str, Dict[str, Any]]] = None
    ) -> None:
        super().__init__(entity_graph)
        self.reads: List[Tuple[str, List[str]]] = []
        self.read_error: Optional[Exception] = None

    def get_config(self) -> Dict[str, Any]:
        return {}

    def test_connection(self) -> None:
        return None

    def get_aspect(
        self, entity_urn: str, aspect_type: Type[_Aspect], version: int = 0
    ) -> Any:
        if aspect_type is ExecutionRequestResultClass:
            return ExecutionRequestResultClass(
                status="SUCCESS",
                structuredReport=StructuredExecutionReportClass(
                    type="CLI_INGEST",
                    serializedValue='{"sink": {"report": {"failures": []}}}',
                    contentType="application/json",
                ),
            )
        return super().get_aspect(entity_urn, aspect_type, version)

    def get_entities(
        self,
        entity_name: str,
        urns: List[str],
        aspects: Optional[List[str]] = None,
        with_system_metadata: bool = False,
    ) -> Dict[str, Dict[str, Tuple[_Aspect, Optional[SystemMetadataClass]]]]:
        self.reads.append((entity_name, list(urns)))
        if self.read_error is not None:
            raise self.read_error
        return super().get_entities(entity_name, urns, aspects, with_system_metadata)


def connect_to_datahub(stack: contextlib.ExitStack) -> None:
    """Gives a file-sink ingestion a DataHub that stores nothing."""
    stack.enter_context(
        patch.object(FileSink, "to_graph", return_value=StoredAspectsGraph())
    )
    # Telemetry would read the server config of the in-memory DataHub.
    stack.enter_context(patch("datahub.ingestion.run.pipeline.telemetry_instance"))


def gen_mock_models(num: int = 2) -> List[Model]:
    return [gen_mock_model(i) for i in range(1, num + 1)]


def gen_mock_training_custom_job(labels: Optional[Dict[str, str]] = None) -> CustomJob:
    mock_training_job = MagicMock(spec=CustomJob)
    mock_training_job.name = "mock_training_job"
    mock_training_job.create_time = MOCK_CREATE_TIME
    mock_training_job.update_time = MOCK_UPDATE_TIME
    mock_training_job.gca_resource.update_time = MOCK_UPDATE_TIME
    mock_training_job.gca_resource.create_time = MOCK_CREATE_TIME
    mock_training_job.display_name = "mock_training_job_display_name"
    mock_training_job.description = "mock_training_job_description"
    # labels is a property descriptor on the real class, so set it on the type
    if labels is not None:
        type(mock_training_job).labels = PropertyMock(return_value=labels)
    mock_training_job.labels = {}

    # modelToUpload.name must match gen_mock_model(1).resource_name to wire up training → model lineage
    mock_training_job.to_dict.return_value = {
        "jobSpec": {
            "output": {"artifactOutputUri": "gs://bucket/training-output/model"}
        },
        "modelToUpload": {
            "name": "projects/123/locations/us-central1/models/234",
            "versionId": "1",
        },
    }

    return mock_training_job


def gen_mock_training_automl_job() -> AutoMLTabularTrainingJob:
    mock_automl_job = MagicMock(spec=AutoMLTabularTrainingJob)
    mock_automl_job.name = "mock_auto_automl_tabular_job"
    mock_automl_job.create_time = MOCK_CREATE_TIME
    mock_automl_job.update_time = MOCK_UPDATE_TIME
    mock_automl_job.gca_resource.update_time = MOCK_UPDATE_TIME
    mock_automl_job.display_name = "mock_auto_automl_tabular_job_display_name"
    mock_automl_job.description = "mock_auto_automl_tabular_job_description"
    mock_automl_job.labels = {}

    # datasetId must match gen_mock_dataset().name; modelToUpload.name must match gen_mock_model(1).resource_name
    mock_automl_job.to_dict.return_value = {
        "inputDataConfig": {"datasetId": "2562882439508656128"},
        "modelToUpload": {
            "name": "projects/123/locations/us-central1/models/234",
            "versionId": "1",
        },
    }

    return mock_automl_job


def gen_mock_model_version(mock_model: Model) -> VersionInfo:
    version = "1"
    return VersionInfo(
        version_id=version,
        version_description="test",
        version_create_time=MOCK_CREATE_TIME,
        version_update_time=MOCK_UPDATE_TIME,
        model_display_name=mock_model.name,
        model_resource_name=mock_model.resource_name,
    )


def gen_mock_dataset() -> VertexAiResourceNoun:
    mock_dataset = MagicMock(spec=VertexAiResourceNoun)
    mock_dataset.name = "2562882439508656128"
    mock_dataset.create_time = MOCK_CREATE_TIME
    mock_dataset.update_time = MOCK_UPDATE_TIME
    mock_dataset.display_name = "mock_dataset_display_name"
    mock_dataset.description = "mock_dataset_description"
    mock_dataset.resource_name = "projects/123/locations/us-central1/datasets/456"
    return mock_dataset


def gen_mock_endpoint(serving: Sequence[str] = ()) -> Endpoint:
    """An endpoint as the listing returns it, with a deployed model for each
    model resource name in `serving`."""
    mock_endpoint = MagicMock(spec=Endpoint)
    mock_endpoint.description = "test_endpoint_description"
    mock_endpoint.display_name = "test_endpoint_display_name"
    mock_endpoint.name = "test-endpoint"
    mock_endpoint.create_time = MOCK_CREATE_TIME
    mock_endpoint._gca_resource = EndpointProto(
        name="projects/123/locations/us-central1/endpoints/test-endpoint",
        display_name=mock_endpoint.display_name,
        create_time=MOCK_CREATE_TIME,
        deployed_models=[DeployedModel(model=name) for name in serving],
    )
    return mock_endpoint


def gen_mock_experiment(num: int = 1) -> Experiment:
    mock_experiment = MagicMock(spec=Experiment)
    mock_experiment.name = f"mock_experiment_{num}"
    mock_experiment.create_time = MOCK_CREATE_TIME
    mock_experiment.update_time = MOCK_UPDATE_TIME
    mock_experiment.display_name = f"mock_experiment_{num}_display_name"
    mock_experiment.description = f"mock_experiment_{num}_description"
    mock_experiment.resource_name = (
        f"projects/123/locations/us-central1/experiments/{num}"
    )
    mock_experiment.dashboard_url = "https://console.cloud.google.com/vertex-ai/locations/us-central1/experiments/123"
    return mock_experiment


def gen_mock_experiment_run() -> ExperimentRun:
    mock_experiment_run = MagicMock(spec=ExperimentRun)
    mock_experiment_run.name = "mock_experiment_run"
    mock_experiment_run.create_time = MOCK_CREATE_TIME
    mock_experiment_run.update_time = MOCK_UPDATE_TIME
    mock_experiment_run.display_name = "mock_experiment_run_display_name"
    mock_experiment_run.description = "mock_experiment_run_description"
    mock_experiment_run._is_legacy_experiment_run.return_value = False

    # name must match gen_mock_training_custom_job().name to resolve the ExperimentRun → TrainingJob URN
    mock_logged_job = MagicMock()
    mock_logged_job.name = "mock_training_job"
    mock_experiment_run.get_logged_custom_jobs.return_value = [mock_logged_job]

    return mock_experiment_run


def gen_mock_task_detail(
    task_name: str,
    task_id: int,
    parent_task_id: int = 2,
    state: int = PipelineTaskDetail.State.SUCCEEDED,
    started: bool = True,
    end_time: Optional[datetime] = MOCK_TASK_END_TIME,
    input_uris: Sequence[str] = (),
    output_uris: Sequence[str] = (),
) -> PipelineTaskDetail:
    """A task detail as the API lists it. Defaults make it a started child of `gen_mock_root_task_detail()`."""

    def artifacts(uris: Sequence[str]) -> Dict[str, PipelineTaskDetail.ArtifactList]:
        return {
            f"artifact_{index}": PipelineTaskDetail.ArtifactList(
                artifacts=[Artifact(uri=uri)]
            )
            for index, uri in enumerate(uris)
        }

    detail = PipelineTaskDetail(
        task_id=task_id,
        parent_task_id=parent_task_id,
        task_name=task_name,
        state=state,
        create_time=MOCK_CREATE_TIME,
        inputs=artifacts(input_uris),
        outputs=artifacts(output_uris),
    )
    if started:
        detail.start_time = MOCK_TASK_START_TIME
    if end_time is not None:
        detail.end_time = end_time
    return detail


def gen_mock_root_task_detail() -> PipelineTaskDetail:
    """The detail of the pipeline run itself, which every real run lists."""
    return gen_mock_task_detail(
        "mock_pipeline_job", task_id=2, parent_task_id=0, end_time=None
    )


def gen_mock_pipeline_resource(
    update_time: datetime,
    start_time: Optional[datetime] = None,
    end_time: Optional[datetime] = None,
    state: int = PipelineState.PIPELINE_STATE_UNSPECIFIED,
) -> MagicMock:
    """The listed resource of a hand-built pipeline run, with a state and times."""
    gca_resource = MagicMock(spec=PipelineJobType)
    gca_resource.update_time = update_time
    gca_resource.start_time = start_time
    gca_resource.end_time = end_time
    gca_resource.state = state
    return gca_resource


def serve_task_details_from_mock(job: Any) -> None:
    """GetPipelineJob replies with whatever `job.task_details` holds when it is
    called, so a test can set the details, or make reading them raise."""
    job.api_client = MagicMock()
    job.api_client.get_pipeline_job.side_effect = lambda **_: MagicMock(
        job_detail=MagicMock(task_details=job.task_details)
    )


def get_mock_pipeline_job(pipeline_name: str = "Mock Pipeline") -> PipelineJob:
    mock_pipeline_job = MagicMock(spec=PipelineJob)
    mock_pipeline_job.name = "mock_pipeline_job"
    mock_pipeline_job.display_name = pipeline_name
    mock_pipeline_job.resource_name = (
        "projects/123/locations/us-central1/pipelineJobs/456"
    )
    mock_pipeline_job.labels = {"key1": "value1"}
    mock_pipeline_job.create_time = MOCK_CREATE_TIME
    mock_pipeline_job.update_time = MOCK_UPDATE_TIME
    mock_pipeline_job.location = "us-west2"
    gca_resource = gen_mock_pipeline_resource(
        MOCK_UPDATE_TIME,
        start_time=MOCK_CREATE_TIME,
        end_time=MOCK_UPDATE_TIME,
        state=PipelineState.PIPELINE_STATE_SUCCEEDED,
    )
    mock_pipeline_job.gca_resource = gca_resource
    # The URIs are the resource names of gen_mock_model(1) and (2), but a written
    # version is matched by the model's `name`, which the mock does not set to the
    # last segment of its resource name, and the URIs name region us-central1 while
    # this world reads us-west2. So neither reference links to a model.
    task_detail = gen_mock_task_detail(
        "reverse",
        task_id=1,
        input_uris=["projects/123/locations/us-central1/models/234"],
        output_uris=["projects/123/locations/us-central1/models/345"],
    )

    mock_pipeline_job.task_details = [task_detail, gen_mock_root_task_detail()]
    serve_task_details_from_mock(mock_pipeline_job)
    gca_resource.pipeline_spec = {
        "pipelineInfo": {"name": pipeline_name},
        "root": {
            "dag": {
                "tasks": {
                    "concat": {
                        "componentRef": {"name": "comp-concat"},
                        "taskInfo": {"name": "concat"},
                    },
                    "reverse": {
                        "componentRef": {"name": "comp-reverse"},
                        "inputs": {
                            "parameters": {
                                "a": {
                                    "taskOutputParameter": {
                                        "producerTask": "concat",
                                        "outputParameterKey": "Output",
                                    }
                                }
                            }
                        },
                        "taskInfo": {"name": "reverse"},
                        "dependentTasks": ["concat"],
                    },
                }
            }
        },
    }

    return mock_pipeline_job


def gen_pipeline_job_from_fixture(data: Dict[str, Any]) -> PipelineJob:
    gca_resource = PipelineJobType.from_json(
        json.dumps(data), ignore_unknown_fields=True
    )
    job = MagicMock(spec=PipelineJob)
    job.name = data["name"].split("/")[-1]
    job.resource_name = data["name"]
    job.display_name = data.get("displayName", "")
    job.labels = dict(gca_resource.labels)
    job.create_time = gca_resource.create_time
    job.update_time = gca_resource.update_time
    job.location = data["name"].split("/")[3]
    job.gca_resource = gca_resource
    job.task_details = list(gca_resource.job_detail.task_details)
    serve_task_details_from_mock(job)
    return job


def _parse_fixture_time(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def gen_custom_job_from_fixture(
    data: Dict[str, Any], *, state_raises: bool = False
) -> CustomJob:
    """A CustomJob mock; `to_dict` is the fixture's optional `to_dict` entry.

    With `state_raises`, reading the SDK's `state` property fails the test, as it
    would call GetCustomJob for real.
    """
    create_time = _parse_fixture_time(data["create_time"])
    update_time = _parse_fixture_time(data["update_time"])
    labels = data.get("labels", {})
    state = JobState(data["state"])

    gca_resource = CustomJobType(
        name=data["name"],
        display_name=data["display_name"],
        labels=labels,
        state=state,
        create_time=create_time,
        update_time=update_time,
    )
    if "start_time" in data:
        gca_resource.start_time = _parse_fixture_time(data["start_time"])
    if "end_time" in data:
        gca_resource.end_time = _parse_fixture_time(data["end_time"])

    job = MagicMock(spec=CustomJob)
    job.name = data["name"].split("/")[-1]
    job.resource_name = data["name"]
    job.display_name = data["display_name"]
    # labels is a property descriptor on the real class, so set it on the type
    type(job).labels = PropertyMock(return_value=labels)
    job.create_time = create_time
    job.update_time = update_time
    if state_raises:
        type(job).state = PropertyMock(
            side_effect=AssertionError("CustomJob.state read: it calls GetCustomJob")
        )
    else:
        job.state = state
    job.gca_resource = gca_resource
    job.to_dict.return_value = data.get(
        "to_dict", {"displayName": data["display_name"]}
    )
    return job


def run_pipeline_fixtures(
    fixtures: Sequence[Union[str, Dict[str, Any]]],
    sink_path: str,
    *,
    extra_custom_jobs: Sequence[Dict[str, Any]] = (),
    custom_job_state_raises: bool = False,
    extra_class_data: Optional[Dict[Type, List[Any]]] = None,
    after_run: Optional[Callable[[Source], None]] = None,
    allow_failures: bool = False,
    list_calls: Optional[Dict[str, int]] = None,
    **config: Any,
) -> VertexAISourceReport:
    """Run the Vertex AI source offline over fixtures, writing MCPs to `sink_path`.

    A fixture is the name of a file in `pipeline_tasks/` or an in-memory pipeline run
    (the same JSON as a file). Every named fixture is a pipeline run except
    "custom_jobs", which is the list of CustomJobs. `include_training_jobs` defaults
    to whether "custom_jobs" is in `fixtures`; any `config` entry overrides the
    source config. `extra_custom_jobs` are CustomJobs listed after those of
    "custom_jobs"; `custom_job_state_raises` makes every CustomJob mock fail when
    its `state` property is read. `extra_class_data` lists more SDK classes, such as
    `aiplatform.Model`, which are otherwise listed empty. `after_run` is called with the source once it has run.
    A run that records failures raises unless `allow_failures`. `list_calls`, when
    given, gets one count per listed SDK class.
    """

    def load(name: str) -> Any:
        return json.loads((PIPELINE_TASKS_FIXTURE_DIR / f"{name}.json").read_text())

    def pipeline_run(fixture: Union[str, Dict[str, Any]]) -> Dict[str, Any]:
        return load(fixture) if isinstance(fixture, str) else fixture

    class_data: Dict[Type, List[Any]] = {
        aiplatform.PipelineJob: [
            gen_pipeline_job_from_fixture(pipeline_run(fixture))
            for fixture in fixtures
            if fixture != "custom_jobs"
        ],
        aiplatform.CustomJob: [
            gen_custom_job_from_fixture(job_data, state_raises=custom_job_state_raises)
            for job_data in [
                *(load("custom_jobs") if "custom_jobs" in fixtures else []),
                *extra_custom_jobs,
            ]
        ],
    }
    class_data.update(extra_class_data or {})

    def list_class(cls: Type, _rate_limiter: Any, **_kwargs: Any) -> List[Any]:
        if list_calls is not None:
            list_calls[cls.__name__] = list_calls.get(cls.__name__, 0) + 1
        return class_data.get(cls, [])

    source_config: Dict[str, Any] = {
        "project_id": "my-project",
        "region": "us-central1",
        "include_models": False,
        "include_experiments": False,
        "include_evaluations": False,
        "include_training_jobs": "custom_jobs" in fixtures,
        "include_pipelines": True,
        "use_ml_metadata_for_lineage": False,
        "extract_execution_metrics": False,
        **config,
    }

    with contextlib.ExitStack() as exit_stack:
        exit_stack.enter_context(
            patch("google.auth.default", return_value=(None, None))
        )
        exit_stack.enter_context(patch("google.cloud.aiplatform.init"))
        for module in _EXTRACTOR_MODULES:
            exit_stack.enter_context(
                serve_listings(
                    module,
                    side_effect=list_class,
                )
            )
        pipeline = Pipeline.create(
            {
                "run_id": "vertexai-pipeline-tasks-test",
                "source": {"type": "vertexai", "config": source_config},
                "sink": {"type": "file", "config": {"filename": sink_path}},
            }
        )
        pipeline.run()
        if not allow_failures:
            pipeline.raise_from_status()
        report = pipeline.source.get_report()
        assert isinstance(report, VertexAISourceReport)
        if after_run is not None:
            after_run(pipeline.source)
        return report


def gen_mock_links_model() -> Model:
    """Model 4242 with three versions: AutoML-made (default), upload-made (champion), and a labelled one nothing names."""
    model = gen_mock_model(1)
    assert isinstance(model, MagicMock)
    model.name = "4242"
    model.display_name = "my-model"
    model.resource_name = "projects/123456789012/locations/us-central1/models/4242"
    protos = []
    for version_id, aliases, billing_id in (
        ("1", ["default"], None),
        ("2", ["champion"], "1000000000000000100"),
        ("3", [], "1000000000000000100"),
    ):
        proto = Mock()
        proto.version_id = version_id
        proto.version_description = "test version"
        proto.version_create_time = MOCK_CREATE_TIME
        proto.version_update_time = MOCK_UPDATE_TIME
        proto.display_name = "my-model"
        proto.version_aliases = aliases
        proto.labels = (
            {"vertex-ai-pipelines-run-billing-id": billing_id} if billing_id else {}
        )
        proto.name = f"{model.resource_name}@{version_id}"
        protos.append(proto)
    registry = Mock()
    registry.model_resource_name = model.resource_name
    registry.client.list_model_versions.return_value = OnePagePager(protos)
    object.__setattr__(model, "versioning_registry", registry)
    return model


def run_model_links_world(
    sink_path: str,
    overrides: Optional[Dict[str, object]] = None,
    *,
    edit_run: Optional[Callable[[Dict[str, Any]], None]] = None,
    stopped_second_run: bool = False,
    extra_runs: Sequence[Dict[str, Any]] = (),
    extra_training_jobs: Sequence[Any] = (),
    edit_versions: Optional[Callable[[List[Any]], None]] = None,
    after_run: Optional[Callable[[Source], None]] = None,
    allow_failures: bool = False,
    calls: Optional[Dict[str, int]] = None,
) -> VertexAISourceReport:
    """Run the source offline over the model links world, writing MCPs to `sink_path`.

    The world is the `model_links_run` pipeline run, model 4242 with three versions,
    an AutoML job that reads Vertex dataset 5150, and that dataset. `overrides`
    replace source config entries. `edit_run` changes the pipeline run's JSON before
    it is read; `extra_runs` are more pipeline runs, listed after it, and
    `extra_training_jobs` more AutoML jobs, listed after the first; `edit_versions` changes the
    model's version messages (aliases, labels and create times). With `stopped_second_run`, a second pipeline run is listed after the
    first whose task detail lookup exhausts its retries, which stops the lookups
    and so holds the region's models back. `calls`, when given, gets the number of
    times each API call was made, keyed by the RPC it stands for.
    """
    dataset = gen_mock_dataset()
    assert isinstance(dataset, MagicMock)
    dataset.name = "5150"
    dataset.resource_name = "projects/123456789012/locations/us-central1/datasets/5150"
    dataset.description = "my dataset"
    automl_job = gen_mock_training_automl_job()
    assert isinstance(automl_job, MagicMock)
    automl_job.to_dict.return_value = {
        "inputDataConfig": {"datasetId": "5150"},
        "modelToUpload": {
            "name": "projects/123456789012/locations/us-central1/models/4242",
            "versionId": "1",
        },
    }
    config: Dict[str, Any] = {
        "include_models": True,
        "include_training_jobs": True,
        **(overrides or {}),
    }
    links_model = gen_mock_links_model()
    registry: Any = links_model.versioning_registry
    if edit_versions is not None:
        edit_versions(registry.client.list_model_versions.return_value)
    run = json.loads((PIPELINE_TASKS_FIXTURE_DIR / "model_links_run.json").read_text())
    if edit_run is not None:
        edit_run(run)
    runs: List[Dict[str, Any]] = [run, *extra_runs]
    stopped: Dict[str, Any] = {}
    if stopped_second_run:
        stopped = json.loads(json.dumps(run))
        stopped["name"] = stopped["name"].replace("links-pipe", "stopped-pipe")
        stopped["displayName"] = "stopped-pipe"
        runs.append(stopped)

    build_unpatched = gen_pipeline_job_from_fixture
    list_calls: Dict[str, int] = {}
    task_detail_reads: List[int] = []

    def build_job(data: Dict[str, Any]) -> PipelineJob:
        job = build_unpatched(data)
        # The mock's class is its own, so only this job reads as stopped.
        job_type: Any = type(job)
        if data is stopped:
            job_type.task_details = PropertyMock(
                side_effect=RetryError(
                    "retries exhausted", cause=ServiceUnavailable("busy")
                )
            )
        else:
            details = job.task_details

            def read_task_details() -> Any:
                task_detail_reads.append(1)
                return details

            job_type.task_details = PropertyMock(side_effect=read_task_details)
        return job

    # The training extractor looks the AutoML output model up by name, which calls GetModel.
    sdk_model = sdk_model_class(links_model)
    get_model = sdk_model._empty_constructor.return_value.api_client.get_model
    with (
        patch(
            "datahub.ingestion.source.vertexai.vertexai_training_extractor.Model",
            new=sdk_model,
        ),
        patch(f"{__name__}.gen_pipeline_job_from_fixture", side_effect=build_job),
    ):
        report = run_pipeline_fixtures(
            runs,
            sink_path,
            extra_class_data={
                aiplatform.Model: [links_model],
                aiplatform.AutoMLTabularTrainingJob: [automl_job, *extra_training_jobs],
                aiplatform_datasets.TabularDataset: [dataset],
            },
            after_run=after_run,
            allow_failures=allow_failures,
            list_calls=list_calls,
            **config,
        )
    if calls is not None:
        calls.update(
            {
                **{f"List{name}": count for name, count in list_calls.items()},
                "GetPipelineJob": len(task_detail_reads),
                "GetModel": get_model.call_count,
                "ListModelVersions": registry.client.list_model_versions.call_count,
            }
        )
    return report


def gen_mock_model_evaluation(
    num: int = 1, display_name: Optional[str] = None
) -> ModelEvaluation:
    mock_evaluation = MagicMock(spec=ModelEvaluation)
    mock_evaluation.name = f"projects/123/locations/us/models/456/evaluations/{num}"
    if display_name is not None:
        type(mock_evaluation).display_name = PropertyMock(return_value=display_name)
    else:
        mock_evaluation.display_name = f"Evaluation {num}"
    mock_evaluation.create_time = MOCK_CREATE_TIME

    mock_evaluation.to_dict.return_value = {
        "name": mock_evaluation.name,
        "displayName": mock_evaluation.display_name,
        "metrics": {
            "auPrc": 0.95,
            "auRoc": 0.94,
            "logLoss": 0.15,
        },
        "metricSchemaUri": "gs://bucket/schema.json",
    }

    return mock_evaluation


def gen_mock_execution(name: str = "test-execution") -> Execution:
    """Generate a mock ML Metadata Execution object."""
    mock_execution = MagicMock(spec=Execution)
    mock_execution.name = (
        f"projects/123/locations/us/metadataStores/default/executions/{name}"
    )
    mock_execution.display_name = name
    mock_execution.metadata = {}

    return mock_execution


def gen_mock_experiment_execution(
    name: str,
    inputs: Sequence[str] = (),
    outputs: Sequence[str] = (),
    created: Optional[datetime] = MOCK_EXECUTION_CREATE_TIME,
) -> Execution:
    """An experiment run's execution in model 4242's project and region, with
    artifacts at these URIs."""
    execution = MagicMock(spec=Execution)
    execution.name = name
    execution.resource_name = f"projects/123456789012/locations/us-central1/metadataStores/default/executions/{name}"
    execution.state = MagicMock()
    execution.state.name = "COMPLETE"
    execution.create_time = created
    execution.gca_resource.update_time = (
        created + timedelta(minutes=1) if created else None
    )
    execution.labels = {}
    execution.get_input_artifacts.return_value = [
        gen_mock_metadata_artifact(f"input-{i}", uri) for i, uri in enumerate(inputs)
    ]
    execution.get_output_artifacts.return_value = [
        gen_mock_metadata_artifact(f"output-{i}", uri) for i, uri in enumerate(outputs)
    ]
    return execution


def gen_mock_metadata_artifact(
    name: str,
    uri: str = "",
    metadata: Optional[Dict[str, Any]] = None,
    sdk: bool = True,
) -> Union[SdkArtifact, Artifact]:
    """An execution's artifact as the SDK lists return it, a wrapper over a proto with
    no metadata struct unless one is given; with `sdk` off, the bare proto."""
    proto = Artifact(
        name=f"projects/123456789012/locations/us-central1/metadataStores/default/artifacts/{name}",
        uri=uri,
        **({"metadata": metadata} if metadata else {}),
    )
    if not sdk:
        return proto
    artifact = SdkArtifact._construct_sdk_resource_from_gapic(
        proto,
        project="my-project",
        location="us-central1",
        credentials=AnonymousCredentials(),
    )
    assert isinstance(artifact, SdkArtifact)
    return artifact


def gen_mock_artifact(uri: str, artifact_type: str = "input") -> Artifact:
    """Generate a mock ML Metadata Artifact object."""
    mock_artifact = Artifact(
        name=f"{artifact_type}-artifact",
        uri=uri,
        display_name=f"{artifact_type.title()} Artifact",
    )
    mock_artifact.schema_title = "system.Dataset"

    return mock_artifact


def gen_mock_event(artifact_name: str, event_type: str = "INPUT") -> Event:
    """Generate a mock ML Metadata Event object."""
    mock_event = Event(artifact=artifact_name)
    mock_event.type_.name = event_type

    return mock_event


# The real experiment run readers, reading the mock world through GAPIC fakes.


def with_metadata_node(run: Any) -> Any:
    """Gives a mock run the metadata node the real reader takes the names of its
    logged custom jobs from, as the SDK keeps them."""
    jobs = list(run.get_logged_custom_jobs.return_value or [])
    run._metadata_node = MagicMock(
        metadata={
            metadata_constants._CUSTOM_JOB_KEY: [
                {
                    metadata_constants._CUSTOM_JOB_RESOURCE_NAME: (
                        f"projects/123/locations/us-central1/customJobs/{job.name}"
                    )
                }
                for job in jobs
            ]
        }
    )
    return run


_RUN_EXECUTION_PROJECT, _RUN_EXECUTION_REGION = "123", "us-west2"
_RUN_EXECUTION_STORE = f"projects/{_RUN_EXECUTION_PROJECT}/locations/{_RUN_EXECUTION_REGION}/metadataStores/default"
RUN_EXECUTION = ExecutionProto(
    name=f"{_RUN_EXECUTION_STORE}/executions/run-execution",
    display_name="run-execution",
    schema_title="system.ContainerExecution",
    state=ExecutionProto.State.COMPLETE,
    create_time=MOCK_CREATE_TIME,
    update_time=MOCK_UPDATE_TIME,
)
# One storage-path input and one storage-path output: no model, no dataset.
RUN_EXECUTION_LINEAGE = LineageSubgraph(
    artifacts=[
        Artifact(
            name=f"{_RUN_EXECUTION_STORE}/artifacts/run-input",
            uri="gs://mock-bucket/run/input.csv",
            schema_title="system.Artifact",
        ),
        Artifact(
            name=f"{_RUN_EXECUTION_STORE}/artifacts/run-output",
            uri="gs://mock-bucket/run/output.csv",
            schema_title="system.Artifact",
        ),
    ],
    events=[
        Event(
            artifact=f"{_RUN_EXECUTION_STORE}/artifacts/run-input",
            type_=Event.Type.INPUT,
        ),
        Event(
            artifact=f"{_RUN_EXECUTION_STORE}/artifacts/run-output",
            type_=Event.Type.OUTPUT,
        ),
    ],
)


def with_run_execution(run: Any) -> Execution:
    """Gives a mock run RUN_EXECUTION, built as the SDK builds a listed one. The
    stand-ins read it and its artifacts through the run's and the execution's
    own getters; the real readers read the same through the listing and the
    client's lineage query."""
    execution = Execution._construct_sdk_resource_from_gapic(
        RUN_EXECUTION, project=_RUN_EXECUTION_PROJECT, location=_RUN_EXECUTION_REGION
    )
    assert isinstance(execution, Execution)
    artifacts: Dict[str, SdkArtifact] = {}
    for proto in RUN_EXECUTION_LINEAGE.artifacts:
        artifact = SdkArtifact._construct_sdk_resource_from_gapic(
            proto, project=_RUN_EXECUTION_PROJECT, location=_RUN_EXECUTION_REGION
        )
        assert isinstance(artifact, SdkArtifact)
        artifacts[proto.name] = artifact

    def of_type(event_type: int) -> List[SdkArtifact]:
        return [
            artifacts[event.artifact]
            for event in RUN_EXECUTION_LINEAGE.events
            if event.type_ == event_type
        ]

    object.__setattr__(
        execution, "get_input_artifacts", lambda: of_type(Event.Type.INPUT)
    )
    object.__setattr__(
        execution, "get_output_artifacts", lambda: of_type(Event.Type.OUTPUT)
    )
    run.get_executions.return_value = [execution]
    return execution


def with_metadata_context(experiment: Any) -> Any:
    """Gives a mock experiment the metadata context the real execution reader
    takes its metadata store from."""
    experiment._metadata_context = MagicMock(
        project=_RUN_EXECUTION_PROJECT, location=_RUN_EXECUTION_REGION
    )
    return experiment


def run_read_fakes() -> List[Any]:
    """Patches under which the real readers read a mock run: the GAPIC client
    answers GetCustomJob with the job the request names and the lineage query
    with RUN_EXECUTION_LINEAGE, and any other call fails, so an unexpected read
    shows."""
    client = MagicMock(spec=["get_custom_job", "query_execution_inputs_and_outputs"])
    client.get_custom_job.side_effect = lambda name, **_: CustomJobType(name=name)
    client.query_execution_inputs_and_outputs.return_value = RUN_EXECUTION_LINEAGE
    return [
        patch.object(
            vertex_initializer.global_config, "create_client", lambda **_: client
        )
    ]


def vertex_caller(
    rate_limiter: Optional[RateLimiterLike] = None,
    budget: Optional[QuotaRetryBudget] = None,
    *,
    key: QuotaKey = QuotaKey("test-kind", "test-project-id", "us-central1"),
    on_retry: Optional[Callable[[QuotaKey, int], None]] = None,
) -> VertexCaller:
    """A caller for a test that calls a Vertex AI call function itself: every
    kind is keyed in `key`'s project and region."""
    return VertexCaller(
        rate_limiter=nullcontext() if rate_limiter is None else rate_limiter,
        budget=QuotaRetryBudget() if budget is None else budget,
        quota_key=lambda kind: key._replace(kind=kind),
        on_retry=on_retry or (lambda _key, _count: None),
    )


class OnePagePager(list):
    """A list reply shaped like a GAPIC pager with one page: the connector wraps
    its `_method` for the later pages, which one page never fetches."""

    def _method(self, *_args: Any, **_kwargs: Any) -> None:
        raise AssertionError("a one-page reply fetched another page")


@contextlib.contextmanager
def serve_listings(module: str, **fake: Any) -> Iterator[MagicMock]:
    """Serves `module`'s listings as a patch of its `rate_limited_gapic_list` or
    `rate_limited_gapic_iter` with `fake` (`side_effect=` or `return_value=`)
    would. A listing that several classes share lists once and builds each class,
    so it is served class by class the same way."""
    listing = MagicMock(**fake)

    def listed(cls: Any, caller: Any, **request: Any) -> ListedMessages:
        return ListedMessages(protos=[(caller, request)], credentials=None)

    def built(cls: Any, listed: ListedMessages) -> Any:
        ((caller, request),) = listed.protos
        return listing(cls, caller, **request)

    with contextlib.ExitStack() as stack:
        imported = importlib.import_module(module)
        for name in ("rate_limited_gapic_list", "rate_limited_gapic_iter"):
            if hasattr(imported, name):
                stack.enter_context(patch(f"{module}.{name}", new=listing))
        if module == PIPELINE_MODULE:
            # A mock run has no message to pack.
            def pack(run: Any, _: Any) -> PackedRun:
                return PackedRun(message=run, spec=b"", labels={})

            stack.enter_context(patch(f"{module}.pack_run", new=pack))
            stack.enter_context(
                patch(f"{module}.unpack_run", new=lambda _, run: run.message)
            )
        if hasattr(imported, "list_messages"):
            stack.enter_context(patch(f"{module}.list_messages", side_effect=listed))
            stack.enter_context(patch(f"{module}.build_listed", side_effect=built))
        yield listing
