import importlib
from contextlib import ExitStack, nullcontext
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, Generator, Iterator, List, Optional
from unittest.mock import MagicMock, patch

import pytest
import requests
from google.api_core.exceptions import (
    BadGateway,
    DeadlineExceeded,
    GatewayTimeout,
    GoogleAPICallError,
    InternalServerError,
    NotFound,
    ResourceExhausted,
    RetryError,
    ServiceUnavailable,
    TooManyRequests,
    Unknown,
)
from google.auth.exceptions import TransportError
from google.cloud import aiplatform, aiplatform_v1
from google.cloud.aiplatform import initializer as vertex_initializer
from google.cloud.aiplatform.metadata import constants as metadata_constants
from google.cloud.aiplatform.metadata.execution import Execution as SdkExecution
from google.cloud.aiplatform_v1.types import (
    Artifact,
    CustomJob as CustomJobProto,
    DeployedModel,
    Endpoint as EndpointProto,
    Event,
    Execution as ExecutionProto,
    JobState,
    LineageSubgraph,
    Model as ModelProto,
    PipelineJob as PipelineJobProto,
    PipelineJobDetail,
    PipelineState,
    PipelineTaskDetail,
    TrainingPipeline,
)

import datahub.ingestion.source.vertexai.vertexai_constants as constants
import datahub.ingestion.source.vertexai.vertexai_utils as utils
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.vertexai.vertexai import VertexAIConfig, VertexAISource
from datahub.ingestion.source.vertexai.vertexai_constants import (
    DetailCalls,
    ResourceReads,
)
from datahub.ingestion.source.vertexai.vertexai_ml_metadata_helper import (
    MLMetadataHelper,
)
from datahub.ingestion.source.vertexai.vertexai_models import (
    MLMetadataConfig,
    ModelMetadata,
)
from datahub.ingestion.source.vertexai.vertexai_scope import ErrorKind, Scope
from datahub.ingestion.source.vertexai.vertexai_utils import (
    QuotaKey,
    QuotaRetryBudget,
    RateLimiterLike,
    VertexCaller,
    call_vertex,
    rate_limited_gapic_list,
    rate_limited_paged_call,
)
from datahub.metadata.schema_classes import (
    DataProcessInstanceInputClass,
    DataProcessInstanceOutputClass,
    MLModelDeploymentPropertiesClass,
    MLModelGroupPropertiesClass,
    RunResultTypeClass,
)
from tests.integration.vertexai.mock_vertexai import OnePagePager, vertex_caller

PROJECT = "test-project-id"
REGION = "us-central1"
KEY = QuotaKey(ResourceReads.PIPELINES, PROJECT, REGION)


def _caller(
    limiter: Optional[RateLimiterLike] = None, budget: Optional[QuotaRetryBudget] = None
) -> VertexCaller:
    return vertex_caller(limiter, budget, key=KEY)


_EXT = "datahub.ingestion.source.vertexai"
EXECUTION_NAME = (
    f"projects/{PROJECT}/locations/{REGION}/metadataStores/default/executions/1"
)


@pytest.fixture(autouse=True)
def run_reads_served_by_mocks() -> None:
    """Overrides the conftest fixture: these tests exercise the real GAPIC reads."""


@pytest.fixture(autouse=True)
def location_path(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        vertex_initializer.global_config,
        "common_location_path",
        lambda: f"projects/{PROJECT}/locations/{REGION}",
    )


class CountingLimiter:
    def __init__(self) -> None:
        self.enters = 0

    def __enter__(self) -> None:
        self.enters += 1

    def __exit__(self, *_: object) -> None:
        return None


class FlakyCall:
    """Raises `error` for the first `fail_times` calls, then returns `result`."""

    def __init__(self, fail_times: int, error: Exception) -> None:
        self.fail_times = fail_times
        self.error = error
        self.result = object()
        self.kwargs: List[Dict[str, Any]] = []

    @property
    def calls(self) -> int:
        return len(self.kwargs)

    def __call__(self, **kwargs: Any) -> object:
        self.kwargs.append(kwargs)
        if self.calls <= self.fail_times:
            raise self.error
        return self.result


def test_list_request_value_error_is_raised_without_a_second_request() -> None:
    recorder = Recorder([], always=ValueError("unknown field"))
    with pytest.raises(ValueError):
        rate_limited_gapic_list(
            _sdk_class("list_custom_jobs", recorder),
            _caller(),
            kind=KEY.kind,
            order_by="update_time desc",
        )
    assert recorder.attempts == 1


def test_class_without_list_method_is_not_listed_unfiltered() -> None:
    list_spy = MagicMock()

    class NoListMethod:
        list = list_spy

    with pytest.raises(AttributeError):
        rate_limited_gapic_list(NoListMethod, _caller(), kind=KEY.kind)
    assert list_spy.call_count == 0


def test_429_waits_a_quota_minute_then_retries_once(waits: List[float]) -> None:
    fn = FlakyCall(fail_times=1, error=ResourceExhausted("429"))
    limiter = CountingLimiter()
    assert call_vertex(fn, _caller(limiter), kind=KEY.kind, name="n") == fn.result
    assert waits == [60.0] and limiter.enters == 2


def test_429_on_the_retry_is_raised(waits: List[float]) -> None:
    fn = FlakyCall(fail_times=2, error=ResourceExhausted("429"))
    with pytest.raises(ResourceExhausted):
        call_vertex(fn, _caller(CountingLimiter()), kind=KEY.kind, name="n")
    assert waits == [60.0] and fn.calls == 2


@pytest.mark.parametrize("error", [ServiceUnavailable("x"), DeadlineExceeded("x")])
def test_5xx_or_deadline_after_the_quota_wait_is_still_retried(
    error: Exception, waits: List[float]
) -> None:
    recorder = Recorder([ResourceExhausted("429"), error, None])
    recorder.reply = "reply"
    limiter = CountingLimiter()
    assert call_vertex(recorder, _caller(limiter), kind=KEY.kind, name="n") == "reply"
    assert waits == [60.0]
    assert recorder.attempts == limiter.enters == 3


def test_second_429_for_same_kind_and_pair_is_raised_without_wait(
    waits: List[float],
) -> None:
    budget = QuotaRetryBudget()
    assert budget.check_and_add(KEY)
    with pytest.raises(ResourceExhausted):
        call_vertex(
            FlakyCall(fail_times=1, error=ResourceExhausted("429")),
            _caller(CountingLimiter(), budget=budget),
            kind=KEY.kind,
            name="n",
        )
    assert waits == []


def test_429_budget_is_per_kind_and_pair() -> None:
    budget = QuotaRetryBudget()
    assert budget.check_and_add(KEY) and not budget.check_and_add(KEY)
    assert budget.check_and_add(KEY._replace(kind=DetailCalls.PIPELINE_LOOKUP))
    assert budget.check_and_add(KEY._replace(region="europe-west4"))
    assert budget.check_and_add(KEY._replace(project_id="other-project"))


_RETRIED_ERRORS: List[Exception] = [
    InternalServerError("x"),
    BadGateway("x"),
    ServiceUnavailable("x"),
    GatewayTimeout("x"),
    DeadlineExceeded("x"),
    Unknown("x"),
    requests.exceptions.ConnectionError("reset"),
    requests.exceptions.ChunkedEncodingError("cut"),
    TransportError("token refresh failed"),
]


def _counting_caller(retries: List[int]) -> VertexCaller:
    return vertex_caller(
        CountingLimiter(), key=KEY, on_retry=lambda _key, count: retries.append(count)
    )


@pytest.mark.parametrize("error", _RETRIED_ERRORS, ids=lambda e: type(e).__name__)
def test_a_temporary_error_is_retried_and_counted(
    error: Exception, waits: List[float]
) -> None:
    fn = FlakyCall(fail_times=1, error=error)
    retries: List[int] = []
    result = call_vertex(fn, _counting_caller(retries), kind=KEY.kind, name="n")
    assert result is fn.result and fn.calls == 2
    assert retries == [1] and waits == []


def test_a_429_gets_the_quota_wait_not_a_counted_retry(waits: List[float]) -> None:
    fn = FlakyCall(fail_times=1, error=ResourceExhausted("429"))
    retries: List[int] = []
    result = call_vertex(fn, _counting_caller(retries), kind=KEY.kind, name="n")
    assert result is fn.result
    assert waits == [60.0] and retries == []


@pytest.mark.usefixtures("retries_run_out")
def test_retries_that_run_out_end_in_retry_error_and_count_only_the_retries() -> None:
    recorder = Recorder([], always=ServiceUnavailable("x"))
    retries: List[int] = []
    with pytest.raises(RetryError):
        call_vertex(recorder, _counting_caller(retries), kind=KEY.kind, name="n")
    # The first attempt is not a retry, and the last error ends the retries.
    assert recorder.attempts > 1 and retries == [recorder.attempts - 1]


def test_http_429_gets_the_quota_minute_retry_too(waits: List[float]) -> None:
    fn = FlakyCall(fail_times=1, error=TooManyRequests("429"))
    assert call_vertex(fn, _caller(CountingLimiter()), kind=KEY.kind) == fn.result
    assert waits == [60.0]


def test_429_retry_applies_with_rate_limit_off(waits: List[float]) -> None:
    fn = FlakyCall(fail_times=1, error=ResourceExhausted("429"))
    assert call_vertex(fn, _caller(), kind=KEY.kind, name="n") == fn.result
    assert waits == [60.0]


def _waits_again() -> VertexCaller:
    return replace(_caller(), waits_again=lambda: True)


def test_one_answer_starts_the_ten_quota_minutes_again(waits: List[float]) -> None:
    caller = _waits_again()
    for _ in range(3):
        fn = FlakyCall(fail_times=10, error=TooManyRequests("429"))
        assert call_vertex(fn, caller, kind=KEY.kind) == fn.result
    assert waits == [60.0] * 30


def test_not_found_is_an_answer_too(waits: List[float]) -> None:
    caller = _waits_again()
    for _ in range(2):
        gone = Recorder([*[TooManyRequests("429")] * 6, NotFound("x")])
        with pytest.raises(NotFound):
            call_vertex(gone, caller, kind=KEY.kind)
    assert waits == [60.0] * 12


def test_each_quota_key_has_its_own_ten_minutes(waits: List[float]) -> None:
    caller = _waits_again()
    for kind in (KEY.kind, "other"):
        fn = FlakyCall(fail_times=11, error=TooManyRequests("429"))
        with pytest.raises(TooManyRequests):
            call_vertex(fn, caller, kind=kind)
    assert waits == [60.0] * 20
    # After that a call of this kind waits no more until one is answered.
    with pytest.raises(TooManyRequests):
        call_vertex(
            FlakyCall(fail_times=1, error=TooManyRequests("429")),
            caller,
            kind=KEY.kind,
        )
    assert waits == [60.0] * 20


def test_later_pages_take_a_token_per_attempt_with_deadline_and_429_budget(
    waits: List[float],
) -> None:
    # The pager hands the wrapped method its own retry and timeout, as the GAPIC
    # pager does; the helper must replace them on every attempt.
    page_two = FlakyCall(fail_times=0, error=ServiceUnavailable("x"))
    errors: List[Exception] = [ServiceUnavailable("x"), ResourceExhausted("429")]

    def method(*_args: Any, **kwargs: Any) -> object:
        page_two.kwargs.append(kwargs)
        if errors:
            raise errors.pop(0)
        return page_two.result

    pager = MagicMock()
    pager._method = method
    limiter = CountingLimiter()

    paged = rate_limited_paged_call(
        MagicMock(return_value=pager),
        "req",
        _caller(limiter),
        kind=KEY.kind,
    )
    assert limiter.enters == 1
    result = paged._method(  # type: ignore[attr-defined]
        "next-page-request", retry="pager-retry", timeout=999.0
    )

    assert result is page_two.result
    # first page, then 3 attempts: 5xx, 429, success
    assert limiter.enters == 4
    assert waits == [60.0]
    assert [c["retry"] for c in page_two.kwargs] == [None] * 3
    assert [c["timeout"] for c in page_two.kwargs] == [60.0] * 3


def test_later_page_429_is_raised_once_budget_is_spent(waits: List[float]) -> None:
    budget = QuotaRetryBudget()
    assert budget.check_and_add(KEY)
    pager = MagicMock()
    pager._method = MagicMock(side_effect=ResourceExhausted("429"))

    paged = rate_limited_paged_call(
        MagicMock(return_value=pager),
        "req",
        _caller(nullcontext(), budget=budget),
        kind=KEY.kind,
    )
    with pytest.raises(ResourceExhausted):
        paged._method("next-page-request")  # type: ignore[attr-defined]
    assert waits == []


_LISTED_PAGERS = [
    ("metadata_service", "ListContexts"),
    ("metadata_service", "ListExecutions"),
    ("model_service", "ListModels"),
    ("model_service", "ListModelEvaluations"),
    ("model_service", "ListModelVersions"),
    ("endpoint_service", "ListEndpoints"),
    ("pipeline_service", "ListPipelineJobs"),
    ("pipeline_service", "ListTrainingPipelines"),
    ("job_service", "ListCustomJobs"),
    ("dataset_service", "ListDatasets"),
]


@pytest.mark.parametrize("service, name", _LISTED_PAGERS, ids=lambda v: str(v))
def test_every_listed_pager_fetches_later_pages_through_the_limiter(
    service: str, name: str
) -> None:
    pager_class = getattr(
        importlib.import_module(
            f"google.cloud.aiplatform_v1.services.{service}.pagers"
        ),
        f"{name}Pager",
    )
    request_class = getattr(aiplatform_v1.types, f"{name}Request")
    response_class = getattr(aiplatform_v1.types, f"{name}Response")
    second_page = MagicMock(return_value=response_class())

    def first_page(**_: Any) -> Any:
        return pager_class(
            second_page, request_class(), response_class(next_page_token="2")
        )

    limiter = CountingLimiter()
    list(rate_limited_paged_call(first_page, "req", _caller(limiter), kind=KEY.kind))
    assert limiter.enters == 2
    assert second_page.call_args.kwargs["timeout"] == constants.VERTEX_CALL_TIMEOUT_SECS

    def renamed(**kwargs: Any) -> Any:
        pager = first_page(**kwargs)
        del pager._method
        return pager

    with pytest.raises(RuntimeError):
        rate_limited_paged_call(renamed, "req", _caller(), kind=KEY.kind)


class Recorder:
    """A fake GAPIC method: records each attempt's deadline and retry, raises the
    next of `errors` (None is a success) and replies with `reply`; with `always`
    set, every attempt raises it. `by_name`, when set, replies per requested name,
    and `constructed` holds the keyword arguments each SDK object was created with."""

    def __init__(
        self, errors: List[Optional[Exception]], always: Optional[Exception] = None
    ) -> None:
        self.errors = list(errors)
        self.always = always
        self.reply: Any = OnePagePager()
        self.by_name: Optional[Dict[str, Any]] = None
        self.constructed: List[Dict[str, Any]] = []
        self.timeouts: List[Optional[float]] = []
        self.retries: List[object] = []
        self.requests: List[Dict[str, Any]] = []

    @property
    def attempts(self) -> int:
        return len(self.timeouts)

    def __call__(self, *_args: object, **kwargs: Any) -> Any:
        self.timeouts.append(kwargs.get("timeout"))
        request = kwargs.get("request")
        if isinstance(request, dict):
            self.requests.append(dict(request))
        else:
            sent = {"name": kwargs.get("name")}
            if "execution" in kwargs:
                sent["execution"] = kwargs["execution"]
            self.requests.append(sent)
        self.retries.append(kwargs.get("retry", "unset"))
        if self.always is not None:
            raise self.always
        error = self.errors.pop(0) if self.errors else None
        if error is not None:
            raise error
        if self.by_name is not None:
            return self.by_name[kwargs["name"]]
        return self.reply


@dataclass
class CallRun:
    limiter: CountingLimiter
    recorder: Recorder
    source: VertexAISource
    # Per call kind, how many calls ended in the error reaching the shipped handling.
    shipped: Dict[str, int] = field(default_factory=dict)


def _source(limiter: CountingLimiter, **config: object) -> VertexAISource:
    source = VertexAISource(
        ctx=PipelineContext(run_id="call-discipline-test"),
        config=VertexAIConfig.model_validate(
            {
                "project_ids": [PROJECT],
                "regions": [REGION],
                "include_training_jobs": False,
                "include_experiments": False,
                "include_models": False,
                "include_evaluations": False,
                "include_pipelines": False,
                "use_ml_metadata_for_lineage": False,
                "extract_execution_metrics": False,
                **config,
            }
        ),
    )
    source._caller = replace(source._caller, rate_limiter=limiter)
    for extractor in (
        source.pipeline_extractor,
        source.training_extractor,
        source.model_extractor,
        source.experiment_extractor,
    ):
        extractor._caller = source._caller
    source._current_project_id = PROJECT
    source._current_region = REGION
    return source


def _sdk_class(list_method: str, recorder: Recorder, **class_attrs: object) -> type:
    """A stand-in for an SDK class whose list goes to `recorder`; `class_attrs`
    are its other class attributes, such as the schemas it supports."""

    def empty_constructor(**_: object) -> MagicMock:
        resource = MagicMock()
        resource.credentials = None
        setattr(resource.api_client, list_method, recorder)
        return resource

    def construct(proto: object, **_: object) -> object:
        return proto

    return type(
        "FakeSdkClass",
        (),
        {
            "_list_method": list_method,
            "_empty_constructor": staticmethod(empty_constructor),
            "_construct_sdk_resource_from_gapic": staticmethod(construct),
            **class_attrs,
        },
    )


def _get_sdk_class(get_method: str, recorder: Recorder) -> type:
    """A stand-in for an SDK class whose GET goes to `recorder`, which also notes
    what the empty resource was created with. The object built from a reply is the
    reply itself."""

    class FakeSdkClass:
        @staticmethod
        def _empty_constructor(**kwargs: Any) -> MagicMock:
            recorder.constructed.append(kwargs)
            resource = MagicMock()
            resource.credentials = None
            setattr(resource.api_client, get_method, recorder)
            return resource

        @staticmethod
        def _construct_sdk_resource_from_gapic(proto: object, **_: object) -> object:
            return proto

    return FakeSdkClass


def _escaped(call: Callable[[], object]) -> bool:
    try:
        call()
    except (GoogleAPICallError, RetryError):
        return True
    return False


Installer = Callable[[ExitStack, VertexAISource, Recorder], Callable[[], bool]]


def _install_list_pipeline_jobs(
    _stack: ExitStack, source: VertexAISource, recorder: Recorder
) -> Callable[[], bool]:
    source.pipeline_extractor.client = MagicMock(
        PipelineJob=_sdk_class("list_pipeline_jobs", recorder)
    )
    return lambda: _escaped(lambda: list(source.pipeline_extractor.get_workunits()))


def _install_get_pipeline_job(
    _stack: ExitStack, source: VertexAISource, recorder: Recorder
) -> Callable[[], bool]:
    recorder.reply = MagicMock(job_detail=MagicMock(task_details=[]))
    pipeline = MagicMock()
    pipeline.name = "1"
    pipeline.resource_name = f"projects/{PROJECT}/locations/{REGION}/pipelineJobs/1"
    pipeline.api_client.get_pipeline_job = recorder
    return lambda: (
        source.pipeline_extractor._read_pipeline_task_details(pipeline).value is None
    )


def _install_training_list(list_method: str, class_name: str) -> Installer:
    def install(
        _stack: ExitStack, source: VertexAISource, recorder: Recorder
    ) -> Callable[[], bool]:
        source.config.training_job_type_pattern.allow = [class_name]
        source.training_extractor.client = MagicMock(
            **{class_name: _sdk_class(list_method, recorder)}
        )
        return lambda: _escaped(lambda: list(source.training_extractor.get_workunits()))

    return install


def _install_get_model(
    stack: ExitStack, source: VertexAISource, recorder: Recorder
) -> Callable[[], bool]:
    stack.enter_context(
        patch(
            f"{_EXT}.vertexai_training_extractor.Model",
            new=_get_sdk_class("get_model", recorder),
        )
    )
    stack.enter_context(
        patch.object(
            source.training_extractor, "_search_model_version", return_value=None
        )
    )
    job = MagicMock()
    job.name = "1"
    model_name = f"projects/{PROJECT}/locations/{REGION}/models/1"
    return lambda: (
        source.training_extractor._look_up_output_model(job, model_name, "1").value
        is None
    )


def _install_list_models(
    _stack: ExitStack, source: VertexAISource, recorder: Recorder
) -> Callable[[], bool]:
    source.model_extractor.client = MagicMock(Model=_sdk_class("list_models", recorder))

    def call() -> bool:
        source.model_extractor.reset_regional_caches()
        return _escaped(source.model_extractor._list_models)

    return call


def _install_list_model_versions(
    _stack: ExitStack, source: VertexAISource, recorder: Recorder
) -> Callable[[], bool]:
    model = MagicMock()
    model.name = "1"
    model.versioning_registry.model_resource_name = (
        f"projects/{PROJECT}/locations/{REGION}/models/1"
    )
    model.versioning_registry.client.list_model_versions = recorder
    return lambda: source.model_extractor._read_versions(model).value is None


def _install_list_model_evaluations(
    stack: ExitStack, source: VertexAISource, recorder: Recorder
) -> Callable[[], bool]:
    stack.enter_context(
        patch(
            f"{_EXT}.vertexai_model_extractor.ModelEvaluation",
            new=_sdk_class("list_model_evaluations", recorder),
        )
    )
    model = MagicMock()
    model.name = "1"
    model.resource_name = f"projects/{PROJECT}/locations/{REGION}/models/1"
    return lambda: source.model_extractor._read_evaluations(model).value is None


def _install_list_endpoints(
    _stack: ExitStack, source: VertexAISource, recorder: Recorder
) -> Callable[[], bool]:
    source.model_extractor.client = MagicMock(
        Endpoint=_sdk_class("list_endpoints", recorder)
    )
    return lambda: _escaped(source.model_extractor._read_endpoints)


def _install_list_datasets(
    stack: ExitStack, source: VertexAISource, recorder: Recorder
) -> Callable[[], bool]:
    stack.enter_context(
        patch(
            f"{_EXT}.vertexai_training_extractor.DatasetTypes.all",
            return_value=["TabularDataset"],
        )
    )
    source.training_extractor.client = MagicMock(
        datasets=MagicMock(TabularDataset=_sdk_class("list_datasets", recorder))
    )
    return lambda: _escaped(source.training_extractor._list_datasets)


def _install_list_contexts(
    stack: ExitStack, source: VertexAISource, recorder: Recorder
) -> Callable[[], bool]:
    stack.enter_context(
        patch(
            f"{_EXT}.vertexai_experiment_extractor.MetadataContext",
            new=_sdk_class("list_contexts", recorder),
        )
    )
    return lambda: _escaped(source.experiment_extractor._list_experiments_rate_limited)


def _metadata_helper(source: VertexAISource, client: MagicMock) -> MLMetadataHelper:
    return MLMetadataHelper(
        metadata_client=client,
        config=MLMetadataConfig(project_id=PROJECT, region=REGION),
        uri_parser=MagicMock(),
        report=source.report,
        stopped_scopes=source._stopped,
        scope=source._current_scope,
        caller=source._caller,
    )


def _install_find_executions_for_job(
    _stack: ExitStack, source: VertexAISource, recorder: Recorder
) -> Callable[[], bool]:
    # A non-empty reply, so the lookup does not fall back to the cache listing.
    recorder.reply = OnePagePager([MagicMock()])
    helper = _metadata_helper(source, MagicMock(list_executions=recorder))
    job = MagicMock(display_name="job-a")
    return lambda: _escaped(lambda: helper._find_executions_for_job(job))


def _install_load_execution_cache(
    _stack: ExitStack, source: VertexAISource, recorder: Recorder
) -> Callable[[], bool]:
    helper = _metadata_helper(source, MagicMock(list_executions=recorder))
    return lambda: _escaped(helper._load_execution_cache)


def _install_query_execution_inputs_and_outputs(
    _stack: ExitStack, source: VertexAISource, recorder: Recorder
) -> Callable[[], bool]:
    recorder.reply = MagicMock(events=[], artifacts=[])
    helper = _metadata_helper(
        source,
        MagicMock(query_execution_inputs_and_outputs=recorder),
    )
    return lambda: _escaped(lambda: helper._extract_artifact_lineage("executions/1"))


def _install_list_locations(
    stack: ExitStack, source: VertexAISource, recorder: Recorder
) -> Callable[[], bool]:
    recorder.reply = MagicMock(locations=[])
    client_cls = stack.enter_context(
        patch(f"{_EXT}.vertexai.aiplatform_v1.PipelineServiceClient")
    )
    client_cls.return_value.list_locations = recorder
    return lambda: _escaped(lambda: source._list_locations(PROJECT))


def _install_logged_job_get_custom_job(
    stack: ExitStack, source: VertexAISource, recorder: Recorder
) -> Callable[[], bool]:
    stack.enter_context(
        patch(
            f"{_EXT}.vertexai_experiment_extractor.CustomJob",
            new=_get_sdk_class("get_custom_job", recorder),
        )
    )
    run = MagicMock()
    run.credentials = None
    run._metadata_node.metadata = {
        metadata_constants._CUSTOM_JOB_KEY: [
            {
                metadata_constants._CUSTOM_JOB_RESOURCE_NAME: f"projects/{PROJECT}/locations/{REGION}/customJobs/1"
            }
        ]
    }
    return lambda: _escaped(
        lambda: source.experiment_extractor._read_logged_custom_jobs(run)
    )


def _install_experiment_list_executions(
    stack: ExitStack, source: VertexAISource, recorder: Recorder
) -> Callable[[], bool]:
    stack.enter_context(
        patch(
            f"{_EXT}.vertexai_experiment_extractor.MetadataExecution",
            new=_sdk_class("list_executions", recorder),
        )
    )
    experiment = MagicMock()
    experiment._metadata_context = MagicMock(project=PROJECT, location=REGION)
    run = MagicMock()
    run.resource_name = f"projects/{PROJECT}/locations/{REGION}/contexts/1"
    return lambda: _escaped(
        lambda: source.experiment_extractor._read_run_executions(experiment, run)
    )


def _install_experiment_query_execution_inputs_and_outputs(
    _stack: ExitStack, source: VertexAISource, recorder: Recorder
) -> Callable[[], bool]:
    recorder.reply = MagicMock(events=[], artifacts=[])
    execution = MagicMock()
    execution.resource_name = EXECUTION_NAME
    execution.api_client.query_execution_inputs_and_outputs = recorder
    return lambda: _escaped(
        lambda: source.experiment_extractor._read_execution_artifacts(execution)
    )


def _legacy_metrics_run() -> MagicMock:
    run = MagicMock()
    run.project = PROJECT
    run.location = REGION
    run.credentials = None
    run._metadata_node.name = "run-1"
    return run


def _install_legacy_run_get_metrics_artifact(
    stack: ExitStack, source: VertexAISource, recorder: Recorder
) -> Callable[[], bool]:
    recorder.reply = MagicMock(schema_title=metadata_constants.SYSTEM_METRICS)
    stack.enter_context(
        patch(
            f"{_EXT}.vertexai_experiment_extractor.Artifact",
            new=_get_sdk_class("get_artifact", recorder),
        )
    )
    run = _legacy_metrics_run()
    return lambda: _escaped(
        lambda: source.experiment_extractor._read_legacy_metrics_artifact(run)
    )


def _install_experiment_run_listing(target: str, list_method: str) -> Installer:
    """The run listing makes two requests, for the run contexts and for the legacy
    run executions. Only `target`'s goes to `recorder`; the other lists nothing and
    does not touch the limiter."""

    def install(
        stack: ExitStack, source: VertexAISource, recorder: Recorder
    ) -> Callable[[], bool]:
        module = f"{_EXT}.vertexai_experiment_extractor"
        target_class = _sdk_class(list_method, recorder)
        stack.enter_context(patch(f"{module}.{target}", new=target_class))

        def list_target_only(cls: Any, *args: Any, **kwargs: Any) -> List[Any]:
            if cls is target_class:
                return rate_limited_gapic_list(cls, *args, **kwargs)
            return []

        stack.enter_context(
            patch(f"{module}.rate_limited_gapic_list", new=list_target_only)
        )
        experiment = MagicMock()
        experiment._metadata_context = MagicMock(project=PROJECT, location=REGION)
        experiment.resource_name = f"projects/{PROJECT}/locations/{REGION}/contexts/e"
        return lambda: _escaped(
            lambda: source.experiment_extractor._list_experiment_runs_rate_limited(
                experiment
            )
        )

    return install


def _install_automl_list_model_versions(
    _stack: ExitStack, source: VertexAISource, recorder: Recorder
) -> Callable[[], bool]:
    model = MagicMock()
    model.versioning_registry.model_resource_name = _MODEL_NAME
    model.versioning_registry.client.list_model_versions = recorder
    return lambda: _escaped(
        lambda: source.training_extractor._search_model_version(model, "1")
    )


CALL_SITES: Dict[str, Installer] = {
    "list_pipeline_jobs": _install_list_pipeline_jobs,
    "get_pipeline_job": _install_get_pipeline_job,
    "list_custom_jobs": _install_training_list("list_custom_jobs", "CustomJob"),
    "list_training_pipelines": _install_training_list(
        "list_training_pipelines", "AutoMLTabularTrainingJob"
    ),
    "get_model": _install_get_model,
    "list_models": _install_list_models,
    "list_model_versions": _install_list_model_versions,
    "list_model_evaluations": _install_list_model_evaluations,
    "list_endpoints": _install_list_endpoints,
    "list_datasets": _install_list_datasets,
    "list_contexts": _install_list_contexts,
    "list_executions": _install_find_executions_for_job,
    "list_executions_cache": _install_load_execution_cache,
    "query_execution_inputs_and_outputs": _install_query_execution_inputs_and_outputs,
    "list_locations": _install_list_locations,
    "logged_job_get_custom_job": _install_logged_job_get_custom_job,
    "experiment_list_executions": _install_experiment_list_executions,
    "experiment_query_execution_inputs_and_outputs": (
        _install_experiment_query_execution_inputs_and_outputs
    ),
    "legacy_run_get_metrics_artifact": _install_legacy_run_get_metrics_artifact,
    "experiment_list_run_contexts": _install_experiment_run_listing(
        "MetadataContext", "list_contexts"
    ),
    "experiment_list_legacy_run_executions": _install_experiment_run_listing(
        "MetadataExecution", "list_executions"
    ),
    "automl_list_model_versions": _install_automl_list_model_versions,
}

# The quota key each site waits on after a 429, so a site given another kind's
# key fails.
SITE_QUOTA: Dict[str, QuotaKey] = {
    "list_pipeline_jobs": KEY,
    "get_pipeline_job": KEY._replace(kind=DetailCalls.PIPELINE_LOOKUP),
    "list_custom_jobs": KEY._replace(kind=ResourceReads.TRAINING_JOBS),
    "list_training_pipelines": KEY._replace(kind=ResourceReads.TRAINING_JOBS),
    "get_model": KEY._replace(kind=DetailCalls.AUTOML_OUTPUT_MODEL),
    "list_models": KEY._replace(kind=ResourceReads.MODELS),
    "list_model_versions": KEY._replace(kind=DetailCalls.MODEL_LOOKUP),
    "list_model_evaluations": KEY._replace(kind=DetailCalls.EVALUATION_LOOKUP),
    "list_endpoints": KEY._replace(kind=DetailCalls.ENDPOINT_LIST),
    "list_datasets": KEY._replace(kind=DetailCalls.TRAINING_DATASETS),
    "list_contexts": KEY._replace(kind=ResourceReads.EXPERIMENTS),
    "list_executions": KEY._replace(kind=DetailCalls.ML_METADATA),
    "list_executions_cache": KEY._replace(kind=DetailCalls.ML_METADATA_EXECUTION_CACHE),
    "query_execution_inputs_and_outputs": KEY._replace(
        kind=DetailCalls.ML_METADATA_ARTIFACTS
    ),
    "list_locations": QuotaKey(DetailCalls.REGION_DISCOVERY, PROJECT, ""),
    "logged_job_get_custom_job": KEY._replace(
        kind=DetailCalls.EXPERIMENT_RUN_LOGGED_JOBS
    ),
    "experiment_list_executions": KEY._replace(
        kind=DetailCalls.EXPERIMENT_RUN_EXECUTIONS
    ),
    "experiment_query_execution_inputs_and_outputs": KEY._replace(
        kind=DetailCalls.EXPERIMENT_RUN_ARTIFACTS
    ),
    "legacy_run_get_metrics_artifact": KEY._replace(
        kind=DetailCalls.EXPERIMENT_RUN_LEGACY_METRICS
    ),
    "experiment_list_run_contexts": KEY._replace(kind=ResourceReads.EXPERIMENTS),
    "experiment_list_legacy_run_executions": KEY._replace(
        kind=ResourceReads.EXPERIMENTS
    ),
    "automl_list_model_versions": KEY._replace(kind=DetailCalls.AUTOML_OUTPUT_MODEL),
}

# One id per call kind routed through the helper. get_custom_job,
# get_training_pipeline and get_execution are not listed: the listed message
# already holds what they would fetch, so they are never made (the
# *_read_from_listed_message tests assert zero attempts).
CALL_KINDS = list(CALL_SITES)

# One per call kind with its own quota retry: list page, GET, ML Metadata,
# experiment call, ListLocations.
QUOTA_RETRY_CALL_KINDS = [
    "list_pipeline_jobs",
    "get_pipeline_job",
    "list_executions",
    "experiment_list_executions",
    "list_locations",
]


def drive_call_kind(
    kind: str,
    errors: List[Optional[Exception]],
    calls: int = 1,
    always: Optional[Exception] = None,
) -> CallRun:
    """Calls the site of `kind` `calls` times; each attempt raises the next of
    `errors` (None is a success) and `always` makes every attempt raise it."""
    limiter = CountingLimiter()
    recorder = Recorder(errors, always=always)
    source = _source(limiter)
    run = CallRun(limiter=limiter, recorder=recorder, source=source)
    with ExitStack() as stack:
        call = CALL_SITES[kind](stack, source, recorder)
        for _ in range(calls):
            if call():
                run.shipped[kind] = run.shipped.get(kind, 0) + 1
    return run


@pytest.mark.parametrize("call_kind", CALL_KINDS)
def test_every_call_attempt_enters_limiter(call_kind: str) -> None:
    run = drive_call_kind(call_kind, [ServiceUnavailable("x")])
    assert run.limiter.enters == run.recorder.attempts == 2


@pytest.mark.parametrize("call_kind", CALL_KINDS)
def test_every_call_site_waits_on_its_own_quota_key(call_kind: str) -> None:
    run = drive_call_kind(call_kind, [ResourceExhausted("429")])
    assert set(run.source._quota_budget) == {SITE_QUOTA[call_kind]}
    # The retry after the quota wait takes a token of its own.
    assert run.limiter.enters == run.recorder.attempts == 2


@pytest.mark.parametrize("call_kind", CALL_KINDS)
def test_every_call_attempt_has_60s_deadline(call_kind: str) -> None:
    run = drive_call_kind(call_kind, [None])
    assert run.recorder.timeouts and set(run.recorder.timeouts) == {60.0}
    assert all(retry is None for retry in run.recorder.retries)


@pytest.mark.usefixtures("retries_run_out")
def test_fired_deadline_on_detail_read_stops_call_kind_for_region() -> None:
    source = _source(CountingLimiter())
    recorder = Recorder([], always=DeadlineExceeded("slow"))
    with ExitStack() as stack:
        _install_get_pipeline_job(stack, source, recorder)()
    assert recorder.attempts > 1
    stop = source._stopped.stop_kind(
        Scope(project=PROJECT, region=REGION, kind=DetailCalls.PIPELINE_LOOKUP)
    )
    assert stop is ErrorKind.TRANSIENT


def _lost_reads(
    resource: str,
    installer: Installer,
    recorder: Recorder,
    emitted: Optional[List[MetadataWorkUnit]] = None,
    **config: object,
) -> List[str]:
    """Runs the source with one listing served by `recorder`, and returns the lost
    reads that name `resource`."""
    source = _source(CountingLimiter(), **config)
    source._carry = MagicMock()
    with ExitStack() as stack:
        installer(stack, source, recorder)
        stack.enter_context(
            patch(
                f"{_EXT}.vertexai.get_vertexai_disable_parallelism", return_value=True
            )
        )
        stack.enter_context(patch(f"{_EXT}.vertexai.aiplatform.init"))
        stack.enter_context(
            patch.object(source, "_gen_project_workunits", return_value=iter([]))
        )
        stack.enter_context(
            patch.object(
                source.model_extractor,
                "emit_pending_lineage_updates",
                return_value=iter([]),
            )
        )
        workunits = list(source.get_workunits_internal())
    if emitted is not None:
        emitted.extend(workunits)
    return [c for c in source.report.lost_reads[PROJECT] if f"resource={resource}" in c]


@pytest.mark.usefixtures("retries_run_out")
def test_fired_deadline_on_phase1_listing_is_lost_read() -> None:
    assert _lost_reads(
        ResourceReads.PIPELINES,
        _install_list_pipeline_jobs,
        Recorder([], always=DeadlineExceeded("slow")),
        include_pipelines=True,
    )


@pytest.mark.usefixtures("retries_run_out")
def test_fired_deadline_on_model_step_listing_loses_model_step() -> None:
    assert _lost_reads(
        ResourceReads.MODELS,
        _install_list_models,
        Recorder([], always=DeadlineExceeded("slow")),
        include_models=True,
    )


@pytest.mark.usefixtures("retries_run_out")
def test_fired_deadline_on_experiment_listing_is_lost_read() -> None:
    assert _lost_reads(
        ResourceReads.EXPERIMENTS,
        _install_list_contexts,
        Recorder([], always=DeadlineExceeded("slow")),
        include_experiments=True,
    )


class _FakePager:
    """First page has one item; reading the second page raises TypeError."""

    def __init__(self) -> None:
        self._method = MagicMock(side_effect=TypeError("unexpected page shape"))

    def __iter__(self) -> Iterator[object]:
        yield MagicMock()
        self._method("next-page-request")


def test_listing_error_mid_pagination_is_lost_read_without_fallback() -> None:
    sdk_list_spy = MagicMock()

    def install(
        _stack: ExitStack, source: VertexAISource, recorder: Recorder
    ) -> Callable[[], bool]:
        source.pipeline_extractor.client = MagicMock(
            PipelineJob=_sdk_class("list_pipeline_jobs", recorder, list=sdk_list_spy)
        )
        return lambda: False

    recorder = Recorder([])
    recorder.reply = _FakePager()
    emitted: List[MetadataWorkUnit] = []
    assert _lost_reads(
        ResourceReads.PIPELINES, install, recorder, emitted, include_pipelines=True
    )
    assert sdk_list_spy.call_count == 0
    # Nothing from the first page is written once the listing is lost.
    assert emitted == []


@pytest.mark.parametrize("call_kind", QUOTA_RETRY_CALL_KINDS)
def test_every_call_kind_retries_429_once_per_pair(
    call_kind: str, waits: List[float]
) -> None:
    # The first 429 of the kind in the pair waits one quota minute and retries;
    # the second 429 of the same kind and pair takes the shipped handling at once.
    run = drive_call_kind(
        call_kind,
        errors=[ResourceExhausted("429"), None, ResourceExhausted("429")],
        calls=2,
    )
    assert waits == [60.0]
    assert run.shipped.get(call_kind) == 1


def _end_of_run_report(source: VertexAISource) -> None:
    # The run's own end: nothing to read, so only the end-of-run reporting runs.
    source._carry = MagicMock()
    with patch.object(source, "_resolve_project_regions", return_value={}):
        list(source.get_workunits_internal())


def _quota_infos(source: VertexAISource) -> List[Any]:
    return [i for i in source.report.infos if i.title == constants.QUOTA_WAITS_TITLE]


def test_ridden_out_429_counts_quota_retry_wait_per_kind_and_pair() -> None:
    # quota_retry_waits names the pair and call kind as the report's other
    # contexts do.
    run = drive_call_kind(
        "get_pipeline_job", errors=[ResourceExhausted("429"), None], calls=1
    )
    _end_of_run_report(run.source)
    assert run.source.report.quota_retry_waits == [
        f"project={PROJECT}, region={REGION}, resource={DetailCalls.PIPELINE_LOOKUP}"
    ]
    assert not run.source.report.warnings
    assert not run.source.report.failures


def test_retries_after_a_temporary_error_are_counted_per_kind_and_pair() -> None:
    run = drive_call_kind("get_pipeline_job", errors=[ServiceUnavailable("x"), None])
    _end_of_run_report(run.source)
    assert dict(run.source.report.temporary_error_retries) == {
        f"project={PROJECT}, region={REGION}, resource={DetailCalls.PIPELINE_LOOKUP}": 1
    }
    (info,) = [
        i
        for i in run.source.report.infos
        if i.title == constants.TEMPORARY_RETRIES_TITLE
    ]
    assert DetailCalls.PIPELINE_LOOKUP in " ".join(info.context)
    assert not run.source.report.warnings


def test_region_discovery_wait_is_keyed_without_a_region_part() -> None:
    source = _source(CountingLimiter())
    with ExitStack() as stack:
        _install_list_locations(
            stack, source, Recorder([ResourceExhausted("429"), None])
        )()
    _end_of_run_report(source)
    (key,) = source.report.quota_retry_waits
    assert f"project={PROJECT}" in key
    assert f"resource={DetailCalls.REGION_DISCOVERY}" in key
    assert "region=" not in key


def test_wait_ending_in_a_second_429_is_still_counted() -> None:
    run = drive_call_kind(
        "get_pipeline_job", errors=[], always=ResourceExhausted("429")
    )
    _end_of_run_report(run.source)
    assert len(run.source.report.quota_retry_waits) == 1


def test_one_info_names_kinds_that_waited_and_rate_limit_switch() -> None:
    source = _source(CountingLimiter())
    with ExitStack() as stack:
        for installer in (_install_get_pipeline_job, _install_list_endpoints):
            installer(stack, source, Recorder([ResourceExhausted("429"), None]))()
    _end_of_run_report(source)
    (info,) = _quota_infos(source)
    context = " ".join(info.context)
    assert DetailCalls.PIPELINE_LOOKUP in context
    assert DetailCalls.ENDPOINT_LIST in context
    assert constants.RATE_LIMIT_SWITCH in info.message
    assert not source.report.warnings


@pytest.mark.parametrize(
    "rate_limit, advice",
    [
        pytest.param(False, constants.QUOTA_WAITS_RATE_LIMIT_OFF, id="rate_limit_off"),
        pytest.param(True, constants.QUOTA_WAITS_RATE_LIMIT_ON, id="rate_limit_on"),
    ],
)
def test_quota_info_advice_follows_rate_limit(rate_limit: bool, advice: str) -> None:
    # With rate_limit already on, the info must not say to turn it on.
    source = _source(CountingLimiter(), rate_limit=rate_limit)
    with ExitStack() as stack:
        _install_get_pipeline_job(
            stack, source, Recorder([ResourceExhausted("429"), None])
        )()
    _end_of_run_report(source)
    (info,) = _quota_infos(source)
    assert info.message == advice


def _run_whose_project_read_waits_out_a_429(
    source: VertexAISource, stack: ExitStack
) -> Generator[MetadataWorkUnit, None, None]:
    """A run whose project read takes a ridden-out 429 while the run is going."""
    call = _install_get_pipeline_job(
        stack, source, Recorder([ResourceExhausted("429"), None])
    )

    def project_read(_project_id: str) -> Iterator[MetadataWorkUnit]:
        call()
        yield MagicMock(spec=MetadataWorkUnit)

    source._carry = MagicMock()
    stack.enter_context(
        patch.object(
            source, "_resolve_project_regions", return_value={PROJECT: [REGION]}
        )
    )
    stack.enter_context(
        patch.object(source, "_gen_workunits_for_project", side_effect=project_read)
    )
    run = source.get_workunits_internal()
    assert isinstance(run, Generator)
    return run


def test_wait_during_the_run_is_reported_when_the_run_ends() -> None:
    source = _source(CountingLimiter())
    with ExitStack() as stack:
        run = _run_whose_project_read_waits_out_a_429(source, stack)
        next(run)
        assert source.report.quota_retry_waits == []
        assert not _quota_infos(source)
        assert list(run) == []
    assert len(source.report.quota_retry_waits) == 1
    assert len(_quota_infos(source)) == 1
    assert not source.report.warnings


def test_wait_is_reported_when_the_run_raises() -> None:
    source = _source(CountingLimiter())
    with ExitStack() as stack:
        run = _run_whose_project_read_waits_out_a_429(source, stack)
        source._carry = MagicMock(**{"flush.side_effect": RuntimeError("flush failed")})
        with pytest.raises(RuntimeError):
            list(run)
    assert len(source.report.quota_retry_waits) == 1
    assert len(_quota_infos(source)) == 1


def test_wait_is_reported_when_the_run_is_closed_early() -> None:
    source = _source(CountingLimiter())
    with ExitStack() as stack:
        run = _run_whose_project_read_waits_out_a_429(source, stack)
        next(run)
        run.close()
    assert len(source.report.quota_retry_waits) == 1
    assert len(_quota_infos(source)) == 1


def test_no_quota_info_without_waits() -> None:
    run = drive_call_kind("get_pipeline_job", errors=[None])
    _end_of_run_report(run.source)
    assert run.source.report.quota_retry_waits == []
    assert not _quota_infos(run.source)


@pytest.mark.parametrize("rate_limit", [True, False])
def test_one_limiter_and_one_budget_serve_every_extractor_and_every_regions_helper(
    rate_limit: bool,
) -> None:
    source = VertexAISource(
        ctx=PipelineContext(run_id="call-discipline-test"),
        config=VertexAIConfig.model_validate(
            {
                "project_ids": [PROJECT],
                "regions": ["us-central1", "europe-west4"],
                "rate_limit": rate_limit,
                "use_ml_metadata_for_lineage": True,
            }
        ),
    )
    source._carry = MagicMock()
    helpers: List[Dict[str, Any]] = []

    def build_helper(**kwargs: Any) -> MagicMock:
        helpers.append(kwargs)
        return MagicMock()

    with (
        patch(f"{_EXT}.vertexai.aiplatform.init"),
        patch(f"{_EXT}.vertexai.MetadataServiceClient"),
        patch(f"{_EXT}.vertexai.MLMetadataHelper", side_effect=build_helper),
        patch.object(source, "_fetch_phase1_resource", return_value=iter([])),
        patch.object(source, "_gen_model_step_workunits", return_value=iter([])),
        patch.object(source, "_gen_project_workunits", return_value=iter([])),
    ):
        source._project_to_regions = {PROJECT: ["us-central1", "europe-west4"]}
        list(source._gen_project_resource_workunits(PROJECT))

    assert len(helpers) == 2
    for helper in helpers:
        assert helper["caller"] is source._caller
    for extractor in (
        source.pipeline_extractor,
        source.training_extractor,
        source.model_extractor,
        source.experiment_extractor,
    ):
        assert extractor._caller is source._caller


@pytest.mark.parametrize(
    "call_kind, sent",
    [
        (
            "get_pipeline_job",
            {"name": f"projects/{PROJECT}/locations/{REGION}/pipelineJobs/1"},
        ),
        (
            "legacy_run_get_metrics_artifact",
            {
                "name": f"projects/{PROJECT}/locations/{REGION}"
                "/metadataStores/default/artifacts/run-1-metrics"
            },
        ),
        (
            "experiment_query_execution_inputs_and_outputs",
            {"name": None, "execution": EXECUTION_NAME},
        ),
    ],
)
def test_read_names_its_resource(call_kind: str, sent: Dict[str, Any]) -> None:
    assert drive_call_kind(call_kind, [None]).recorder.requests == [sent]


def test_pipeline_task_details_and_run_fields_come_from_one_get_reply(
    gapic_spy: MagicMock,
) -> None:
    name = f"projects/{PROJECT}/locations/{REGION}/pipelineJobs/1"
    listed = _listed(
        aiplatform.PipelineJob,
        PipelineJobProto(
            name=name,
            update_time=_CREATED,
            job_detail=PipelineJobDetail(task_details=[PipelineTaskDetail(task_id=1)]),
        ),
    )
    gapic_spy.get_pipeline_job.return_value = PipelineJobProto(
        name=name,
        update_time=_ENDED,
        job_detail=PipelineJobDetail(task_details=[PipelineTaskDetail(task_id=2)]),
    )
    extractor = _source(CountingLimiter()).pipeline_extractor
    result = extractor._read_pipeline_task_details(listed)
    assert result.value is not None
    assert [task.task_id for task in result.value] == [2]
    (call,) = gapic_spy.get_pipeline_job.call_args_list
    assert call.kwargs["timeout"] == 60.0
    assert listed.gca_resource.update_time == _ENDED


def test_get_model_names_the_output_model() -> None:
    recorder = Recorder([])
    source = _source(CountingLimiter())
    with ExitStack() as stack:
        _install_get_model(stack, source, recorder)()
    assert recorder.requests == [
        {"name": f"projects/{PROJECT}/locations/{REGION}/models/1"}
    ]
    assert [c["resource_name"] for c in recorder.constructed] == [
        f"projects/{PROJECT}/locations/{REGION}/models/1"
    ]


def test_each_logged_custom_job_is_fetched_by_its_own_name_and_built_from_its_reply() -> (
    None
):
    recorder = Recorder([])
    source = _source(CountingLimiter())
    names = [f"projects/{PROJECT}/locations/{REGION}/customJobs/{n}" for n in (1, 2)]
    recorder.by_name = {
        name: CustomJobProto(name=name, display_name=f"job-{n}")
        for n, name in enumerate(names, start=1)
    }
    run = MagicMock()
    run.credentials = None
    run._metadata_node.metadata = {
        metadata_constants._CUSTOM_JOB_KEY: [
            {metadata_constants._CUSTOM_JOB_RESOURCE_NAME: name} for name in names
        ]
    }
    with patch(
        f"{_EXT}.vertexai_experiment_extractor.CustomJob",
        new=_get_sdk_class("get_custom_job", recorder),
    ):
        jobs = source.experiment_extractor._read_logged_custom_jobs(run)
    assert [r["name"] for r in recorder.requests] == names
    assert [c["resource_name"] for c in recorder.constructed] == names
    assert [(job.name, job.display_name) for job in jobs] == [
        (names[0], "job-1"),
        (names[1], "job-2"),
    ]


def test_legacy_run_metrics_artifact_carries_the_reply(gapic_spy: MagicMock) -> None:
    gapic_spy.get_artifact.return_value = Artifact(
        name="run-1-metrics",
        schema_title=metadata_constants.SYSTEM_METRICS,
        metadata={"accuracy": 0.9},
    )
    run = _legacy_metrics_run()
    run.credentials = MagicMock()
    artifact = _source(
        CountingLimiter()
    ).experiment_extractor._read_legacy_metrics_artifact(run)
    assert artifact.schema_title == metadata_constants.SYSTEM_METRICS
    assert artifact.metadata == {"accuracy": 0.9}


def test_legacy_run_artifact_that_is_not_metrics_is_not_found() -> None:
    recorder = Recorder([])
    source = _source(CountingLimiter())
    with ExitStack() as stack:
        _install_legacy_run_get_metrics_artifact(stack, source, recorder)
        recorder.reply = MagicMock(schema_title="system.Model")
        with pytest.raises(NotFound):
            source.experiment_extractor._read_legacy_metrics_artifact(
                _legacy_metrics_run()
            )


_RUN_CONTEXT = f"projects/{PROJECT}/locations/{REGION}/contexts/run-1"


def _read_run_executions(recorder: Recorder) -> List[Any]:
    experiment = MagicMock()
    experiment._metadata_context = MagicMock(project=PROJECT, location=REGION)
    run = MagicMock()
    run.resource_name = _RUN_CONTEXT
    with patch(
        f"{_EXT}.vertexai_experiment_extractor.MetadataExecution",
        new=_sdk_class("list_executions", recorder),
    ):
        return _source(CountingLimiter()).experiment_extractor._read_run_executions(
            experiment, run
        )


def test_run_executions_are_the_listed_executions() -> None:
    names = [f"{EXECUTION_NAME}-{n}" for n in (1, 2)]
    recorder = Recorder([])
    recorder.reply = OnePagePager(ExecutionProto(name=name) for name in names)
    assert [e.name for e in _read_run_executions(recorder)] == names


def test_run_executions_are_listed_under_the_store_with_the_runs_context_filter() -> (
    None
):
    recorder = Recorder([])
    _read_run_executions(recorder)
    (request,) = recorder.requests
    assert request["parent"] == (
        f"projects/{PROJECT}/locations/{REGION}/metadataStores/default"
    )
    assert request["filter"] == f'in_context("{_RUN_CONTEXT}")'


def test_experiments_are_listed_under_the_store_with_the_experiment_schema_filter() -> (
    None
):
    recorder = Recorder([])
    source = _source(CountingLimiter())
    with ExitStack() as stack:
        _install_list_contexts(stack, source, recorder)()
    (request,) = recorder.requests
    assert request["parent"] == (
        f"projects/{PROJECT}/locations/{REGION}/metadataStores/default"
    )
    assert request["filter"] == (
        f'schema_title="{metadata_constants.SYSTEM_EXPERIMENT}"'
    )


_CUSTOM_JOB_NAME = f"projects/{PROJECT}/locations/{REGION}/customJobs/1"
_PIPELINE_NAME = f"projects/{PROJECT}/locations/{REGION}/trainingPipelines/1"
_MODEL_NAME = f"projects/{PROJECT}/locations/{REGION}/models/1"
_CREATED = datetime(2024, 1, 1, tzinfo=timezone.utc)
_ENDED = _CREATED + timedelta(minutes=5)


@pytest.fixture
def gapic_spy(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    """Every SDK object built in a test talks to this client, so a property that
    fetches the resource again shows as a call on it."""
    spy = MagicMock()
    monkeypatch.setattr(
        vertex_initializer.global_config, "create_client", lambda **_: spy
    )
    return spy


def _listed(sdk_class: Any, proto: object) -> Any:
    """The SDK object the lister builds from a listed message."""
    return sdk_class._construct_sdk_resource_from_gapic(proto, credentials=MagicMock())


def test_custom_job_state_read_from_listed_message(gapic_spy: MagicMock) -> None:
    job = _listed(
        aiplatform.CustomJob,
        CustomJobProto(name=_CUSTOM_JOB_NAME, state=JobState.JOB_STATE_SUCCEEDED),
    )
    lookup = _source(CountingLimiter()).training_extractor._look_up_job(job)
    assert lookup.value is not None
    assert lookup.value.result_type == RunResultTypeClass.SUCCESS
    assert gapic_spy.get_custom_job.call_count == 0


def test_training_pipeline_state_and_end_time_read_from_listed_message(
    gapic_spy: MagicMock,
) -> None:
    job = _listed(
        aiplatform.AutoMLTabularTrainingJob,
        TrainingPipeline(
            name=_PIPELINE_NAME,
            state=PipelineState.PIPELINE_STATE_FAILED,
            create_time=_CREATED,
            end_time=_ENDED,
        ),
    )
    lookup = _source(CountingLimiter()).training_extractor._look_up_job(job)
    assert lookup.value is not None
    assert lookup.value.result_type == RunResultTypeClass.FAILURE
    assert lookup.value.duration_millis == 5 * 60 * 1000
    assert lookup.value.event_millis == int(_CREATED.timestamp() * 1000)
    assert gapic_spy.get_training_pipeline.call_count == 0


def test_listed_job_update_time_is_not_fetched_again(gapic_spy: MagicMock) -> None:
    source = _source(CountingLimiter())
    source.config.training_job_type_pattern.allow = ["CustomJob"]
    extractor = source.training_extractor
    job = _listed(
        aiplatform.CustomJob,
        CustomJobProto(
            name=_CUSTOM_JOB_NAME,
            state=JobState.JOB_STATE_SUCCEEDED,
            update_time=_ENDED,
        ),
    )
    with (
        patch.object(extractor, "_get_training_job_mcps", return_value=iter([])),
        patch(
            f"{_EXT}.vertexai_training_extractor.rate_limited_gapic_list",
            return_value=[job],
        ),
    ):
        list(extractor.get_workunits())
    assert gapic_spy.get_custom_job.call_count == 0


def test_model_update_time_read_from_listed_message(gapic_spy: MagicMock) -> None:
    source = _source(CountingLimiter())
    model = _listed(
        aiplatform.Model,
        ModelProto(
            name=_MODEL_NAME,
            display_name="my_model",
            create_time=_CREATED,
            update_time=_ENDED,
        ),
    )
    extractor = source.model_extractor
    with (
        patch.object(extractor, "_list_models", return_value=[model]),
        patch.object(extractor, "_versions_to_write", return_value=[]),
    ):
        groups = [
            wu.metadata.aspect
            for wu in extractor.get_model_workunits()
            if isinstance(wu.metadata, MetadataChangeProposalWrapper)
            and isinstance(wu.metadata.aspect, MLModelGroupPropertiesClass)
        ]
    (group,) = groups
    assert group.lastModified is not None
    assert group.lastModified.time == int(_ENDED.timestamp() * 1000)
    assert gapic_spy.get_model.call_count == 0


def test_model_versions_keep_aliases_and_description_from_the_list_reply() -> None:
    recorder = Recorder([None])
    recorder.reply = OnePagePager(
        [
            ModelProto(version_id="1", version_aliases=["baseline"], display_name="m"),
            ModelProto(
                version_id="2",
                version_aliases=["default", "champion"],
                version_description="retrained",
                display_name="m",
            ),
        ]
    )
    model = MagicMock()
    model.resource_name = f"projects/{PROJECT}/locations/{REGION}/models/1"
    model.versioning_registry.model_resource_name = model.resource_name
    model.versioning_registry.client.list_model_versions = recorder

    first, version = (
        listed.version
        for listed in utils.list_labelled_model_versions(
            model, _caller(CountingLimiter()), kind=KEY.kind
        )
    )

    assert list(first.version_aliases or []) == ["baseline"]
    assert version.version_id == "2"
    assert list(version.version_aliases or []) == ["default", "champion"]
    assert version.version_description == "retrained"


def test_endpoint_deployed_models_read_from_listed_message(
    gapic_spy: MagicMock,
) -> None:
    # No create_time: the SDK getters would fetch the endpoint again.
    endpoint = _listed(
        aiplatform.Endpoint,
        EndpointProto(
            name=f"projects/{PROJECT}/locations/{REGION}/endpoints/1",
            display_name="my-endpoint",
            deployed_models=[DeployedModel(model=_MODEL_NAME)],
        ),
    )
    extractor = _source(CountingLimiter()).model_extractor
    with patch(
        f"{_EXT}.vertexai_model_extractor.rate_limited_gapic_list",
        return_value=[endpoint],
    ):
        assert extractor._read_endpoints() == {_MODEL_NAME: [endpoint]}

    # The deployment it becomes is written from the same listed message.
    urns = extractor._build_endpoint_urns([endpoint])
    meta = ModelMetadata(
        model=MagicMock(description="d"),
        model_version=MagicMock(version_id="1"),
        endpoints=[endpoint],
    )
    deployments = [
        (wu.get_urn(), wu.metadata.aspect)
        for wu in extractor._gen_endpoints_mcps(meta)
        if isinstance(wu.metadata, MetadataChangeProposalWrapper)
        and isinstance(wu.metadata.aspect, MLModelDeploymentPropertiesClass)
    ]
    assert len(urns) == 1 and urns[0].endswith(".endpoint.1,PROD)")
    assert [urn for urn, _ in deployments] == urns
    aspect = deployments[0][1]
    assert isinstance(aspect, MLModelDeploymentPropertiesClass)
    assert aspect.customProperties["displayName"] == "my-endpoint"
    assert aspect.createdAt is None
    assert gapic_spy.get_endpoint.call_count == 0


def _listed_execution(gapic_spy: MagicMock) -> Any:
    gapic_spy.query_execution_inputs_and_outputs.return_value = LineageSubgraph(
        artifacts=[
            Artifact(name="in-1", uri="gs://my-bucket/in"),
            Artifact(name="out-1", uri="gs://my-bucket/out"),
        ],
        events=[
            Event(artifact="in-1", type_=Event.Type.INPUT),
            Event(artifact="out-1", type_=Event.Type.OUTPUT),
        ],
    )
    return _listed(
        SdkExecution,
        ExecutionProto(
            name=EXECUTION_NAME,
            state=ExecutionProto.State.COMPLETE,
            create_time=_CREATED,
            update_time=_ENDED,
        ),
    )


def test_execution_update_time_read_from_listed_message(gapic_spy: MagicMock) -> None:
    execution = _listed_execution(gapic_spy)
    extractor = _source(CountingLimiter()).experiment_extractor
    assert extractor._get_run_timestamps([execution]).duration_ms == 5 * 60 * 1000
    properties = extractor._make_custom_properties_for_run(
        MagicMock(), MagicMock(), [execution]
    )
    assert str(_ENDED) in properties["update time (1)"]
    assert gapic_spy.get_execution.call_count == 0


def test_execution_inputs_and_outputs_read_by_one_query(gapic_spy: MagicMock) -> None:
    execution = _listed_execution(gapic_spy)
    extractor = _source(CountingLimiter()).experiment_extractor
    workunits = list(extractor._gen_run_execution(execution, MagicMock(), MagicMock()))
    aspects = [wu.metadata.aspect for wu in workunits if hasattr(wu.metadata, "aspect")]
    (inputs,) = [a for a in aspects if isinstance(a, DataProcessInstanceInputClass)]
    (outputs,) = [a for a in aspects if isinstance(a, DataProcessInstanceOutputClass)]
    assert [e.destinationUrn for e in inputs.inputEdges or []] == [
        "urn:li:dataset:(urn:li:dataPlatform:gcs,my-bucket/in,PROD)"
    ]
    assert [e.destinationUrn for e in outputs.outputEdges or []] == [
        "urn:li:dataset:(urn:li:dataPlatform:gcs,my-bucket/out,PROD)"
    ]
    assert gapic_spy.query_execution_inputs_and_outputs.call_count == 1
    assert gapic_spy.get_execution.call_count == 0


_TRAINING_SCHEMAS = {
    "CustomTrainingJob": "schema/custom",
    "CustomContainerTrainingJob": "schema/custom",
    "CustomPythonPackageTrainingJob": "schema/custom",
    "AutoMLTabularTrainingJob": "schema/tabular",
    "AutoMLTextTrainingJob": "schema/text",
    "AutoMLImageTrainingJob": "schema/image",
    "AutoMLVideoTrainingJob": "schema/video",
    "AutoMLForecastingTrainingJob": "schema/forecasting",
}


def test_training_pipelines_listed_once_per_region() -> None:
    recorder = Recorder([])
    recorder.reply = OnePagePager(
        [
            MagicMock(training_task_definition=schema)
            for schema in dict.fromkeys(_TRAINING_SCHEMAS.values())
        ]
    )
    extractor = _source(CountingLimiter()).training_extractor
    extractor.client = MagicMock(
        **{
            name: _sdk_class(
                "list_training_pipelines",
                recorder,
                _supported_training_schemas=(schema,),
            )
            for name, schema in _TRAINING_SCHEMAS.items()
        }
    )
    listed = extractor._list_training_pipelines_once()
    assert extractor._list_training_pipelines_once() is listed
    assert recorder.attempts == 1
    assert {name: len(jobs) for name, jobs in listed.items()} == {
        name: 1 for name in _TRAINING_SCHEMAS
    }
    extractor.reset_regional_caches()
    extractor._list_training_pipelines_once()
    assert recorder.attempts == 2


_DATASET_SCHEMAS = {
    "TextDataset": "schema/text",
    "TabularDataset": "schema/tabular",
    "ImageDataset": "schema/image",
    "TimeSeriesDataset": "schema/time-series",
    "VideoDataset": "schema/video",
}


def test_datasets_listed_once_per_region() -> None:
    recorder = Recorder([])
    protos = []
    for index, schema in enumerate(_DATASET_SCHEMAS.values()):
        proto = MagicMock(metadata_schema_uri=schema)
        proto.name = f"dataset-{index}"
        protos.append(proto)
    recorder.reply = OnePagePager(protos)
    extractor = _source(CountingLimiter()).training_extractor
    extractor.client = MagicMock(
        datasets=MagicMock(
            **{
                name: _sdk_class(
                    "list_datasets",
                    recorder,
                    _supported_metadata_schema_uris=(schema,),
                )
                for name, schema in _DATASET_SCHEMAS.items()
            }
        )
    )
    assert sorted(extractor._list_datasets()) == [f"dataset-{i}" for i in range(5)]
    assert recorder.attempts == 1
