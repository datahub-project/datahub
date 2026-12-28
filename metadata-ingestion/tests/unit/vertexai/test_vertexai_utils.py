from typing import Any, Optional, Tuple, cast
from unittest.mock import MagicMock, Mock, patch

from google.cloud.aiplatform_v1.services.pipeline_service.pagers import (
    ListPipelineJobsPager,
)
from google.cloud.aiplatform_v1.types import ListPipelineJobsResponse, PipelineJob

from datahub.ingestion.source.vertexai.vertexai_builder import (
    VertexAIExternalURLBuilder,
    VertexAINameFormatter,
)
from datahub.ingestion.source.vertexai.vertexai_constants import ResourceReads
from datahub.ingestion.source.vertexai.vertexai_utils import (
    QuotaKey,
    QuotaRetryBudget,
    RateLimiterLike,
    VertexCaller,
    build_listed,
    list_messages,
    rate_limited_gapic_iter,
    rate_limited_gapic_list,
    rate_limited_paged_call,
)
from tests.integration.vertexai.mock_vertexai import vertex_caller

KEY = QuotaKey(ResourceReads.PIPELINES, "test-project-id", "us-central1")


def _caller(
    limiter: Optional[RateLimiterLike] = None, budget: Optional[QuotaRetryBudget] = None
) -> VertexCaller:
    return vertex_caller(limiter, budget, key=KEY)


def test_vertexai_multi_project_context_naming() -> None:
    name_formatter = VertexAINameFormatter(get_project_id_fn=lambda: "p2")
    url_builder = VertexAIExternalURLBuilder(
        base_url="https://console.cloud.google.com/vertex-ai",
        get_project_id_fn=lambda: "p2",
        get_region_fn=lambda: "r2",
    )

    assert name_formatter.format_model_group_name("m") == "p2.model_group.m"
    assert name_formatter.format_dataset_name("d") == "p2.dataset.d"

    assert (
        url_builder.make_model_url("xyz")
        == "https://console.cloud.google.com/vertex-ai/models/locations/r2/models/xyz?project=p2"
    )


# ---------------------------------------------------------------------------
# rate_limited_paged_call
# ---------------------------------------------------------------------------


def test_rate_limited_paged_call_acquires_token_on_first_page() -> None:
    pager = MagicMock()
    gapic_fn = MagicMock(return_value=pager)

    tokens = []

    class CountingLimiter:
        def __enter__(self):
            tokens.append(1)
            return self

        def __exit__(self, *_):
            return False

    result = rate_limited_paged_call(
        gapic_fn, "req", _caller(CountingLimiter()), kind=KEY.kind
    )

    gapic_fn.assert_called_once_with(request="req", retry=None, timeout=60.0)
    assert tokens == [1]
    assert result is pager


def test_rate_limited_paged_call_patches_method_for_subsequent_pages() -> None:
    """Each page fetch after the first should consume a rate-limit token."""
    tokens = []

    class CountingLimiter:
        def __enter__(self):
            tokens.append(1)
            return self

        def __exit__(self, *_):
            return False

    original_method = MagicMock(return_value="page2")
    pager = MagicMock()
    pager._method = original_method

    result = cast(
        MagicMock,
        rate_limited_paged_call(
            MagicMock(return_value=pager),
            "req",
            _caller(CountingLimiter()),
            kind=KEY.kind,
        ),
    )

    assert tokens == [1]  # initial fetch
    assert result._method is not original_method  # patched

    result._method("arg")
    assert tokens == [1, 1]  # second page consumed another token
    original_method.assert_called_once_with("arg", retry=None, timeout=60.0)


# ---------------------------------------------------------------------------
# rate_limited_gapic_list
# ---------------------------------------------------------------------------


def _make_cls(*, supported_schemas=None, supported_uris=None):
    """Build a minimal mock SDK class for rate_limited_gapic_list."""
    cls = MagicMock()
    cls.__name__ = "MockCls"
    cls._list_method = "list_things"
    cls._supported_training_schemas = supported_schemas
    cls._supported_metadata_schema_uris = supported_uris
    cls._empty_constructor.return_value.credentials = None
    cls._construct_sdk_resource_from_gapic.side_effect = lambda proto, **_: proto
    return cls


def test_rate_limited_gapic_list_passes_filter_str() -> None:
    cls = _make_cls()
    with (
        patch(
            "datahub.ingestion.source.vertexai.vertexai_utils.vertex_initializer"
        ) as mock_init,
        patch(
            "datahub.ingestion.source.vertexai.vertexai_utils.rate_limited_paged_call"
        ) as mock_paged,
    ):
        mock_init.global_config.common_location_path.return_value = (
            "projects/p/locations/l"
        )
        mock_paged.return_value = iter([])
        rate_limited_gapic_list(
            cls,
            _caller(),
            kind=KEY.kind,
            filter_str="my_filter",
        )

    request = mock_paged.call_args[0][1]
    assert request["filter"] == "my_filter"


def test_rate_limited_gapic_list_training_schema_filter() -> None:
    wanted = MagicMock(training_task_definition="gs://schema/custom")
    unwanted = MagicMock(training_task_definition="gs://schema/other")

    cls = _make_cls(supported_schemas={"gs://schema/custom"})
    with (
        patch(
            "datahub.ingestion.source.vertexai.vertexai_utils.vertex_initializer"
        ) as mock_init,
        patch(
            "datahub.ingestion.source.vertexai.vertexai_utils.rate_limited_paged_call"
        ) as mock_paged,
    ):
        mock_init.global_config.common_location_path.return_value = (
            "projects/p/locations/l"
        )
        mock_paged.return_value = iter([wanted, unwanted])
        result = rate_limited_gapic_list(cls, _caller(), kind=KEY.kind)

    assert result == [wanted]


def test_rate_limited_gapic_list_metadata_schema_uri_filter() -> None:
    wanted = MagicMock(metadata_schema_uri="gs://meta/tabular")
    unwanted = MagicMock(metadata_schema_uri="gs://meta/image")

    cls = _make_cls(supported_uris={"gs://meta/tabular"})
    with (
        patch(
            "datahub.ingestion.source.vertexai.vertexai_utils.vertex_initializer"
        ) as mock_init,
        patch(
            "datahub.ingestion.source.vertexai.vertexai_utils.rate_limited_paged_call"
        ) as mock_paged,
    ):
        mock_init.global_config.common_location_path.return_value = (
            "projects/p/locations/l"
        )
        mock_paged.return_value = iter([wanted, unwanted])
        result = rate_limited_gapic_list(cls, _caller(), kind=KEY.kind)

    assert result == [wanted]


def _paged_cls() -> Tuple[Any, Mock]:
    """A mock SDK class whose listing has three pages, and the call that serves them."""

    def page(*names: str, token: str = "") -> ListPipelineJobsResponse:
        runs = [PipelineJob(name=name) for name in names]
        return ListPipelineJobsResponse(pipeline_jobs=runs, next_page_token=token)

    request_page = Mock(
        side_effect=[page("a", "b", token="2"), page("c", "d", token="3"), page("e")]
    )
    cls = _make_cls()
    cls._empty_constructor.return_value.api_client.list_things = lambda request, **_: (
        ListPipelineJobsPager(
            method=request_page, request=request, response=request_page()
        )
    )
    return cls, request_page


def test_gapic_iter_reads_a_page_only_when_it_is_needed() -> None:
    cls, request_page = _paged_cls()
    runs = rate_limited_gapic_iter(cls, _caller(), kind=KEY.kind, parent="projects/p")
    assert [next(runs).name, next(runs).name] == ["a", "b"]
    assert request_page.call_count == 1
    assert next(runs).name == "c"
    assert request_page.call_count == 2
    assert [run.name for run in runs] == ["d", "e"]


def test_every_class_of_a_shared_listing_gets_every_page() -> None:
    cls, request_page = _paged_cls()
    with patch(
        "datahub.ingestion.source.vertexai.vertexai_utils.vertex_initializer"
    ) as mock_init:
        mock_init.global_config.common_location_path.return_value = "projects/p"
        listed = list_messages(cls, _caller(), kind=KEY.kind)
    for _ in range(2):
        assert [run.name for run in build_listed(cls, listed)] == list("abcde")
    assert request_page.call_count == 3
