import functools
import logging
import threading
import time
from contextlib import AbstractContextManager
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import (
    Any,
    Callable,
    Dict,
    Iterable,
    List,
    NamedTuple,
    Optional,
    Set,
    Tuple,
    Type,
    TypeVar,
    Union,
)

from google.api_core import retry as api_retry
from google.api_core.exceptions import (
    BadGateway,
    GatewayTimeout,
    InternalServerError,
    ServiceUnavailable,
    TooManyRequests,
)
from google.auth.credentials import Credentials
from google.cloud.aiplatform import initializer as vertex_initializer
from google.cloud.aiplatform.models import Model, VersionInfo
from google.cloud.aiplatform_v1.types import ListModelVersionsRequest

import datahub.emitter.mce_builder as builder
from datahub.emitter.mcp_builder import ContainerKey, ProjectIdKey, gen_containers
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.vertexai.vertexai_constants import (
    PROGRESS_LOG_INTERVAL,
    QUOTA_RETRY_WAIT_SECS,
    VERTEX_CALL_TIMEOUT_SECS,
    ResourceCategoryType,
)
from datahub.ingestion.source.vertexai.vertexai_models import (
    GapicListRequest,
    VertexAIResourceCategoryKey,
)
from datahub.metadata.schema_classes import BrowsePathEntryClass, BrowsePathsV2Class
from datahub.utilities.ratelimiter import RateLimiter

logger = logging.getLogger(__name__)

T = TypeVar("T")


RateLimiterLike = Union[RateLimiter, AbstractContextManager[None]]

_sleep: Callable[[float], None] = time.sleep


class QuotaKey(NamedTuple):
    kind: str
    project_id: str
    # "" for ListLocations, which has no region.
    region: str


class QuotaRetryBudget:
    """One 429 retry per call kind, project and region for a whole run, so a
    quota that stays exhausted costs one minute of waiting, not one per call."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._taken: Set[QuotaKey] = set()

    def take(self, key: QuotaKey) -> bool:
        with self._lock:
            if key in self._taken:
                return False
            self._taken.add(key)
            return True

    def waited(self) -> Set[QuotaKey]:
        """The keys that were granted their wait, whether or not the retry worked."""
        with self._lock:
            return set(self._taken)


# 429 errors are left out: a 429 gets the single quota-minute retry in
# _run_with_quota_retry, not the exponential backoff. GatewayTimeout covers
# DeadlineExceeded, its subclass.
DEFAULT_VERTEX_RETRY = api_retry.Retry(
    predicate=api_retry.if_exception_type(
        InternalServerError,
        BadGateway,
        ServiceUnavailable,
        GatewayTimeout,
    ),
    initial=1.0,
    maximum=60.0,
    multiplier=2.0,
    # `deadline`, not `timeout`: older google-api-core versions the extra
    # allows only know `deadline`, and newer ones take it as an alias.
    deadline=120.0,
)


def _run_with_quota_retry(
    attempt: Callable[[], T],
    quota: QuotaKey,
    budget: QuotaRetryBudget,
) -> T:
    # Retry wraps the whole attempt, limiter included, so a retried call takes a
    # new token; the GAPIC method itself never retries (retry=None below).
    run = DEFAULT_VERTEX_RETRY(attempt)
    try:
        return run()
    except TooManyRequests:
        if not budget.take(quota):
            raise
    _sleep(QUOTA_RETRY_WAIT_SECS)
    return run()


def call_vertex(
    fn: Callable[..., T],
    rate_limiter: RateLimiterLike,
    *,
    quota: QuotaKey,
    budget: QuotaRetryBudget,
    **kwargs: Any,
) -> T:
    # retry and timeout are set here, over the caller's, so no attempt can retry
    # inside the GAPIC method or run without the deadline.
    call_kwargs = {**kwargs, "retry": None, "timeout": VERTEX_CALL_TIMEOUT_SECS}

    def attempt() -> T:
        with rate_limiter:
            return fn(**call_kwargs)

    return _run_with_quota_retry(attempt, quota, budget)


def rate_limited_paged_call(
    gapic_fn: Callable[..., Iterable[T]],
    request: object,
    rate_limiter: RateLimiterLike,
    *,
    quota: QuotaKey,
    budget: QuotaRetryBudget,
) -> Iterable[T]:
    pager = call_vertex(
        gapic_fn, rate_limiter, quota=quota, budget=budget, request=request
    )
    if hasattr(pager, "_method"):
        _orig = pager._method

        def _next_page(*args: Any, _orig: Any = _orig, **kwargs: Any) -> Any:
            return call_vertex(
                functools.partial(_orig, *args),
                rate_limiter,
                quota=quota,
                budget=budget,
                **kwargs,
            )

        pager._method = _next_page
    return pager


@dataclass
class ListedProtos:
    """What one list request returned, for the SDK classes that share it: the
    first `rate_limited_gapic_list` given it makes the request, the rest split
    its messages by their own schemas."""

    protos: Optional[List[Any]] = None
    credentials: Optional[Credentials] = None


def rate_limited_gapic_list(
    cls: Type[T],
    rate_limiter: RateLimiterLike,
    *,
    quota: QuotaKey,
    budget: QuotaRetryBudget,
    order_by: Optional[str] = None,
    filter_str: Optional[str] = None,
    parent: Optional[str] = None,
    shared: Optional[ListedProtos] = None,
) -> List[T]:
    """List SDK resources via GAPIC with one rate-limit token per page fetch.

    With `shared`, the request is made only when it holds no messages yet; the
    list is then the ones of this class's schema."""
    # sdk_cls typed as Any to access SDK private class attributes (_empty_constructor,
    # _list_method, _construct_sdk_resource_from_gapic) that are not in the public type.
    sdk_cls: Any = cls

    supported_schemas = getattr(sdk_cls, "_supported_training_schemas", None)
    supported_uris = getattr(sdk_cls, "_supported_metadata_schema_uris", None)

    def proto_filter(p: Any) -> bool:
        if supported_schemas is not None:
            return p.training_task_definition in supported_schemas
        if supported_uris is not None:
            return p.metadata_schema_uri in supported_uris
        return True

    if shared is not None and shared.protos is not None:
        protos, creds = shared.protos, shared.credentials
    else:
        protos, creds = _list_protos(
            sdk_cls,
            rate_limiter,
            quota=quota,
            budget=budget,
            order_by=order_by,
            filter_str=filter_str,
            parent=parent,
        )
        if shared is not None:
            shared.protos, shared.credentials = protos, creds

    return [
        sdk_cls._construct_sdk_resource_from_gapic(proto, credentials=creds)
        for proto in protos
        if proto_filter(proto)
    ]


def _list_protos(
    sdk_cls: Any,
    rate_limiter: RateLimiterLike,
    *,
    quota: QuotaKey,
    budget: QuotaRetryBudget,
    order_by: Optional[str],
    filter_str: Optional[str],
    parent: Optional[str],
) -> Tuple[List[Any], Optional[Credentials]]:
    resource = sdk_cls._empty_constructor()
    creds = resource.credentials
    gapic_fn = getattr(resource.api_client, sdk_cls._list_method)

    request = GapicListRequest(
        parent=parent or vertex_initializer.global_config.common_location_path(),
        filter=filter_str,
        order_by=order_by,
    )

    pager = rate_limited_paged_call(
        gapic_fn,
        request.model_dump(exclude_none=True),
        rate_limiter,
        quota=quota,
        budget=budget,
    )
    return list(pager), creds


def list_model_versions(
    model: Model,
    rate_limiter: RateLimiterLike,
    *,
    quota: QuotaKey,
    budget: QuotaRetryBudget,
) -> List[VersionInfo]:
    registry = model.versioning_registry
    pager = rate_limited_paged_call(
        registry.client.list_model_versions,
        ListModelVersionsRequest(name=registry.model_resource_name),
        rate_limiter,
        quota=quota,
        budget=budget,
    )
    return [
        VersionInfo(
            version_id=m.version_id,
            version_create_time=m.version_create_time,
            version_update_time=m.version_update_time,
            model_display_name=m.display_name,
            model_resource_name=model.resource_name,
            version_aliases=m.version_aliases,
            version_description=m.version_description,
        )
        for m in pager
    ]


def log_progress(
    current: int,
    total: Optional[int],
    item_type: str,
    interval: int = PROGRESS_LOG_INTERVAL,
) -> None:
    if current % interval == 0:
        logger.info(f"Processed {current} {item_type} from Vertex AI")
    if total and current == total:
        logger.info(f"Finished processing {total} {item_type} from Vertex AI")


def get_actor_from_labels(labels: Optional[Dict[str, str]]) -> Optional[str]:
    if not labels:
        return None

    actor_keys = ["created_by", "creator", "owner"]
    for key in actor_keys:
        if key in labels and labels[key]:
            return builder.make_user_urn(labels[key])

    return None


def get_project_container(
    project_id: str,
    platform: str,
    platform_instance: Optional[str],
    env: str,
) -> ProjectIdKey:
    return ProjectIdKey(
        project_id=project_id,
        platform=platform,
        instance=platform_instance,
        env=env,
    )


def get_resource_category_container(
    project_id: str,
    platform: str,
    platform_instance: Optional[str],
    env: str,
    category: ResourceCategoryType,
) -> VertexAIResourceCategoryKey:
    return VertexAIResourceCategoryKey(
        project_id=project_id,
        platform=platform,
        instance=platform_instance,
        env=env,
        category=category,
    )


def gen_resource_subfolder_container(
    project_id: str,
    platform: str,
    platform_instance: Optional[str],
    env: str,
    resource_category: ResourceCategoryType,
    container_key: ContainerKey,
    name: str,
    sub_types: List[str],
    extra_properties: Optional[Dict[str, str]] = None,
    external_url: Optional[str] = None,
) -> Iterable[MetadataWorkUnit]:
    category_key = get_resource_category_container(
        project_id=project_id,
        platform=platform,
        platform_instance=platform_instance,
        env=env,
        category=resource_category,
    )

    yield from gen_containers(
        parent_container_key=category_key,
        container_key=container_key,
        name=name,
        sub_types=sub_types,
        extra_properties=extra_properties,
        external_url=external_url,
    )


def gen_browse_path_from_container(container_key: ContainerKey) -> BrowsePathsV2Class:
    browse_path: List[BrowsePathEntryClass] = []
    current_container: Optional[ContainerKey] = container_key
    while current_container is not None:
        container_urn = current_container.as_urn()
        browse_path.insert(0, BrowsePathEntryClass(id=container_urn, urn=container_urn))
        current_container = current_container.parent_key()
    return BrowsePathsV2Class(path=browse_path)


def log_checkpoint_time(checkpoint_millis: int, resource_type: str) -> None:
    checkpoint_time = datetime.fromtimestamp(
        checkpoint_millis / 1000, tz=timezone.utc
    ).strftime("%Y-%m-%d %H:%M:%S")
    logger.info(
        f"Incremental mode: Only processing {resource_type}s updated after {checkpoint_time} UTC"
    )


def filter_by_update_time(
    items: List[T],
    checkpoint_millis: int,
    time_field: str = "update_time",
    resource_type: str = "items",
) -> List[T]:
    original_count = len(items)
    filtered_items = [
        item
        for item in items
        if hasattr(item, time_field)
        and getattr(item, time_field)
        and int(getattr(item, time_field).timestamp() * 1000) > checkpoint_millis
    ]

    if original_count > len(filtered_items):
        logger.debug(
            f"Filtered to {len(filtered_items)} new {resource_type} "
            f"(out of {original_count} total)"
        )

    return filtered_items


def sort_by_update_time(
    items: List[T], time_field: str = "update_time", reverse: bool = True
) -> None:
    items.sort(
        key=lambda item: (
            getattr(item, time_field, None) or datetime.min.replace(tzinfo=timezone.utc)
        ),
        reverse=reverse,
    )
