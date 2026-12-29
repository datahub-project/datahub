import functools
import logging
import time
from contextlib import AbstractContextManager
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from typing import (
    Any,
    Callable,
    Dict,
    Iterable,
    Iterator,
    List,
    Mapping,
    NamedTuple,
    Optional,
    Sequence,
    Set,
    Type,
    TypeVar,
    Union,
)

import requests
from google.api_core import retry as api_retry
from google.api_core.exceptions import (
    BadGateway,
    GatewayTimeout,
    InternalServerError,
    RetryError,
    ServiceUnavailable,
    TooManyRequests,
    Unknown,
)
from google.auth.credentials import Credentials
from google.auth.exceptions import TransportError
from google.cloud.aiplatform import initializer as vertex_initializer
from google.cloud.aiplatform.base import VertexAiResourceNoun
from google.cloud.aiplatform.metadata.artifact import Artifact as MetadataArtifact
from google.cloud.aiplatform.models import Model, VersionInfo
from google.cloud.aiplatform_v1.types import (
    Artifact,
    JobState,
    ListModelVersionsRequest,
    PipelineState,
)

import datahub.emitter.mce_builder as builder
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.mcp_builder import ContainerKey, ProjectIdKey, gen_containers
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.vertexai.vertexai_constants import (
    IN_FLIGHT_STATES,
    PROGRESS_LOG_INTERVAL,
    QUOTA_RETRY_WAIT_SECS,
    VERTEX_CALL_TIMEOUT_SECS,
    ResourceCategoryType,
)
from datahub.ingestion.source.vertexai.vertexai_models import (
    GapicListRequest,
    VertexAIResourceCategoryKey,
)
from datahub.metadata.schema_classes import (
    BrowsePathEntryClass,
    BrowsePathsV2Class,
    DataProcessInstanceInputClass,
    DataProcessInstanceOutputClass,
    EdgeClass,
)
from datahub.sdk.entity import Entity
from datahub.utilities.guarded_collections import GuardedSet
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


# The keys granted their one 429 wait in the run, whether or not the retry
# worked, so a quota that stays exhausted costs one minute, not one per call.
QuotaRetryBudget = GuardedSet[QuotaKey]


@dataclass(frozen=True)
class VertexCaller:
    """What every Vertex AI call of a run shares: the rate limiter, the 429
    budget, the quota key of the scope the call is made in, and where retries
    after a temporary error are counted."""

    rate_limiter: RateLimiterLike
    budget: QuotaRetryBudget
    quota_key: Callable[[str], QuotaKey]
    on_retry: Callable[[QuotaKey, int], None]


# 429 errors are left out: a 429 gets the single quota-minute retry in
# call_vertex, not the exponential backoff. GatewayTimeout covers
# DeadlineExceeded, its subclass. Unknown is gRPC's form of an HTTP 500. The last
# three are a dropped connection and a failed token refresh, which
# api_retry.if_transient_error also retries.
# Read at call time, so tests can swap it.
DEFAULT_VERTEX_RETRY = api_retry.Retry(
    predicate=api_retry.if_exception_type(
        InternalServerError,
        BadGateway,
        ServiceUnavailable,
        GatewayTimeout,
        Unknown,
        requests.exceptions.ConnectionError,
        requests.exceptions.ChunkedEncodingError,
        TransportError,
    ),
    initial=1.0,
    maximum=60.0,
    multiplier=2.0,
    # `deadline`, not `timeout`: older google-api-core versions the extra
    # allows only know `deadline`, and newer ones take it as an alias.
    deadline=120.0,
)


# Every Vertex AI request goes through call_vertex. SDK properties, getters and
# constructors that fetch a resource send their own request, without the limiter
# or the per-attempt timeout, so the connector reads listed messages instead.
def call_vertex(
    fn: Callable[..., T],
    caller: VertexCaller,
    *,
    kind: str,
    quota: Optional[QuotaKey] = None,
    **kwargs: Any,
) -> T:
    """`quota` names the key when it is not the current scope's."""
    key = quota or caller.quota_key(kind)
    # retry and timeout are set here, over the caller's, so no attempt can retry
    # inside the GAPIC method or run without the deadline.
    call_kwargs = {**kwargs, "retry": None, "timeout": VERTEX_CALL_TIMEOUT_SECS}

    def attempt() -> T:
        with caller.rate_limiter:
            return fn(**call_kwargs)

    errors = 0

    def count(_: Exception) -> None:
        nonlocal errors
        errors += 1

    # Retry wraps the whole attempt, limiter included, so a retry takes a new
    # token. Slot waits count toward the 120 s, so at worst a retry starts near
    # the end, waits for a slot, then runs 60 s; a quota wait starts a new 120 s.
    run = DEFAULT_VERTEX_RETRY(attempt, on_error=count)
    try:
        try:
            return run()
        except TooManyRequests:
            if not caller.budget.check_and_add(key):
                raise
        _sleep(QUOTA_RETRY_WAIT_SECS)
        return run()
    except RetryError:
        # on_error also fires for the error that ended the retries.
        errors -= 1
        raise
    finally:
        if errors > 0:
            caller.on_retry(key, errors)


def rate_limited_paged_call(
    gapic_fn: Callable[..., Iterable[T]],
    request: object,
    caller: VertexCaller,
    *,
    kind: str,
) -> Iterable[T]:
    quota = caller.quota_key(kind)
    pager = call_vertex(gapic_fn, caller, kind=kind, quota=quota, request=request)
    # Later pages are fetched through `_method`; without it they would skip the
    # limiter, the timeout, the retry and the 429 wait.
    if not hasattr(pager, "_method"):
        raise RuntimeError(
            f"{type(pager).__name__} has no _method, so its later pages cannot be rate limited"
        )
    _orig = pager._method

    def _next_page(*args: Any, **kwargs: Any) -> Any:
        return call_vertex(
            functools.partial(_orig, *args), caller, kind=kind, quota=quota, **kwargs
        )

    pager._method = _next_page
    return pager


@dataclass(frozen=True)
class ListedMessages:
    """What one list request returned, before any SDK class is built from it."""

    protos: Iterable[Any]
    credentials: Optional[Credentials]


def _request_messages(
    cls: Type[Any],
    caller: VertexCaller,
    *,
    kind: str,
    order_by: Optional[str] = None,
    filter_str: Optional[str] = None,
    parent: Optional[str] = None,
) -> ListedMessages:
    """One list request through `cls`'s list method, with one rate-limit token
    per page fetch. A page is fetched when it is reached, so the messages can be
    walked only once."""
    # sdk_cls typed as Any to access SDK private class attributes (_empty_constructor,
    # _list_method) that are not in the public type.
    sdk_cls: Any = cls
    resource = sdk_cls._empty_constructor()
    gapic_fn = getattr(resource.api_client, sdk_cls._list_method)
    request = GapicListRequest(
        parent=parent or vertex_initializer.global_config.common_location_path(),
        filter=filter_str,
        order_by=order_by,
    )
    pager = rate_limited_paged_call(
        gapic_fn, request.model_dump(exclude_none=True), caller, kind=kind
    )
    return ListedMessages(protos=pager, credentials=resource.credentials)


def list_messages(cls: Type[Any], caller: VertexCaller, *, kind: str) -> ListedMessages:
    """The messages of every page, for a listing that several classes share."""
    listed = _request_messages(cls, caller, kind=kind)
    return replace(listed, protos=list(listed.protos))


def build_listed(cls: Type[T], listed: ListedMessages) -> Iterator[T]:
    """The SDK objects of `cls`, built from the listed messages of its schema."""
    # sdk_cls typed as Any to access SDK private class attributes
    # (_construct_sdk_resource_from_gapic) that are not in the public type.
    sdk_cls: Any = cls
    supported_schemas = getattr(sdk_cls, "_supported_training_schemas", None)
    supported_uris = getattr(sdk_cls, "_supported_metadata_schema_uris", None)

    def proto_filter(p: Any) -> bool:
        if supported_schemas is not None:
            return p.training_task_definition in supported_schemas
        if supported_uris is not None:
            return p.metadata_schema_uri in supported_uris
        return True

    return (
        sdk_cls._construct_sdk_resource_from_gapic(
            proto, credentials=listed.credentials
        )
        for proto in listed.protos
        if proto_filter(proto)
    )


def rate_limited_gapic_iter(
    cls: Type[T],
    caller: VertexCaller,
    *,
    kind: str,
    order_by: Optional[str] = None,
    filter_str: Optional[str] = None,
    parent: Optional[str] = None,
) -> Iterator[T]:
    """List SDK resources via GAPIC with one rate-limit token per page fetch, holding
    one page at a time."""
    return build_listed(
        cls,
        _request_messages(
            cls,
            caller,
            kind=kind,
            order_by=order_by,
            filter_str=filter_str,
            parent=parent,
        ),
    )


def rate_limited_gapic_list(
    cls: Type[T],
    caller: VertexCaller,
    *,
    kind: str,
    order_by: Optional[str] = None,
    filter_str: Optional[str] = None,
    parent: Optional[str] = None,
) -> List[T]:
    return list(
        rate_limited_gapic_iter(
            cls,
            caller,
            kind=kind,
            order_by=order_by,
            filter_str=filter_str,
            parent=parent,
        )
    )


def in_flight(resource: VertexAiResourceNoun) -> bool:
    # A state newer than the installed SDK arrives as a plain int.
    state = resource.gca_resource.state
    return isinstance(state, (JobState, PipelineState)) and (
        state.name in IN_FLIGHT_STATES
    )


def get_by_name(cls: Type[T], caller: VertexCaller, *, kind: str, name: str) -> T:
    """The SDK object of `cls` for one resource name, read with one request."""
    # sdk_cls typed as Any to access SDK private class attributes that are not in
    # the public type.
    sdk_cls: Any = cls
    resource = sdk_cls._empty_constructor()
    message = call_vertex(
        getattr(resource.api_client, sdk_cls._getter_method),
        caller,
        kind=kind,
        name=name,
    )
    return sdk_cls._construct_sdk_resource_from_gapic(
        message, credentials=resource.credentials
    )


@dataclass(frozen=True)
class LabelledVersion:
    version: VersionInfo
    labels: Dict[str, str]


def list_labelled_model_versions(
    model: Model, caller: VertexCaller, *, kind: str
) -> List[LabelledVersion]:
    """Each version of `model` with its labels, from one listing."""
    registry = model.versioning_registry
    pager = rate_limited_paged_call(
        registry.client.list_model_versions,
        ListModelVersionsRequest(name=registry.model_resource_name),
        caller,
        kind=kind,
    )
    return [
        LabelledVersion(
            version=VersionInfo(
                version_id=m.version_id,
                version_create_time=m.version_create_time,
                version_update_time=m.version_update_time,
                model_display_name=m.display_name,
                model_resource_name=model.resource_name,
                version_aliases=m.version_aliases,
                version_description=m.version_description,
            ),
            labels=dict(m.labels) if isinstance(m.labels, Mapping) else {},
        )
        for m in pager
    ]


def output_edges_workunit(urn: str, destinations: Set[str]) -> MetadataWorkUnit:
    # Sorted, so the aspects do not change between runs that link the same things.
    return MetadataChangeProposalWrapper(
        entityUrn=urn,
        aspect=DataProcessInstanceOutputClass(
            outputs=[],
            outputEdges=[
                EdgeClass(destinationUrn=dest) for dest in sorted(destinations)
            ],
        ),
    ).as_workunit()


def gen_edge_aspects(
    run_urn: str, input_urns: Set[str], output_urns: Set[str], write_empty: bool
) -> Iterable[MetadataWorkUnit]:
    if input_urns or write_empty:
        yield MetadataChangeProposalWrapper(
            entityUrn=run_urn,
            aspect=DataProcessInstanceInputClass(
                inputs=[],
                inputEdges=[
                    EdgeClass(destinationUrn=urn) for urn in sorted(input_urns)
                ],
            ),
        ).as_workunit()
    if output_urns or write_empty:
        yield output_edges_workunit(run_urn, output_urns)


def merge_links(stored: Optional[Sequence[str]], new: Sequence[str]) -> List[str]:
    """The stored links in their order, then this run's links not stored yet."""
    return list(dict.fromkeys([*(stored or ()), *new]))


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


def artifact_uri(artifact: Union[Artifact, MetadataArtifact]) -> str:
    """An artifact's URI, or the resource name in its metadata when the URI is empty."""
    # An SDK wrapper is read through its proto: its `metadata` raises when unset.
    proto = (
        artifact.gca_resource if isinstance(artifact, MetadataArtifact) else artifact
    )
    if proto.uri:
        return proto.uri
    name = proto.metadata.get("resourceName") if proto.metadata else None
    return name if isinstance(name, str) else ""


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


def browse_path_first(entity: Entity) -> List[MetadataWorkUnit]:
    # A record of another thread can land between these. With a platform instance, the
    # framework writes a path without the folder there and ignores one that comes later.
    return sorted(
        entity.as_workunits(),
        key=lambda wu: wu.get_aspect_of_type(BrowsePathsV2Class) is None,
    )


def time_filter(field: str, start: datetime) -> str:
    """A list filter for the resources whose `field` is at or after `start`."""
    return f'{field}>="{start.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")}"'


def sort_by_update_time(
    items: List[T], time_field: str = "update_time", reverse: bool = True
) -> None:
    items.sort(
        key=lambda item: (
            getattr(item, time_field, None) or datetime.min.replace(tzinfo=timezone.utc)
        ),
        reverse=reverse,
    )
