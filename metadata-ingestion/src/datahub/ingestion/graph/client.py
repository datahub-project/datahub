import contextlib
import functools
import json
import logging
import math
import operator
import random
import textwrap
import time
from datetime import datetime
from json.decoder import JSONDecodeError
from typing import (
    TYPE_CHECKING,
    Any,
    Dict,
    Iterable,
    Iterator,
    List,
    Literal,
    Mapping,
    NamedTuple,
    Optional,
    Sequence,
    Set,
    SupportsFloat,
    SupportsIndex,
    Tuple,
    Type,
    TypedDict,
    Union,
)
from urllib.parse import quote

import progressbar
from avro.schema import RecordSchema
from pydantic import BaseModel
from requests.models import HTTPError
from typing_extensions import deprecated

from datahub.cli import config_utils
from datahub.cli.cli_utils import guess_frontend_url_from_gms_url
from datahub.configuration.common import (
    ConfigModel,
    GraphError,
    GraphQLErrorDetail,
    GraphQLQueryError,
    OperationalError,
)
from datahub.emitter.aspect import TIMESERIES_ASPECT_MAP
from datahub.emitter.emit_mode import EmitMode
from datahub.emitter.mce_builder import DEFAULT_ENV, Aspect, make_ts_millis
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.rest_emitter import DatahubRestEmitter
from datahub.emitter.serialization_helper import post_json_transform
from datahub.emitter.token_provider import TokenProviderAuth
from datahub.ingestion.auth.registry import build_token_provider
from datahub.ingestion.connection_registry.namespace import NORMALIZER_VERSION
from datahub.ingestion.graph.config import (
    ClientMode,
    DatahubClientConfig as DatahubClientConfig,
)
from datahub.ingestion.graph.connections import (
    connections_gql,
    get_id_from_connection_urn,
)
from datahub.ingestion.graph.entity_aspect_specs import EntityAspectSpecs
from datahub.ingestion.graph.entity_versioning import EntityVersioningAPI
from datahub.ingestion.graph.filters import (
    RawSearchFilter,
    RawSearchFilterRule,
    RemovedStatusFilter,
    dataset_key_filters,
    generate_filter,
)
from datahub.ingestion.graph.links import make_url_for_urn
from datahub.ingestion.graph.openapi import (
    LineageDirection,
    OpenApiAPI,
    RelationshipDirection,
)
from datahub.ingestion.source.state.checkpoint import Checkpoint
from datahub.metadata.com.linkedin.pegasus2avro.mxe import (
    MetadataChangeEvent,
    MetadataChangeProposal,
)
from datahub.metadata.schema_classes import (
    ASPECT_NAME_MAP,
    KEY_ASPECTS,
    AspectBag,
    AuditStampClass,
    BrowsePathsClass,
    DataPlatformConnectionInfoClass,
    DatasetPropertiesClass,
    DatasetUsageStatisticsClass,
    DomainPropertiesClass,
    DomainsClass,
    GlobalTagsClass,
    GlossaryTermsClass,
    OwnershipClass,
    SchemaMetadataClass,
    StatusClass,
    StructuredPropertiesClass,
    StructuredPropertyValueAssignmentClass,
    SystemMetadataClass,
    TelemetryClientIdClass,
)
from datahub.metadata.urns import (
    CorpUserUrn,
    MlFeatureTableUrn,
    MlFeatureUrn,
    MlModelGroupUrn,
    MlModelUrn,
    MlPrimaryKeyUrn,
    OwnershipTypeUrn,
    Urn,
)
from datahub.specific.aspect_helpers.structured_properties import (
    HasStructuredPropertiesPatch,
)
from datahub.telemetry.telemetry import telemetry_instance
from datahub.utilities.server_state_disk_cache import ServerStateDiskCache
from datahub.utilities.urns.structured_properties_urn import (
    make_structured_property_urn,
)
from datahub.utilities.urns.urn import guess_entity_type

if TYPE_CHECKING:
    from datahub.ingestion.connection_registry.claims import ConnectionClaim
    from datahub.ingestion.sink.datahub_rest import (
        DatahubRestSink,
        DatahubRestSinkConfig,
    )
    from datahub.ingestion.source.state.entity_removal_state import (
        GenericCheckpointState,
    )
    from datahub.sql_parsing.schema_resolver import (
        GraphQLSchemaMetadata,
        SchemaResolver,
        SchemaResolverReport,
    )
    from datahub.sql_parsing.sqlglot_lineage import SqlParsingResult
    from datahub.utilities.graphql_query_adapter import QueryProjector


logger = logging.getLogger(__name__)
_MISSING_SERVER_ID = "missing"
_GRAPH_DUMMY_RUN_ID = "__datahub-graph-client"
# Largest finite 32-bit float; AssertionResult.actualAggValue is stored as one.
_FLOAT32_MAX = 3.4028234663852886e38
# Largest value of the GraphQL Long scalar (a Java long).
_LONG_MAX = 2**63 - 1
# Attempts for add_structured_property_values when a concurrent write changes the aspect,
# with jittered exponential backoff between them (capped at _APPEND_MAX_BACKOFF_S).
_APPEND_MAX_ATTEMPTS = 8
_APPEND_MAX_BACKOFF_S = 2.0
# A failed If-Version-Match precondition. The OpenAPI ingest path reports it as 412 with an
# error of "Precondition Error". The restli path reports every failed validation as 422,
# preconditions included, so there the status alone cannot identify a conflict.
_PRECONDITION_FAILED = 412

# Disk cache for entity/aspect specs, keyed by server URL + commit hash so it
# survives across short-lived processes and invalidates on server upgrade.
_ENTITY_SPECS_CACHE = ServerStateDiskCache("entity_aspect_specs")

# Alias for backwards compatibility.
# DEPRECATION: Remove in v0.10.2.
DataHubGraphConfig = DatahubClientConfig


def _audit_stamp_now() -> AuditStampClass:
    # Imported here: datahub.sdk imports this module, so a top-level import is circular.
    from datahub.sdk._utils import DEFAULT_ACTOR_URN

    return AuditStampClass(time=make_ts_millis(datetime.now()), actor=DEFAULT_ACTOR_URN)


def entity_type_to_graphql(entity_type: str) -> str:
    """Convert the entity types into GraphQL "EntityType" enum values."""

    # Hard-coded special cases.
    special_cases = {
        CorpUserUrn.ENTITY_TYPE: "CORP_USER",
        MlModelUrn.ENTITY_TYPE: "MLMODEL",
        MlModelGroupUrn.ENTITY_TYPE: "MLMODEL_GROUP",
        MlFeatureTableUrn.ENTITY_TYPE: "MLFEATURE_TABLE",
        MlFeatureUrn.ENTITY_TYPE: "MLFEATURE",
        MlPrimaryKeyUrn.ENTITY_TYPE: "MLPRIMARY_KEY",
        OwnershipTypeUrn.ENTITY_TYPE: "CUSTOM_OWNERSHIP_TYPE",
    }
    if entity_type in special_cases:
        return special_cases[entity_type]

    # Convert camelCase to UPPER_UNDERSCORE.
    entity_type = (
        "".join(["_" + c.lower() if c.isupper() else c for c in entity_type])
        .lstrip("_")
        .upper()
    )

    # Strip the "DATA_HUB_" prefix.
    if entity_type.startswith("DATA_HUB_"):
        entity_type = entity_type[len("DATA_HUB_") :]

    return entity_type


def flexible_entity_type_to_graphql(entity_type: str) -> str:
    if entity_type.upper() == entity_type:
        # Assume that we were passed a graphql EntityType enum value,
        # so no conversion is needed.
        return entity_type
    return entity_type_to_graphql(entity_type)


def _coerce_optional_count(name: str, value: Optional[SupportsIndex]) -> Optional[int]:
    """Convert an integer-like count (including numpy integers) to ``int``.

    ``bool`` and floats are rejected: GraphQL ``Long`` does not accept ``true``,
    and silently truncating a float would report a wrong count. Counts must be
    non-negative and fit in a signed 64-bit ``Long``.
    """
    if value is None:
        return None
    if isinstance(value, bool):
        raise TypeError(f"{name} must be an integer, not a bool")
    count = operator.index(value)
    if not 0 <= count <= _LONG_MAX:
        raise ValueError(
            f"{name} must be between 0 and {_LONG_MAX} (signed 64-bit), got {count}"
        )
    return count


class _NumericResultField(NamedTuple):
    """An optional numeric field of the reportAssertionResult mutation."""

    name: str
    gql_type: str
    value: Optional[Union[float, int]]


def _parse_graphql_errors(value: object) -> Tuple[GraphQLErrorDetail, ...]:
    """Turn the response's ``errors`` into ``GraphQLErrorDetail`` entries.

    Entries that are not in the standard GraphQL form are left out: an entry needs a
    text ``message``, and its ``extensions``, if any, must be a dict. A ``null``
    ``extensions`` counts as none. Returns an empty tuple if the value is not a list.
    """
    if not isinstance(value, list):
        return ()
    details: List[GraphQLErrorDetail] = []
    for entry in value:
        if not isinstance(entry, dict) or not isinstance(entry.get("message"), str):
            continue
        extensions = entry.get("extensions")
        if extensions is None:
            extensions = {}
        if isinstance(extensions, dict):
            details.append(
                GraphQLErrorDetail(
                    message=entry["message"], extensions=dict(extensions)
                )
            )
    return tuple(details)


class PlatformInstanceClaimParticipant(TypedDict):
    """One pipeline on a claim, with what its last run reported."""

    pipeline: str
    # The instance and env this pipeline uses; None for none.
    instance: Optional[str]
    env: Optional[str]
    # Identities of the server it read; empty when it could not read any.
    fingerprints: List[str]
    # The user or token that last reported it.
    reportedBy: str
    # The day (epoch millis) it last reported the connection.
    lastReportedAt: int
    # Whether it uses the claim's instance; otherwise it disagrees with the claim.
    holds: bool


class PlatformInstanceSnapshotEntry(TypedDict, total=False):
    """One claim in the platform instance registry snapshot."""

    platform: str
    # The connection id: SHA-256 of platform|namespace.
    key: str
    instance: Optional[str]
    env: Optional[str]
    # ACTIVE or RETIRED.
    state: str
    normalizerVersion: Optional[int]
    # Present only when recipes disagree on this claim's instance and it still
    # resolves, because it resolved before they disagreed: who uses what, worded by the
    # server for the consumer's report.
    dispute: str


class PlatformInstanceSnapshotConflicted(TypedDict, total=False):
    """A claim that does not resolve because recipes disagree on its instance."""

    platform: str
    key: str
    # Who uses which instance, worded by the server for the consumer's report.
    dispute: str


class PlatformInstanceSnapshot(TypedDict, total=False):
    """The body of GET /openapi/v3/platform-instances/snapshot."""

    normalizerVersion: int
    # False when this token may not read every claim, so claims can be missing.
    complete: bool
    entries: List[PlatformInstanceSnapshotEntry]
    # Claims left out of entries because recipes disagree on their instance.
    conflicted: List[PlatformInstanceSnapshotConflicted]


class PlatformInstanceListedClaim(TypedDict, total=False):
    """One claim as GMS decides it, for operators."""

    urn: str
    platform: str
    namespace: Optional[str]
    # None when the claim says no instance.
    instance: Optional[str]
    env: Optional[str]
    # ACTIVE, RETIRED or WITHDRAWN.
    state: str
    # CONNECTOR or MANUAL.
    origin: str
    # RESOLVES, RESOLVES_DISPUTED, CONFLICTED or WITHDRAWN.
    resolution: str
    # Every pipeline that reaches the connection.
    participants: List[PlatformInstanceClaimParticipant]
    normalizerVersion: int
    # Soft-deleted: the registry does not serve it.
    removed: bool


class PlatformInstanceClaimListing(TypedDict, total=False):
    """The body of GET /openapi/v3/platform-instances/claims."""

    claims: List[PlatformInstanceListedClaim]
    normalizerVersion: int
    # False when this token may not read every claim, so claims can be missing.
    complete: bool


class PlatformInstanceClaimNotice(TypedDict):
    # REJECTED, OUTRANKED, ENV_CONFLICT, SHARED_INSTANCE, CONFLICTED or ERROR.
    kind: str
    text: str


class PlatformInstanceClaimOutcome(TypedDict, total=False):
    """What the server did with one claim a run reported."""

    namespace: str
    # WRITTEN, UNCHANGED, SKIPPED (the planner wrote nothing), or why it was not
    # written: REJECTED_KEY, UNAUTHORIZED, DELETED or FAILED.
    status: str
    # What the server's claim planner decided, such as CREATE, JOIN, MOVE, CONFLICT,
    # REJECTED or WITHDRAW; None when the claim was refused before planning.
    transition: Optional[str]
    notices: List[PlatformInstanceClaimNotice]


class PlatformInstanceClaimChange(TypedDict):
    """The answer to an operator's write."""

    outcome: PlatformInstanceClaimOutcome
    # The claim as the listing shows it after the write; None when there is none, or
    # when this token may not read it.
    claim: Optional[PlatformInstanceListedClaim]


class PlatformInstanceClaimRelease(TypedDict, total=False):
    """A claim a run released or retired, or could not release."""

    urn: str
    # None when the caller may not see the claim's namespace.
    namespace: Optional[str]
    reason: Optional[str]


class PlatformInstanceRunResult(TypedDict, total=False):
    """The body of POST /openapi/v3/platform-instances/runs."""

    # One per claim the run reported; a refused claim is listed here only.
    claims: List[PlatformInstanceClaimOutcome]
    # Claims this pipeline no longer presents, taken off them.
    released: List[PlatformInstanceClaimRelease]
    # Claims no pipeline presents any more.
    retired: List[PlatformInstanceClaimRelease]
    # Releases that could not be written, and releases the caller may not make.
    failed: List[PlatformInstanceClaimRelease]
    unauthorized: List[PlatformInstanceClaimRelease]
    # Why nothing was released, when the run's claim set could not be trusted.
    notReleased: Optional[str]


def _claim_body(claim: "ConnectionClaim") -> Dict[str, Any]:
    return {
        "platform": claim.key.platform,
        "namespace": claim.key.namespace,
        "instance": claim.instance,
        "env": claim.env,
        "fingerprints": list(claim.fingerprints),
    }


class StoredConnectionClaim(NamedTuple):
    """A platform instance claim as stored in DataHub."""

    urn: str
    info: DataPlatformConnectionInfoClass
    removed: bool


class DataHubGraph(DatahubRestEmitter, OpenApiAPI, EntityVersioningAPI):
    # Redefine for backwards compatibility
    RelationshipDirection = RelationshipDirection
    LineageDirection = LineageDirection

    def __init__(
        self, config: DatahubClientConfig, *, resolve_env_auth: bool = True
    ) -> None:
        self.config = config
        resolved_auth = None
        if self.config.auth is not None:
            resolved_auth = TokenProviderAuth(build_token_provider(self.config.auth))
        super().__init__(
            resolve_env_auth=resolve_env_auth,
            default_emit_mode=self.config.default_emit_mode,
            gms_server=self.config.server,
            token=self.config.token,
            auth=resolved_auth,
            connect_timeout_sec=self.config.timeout_sec,  # reuse timeout_sec for connect timeout
            read_timeout_sec=self.config.timeout_sec,
            retry_status_codes=self.config.retry_status_codes,
            retry_max_times=self.config.retry_max_times,
            pool_connections=self.config.pool_connections,
            pool_maxsize=self.config.pool_maxsize,
            extra_headers=self.config.extra_headers,
            ca_certificate_path=self.config.ca_certificate_path,
            client_certificate_path=self.config.client_certificate_path,
            client_key_path=self.config.client_key_path,
            disable_ssl_verification=self.config.disable_ssl_verification,
            openapi_ingestion=self.config.openapi_ingestion,
            respect_mcp_sync_marker=self.config.respect_mcp_sync_marker,
            client_mode=config.client_mode,
            datahub_component=config.datahub_component,
            server_config_refresh_interval=config.server_config_refresh_interval,
            tcp_keepalive=self.config.tcp_keepalive,
            fail_on_rejected_proposals=self.config.fail_on_rejected_proposals,
        )
        self.server_id: str = _MISSING_SERVER_ID
        self._query_projector: Optional["QueryProjector"] = None
        self._graphql_input_fields_cache: Dict[str, Set[str]] = {}
        # The memoized specs paired with the commit hash they were built
        # against, so the memo invalidates on a server upgrade.
        self._entity_aspect_specs: Optional[
            Tuple[Optional[str], "EntityAspectSpecs"]
        ] = None

    def _graphql_input_type_has_field(self, input_type: str, field_name: str) -> bool:
        if input_type not in self._graphql_input_fields_cache:
            response = self.execute_graphql(
                textwrap.dedent(
                    """
                    query inputTypeFields($name: String!) {
                      __type(name: $name) {
                        inputFields {
                          name
                        }
                      }
                    }
                    """
                ),
                variables={"name": input_type},
            )
            input_fields = (response.get("__type") or {}).get("inputFields") or []
            self._graphql_input_fields_cache[input_type] = {
                field["name"] for field in input_fields if field.get("name")
            }

        return field_name in self._graphql_input_fields_cache[input_type]

    def _ensure_search_flag_supported(self, field_name: str) -> None:
        if not self._graphql_input_type_has_field("SearchFlags", field_name):
            raise ValueError(
                f"SearchFlags.{field_name} is not supported by this DataHub server. "
                "Upgrade GMS or disable the corresponding option."
            )

    def test_connection(self) -> None:
        super().test_connection()

        # Cache the server id for telemetry.
        from datahub.telemetry.telemetry import telemetry_instance

        if not telemetry_instance.enabled:
            self.server_id = _MISSING_SERVER_ID
            return
        try:
            client_id: Optional[TelemetryClientIdClass] = self.get_aspect(
                "urn:li:telemetry:clientId", TelemetryClientIdClass
            )
            self.server_id = client_id.clientId if client_id else _MISSING_SERVER_ID
        except Exception as e:
            self.server_id = _MISSING_SERVER_ID
            logger.debug(f"Failed to get server id due to {e}")

    @property
    def frontend_base_url(self) -> str:
        """Get the public-facing base url of the frontend

        This url can be used to construct links to the frontend. The url will not include a trailing slash.

        Note: Only supported with DataHub Cloud.
        """

        if not hasattr(self, "server_config") or not self.server_config:
            self.test_connection()

        base_url = self.server_config.raw_config.get("baseUrl")
        if not base_url:
            raise ValueError("baseUrl not found in server config")
        return base_url

    def url_for(self, entity_urn: Union[str, Urn]) -> str:
        """Get the UI url for an entity.

        Note: Only supported with DataHub Cloud.

        Args:
            entity_urn: The urn of the entity to get the url for.

        Returns:
            The public-facing url for the entity.
        """

        return make_url_for_urn(self.frontend_base_url, str(entity_urn))

    @classmethod
    def from_emitter(cls, emitter: DatahubRestEmitter) -> "DataHubGraph":
        session_config = emitter._session_config

        if isinstance(session_config.timeout, tuple):
            # TODO: This is slightly lossy. Eventually, we want to modify the emitter
            # to accept a tuple for timeout_sec, and then we'll be able to remove this.
            timeout_sec: Optional[float] = session_config.timeout[0]
        else:
            timeout_sec = session_config.timeout
        graph = cls(
            DatahubClientConfig(
                server=emitter._gms_server,
                token=emitter._token,
                timeout_sec=timeout_sec,
                retry_status_codes=session_config.retry_status_codes,
                retry_max_times=session_config.retry_max_times,
                extra_headers=session_config.extra_headers,
                disable_ssl_verification=session_config.disable_ssl_verification,
                ca_certificate_path=session_config.ca_certificate_path,
                client_certificate_path=session_config.client_certificate_path,
                client_key_path=session_config.client_key_path,
                client_mode=session_config.client_mode,
                datahub_component=session_config.datahub_component,
                server_config_refresh_interval=emitter._server_config_refresh_interval,
                tcp_keepalive=session_config.tcp_keepalive,
                # Preserve the source emitter's default emit mode so converting an
                # emitter to a graph (e.g. emitter.to_graph()) doesn't silently
                # revert to the global default.
                default_emit_mode=emitter._default_emit_mode,
                fail_on_rejected_proposals=emitter._fail_on_rejected_proposals,
            ),
            # Don't re-resolve env auth on the rebuild: the reconstructed config
            # looks credential-free (an auth=-built emitter has _token None), so
            # the constructor would re-run DATAHUB_AUTH_TYPE — overriding the
            # source emitter's settled auth, or raising on a malformed value. The verbatim
            # copy below carries the already-settled credentials instead.
            resolve_env_auth=False,
        )
        # Carry the source emitter's resolved auth verbatim (including None): the
        # declarative AuthConfig is not recoverable from a live emitter, so
        # re-resolving from the rebuilt config would drop OAuth credentials, or —
        # under the sink's origin guard — attach them to a host it just refused.
        # Static tokens / system auth are baked headers, re-derived from `token`
        # and extra_headers above; this moves only session auth (env OAuth, a
        # caller's `auth=`, or the sink's resolved auth).
        # TODO(oauth): also retain the declarative AuthConfig on the config, so a
        # client re-derived from graph.config keeps it, not just the session.
        graph._session.auth = emitter._session.auth
        # The rebuild has no token, so the constructor may have baked the system
        # credentials that the source emitter skipped because it had session auth.
        # Keep the graph's Authorization header in line with the emitter's.
        if "Authorization" not in emitter._session.headers:
            graph._session.headers.pop("Authorization", None)
        return graph

    def _send_restli_request(self, method: str, url: str, **kwargs: Any) -> Dict:
        try:
            response = self._session.request(method, url, **kwargs)
            response.raise_for_status()
            return response.json()
        except HTTPError as e:
            try:
                info = response.json()
                raise OperationalError(
                    "Unable to get metadata from DataHub", info
                ) from e
            except JSONDecodeError:
                # If we can't parse the JSON, just raise the original error.
                raise OperationalError(
                    "Unable to get metadata from DataHub", {"message": str(e)}
                ) from e

    def _get_generic(self, url: str, params: Optional[Dict] = None) -> Dict:
        return self._send_restli_request("GET", url, params=params)

    def _post_generic(
        self, url: str, payload_dict: Dict, params: Optional[Dict] = None
    ) -> Dict:
        return self._send_restli_request("POST", url, json=payload_dict, params=params)

    def _paginate_offset(self, url: str, *, page_size: int = 100) -> Iterator[dict]:
        """Yield ``elements`` from an offset-paginated GMS endpoint (start/count/total)."""
        start = 0
        while True:
            data = self._get_generic(url, params={"start": start, "count": page_size})
            yield from data.get("elements", [])
            count = data.get("count", 0)
            start += count
            if count == 0 or start >= data.get("total", 0):
                break

    def _make_rest_sink_config(
        self, extra_config: Optional[Dict] = None
    ) -> "DatahubRestSinkConfig":
        from datahub.ingestion.sink.datahub_rest import DatahubRestSinkConfig

        # This is a bit convoluted - this DataHubGraph class is a subclass of DatahubRestEmitter,
        # but initializing the rest sink creates another rest emitter.
        # TODO: We should refactor out the multithreading functionality of the sink
        # into a separate class that can be used by both the sink and the graph client
        # e.g. a DatahubBulkRestEmitter that both the sink and the graph client use.
        return DatahubRestSinkConfig(
            **{**self.config.model_dump(), **(extra_config or {})}
        )

    @contextlib.contextmanager
    def make_rest_sink(
        self,
        run_id: str = _GRAPH_DUMMY_RUN_ID,
        extra_sink_config: Optional[Dict] = None,
    ) -> Iterator["DatahubRestSink"]:
        from datahub.ingestion.api.common import PipelineContext
        from datahub.ingestion.sink.datahub_rest import DatahubRestSink

        sink_config = self._make_rest_sink_config(extra_config=extra_sink_config)
        with DatahubRestSink(PipelineContext(run_id=run_id), sink_config) as sink:
            yield sink
        if sink.report.failures:
            logger.error(
                f"Failed to emit {len(sink.report.failures)} records\n{sink.report.as_string()}"
            )
            raise OperationalError(
                f"Failed to emit {len(sink.report.failures)} records"
            )

    def emit_all(
        self,
        items: Iterable[
            Union[
                MetadataChangeEvent,
                MetadataChangeProposal,
                MetadataChangeProposalWrapper,
            ]
        ],
        run_id: str = _GRAPH_DUMMY_RUN_ID,
    ) -> None:
        """Emit all items in the iterable using multiple threads."""

        # The context manager also ensures that we raise an error if a failure occurs.
        with self.make_rest_sink(run_id=run_id) as sink:
            for item in items:
                sink.emit_async(item)
        # Rejected writes are reported as warnings unless fail_on_rejected_proposals
        # is set, and make_rest_sink raises only on failures.
        if sink.report.warnings:
            logger.warning(
                f"{len(sink.report.warnings)} warning(s) while emitting records, "
                f"e.g. {sink.report.warnings[0]}"
            )

    def get_aspect(
        self,
        entity_urn: str,
        aspect_type: Type[Aspect],
        version: int = 0,
    ) -> Optional[Aspect]:
        """
        Get an aspect for an entity.

        :param entity_urn: The urn of the entity
        :param aspect_type: The type class of the aspect being requested (e.g. datahub.metadata.schema_classes.DatasetProperties)
        :param version: The version of the aspect to retrieve. The default of 0 means latest. Versions > 0 go from oldest to newest, so 1 is the oldest.
        :return: the Aspect as a dictionary if present, None if no aspect was found (HTTP status 404)

        :raises TypeError: if the aspect type is a timeseries aspect
        :raises HttpError: if the HTTP response is not a 200 or a 404
        """

        aspect = aspect_type.ASPECT_NAME
        if aspect in TIMESERIES_ASPECT_MAP:
            raise TypeError(
                'Cannot get a timeseries aspect using "get_aspect". Use "get_latest_timeseries_value" instead.'
            )

        url: str = f"{self._gms_server}/aspects/{Urn.url_encode(entity_urn)}?aspect={aspect}&version={version}"
        response = self._session.get(url)
        if response.status_code == 404:
            # not found
            return None
        response.raise_for_status()
        response_json = response.json()

        # Figure out what field to look in.
        record_schema: RecordSchema = aspect_type.RECORD_SCHEMA
        aspect_type_name = record_schema.fullname.replace(".pegasus2avro", "")

        # Deserialize the aspect json into the aspect type.
        aspect_json = response_json.get("aspect", {}).get(aspect_type_name)
        if aspect_json is not None:
            # need to apply a transform to the response to match rest.li and avro serialization
            post_json_obj = post_json_transform(aspect_json)
            return aspect_type.from_obj(post_json_obj)
        else:
            raise GraphError(
                f"Failed to find {aspect_type_name} in response {response_json}"
            )

    @deprecated("Use get_aspect instead which makes aspect string name optional")
    def get_aspect_v2(
        self,
        entity_urn: str,
        aspect_type: Type[Aspect],
        aspect: str,
        aspect_type_name: Optional[str] = None,
        version: int = 0,
    ) -> Optional[Aspect]:
        assert aspect == aspect_type.ASPECT_NAME
        return self.get_aspect(
            entity_urn=entity_urn,
            aspect_type=aspect_type,
            version=version,
        )

    def get_config(self) -> Dict[str, Any]:
        return self.server_config.raw_config

    def get_entity_aspect_specs(self) -> Optional["EntityAspectSpecs"]:
        """The server's entity/aspect specs for capability detection.

        Memoized in memory per client, and cached on disk keyed by server URL +
        commit hash so it survives across short-lived processes and invalidates
        on server upgrade. Returns ``None`` if the fetch fails.
        """
        commit_hash: Optional[str] = None
        try:
            commit_hash = self.server_config.commit_hash
        except Exception:
            logger.debug("Could not get commit hash for specs cache key", exc_info=True)

        # Only serve the in-memory memo if it was built against the server's
        # current commit hash; otherwise a long-running client would keep
        # returning stale specs after a server upgrade.
        if self._entity_aspect_specs is not None:
            memo_hash, memo_specs = self._entity_aspect_specs
            if memo_hash == commit_hash:
                return memo_specs

        if commit_hash:
            cached = _ENTITY_SPECS_CACHE.get(self._gms_server, commit_hash)
            if cached is not None:
                try:
                    specs = EntityAspectSpecs.from_dict(cached)
                except Exception:
                    # Valid JSON but not a usable specs payload (e.g. shape
                    # changed across a code upgrade) — re-fetch.
                    logger.debug(
                        "Ignoring unusable cached entity aspect specs",
                        exc_info=True,
                    )
                else:
                    self._entity_aspect_specs = (commit_hash, specs)
                    return specs

        url = f"{self._gms_server}/openapi/v1/registry/models/entity/specifications"
        try:
            elements = list(self._paginate_offset(url))
        except Exception:
            logger.warning(
                "Could not fetch entity aspect specs for capability detection.",
                exc_info=True,
            )
            return None

        specs = EntityAspectSpecs.from_registry_api_elements(elements)
        if commit_hash:
            _ENTITY_SPECS_CACHE.put(self._gms_server, commit_hash, specs.to_dict())
        self._entity_aspect_specs = (commit_hash, specs)
        return specs

    def get_ownership(self, entity_urn: str) -> Optional[OwnershipClass]:
        return self.get_aspect(entity_urn=entity_urn, aspect_type=OwnershipClass)

    def get_schema_metadata(self, entity_urn: str) -> Optional[SchemaMetadataClass]:
        return self.get_aspect(entity_urn=entity_urn, aspect_type=SchemaMetadataClass)

    @deprecated("Use get_aspect directly.")
    def get_domain_properties(self, entity_urn: str) -> Optional[DomainPropertiesClass]:
        return self.get_aspect(entity_urn=entity_urn, aspect_type=DomainPropertiesClass)

    def get_dataset_properties(
        self, entity_urn: str
    ) -> Optional[DatasetPropertiesClass]:
        return self.get_aspect(
            entity_urn=entity_urn, aspect_type=DatasetPropertiesClass
        )

    def get_tags(self, entity_urn: str) -> Optional[GlobalTagsClass]:
        return self.get_aspect(entity_urn=entity_urn, aspect_type=GlobalTagsClass)

    def get_glossary_terms(self, entity_urn: str) -> Optional[GlossaryTermsClass]:
        return self.get_aspect(entity_urn=entity_urn, aspect_type=GlossaryTermsClass)

    @functools.lru_cache(maxsize=1)
    def get_domain(self, entity_urn: str) -> Optional[DomainsClass]:
        return self.get_aspect(entity_urn=entity_urn, aspect_type=DomainsClass)

    @deprecated("Use get_aspect directly.")
    def get_browse_path(self, entity_urn: str) -> Optional[BrowsePathsClass]:
        return self.get_aspect(entity_urn=entity_urn, aspect_type=BrowsePathsClass)

    def get_usage_aspects_from_urn(
        self, entity_urn: str, start_timestamp: int, end_timestamp: int
    ) -> Optional[List[DatasetUsageStatisticsClass]]:
        payload = {
            "urn": entity_urn,
            "entity": "dataset",
            "aspect": "datasetUsageStatistics",
            "startTimeMillis": start_timestamp,
            "endTimeMillis": end_timestamp,
        }
        headers: Dict[str, Any] = {}
        url = f"{self._gms_server}/aspects?action=getTimeseriesAspectValues"
        try:
            usage_aspects: List[DatasetUsageStatisticsClass] = []
            response = self._session.post(
                url, data=json.dumps(payload), headers=headers
            )
            if response.status_code != 200:
                logger.debug(
                    f"Non 200 status found while fetching usage aspects - {response.status_code}"
                )
                return None
            json_resp = response.json()
            all_aspects = json_resp.get("value", {}).get("values", [])
            for aspect in all_aspects:
                if aspect.get("aspect") and aspect.get("aspect").get("value"):
                    usage_aspects.append(
                        DatasetUsageStatisticsClass.from_obj(
                            json.loads(aspect.get("aspect").get("value")), tuples=True
                        )
                    )
            return usage_aspects
        except Exception as e:
            logger.error("Error while getting usage aspects.", e)
        return None

    def list_all_entity_urns(
        self, entity_type: str, start: int, count: int
    ) -> Optional[List[str]]:
        url = f"{self._gms_server}/entities?action=listUrns"
        payload = {"entity": entity_type, "start": start, "count": count}
        headers = {
            "X-RestLi-Protocol-Version": "2.0.0",
            "Content-Type": "application/json",
        }
        try:
            response = self._session.post(
                url, data=json.dumps(payload), headers=headers
            )
            if response.status_code != 200:
                logger.debug(
                    f"Non 200 status found while fetching entity urns - {response.status_code}"
                )
                return None
            json_resp = response.json()
            return json_resp.get("value", {}).get("entities")
        except Exception as e:
            logger.error("Error while fetching entity urns.", e)
            return None

    def get_latest_timeseries_value(
        self,
        entity_urn: str,
        aspect_type: Type[Aspect],
        filter_criteria_map: Dict[str, str],
    ) -> Optional[Aspect]:
        filter_criteria = [
            {"field": k, "values": [v], "condition": "EQUAL"}
            for k, v in filter_criteria_map.items()
        ]
        filter = {"or": [{"and": filter_criteria}]}

        values = self.get_timeseries_values(
            entity_urn=entity_urn, aspect_type=aspect_type, filter=filter, limit=1
        )
        if not values:
            return None

        assert len(values) == 1, len(values)
        return values[0]

    def get_timeseries_values(
        self,
        entity_urn: str,
        aspect_type: Type[Aspect],
        filter: Dict[str, Any],
        limit: int = 10,
    ) -> List[Aspect]:
        return [
            aspect_type.from_obj(value, tuples=False)
            for value in self.get_timeseries_values_raw(
                entity_urn, aspect_type.ASPECT_NAME, filter, limit
            )
        ]

    def get_timeseries_values_raw(
        self,
        entity_urn: str,
        aspect_name: str,
        filter: Mapping[str, object],
        limit: int = 10,
    ) -> List[Dict[str, object]]:
        """Timeseries values as the server returned them, without typing.

        Unlike get_timeseries_values, fields the SDK's model does not define
        are kept.
        """
        query_body = {
            "urn": entity_urn,
            "entity": guess_entity_type(entity_urn),
            "aspect": aspect_name,
            "limit": limit,
            "filter": filter,
        }
        end_point = f"{self._gms_server}/aspects?action=getTimeseriesAspectValues"
        resp: Dict = self._post_generic(end_point, query_body)

        values: Optional[List] = resp.get("value", {}).get("values")
        raw_values: List[Dict[str, object]] = []
        for value in values or []:
            aspect_json: str = value.get("aspect", {}).get("value")
            if aspect_json:
                raw_values.append(json.loads(aspect_json))
            else:
                raise GraphError(
                    f"Failed to find {aspect_name} in response {aspect_json}"
                )
        return raw_values

    def get_entity_raw(
        self, entity_urn: str, aspects: Optional[List[str]] = None
    ) -> Dict:
        endpoint: str = f"{self._gms_server}/entitiesV2/{Urn.url_encode(entity_urn)}"
        if aspects is not None:
            assert aspects, "if provided, aspects must be a non-empty list"
            endpoint = f"{endpoint}?aspects=List(" + ",".join(aspects) + ")"

        response = self._session.get(endpoint)
        response.raise_for_status()
        return response.json()

    @deprecated(
        "Use get_aspect for a single aspect or get_entity_semityped for a full entity."
    )
    def get_aspects_for_entity(
        self,
        entity_urn: str,
        aspects: List[str],
        aspect_types: List[Type[Aspect]],
    ) -> Dict[str, Optional[Aspect]]:
        """
        Get multiple aspects for an entity.

        Deprecated in favor of `get_aspect` (single aspect) or `get_entity_semityped` (full
        entity without manually specifying a list of aspects).

        Warning: Do not use this method to determine if an entity exists!
        This method will always return an entity, even if it doesn't exist. This is an issue with how DataHub server
        responds to these calls, and will be fixed automatically when the server-side issue is fixed.

        :param str entity_urn: The urn of the entity
        :param aspects: List of aspect names being requested (e.g. [schemaMetadata, datasetProperties])
        :param aspect_types: List of aspect type classes being requested (e.g. [datahub.metadata.schema_classes.DatasetProperties])
        :return: Optionally, a map of aspect_name to aspect_value as a dictionary if present, aspect_value will be set to None if that aspect was not found. Returns None on HTTP status 404.
        :raises HttpError: if the HTTP response is not a 200
        """
        assert len(aspects) == len(aspect_types), (
            f"number of aspects requested ({len(aspects)}) should be the same as number of aspect types provided ({len(aspect_types)})"
        )

        # TODO: generate aspects list from type classes
        response_json = self.get_entity_raw(entity_urn, aspects)

        result: Dict[str, Optional[Aspect]] = {}
        for aspect_type in aspect_types:
            aspect_type_name = aspect_type.get_aspect_name()

            aspect_json = response_json.get("aspects", {}).get(aspect_type_name)
            if aspect_json:
                # need to apply a transform to the response to match rest.li and avro serialization
                post_json_obj = post_json_transform(aspect_json)
                result[aspect_type_name] = aspect_type.from_obj(post_json_obj["value"])
            else:
                result[aspect_type_name] = None

        return result

    def get_entity_as_mcps(
        self, entity_urn: str, aspects: Optional[List[str]] = None
    ) -> List[MetadataChangeProposalWrapper]:
        """Get all non-timeseries aspects for an entity.

        By formatting the entity's aspects as MCPWs, we can also include SystemMetadata.

        Warning: Do not use this method to determine if an entity exists! This method will always return
        something, even if the entity doesn't actually exist in DataHub.

        Args:
            entity_urn: The urn of the entity
            aspects: Optional list of aspect names being requested (e.g. ["schemaMetadata", "datasetProperties"])

        Returns:
            A list of MCPWs.
        """

        response_json = self.get_entity_raw(entity_urn, aspects)

        # Now, we parse the response into proper aspect objects.
        results: List[MetadataChangeProposalWrapper] = []
        for aspect_name, aspect_json in response_json.get("aspects", {}).items():
            aspect_type = ASPECT_NAME_MAP.get(aspect_name)
            if aspect_type is None:
                logger.warning(f"Ignoring unknown aspect type {aspect_name}")
                continue

            post_json_obj = post_json_transform(aspect_json)
            aspect_value = aspect_type.from_obj(post_json_obj["value"])

            system_metadata_raw = post_json_obj.get("systemMetadata")
            system_metadata = None
            if system_metadata_raw:
                system_metadata = SystemMetadataClass.from_obj(system_metadata_raw)

            mcpw = MetadataChangeProposalWrapper(
                entityUrn=entity_urn,
                aspect=aspect_value,
                systemMetadata=system_metadata,
            )

            results.append(mcpw)

        return results

    def get_entity_semityped(
        self, entity_urn: str, aspects: Optional[List[str]] = None
    ) -> AspectBag:
        """Get (all) non-timeseries aspects for an entity.

        This method is called "semityped" because it returns aspects as a dictionary of
        properly typed objects. While the returned dictionary is constrained using a TypedDict,
        the return type is still fairly loose.

        Warning: Do not use this method to determine if an entity exists! This method will always return
        something, even if the entity doesn't actually exist in DataHub.

        :param entity_urn: The urn of the entity
        :param aspects: Optional list of aspect names being requested (e.g. ["schemaMetadata", "datasetProperties"])
        :returns: A dictionary of aspect name to aspect value. If an aspect is not found, it will
            not be present in the dictionary. The entity's key aspect will always be present.
        """

        mcps = self.get_entity_as_mcps(entity_urn, aspects=aspects)

        result: AspectBag = {}
        for mcp in mcps:
            if mcp.aspect:
                result[mcp.aspect.get_aspect_name()] = mcp.aspect  # type: ignore

        return result

    @property
    def _search_endpoint(self):
        return f"{self._gms_server}/entities?action=search"

    @property
    def _aspect_count_endpoint(self):
        return f"{self._gms_server}/aspects?action=getCount"

    def get_domain_urn_by_name(self, domain_name: str) -> Optional[str]:
        """Retrieve a domain urn based on its name. Returns None if there is no match found"""

        filters = []
        filter_criteria = [
            {
                "field": "name",
                "values": [domain_name],
                "condition": "EQUAL",
            }
        ]

        filters.append({"and": filter_criteria})
        search_body = {
            "input": "*",
            "entity": "domain",
            "start": 0,
            "count": 10,
            "filter": {"or": filters},
        }
        results: Dict = self._post_generic(self._search_endpoint, search_body)
        num_entities = results.get("value", {}).get("numEntities", 0)
        if num_entities > 1:
            logger.warning(
                f"Got {num_entities} results for domain name {domain_name}. Will return the first match."
            )
        entities_yielded: int = 0
        entities = []
        for x in results["value"]["entities"]:
            entities_yielded += 1
            logger.debug(f"yielding {x['entity']}")
            entities.append(x["entity"])
        return entities[0] if entities_yielded else None

    def get_data_product_urn_by_name(self, data_product_name: str) -> Optional[str]:
        """Retrieve a data product urn based on its name. Returns None if there is no match found"""

        filters = []
        filter_criteria = [
            {
                "field": "name",
                "values": [data_product_name],
                "condition": "EQUAL",
            }
        ]

        filters.append({"and": filter_criteria})
        search_body = {
            "input": "*",
            "entity": "dataProduct",
            "start": 0,
            "count": 10,
            "filter": {"or": filters},
        }
        results: Dict = self._post_generic(self._search_endpoint, search_body)
        value = results.get("value", {})
        entities = value.get("entities") or []
        num_entities = value.get("numEntities", 0)
        if num_entities > 1:
            logger.warning(
                f"Got {num_entities} results for data product name {data_product_name}. "
                f"Will return the first match."
            )
        return entities[0]["entity"] if entities else None

    def get_connection_json(self, urn: str) -> Optional[dict]:
        """Retrieve a connection config.

        This is only supported with DataHub Cloud.

        Args:
            urn: The urn of the connection.

        Returns:
            The connection config as a dictionary, or None if the connection was not found.
        """

        # TODO: This should be capable of resolving secrets.

        res = self.execute_graphql(
            query=connections_gql,
            operation_name="GetConnection",
            variables={"urn": urn},
        )

        if not res["connection"]:
            return None

        connection_type = res["connection"]["details"]["type"]
        if connection_type != "JSON":
            logger.error(
                f"Expected connection details type to be 'JSON', but got {connection_type}"
            )
            return None

        blob = res["connection"]["details"]["json"]["blob"]
        obj = json.loads(blob)

        name = res["connection"]["details"].get("name")
        logger.info(f"Loaded connection {name or urn}")

        return obj

    def set_connection_json(
        self,
        urn: str,
        *,
        platform_urn: str,
        config: Union[ConfigModel, BaseModel, dict],
        name: Optional[str] = None,
    ) -> None:
        """Set a connection config.

        This is only supported with DataHub Cloud.

        Args:
            urn: The urn of the connection.
            platform_urn: The urn of the platform.
            config: The connection config as a dictionary or a ConfigModel.
            name: The name of the connection.
        """

        if isinstance(config, (ConfigModel, BaseModel)):
            blob = config.model_dump_json()
        else:
            blob = json.dumps(config)

        id = get_id_from_connection_urn(urn)

        res = self.execute_graphql(
            query=connections_gql,
            operation_name="SetConnection",
            variables={
                "id": id,
                "platformUrn": platform_urn,
                "name": name,
                "blob": blob,
            },
        )

        assert res["upsertConnection"]["urn"] == urn

    @deprecated('Use get_urns_by_filter(entity_types=["container"], ...) instead')
    def get_container_urns_by_filter(
        self,
        env: Optional[str] = None,
        search_query: str = "*",
    ) -> Iterable[str]:
        """Return container urns that match based on query"""
        url = self._search_endpoint

        container_filters = []
        for container_subtype in ["Database", "Schema", "Project", "Dataset"]:
            filter_criteria = []

            filter_criteria.append(
                {
                    "field": "customProperties",
                    "values": [f"instance={env}"],
                    "condition": "EQUAL",
                }
            )

            filter_criteria.append(
                {
                    "field": "typeNames",
                    "values": [container_subtype],
                    "condition": "EQUAL",
                }
            )
            container_filters.append({"and": filter_criteria})
        search_body = {
            "input": search_query,
            "entity": "container",
            "start": 0,
            "count": 5000,
            "filter": {"or": container_filters},
        }
        results: Dict = self._post_generic(url, search_body)
        num_entities = results["value"]["numEntities"]
        logger.debug(f"Matched {num_entities} containers")
        for x in results["value"]["entities"]:
            logger.debug(f"yielding {x['entity']}")
            yield x["entity"]

    def _bulk_fetch_dataset_schemas(
        self,
        *,
        platform: Union[None, str, List[str]] = None,
        platform_instance: Optional[str] = None,
        env: Optional[str] = None,
        query: Optional[str] = None,
        container: Union[None, str, List[str]] = None,
        status: RemovedStatusFilter = RemovedStatusFilter.NOT_SOFT_DELETED,
        batch_size: int = 100,
        extraFilters: Optional[List[RawSearchFilterRule]] = None,
        extra_or_filters: Optional[RawSearchFilter] = None,
    ) -> Iterable[Tuple[str, Optional["GraphQLSchemaMetadata"]]]:
        """Fetch schema info for datasets that match all of the given filters,
        yielding (urn, None) for a dataset without a schema."""
        types = self._get_types(["dataset"])

        # Add the query default of * if no query is specified.
        query = query or "*"

        orFilters = generate_filter(
            platform,
            platform_instance,
            env,
            container,
            status,
            extraFilters,
            extra_or_filters=extra_or_filters,
        )

        graphql_query = textwrap.dedent(
            """
            query scrollUrnsWithFilters(
                $types: [EntityType!],
                $query: String!,
                $orFilters: [AndFilterInput!],
                $batchSize: Int!,
                $scrollId: String) {

                scrollAcrossEntities(input: {
                    query: $query,
                    count: $batchSize,
                    scrollId: $scrollId,
                    types: $types,
                    orFilters: $orFilters,
                    searchFlags: {
                        skipHighlighting: true
                        skipAggregates: true
                    }
                }) {
                    nextScrollId
                    searchResults {
                        entity {
                            urn
                            ... on Dataset {
                                schemaMetadata(version: 0) {
                                    fields {
                                        fieldPath
                                        nativeDataType
                                    }
                                }
                            }
                        }
                    }
                }
            }
            """
        )

        variables = {
            "types": types,
            "query": query,
            "orFilters": orFilters,
            "batchSize": batch_size,
        }

        for entity in self._scroll_across_entities(graphql_query, variables):
            yield entity["urn"], entity.get("schemaMetadata") or None

    def get_urns_by_filter(
        self,
        *,
        entity_types: Optional[Sequence[str]] = None,
        platform: Union[None, str, List[str]] = None,
        platform_instance: Optional[str] = None,
        env: Optional[str] = None,
        query: Optional[str] = None,
        container: Union[None, str, List[str]] = None,
        status: Optional[RemovedStatusFilter] = RemovedStatusFilter.NOT_SOFT_DELETED,
        batch_size: int = 5000,
        extraFilters: Optional[List[RawSearchFilterRule]] = None,
        extra_or_filters: Optional[RawSearchFilter] = None,
        skip_cache: bool = False,
        include_hidden_lifecycle_stages: bool = False,
        include_draft: bool = False,
        sort_by: Optional[str] = None,
        sort_order: Literal["ASCENDING", "DESCENDING"] = "ASCENDING",
    ) -> Iterable[str]:
        """Fetch all urns that match all of the given filters.

        Filters are combined conjunctively. If multiple filters are specified, the results will match all of them.
        Note that specifying a platform filter will automatically exclude all entity types that do not have a platform.
        The same goes for the env filter.

        :param entity_types: List of entity types to include. If None, the server's default
            search entity types are used (elasticsearch.search.defaultEntityTypes), which omit
            some registered types such as structuredProperty, assertion and ownershipType.
        :param platform: Platform to filter on. If None, all platforms will be returned.
        :param platform_instance: Platform instance to filter on. If None, all platform instances will be returned.
        :param env: Environment (e.g. PROD, DEV) to filter on. If None, all environments will be returned.
        :param query: Query string to filter on. If None, all entities will be returned.
        :param container: A container urn that entities must be within.
            This works recursively, so it will include entities within sub-containers as well.
            If None, all entities will be returned.
            Note that this requires browsePathV2 aspects (added in 0.10.4+).
        :param status: Filter on the deletion status of the entity. The default is only return non-soft-deleted entities.
        :param extraFilters: Additional filters to apply. If specified, the results will match all of the filters.
        :param skip_cache: Whether to bypass caching. Defaults to False.
        :param include_hidden_lifecycle_stages: Whether to include entities hidden by lifecycle stage.
        :param include_draft: Whether to include entities in DRAFT lifecycle state.
        :param sort_by: Optional searchable field to sort on (e.g. "lastModifiedAt"). If None, uses the backend's default scroll order.
        :param sort_order: Sort direction when sort_by is set; ignored when sort_by is None. Defaults to ASCENDING.

        :return: An iterable of urns that match the filters.
        """

        types = self._get_types(entity_types)

        # Add the query default of * if no query is specified.
        query = query or "*"

        # Env filter.
        orFilters = generate_filter(
            platform,
            platform_instance,
            env,
            container,
            status,
            extraFilters,
            extra_or_filters=extra_or_filters,
        )

        optional_variable_defs = ""
        optional_search_flag_fields = ""
        optional_variables: Dict[str, bool] = {}
        if include_hidden_lifecycle_stages:
            self._ensure_search_flag_supported("includeHiddenLifecycleStages")
            optional_variable_defs += (
                "\n                $includeHiddenLifecycleStages: Boolean!,"
            )
            optional_search_flag_fields += (
                "\n                        includeHiddenLifecycleStages: "
                "$includeHiddenLifecycleStages"
            )
            optional_variables["includeHiddenLifecycleStages"] = True
        if include_draft:
            self._ensure_search_flag_supported("includeDraft")
            optional_variable_defs += "\n                $includeDraft: Boolean!,"
            optional_search_flag_fields += (
                "\n                        includeDraft: $includeDraft"
            )
            optional_variables["includeDraft"] = True

        graphql_query = textwrap.dedent(
            """
            query scrollUrnsWithFilters(
                $types: [EntityType!],
                $query: String!,
                $orFilters: [AndFilterInput!],
                $batchSize: Int!,
                $scrollId: String,
                $skipCache: Boolean!,
                $sortInput: SearchSortInput,
            """
            + optional_variable_defs
            + """
                $includeSoftDeleted: Boolean) {

                scrollAcrossEntities(input: {
                    query: $query,
                    count: $batchSize,
                    scrollId: $scrollId,
                    types: $types,
                    orFilters: $orFilters,
                    sortInput: $sortInput,
                    searchFlags: {
                        skipHighlighting: true
                        skipAggregates: true
                        skipCache: $skipCache
            """
            + optional_search_flag_fields
            + """
                        includeSoftDeleted: $includeSoftDeleted
                    }
                }) {
                    nextScrollId
                    searchResults {
                        entity {
                            urn
                        }
                        extraProperties {
                            name
                            value
                        }
                    }
                }
            }
            """
        )

        variables = {
            "types": types,
            "query": query,
            "orFilters": orFilters,
            "batchSize": batch_size,
            "skipCache": skip_cache,
            "sortInput": (
                {"sortCriteria": [{"field": sort_by, "sortOrder": sort_order}]}
                if sort_by
                else None
            ),
            "includeSoftDeleted": (
                None
                if status is None
                else status != RemovedStatusFilter.NOT_SOFT_DELETED
            ),
        }
        variables.update(optional_variables)

        for entity in self._scroll_across_entities(graphql_query, variables):
            yield entity["urn"]

    def get_dataset_urns_ignoring_case(self, lowercased_urn: str) -> List[str]:
        """Every stored casing of the dataset whose key is `lowercased_urn`."""
        or_filters = dataset_key_filters(lowercased_urn)
        # Defensive: a repeated urn would read as a casing collision.
        return list(
            dict.fromkeys(
                self.get_urns_by_filter(
                    entity_types=["dataset"], extra_or_filters=or_filters
                )
            )
        )

    def get_results_by_filter(
        self,
        *,
        entity_types: Optional[List[str]] = None,
        platform: Union[None, str, List[str]] = None,
        platform_instance: Optional[str] = None,
        env: Optional[str] = None,
        query: Optional[str] = None,
        container: Union[None, str, List[str]] = None,
        status: RemovedStatusFilter = RemovedStatusFilter.NOT_SOFT_DELETED,
        batch_size: int = 5000,
        extra_and_filters: Optional[List[RawSearchFilterRule]] = None,
        extra_or_filters: Optional[RawSearchFilter] = None,
        extra_source_fields: Optional[List[str]] = None,
        skip_cache: bool = False,
    ) -> Iterable[dict]:
        """Fetch all results that match all of the given filters.

        Note: Only supported with DataHub Cloud.

        Filters are combined conjunctively. If multiple filters are specified, the results will match all of them.
        Note that specifying a platform filter will automatically exclude all entity types that do not have a platform.
        The same goes for the env filter.

        :param entity_types: List of entity types to include. If None, all entity types will be returned.
        :param platform: Platform to filter on. If None, all platforms will be returned.
        :param platform_instance: Platform instance to filter on. If None, all platform instances will be returned.
        :param env: Environment (e.g. PROD, DEV) to filter on. If None, all environments will be returned.
        :param query: Query string to filter on. If None, all entities will be returned.
        :param container: A container urn that entities must be within.
            This works recursively, so it will include entities within sub-containers as well.
            If None, all entities will be returned.
            Note that this requires browsePathV2 aspects (added in 0.10.4+).
        :param status: Filter on the deletion status of the entity. The default is only return non-soft-deleted entities.
        :param extra_and_filters: Additional filters to apply. If specified, the
            results will match all of the filters.
        :param extra_or_filters: Additional filters to apply. If specified, the
            results will match any of the filters.

        :return: An iterable of urns that match the filters.
        """

        types = self._get_types(entity_types)

        # Add the query default of * if no query is specified.
        query = query or "*"

        or_filters_final = generate_filter(
            platform,
            platform_instance,
            env,
            container,
            status,
            extra_and_filters,
            extra_or_filters,
        )
        graphql_query = textwrap.dedent(
            """
            query scrollUrnsWithFilters(
                $types: [EntityType!],
                $query: String!,
                $orFilters: [AndFilterInput!],
                $batchSize: Int!,
                $scrollId: String,
                $skipCache: Boolean!,
                $fetchExtraFields: [String!]) {

                scrollAcrossEntities(input: {
                    query: $query,
                    count: $batchSize,
                    scrollId: $scrollId,
                    types: $types,
                    orFilters: $orFilters,
                    searchFlags: {
                        skipHighlighting: true
                        skipAggregates: true
                        skipCache: $skipCache
                        fetchExtraFields: $fetchExtraFields
                    }
                }) {
                    nextScrollId
                    searchResults {
                        entity {
                            urn
                        }
                        extraProperties {
                            name
                            value
                        }
                    }
                }
            }
            """
        )

        variables = {
            "types": types,
            "query": query,
            "orFilters": or_filters_final,
            "batchSize": batch_size,
            "skipCache": skip_cache,
            "fetchExtraFields": extra_source_fields,
        }

        for result in self._scroll_across_entities_results(graphql_query, variables):
            yield result

    def _scroll_across_entities_results(
        self, graphql_query: str, variables_orig: dict
    ) -> Iterable[dict]:
        variables = variables_orig.copy()
        first_iter = True
        scroll_id: Optional[str] = None
        while first_iter or scroll_id:
            first_iter = False
            variables["scrollId"] = scroll_id

            response = self.execute_graphql(
                graphql_query,
                variables=variables,
            )
            data = response["scrollAcrossEntities"]
            scroll_id = data["nextScrollId"]
            for entry in data["searchResults"]:
                yield entry

            if scroll_id:
                logger.debug(
                    f"Scrolling to next scrollAcrossEntities page: {scroll_id}"
                )

    def _scroll_across_entities(
        self, graphql_query: str, variables_orig: dict
    ) -> Iterable[dict]:
        variables = variables_orig.copy()
        first_iter = True
        scroll_id: Optional[str] = None
        while first_iter or scroll_id:
            first_iter = False
            variables["scrollId"] = scroll_id

            response = self.execute_graphql(
                graphql_query,
                variables=variables,
            )
            data = response["scrollAcrossEntities"]
            scroll_id = data["nextScrollId"]
            for entry in data["searchResults"]:
                yield entry["entity"]

            if scroll_id:
                logger.debug(
                    f"Scrolling to next scrollAcrossEntities page: {scroll_id}"
                )

    @classmethod
    def _get_types(cls, entity_types: Optional[Sequence[str]]) -> Optional[List[str]]:
        types: Optional[List[str]] = None
        if entity_types is not None:
            if not entity_types:
                raise ValueError(
                    "entity_types cannot be an empty list; use None for all entities"
                )

            types = [
                flexible_entity_type_to_graphql(entity_type)
                for entity_type in entity_types
            ]
        return types

    def get_latest_pipeline_checkpoint(
        self, pipeline_name: str, platform: str
    ) -> Optional[Checkpoint["GenericCheckpointState"]]:
        from datahub.ingestion.source.state.entity_removal_state import (
            GenericCheckpointState,
        )
        from datahub.ingestion.source.state.stale_entity_removal_handler import (
            StaleEntityRemovalHandler,
        )
        from datahub.ingestion.source.state_provider.datahub_ingestion_checkpointing_provider import (
            DatahubIngestionCheckpointingProvider,
        )

        checkpoint_provider = DatahubIngestionCheckpointingProvider(self)
        job_name = StaleEntityRemovalHandler.compute_job_id(platform)

        raw_checkpoint = checkpoint_provider.get_latest_checkpoint(
            pipeline_name, job_name
        )
        if not raw_checkpoint:
            return None

        return Checkpoint.create_from_checkpoint_aspect(
            job_name=job_name,
            checkpoint_aspect=raw_checkpoint,
            state_class=GenericCheckpointState,
        )

    def get_search_results(
        self, start: int = 0, count: int = 1, entity: str = "dataset"
    ) -> Dict:
        search_body = {"input": "*", "entity": entity, "start": start, "count": count}
        results: Dict = self._post_generic(self._search_endpoint, search_body)
        return results

    def get_aspect_counts(self, aspect: str, urn_like: Optional[str] = None) -> int:
        args = {"aspect": aspect}
        if urn_like is not None:
            args["urnLike"] = urn_like
        results = self._post_generic(self._aspect_count_endpoint, args)
        return results["value"]

    def execute_graphql(
        self,
        query: str,
        variables: Optional[Dict] = None,
        operation_name: Optional[str] = None,
        format_exception: bool = True,
        strip_unsupported_fields: bool = False,
        required_fields: Optional[List[str]] = None,
    ) -> Dict:
        """Execute a GraphQL query against the DataHub server.

        Args:
            query: The GraphQL query string.
            variables: Optional variables for the query.
            operation_name: Optional GraphQL operation name.
            format_exception: If True (the default), the error message is readable
                text. If False, the error message is the raw ``errors`` list from the
                response. Either way, the raised :class:`GraphQLQueryError` has the
                errors in its ``errors`` attribute.
            strip_unsupported_fields: Controls schema-compatibility projection.
                When True, fields and types not present in the server's schema are
                automatically removed so the query succeeds. Callers should treat
                projected-away fields as absent in the response rather than assuming
                they will always be returned. Recommended for agentic / exploratory
                callers (MCP tools, CLI) that can tolerate missing fields.
                When False (default), the query is sent as-is and the server will
                return a GraphQL error if it references unknown fields. Use this
                when the caller requires specific fields and needs a hard failure
                if they are unavailable.
            required_fields: Optional list of dot-separated field paths that must
                survive projection. Only meaningful when strip_unsupported_fields
                is True. If any required path would be removed, raises
                RequiredFieldUnsupportedError instead of silently stripping.
                Paths can be type-anchored (``Dataset.properties``) or
                root-anchored (``searchAcrossEntities``). See
                :class:`~datahub.utilities.graphql_query_adapter.RequiredFieldUnsupportedError`.
        """
        # Whether the query was already minified by adapt_query() above —
        # avoids a redundant parse+print round-trip on the happy path.
        already_minified = False

        if strip_unsupported_fields:
            try:
                if self._query_projector is None:
                    from datahub.utilities.graphql_query_adapter import QueryProjector

                    self._query_projector = QueryProjector()
                query, removed = self._query_projector.adapt_query(
                    query, self, required_fields=required_fields
                )
                already_minified = True
                if removed:
                    logger.info(f"Stripped unsupported fields from query: {removed}")
            except Exception as e:
                # Let RequiredFieldUnsupportedError propagate — the caller
                # explicitly declared these fields as mandatory.
                try:
                    from datahub.utilities.graphql_query_adapter import (
                        RequiredFieldUnsupportedError,
                    )

                    if isinstance(e, RequiredFieldUnsupportedError):
                        raise
                except ImportError:
                    pass
                logger.warning(
                    f"Failed to adapt query for schema compatibility, "
                    f"falling back to original query: {e}"
                )

        # Always minify before sending — covers strip=False, the projection
        # fallback path, and any caller that hands us a pretty-printed query.
        # The projector's output is already minified; skip the redundant
        # parse+print there. Falls back silently to the original query if
        # minification raises (e.g. unparseable input from a caller).
        if not already_minified:
            try:
                from datahub.utilities.graphql_query_adapter import (
                    minify_graphql_query,
                )

                query = minify_graphql_query(query)
            except Exception:
                pass

        url = f"{self._gms_server}/api/graphql"

        body: Dict = {
            "query": query,
        }
        if variables:
            body["variables"] = variables
        if operation_name:
            body["operationName"] = operation_name

        logger.debug(
            f"Executing {operation_name or ''} graphql query: {query} with variables: {json.dumps(variables)}"
        )
        result = self._post_generic(url, body)
        if result.get("errors"):
            errors = _parse_graphql_errors(result["errors"])
            if format_exception:
                raise GraphQLQueryError(
                    f"Error executing graphql query: {result['errors']}", errors
                )
            else:
                raise GraphQLQueryError(result["errors"], errors)

        return result["data"]

    def exists(self, entity_urn: str) -> bool:
        entity_urn_parsed: Urn = Urn.from_string(entity_urn)
        try:
            key_aspect_class = KEY_ASPECTS.get(entity_urn_parsed.entity_type)
            if key_aspect_class:
                result = self.get_aspect(entity_urn, key_aspect_class)
                return result is not None
            else:
                raise Exception(
                    f"Failed to find key class for entity type {entity_urn_parsed.get_type()} for urn {entity_urn}"
                )
        except Exception as e:
            logger.debug(
                f"Failed to check for existence of urn {entity_urn}", exc_info=e
            )
            raise

    def soft_delete_entity(
        self,
        urn: str,
        run_id: str = _GRAPH_DUMMY_RUN_ID,
        deletion_timestamp: Optional[int] = None,
    ) -> None:
        """Soft-delete an entity by urn.

        Args:
            urn: The urn of the entity to soft-delete.
        """
        self.set_soft_delete_status(
            urn=urn, run_id=run_id, deletion_timestamp=deletion_timestamp, delete=True
        )

    def set_soft_delete_status(
        self,
        urn: str,
        delete: bool,
        run_id: str = _GRAPH_DUMMY_RUN_ID,
        deletion_timestamp: Optional[int] = None,
    ) -> None:
        """Change status of soft-delete an entity by urn.

        Args:
            urn: The urn of the entity to soft-delete.
        """
        assert urn

        deletion_timestamp = deletion_timestamp or int(time.time() * 1000)
        self.emit(
            MetadataChangeProposalWrapper(
                entityUrn=urn,
                aspect=StatusClass(removed=delete),
                systemMetadata=SystemMetadataClass(
                    runId=run_id, lastObserved=deletion_timestamp
                ),
            )
        )

    def hard_delete_entity(
        self,
        urn: str,
    ) -> Tuple[int, int]:
        """Hard delete an entity by urn.

        Args:
            urn: The urn of the entity to hard delete.

        Returns:
            A tuple of (rows_affected, timeseries_rows_affected).
        """

        assert urn

        payload_obj: Dict = {"urn": urn}
        summary = self._post_generic(
            f"{self._gms_server}/entities?action=delete", payload_obj
        ).get("value", {})

        rows_affected: int = summary.get("rows", 0)
        timeseries_rows_affected: int = summary.get("timeseriesRows", 0)
        return rows_affected, timeseries_rows_affected

    def delete_entity(self, urn: str, hard: bool = False) -> None:
        """Delete an entity by urn.

        Args:
            urn: The urn of the entity to delete.
            hard: Whether to hard delete the entity. If False (default), the entity will be soft deleted.
        """

        if hard:
            rows_affected, timeseries_rows_affected = self.hard_delete_entity(urn)
            logger.debug(
                f"Hard deleted entity {urn} with {rows_affected} rows affected and {timeseries_rows_affected} timeseries rows affected"
            )
        else:
            self.soft_delete_entity(urn)
            logger.debug(f"Soft deleted entity {urn}")

    # TODO: Create hard_delete_aspect once we support that in GMS.

    def hard_delete_timeseries_aspect(
        self,
        urn: str,
        aspect_name: str,
        start_time: Optional[datetime],
        end_time: Optional[datetime],
    ) -> int:
        """Hard delete timeseries aspects of an entity.

        Args:
            urn: The urn of the entity.
            aspect_name: The name of the timeseries aspect to delete.
            start_time: The start time of the timeseries data to delete. If not specified, defaults to the beginning of time.
            end_time: The end time of the timeseries data to delete. If not specified, defaults to the end of time.

        Returns:
            The number of timeseries rows affected.
        """

        assert urn
        assert aspect_name in TIMESERIES_ASPECT_MAP, "must be a timeseries aspect"

        payload_obj: Dict = {
            "urn": urn,
            "aspectName": aspect_name,
        }
        if start_time:
            payload_obj["startTimeMillis"] = int(start_time.timestamp() * 1000)
        if end_time:
            payload_obj["endTimeMillis"] = int(end_time.timestamp() * 1000)

        summary = self._post_generic(
            f"{self._gms_server}/entities?action=delete", payload_obj
        ).get("value", {})

        timeseries_rows_affected: int = summary.get("timeseriesRows", 0)
        return timeseries_rows_affected

    def delete_references_to_urn(
        self, urn: str, dry_run: bool = False
    ) -> Tuple[int, List[Dict]]:
        """Delete references to a given entity.

        This is useful for cleaning up references to an entity that is about to be deleted.
        For example, when deleting a tag, you might use this to remove that tag from all other
        entities that reference it.

        This does not delete the entity itself.

        Args:
            urn: The urn of the entity to delete references to.
            dry_run: If True, do not actually delete the references, just return the count of
                references and the list of related aspects.

        Returns:
            A tuple of (reference_count, sample of related_aspects).
        """

        assert urn

        payload_obj = {"urn": urn, "dryRun": dry_run}

        response = self._post_generic(
            f"{self._gms_server}/entities?action=deleteReferences", payload_obj
        ).get("value", {})
        reference_count = response.get("total", 0)
        related_aspects = response.get("relatedAspects", [])
        return reference_count, related_aspects

    def _restore_index_call(self, payload_obj: dict) -> None:
        result = self._post_generic(
            f"{self._gms_server}/operations?action=restoreIndices", payload_obj
        )
        logger.debug(f"Restore indices result: {result}")

    def restore_indices(
        self,
        urn_pattern: Optional[str] = None,
        aspect: Optional[str] = None,
        start: Optional[int] = None,
        batch_size: Optional[int] = None,
        file: Optional[str] = None,
    ) -> None:
        """Restore the indices for a given urn or urn-like pattern.

        Args:
            urn_pattern: The exact URN or a pattern (with % for wildcard) to match URNs. If not provided, will restore indices from the file.
            aspect: Optional aspect string to restore indices for a specific aspect.
            start: Optional integer to decide which row number of sql store to restore from. Default: 0. Ignored in case file is provided.
            batch_size: Optional integer to decide how many rows to restore. Default: 10. Ignored in case file is provided.
            file: Optional file path to a file containing URNs to restore indices for.

        Returns:
            A string containing the result of the restore indices operation. This format is subject to change.
        """
        payload_obj: Dict[str, Union[str, int]] = {}
        if file is not None:
            with open(file) as f:
                for urn in progressbar.progressbar(f.readlines()):
                    urn = urn.strip()
                    if "%" in urn:
                        payload_obj["urnLike"] = urn
                    else:
                        payload_obj["urn"] = urn
                    if aspect is not None:
                        payload_obj["aspect"] = aspect
                    self._restore_index_call(payload_obj)
        else:
            if urn_pattern is not None:
                if "%" in urn_pattern:
                    payload_obj["urnLike"] = urn_pattern
                else:
                    payload_obj["urn"] = urn_pattern
            if aspect is not None:
                payload_obj["aspect"] = aspect
            if start is not None:
                payload_obj["start"] = start
            if batch_size is not None:
                payload_obj["batchSize"] = batch_size
            self._restore_index_call(payload_obj)

    @functools.lru_cache
    def _make_schema_resolver(
        self,
        platform: str,
        platform_instance: Optional[str],
        env: str,
        include_graph: bool = True,
        report: Optional["SchemaResolverReport"] = None,
    ) -> "SchemaResolver":
        from datahub.sql_parsing.schema_resolver_provider import make_schema_resolver

        return make_schema_resolver(
            platform=platform,
            platform_instance=platform_instance,
            env=env,
            graph=self,
            attach_graph=include_graph,
            report=report,
        )

    def parse_sql_lineage(
        self,
        sql: str,
        *,
        platform: str,
        platform_instance: Optional[str] = None,
        env: str = DEFAULT_ENV,
        default_db: Optional[str] = None,
        default_schema: Optional[str] = None,
        override_dialect: Optional[str] = None,
    ) -> "SqlParsingResult":
        from datahub.sql_parsing.sqlglot_lineage import sqlglot_lineage

        # Cache the schema resolver to make bulk parsing faster.
        schema_resolver = self._make_schema_resolver(
            platform=platform, platform_instance=platform_instance, env=env
        )

        return sqlglot_lineage(
            sql,
            schema_resolver=schema_resolver,
            default_db=default_db,
            default_schema=default_schema,
            override_dialect=override_dialect,
        )

    def create_tag(self, tag_name: str) -> str:
        graph_query: str = """
            mutation($tag_detail: CreateTagInput!) {
                createTag(input: $tag_detail)
            }
        """

        variables = {
            "tag_detail": {
                "name": tag_name,
                "id": tag_name,
            },
        }

        res = self.execute_graphql(
            query=graph_query,
            variables=variables,
        )

        # return urn
        return res["createTag"]

    def remove_tag(self, tag_urn: str, resource_urn: str) -> bool:
        graph_query = f"""
            mutation removeTag {{
                removeTag(
                input: {{
                    tagUrn: "{tag_urn}",
                    resourceUrn: "{resource_urn}"
                    }})
            }}
        """

        res = self.execute_graphql(query=graph_query)
        return res["removeTag"]

    @staticmethod
    def is_version_conflict(error: OperationalError) -> bool:
        """Whether a write failed its If-Version-Match precondition and can be retried.

        The OpenAPI ingest path is identified by status, so rewording the server's message
        does not turn a retryable conflict into a hard failure. The restli path reports a
        precondition failure as 422, the same status it uses for every other rejected write,
        so there the message is the only thing that separates the two: the text check below
        is load-bearing for that transport, not a legacy fallback. It also covers servers
        that predate the structured precondition response.
        """
        info = error.info
        if info.get("status") == _PRECONDITION_FAILED:
            return True
        if info.get("error") == "Precondition Error":
            return True
        return "Expected version" in str(error)

    def add_structured_property_values(
        self,
        entity_urn: str,
        property: str,
        values: Union[str, float, Sequence[Union[str, float]]],
    ) -> bool:
        """Append values to a structured property on an entity, keeping the values it already has.

        A patch's ``add_structured_property`` replaces the property's whole value list. This
        reads the entity's current values for the property, adds the ones that are missing
        (exact match, existing order kept) and writes the merged list back as a patch. Only
        this property is written, so other properties and other aspects of the entity are
        left alone.

        The write is conditional on the structured properties being unchanged since the
        read. If another writer changed them in between, the read and merge are retried, so
        concurrent appends do not drop each other's values. Two limits apply: the retries
        stop after eight attempts and raise ``OperationalError``, and servers that ignore
        conditional headers on patches apply the write unconditionally, so on those a
        parallel append can still drop values.

        When there is something to append, the merged list is written as a manual edit, the
        same way an edit in the UI is: if the property's current value was written by an
        automation (for example propagation), its attribution is removed and the property
        keeps all of its values. When every value is already present nothing is written at
        all, so an automation's attribution is left as it is.
        The server still enforces the property definition, so appending to a single-value
        property that already has a value fails.

        Args:
            entity_urn: The entity to update. It must already exist.
            property: The structured property, as a bare qualified name or a urn.
            values: A value or a list of values to append.

        Repeated values are collapsed: if the entity somehow holds the same value twice,
        the merged list keeps one of them.

        Returns:
            True if values were written, False if all of them were already present.

        Raises:
            ValueError: If the entity does not exist.
            OperationalError: If the write is rejected, or still conflicts after retries.
        """
        property_urn = make_structured_property_urn(property)
        to_add = [values] if isinstance(values, (str, int, float)) else list(values)

        for attempt in range(_APPEND_MAX_ATTEMPTS):
            current, version = self._get_structured_properties_with_version(entity_urn)
            if current is None and not self.exists(entity_urn):
                raise ValueError(f"Entity {entity_urn} does not exist")

            # The server allows one entry per property; merge them all in case an older
            # aspect still holds several.
            entries = [
                assignment
                for assignment in (current.properties if current else [])
                if assignment.propertyUrn == property_urn
            ]
            merged: List[Union[str, float]] = []
            seen: Set[Union[str, float]] = set()
            for value in [v for entry in entries for v in entry.values]:
                if value not in seen:
                    seen.add(value)
                    merged.append(value)
            existing_count = len(merged)
            for value in to_add:
                if value not in seen:
                    seen.add(value)
                    merged.append(value)
            if len(merged) == existing_count:
                return False

            # The set replaces the property's entry whoever wrote it, so the merged list
            # goes out as a single conditional write.
            patch = HasStructuredPropertiesPatch(entity_urn)
            # Stamp the entry the way the SDK's Entity.set_structured_property does: keep the
            # stored `created` (the earliest, when entries are merged), else now; and set
            # `lastModified` to now. A bare set would write the entry without either.
            now = _audit_stamp_now()
            created = min(
                (entry.created for entry in entries if entry.created),
                key=lambda stamp: stamp.time,
                default=now,
            )
            patch.set_structured_property_manual(
                StructuredPropertyValueAssignmentClass(
                    propertyUrn=property_urn,
                    values=merged,
                    created=created,
                    lastModified=now,
                )
            )
            try:
                for mcp in patch.build():
                    mcp.headers = {"If-Version-Match": version}
                    # The compare-and-set result has to be known before returning, so this
                    # write is always synchronous on primary storage. Under the graph's
                    # default emit mode an async client returns before the precondition is
                    # evaluated, so a version conflict would surface after this call and
                    # never be retried.
                    self.emit_mcp(mcp, emit_mode=EmitMode.SYNC_PRIMARY)
                return True
            except OperationalError as e:
                if (
                    not self.is_version_conflict(e)
                    or attempt == _APPEND_MAX_ATTEMPTS - 1
                ):
                    raise
                logger.debug(
                    f"Structured properties of {entity_urn} changed during append; retrying"
                )
                time.sleep(
                    random.uniform(0, min(_APPEND_MAX_BACKOFF_S, 0.05 * 2**attempt))
                )
        raise AssertionError("unreachable")

    def _get_structured_properties_with_version(
        self, entity_urn: str
    ) -> Tuple[Optional[StructuredPropertiesClass], str]:
        return self.get_aspect_with_version(entity_urn, StructuredPropertiesClass)

    def get_aspect_with_version(
        self, entity_urn: str, aspect_type: Type[Aspect]
    ) -> Tuple[Optional[Aspect], str]:
        """Returns the latest aspect and the version to send as ``If-Version-Match`` on a write.

        A full write of an aspect read moments earlier would otherwise overwrite a change
        another writer made in between. The version mirrors the server's
        ``ConditionalWriteValidator.resolveAspectVersion``: ``systemMetadata.version`` when
        the server stamped one, otherwise ``max(1, aspect version)``. ``"-1"`` is returned
        only when the aspect is absent, where it asserts that no aspect exists; sending it
        for an aspect that does exist would make every write conflict.
        """
        aspect_name = aspect_type.ASPECT_NAME
        if aspect_name in TIMESERIES_ASPECT_MAP:
            raise TypeError(
                'Cannot get a timeseries aspect using "get_aspect_with_version". Use "get_latest_timeseries_value" instead.'
            )
        try:
            raw = self.get_entity_raw(entity_urn, aspects=[aspect_name])
        except HTTPError as e:
            if e.response is not None and e.response.status_code == 404:
                return None, "-1"
            raise
        envelope = raw.get("aspects", {}).get(aspect_name)
        if not envelope:
            return None, "-1"
        version = (envelope.get("systemMetadata") or {}).get("version")
        if version is None:
            version = str(max(1, envelope.get("version") or 0))
        aspect = aspect_type.from_obj(post_json_transform(envelope["value"]))
        return aspect, version

    def report_platform_instance_claims(
        self,
        pipeline: str,
        claims: Sequence["ConnectionClaim"],
        complete: bool,
        platforms: Optional[Sequence[str]] = None,
    ) -> Optional[PlatformInstanceRunResult]:
        """Reports the connections one run of ``pipeline`` read. The server decides and
        writes the claims and releases those a complete run no longer presents.
        Returns None when the server predates the endpoint.
        """
        body = {
            "pipeline": pipeline,
            "complete": complete,
            "platforms": list(platforms) if platforms is not None else None,
            # Lets the server say whether it or the client is behind when it rejects
            # a namespace.
            "normalizerVersion": NORMALIZER_VERSION,
            "claims": [_claim_body(claim) for claim in claims],
        }
        return self._post_platform_instances("runs", body)

    def claim_platform_instance_manually(
        self, claim: "ConnectionClaim"
    ) -> Optional[PlatformInstanceClaimChange]:
        """Pins a connection to an instance by hand; a manual claim outranks every
        connector's. Needs the Manage Metadata Ingestion privilege. Returns None when
        the server predates the endpoint."""
        return self._post_platform_instances("claims/manual", _claim_body(claim))

    def unclaim_platform_instance(
        self, connection_urn: str
    ) -> Optional[PlatformInstanceClaimChange]:
        """Hands a manual claim back to the recipes that ingest the connection, or
        withdraws it when none does. Returns None when the server predates the
        endpoint."""
        return self._post_platform_instances(
            "claims/unclaim", {"connection": connection_urn}
        )

    def release_platform_instance_pipeline(
        self, pipeline: str, connections: Optional[List[str]] = None
    ) -> Optional[PlatformInstanceRunResult]:
        """Takes a pipeline off platform instance claims, as its own run does when it
        stops ingesting a connection: off the given connection URNs, or off every claim
        that lists it. Needs the Manage Metadata Ingestion privilege. Returns None when
        the server predates the endpoint."""
        body: Dict[str, Any] = {}
        if connections is not None:
            body["connections"] = connections
        return self._post_platform_instances(
            f"pipelines/{quote(pipeline, safe='')}/release", body
        )

    def _post_platform_instances(self, path: str, body: Dict[str, Any]) -> Any:
        url = f"{self._gms_server}/openapi/v3/platform-instances/{path}"
        response = self._session.post(url, json=body)
        if response.status_code == 404:
            return None
        if response.status_code == 400:
            try:
                reason = response.json().get("error")
            except (ValueError, AttributeError):
                reason = None
            if reason:
                raise HTTPError(f"400 Bad Request: {reason}", response=response)
        response.raise_for_status()
        return response.json()

    def get_platform_instance_snapshot(
        self, platforms: Optional[Sequence[str]] = None
    ) -> Optional[PlatformInstanceSnapshot]:
        """The platform instance registry snapshot: every claimed connection as hashed key
        to (instance, env). Returns None when the server predates the registry.
        """
        url = f"{self._gms_server}/openapi/v3/platform-instances/snapshot"
        params = {"platforms": ",".join(platforms)} if platforms else None
        response = self._session.get(url, params=params)
        if response.status_code == 404:
            return None
        response.raise_for_status()
        return response.json()

    def list_platform_instance_claims(
        self,
        pipeline: Optional[str] = None,
        platforms: Optional[Sequence[str]] = None,
        connection: Optional[str] = None,
        include_removed: bool = False,
    ) -> Optional[PlatformInstanceClaimListing]:
        """The platform instance claims this token may read, each with what consumers do
        with it. ``pipeline`` keeps the claims that list it, holding or disagreeing;
        ``connection`` keeps the one with that URN, read as stored now rather than from
        the server's cache; ``include_removed`` adds soft-deleted claims and needs the
        Manage Metadata Ingestion privilege. Returns None when the server predates the
        registry."""
        url = f"{self._gms_server}/openapi/v3/platform-instances/claims"
        params: Dict[str, str] = {}
        if pipeline is not None:
            params["pipeline"] = pipeline
        if platforms:
            params["platforms"] = ",".join(platforms)
        if connection is not None:
            params["connection"] = connection
        if include_removed:
            params["includeRemoved"] = "true"
        response = self._session.get(url, params=params)
        if response.status_code == 404:
            return None
        response.raise_for_status()
        return response.json()

    def get_platform_instance_claims(
        self, include_soft_deleted: bool = False
    ) -> Optional[List["StoredConnectionClaim"]]:
        """Every stored platform instance claim, with its full aspect. Returns None when
        the server predates the registry.

        Reads through the OpenAPI entity scroll: the connection entity has no GraphQL
        type, so get_urns_by_filter cannot list it.
        """
        aspects = ["dataPlatformConnectionInfo", "status"]
        url = f"{self._gms_server}/openapi/v3/entity/dataplatformconnection"
        claims: List[StoredConnectionClaim] = []
        scroll_id: Optional[str] = None
        while True:
            params: Dict[str, Any] = {
                "aspects": aspects,
                "count": 500,
                "includeSoftDelete": str(include_soft_deleted).lower(),
            }
            if scroll_id:
                params["scrollId"] = scroll_id
            response = self._session.get(url, params=params)
            # A server without the connection entity answers 400 "Failed to find entity
            # with name ... in EntityRegistry"; one without the v3 route answers 404.
            if response.status_code == 404 or (
                response.status_code == 400 and "Failed to find entity" in response.text
            ):
                return None
            response.raise_for_status()
            page = response.json()
            for entity in page.get("entities", []):
                envelope = entity.get("dataPlatformConnectionInfo")
                if not envelope:
                    continue
                status = (entity.get("status") or {}).get("value") or {}
                claims.append(
                    StoredConnectionClaim(
                        urn=entity["urn"],
                        info=DataPlatformConnectionInfoClass.from_obj(
                            post_json_transform(envelope["value"])
                        ),
                        removed=bool(status.get("removed")),
                    )
                )
            scroll_id = page.get("scrollId")
            if not scroll_id:
                return claims

    def _assertion_result_shared(self) -> str:
        fragment: str = """
             fragment assertionResult on AssertionResult {
                 type
                 severity
                 rowCount
                 missingCount
                 unexpectedCount
                 actualAggValue
                 externalUrl
                 nativeResults {
                     value
                 }
                 error {
                     type
                     properties {
                         value
                     }
                 }
             }
        """
        return fragment

    def _run_assertion_result_shared(self) -> str:
        fragment: str = """
            fragment runAssertionResult on RunAssertionResult {
                assertion {
                    urn
                }
                result {
                    ... assertionResult
                }
            }
        """
        return fragment

    def _run_assertion_build_params(
        self, params: Optional[Dict[str, str]] = None
    ) -> List[Any]:
        if params is None:
            return []

        results = []
        for key, value in params.items():
            result = {
                "key": key,
                "value": value,
            }
            results.append(result)

        return results

    def run_assertion(
        self,
        urn: str,
        save_result: Optional[bool] = None,
        parameters: Optional[Dict[str, str]] = None,
        async_flag: Optional[bool] = None,
    ) -> Dict:
        """
        Run a DataHub assertion on-demand.

        Args:
            urn: The URN of the assertion to run.
            save_result: Whether to save the result to DataHub's backend. If not specified,
                the backend default is True (results will be saved and visible in the UI).
            parameters: Dynamic parameters to inject into the assertion's SQL fragment.
            async_flag: Whether to run the assertion asynchronously. If not specified,
                the backend default is False (synchronous execution with 30-second timeout).

        Returns:
            Dict containing the assertion result with type (SUCCESS/FAILURE/ERROR) and details.
        """
        params = self._run_assertion_build_params(parameters)
        graph_query: str = """
            %s
            mutation runAssertion($assertionUrn: String!, $saveResult: Boolean, $parameters: [StringMapEntryInput!], $async: Boolean) {
                runAssertion(urn: $assertionUrn, saveResult: $saveResult, parameters: $parameters, async: $async) {
                    ... assertionResult
                }
            }
        """ % (self._assertion_result_shared())

        variables: Dict[str, Any] = {
            "assertionUrn": urn,
            "parameters": params,
        }

        if save_result is not None:
            variables["saveResult"] = save_result

        if async_flag is not None:
            variables["async"] = async_flag

        res = self.execute_graphql(
            query=graph_query,
            variables=variables,
        )

        return res["runAssertion"]

    def run_assertions(
        self,
        urns: List[str],
        save_result: Optional[bool] = None,
        parameters: Optional[Dict[str, str]] = None,
        async_flag: Optional[bool] = None,
    ) -> Dict:
        """
        Run multiple DataHub assertions on-demand.

        Args:
            urns: List of assertion URNs to run.
            save_result: Whether to save the results to DataHub's backend. If not specified,
                the backend default is True (results will be saved and visible in the UI).
            parameters: Dynamic parameters to inject into the assertions' SQL fragments.
            async_flag: Whether to run the assertions asynchronously. If not specified,
                the backend default is False (synchronous execution with 30-second timeout).

        Returns:
            Dict containing pass/fail/error counts and individual assertion results.
        """
        params = self._run_assertion_build_params(parameters)
        graph_query: str = """
            %s
            %s
            mutation runAssertions($assertionUrns: [String!]!, $saveResult: Boolean, $parameters: [StringMapEntryInput!], $async: Boolean) {
                runAssertions(urns: $assertionUrns, saveResults: $saveResult, parameters: $parameters, async: $async) {
                    passingCount
                    failingCount
                    errorCount
                    results {
                        ... runAssertionResult
                    }
                }
            }
        """ % (
            self._assertion_result_shared(),
            self._run_assertion_result_shared(),
        )

        variables: Dict[str, Any] = {
            "assertionUrns": urns,
            "parameters": params,
        }

        if save_result is not None:
            variables["saveResult"] = save_result

        if async_flag is not None:
            variables["async"] = async_flag

        res = self.execute_graphql(
            query=graph_query,
            variables=variables,
        )

        return res["runAssertions"]

    def run_assertions_for_asset(
        self,
        urn: str,
        tag_urns: Optional[List[str]] = None,
        parameters: Optional[Dict[str, str]] = None,
        async_flag: Optional[bool] = None,
    ) -> Dict:
        """
        Run all assertions (or tagged subset) for a data asset on-demand.

        Args:
            urn: The URN of the data asset (e.g., dataset) whose assertions to run.
            tag_urns: Optional list of tag URNs to filter which assertions to run.
                If not specified, all assertions for the asset will be run.
            parameters: Dynamic parameters to inject into the assertions' SQL fragments.
            async_flag: Whether to run the assertions asynchronously. If not specified,
                the backend default is False (synchronous execution with 30-second timeout).

        Returns:
            Dict containing pass/fail/error counts and individual assertion results.

        Note:
            This method does not support the save_result parameter. Results are always
            saved to DataHub's backend (equivalent to save_result=True).
        """
        params = self._run_assertion_build_params(parameters)
        graph_query: str = """
            %s
            %s
            mutation runAssertionsForAsset($assetUrn: String!, $tagUrns: [String!], $parameters: [StringMapEntryInput!], $async: Boolean) {
                runAssertionsForAsset(urn: $assetUrn, tagUrns: $tagUrns, parameters: $parameters, async: $async) {
                    passingCount
                    failingCount
                    errorCount
                    results {
                        ... runAssertionResult
                    }
                }
            }
        """ % (
            self._assertion_result_shared(),
            self._run_assertion_result_shared(),
        )

        variables: Dict[str, Any] = {
            "assetUrn": urn,
            "parameters": params,
        }

        if tag_urns is not None:
            variables["tagUrns"] = tag_urns

        if async_flag is not None:
            variables["async"] = async_flag

        res = self.execute_graphql(
            query=graph_query,
            variables=variables,
        )

        return res["runAssertionsForAsset"]

    def upsert_custom_assertion(
        self,
        urn: Optional[str],
        entity_urn: str,
        type: str,
        description: str,
        platform_name: Optional[str] = None,
        platform_urn: Optional[str] = None,
        field_path: Optional[str] = None,
        field_paths: Optional[List[str]] = None,
        external_url: Optional[str] = None,
        logic: Optional[str] = None,
        scope: Optional[str] = None,
        aggregation: Optional[str] = None,
        operator: Optional[str] = None,
        parameters: Optional[Dict] = None,
        native_type: Optional[str] = None,
        native_parameters: Optional[List[Dict[str, str]]] = None,
    ) -> Dict:
        graph_query: str = """
            mutation upsertCustomAssertion(
                $assertionUrn: String,
                $entityUrn: String!,
                $type: String!,
                $description: String!,
                $fieldPath: String,
                $fieldPaths: [String!],
                $platformName: String,
                $platformUrn: String,
                $externalUrl: String,
                $logic: String,
                $scope: DatasetAssertionScope,
                $aggregation: AssertionStdAggregation,
                $operator: AssertionStdOperator,
                $parameters: AssertionStdParametersInput,
                $nativeType: String,
                $nativeParameters: [StringMapEntryInput!]
            ) {
                upsertCustomAssertion(urn: $assertionUrn, input: {
                    entityUrn: $entityUrn
                    type: $type
                    description: $description
                    fieldPath: $fieldPath
                    fieldPaths: $fieldPaths
                    platform: {
                        urn: $platformUrn
                        name: $platformName
                    }
                    externalUrl: $externalUrl
                    logic: $logic
                    scope: $scope
                    aggregation: $aggregation
                    operator: $operator
                    parameters: $parameters
                    nativeType: $nativeType
                    nativeParameters: $nativeParameters
                }) {
                        urn
                }
            }
        """

        variables = {
            "assertionUrn": urn,
            "entityUrn": entity_urn,
            "type": type,
            "description": description,
            "fieldPath": field_path,
            "fieldPaths": field_paths,
            "platformName": platform_name,
            "platformUrn": platform_urn,
            "externalUrl": external_url,
            "logic": logic,
            "scope": scope,
            "aggregation": aggregation,
            "operator": operator,
            "parameters": parameters,
            "nativeType": native_type,
            "nativeParameters": native_parameters,
        }

        res = self.execute_graphql(
            query=graph_query,
            variables=variables,
        )

        return res["upsertCustomAssertion"]

    def report_assertion_result(
        self,
        urn: str,
        timestamp_millis: int,
        type: Literal["SUCCESS", "FAILURE", "ERROR", "INIT"],
        properties: Optional[List[Dict[str, str]]] = None,
        external_url: Optional[str] = None,
        error_type: Optional[str] = None,
        error_message: Optional[str] = None,
        severity: Optional[Literal["LOW", "MEDIUM", "HIGH"]] = None,
        actual_agg_value: Optional[SupportsFloat] = None,
        row_count: Optional[SupportsIndex] = None,
        unexpected_count: Optional[SupportsIndex] = None,
        missing_count: Optional[SupportsIndex] = None,
    ) -> bool:
        """Report a run result for an assertion.

        The numeric arguments are optional values observed during the run. The
        server stores them only for SUCCESS and FAILURE results and ignores them
        for ERROR and INIT. ``actual_agg_value`` is stored as a 32-bit float, so
        only about 7 significant digits are kept; use ``row_count``,
        ``unexpected_count`` and ``missing_count`` for exact counts.

        ``actual_agg_value`` must be finite and within the 32-bit float range,
        and the counts must be non-negative integers that fit in a signed
        64-bit integer; otherwise ``ValueError`` or ``TypeError`` is raised
        before anything is sent. numpy scalars are accepted.

        The numeric fields are added to the request only when set, because
        servers that predate them reject unknown input fields.
        """
        agg_value: Optional[float] = None
        if actual_agg_value is not None:
            if isinstance(actual_agg_value, bool):
                raise TypeError("actual_agg_value must be a number, not a bool")
            agg_value = float(actual_agg_value)
            if not math.isfinite(agg_value) or abs(agg_value) > _FLOAT32_MAX:
                raise ValueError(
                    f"actual_agg_value must be finite and within the 32-bit float range, got {agg_value}"
                )

        # Unset fields are left out of the mutation entirely.
        numeric_fields = [
            field
            for field in (
                _NumericResultField("actualAggValue", "Float", agg_value),
                _NumericResultField(
                    "rowCount", "Long", _coerce_optional_count("row_count", row_count)
                ),
                _NumericResultField(
                    "unexpectedCount",
                    "Long",
                    _coerce_optional_count("unexpected_count", unexpected_count),
                ),
                _NumericResultField(
                    "missingCount",
                    "Long",
                    _coerce_optional_count("missing_count", missing_count),
                ),
            )
            if field.value is not None
        ]
        numeric_var_defs = "".join(
            f"\n                ${f.name}: {f.gql_type}," for f in numeric_fields
        )
        numeric_input_fields = "".join(
            f"\n                    {f.name}: ${f.name}" for f in numeric_fields
        )

        graph_query: str = f"""
            mutation reportAssertionResult(
                $assertionUrn: String!,
                $timestampMillis: Long!,
                $type: AssertionResultType!,
                $properties: [StringMapEntryInput!],
                $externalUrl: String,
                $error: AssertionResultErrorInput,
                $severity: AssertionResultSeverity,{numeric_var_defs}
            ) {{
                reportAssertionResult(urn: $assertionUrn, result: {{
                    timestampMillis: $timestampMillis
                    type: $type
                    properties: $properties
                    externalUrl: $externalUrl
                    error: $error
                    severity: $severity{numeric_input_fields}
                }})
            }}
        """

        variables = {
            "assertionUrn": urn,
            "timestampMillis": timestamp_millis,
            "type": type,
            "properties": properties,
            "externalUrl": external_url,
            "error": (
                {"type": error_type, "message": error_message} if error_type else None
            ),
            "severity": severity,
        }
        variables.update({f.name: f.value for f in numeric_fields})

        res = self.execute_graphql(
            query=graph_query,
            variables=variables,
        )

        return res["reportAssertionResult"]

    def _get_invite_token(self) -> str:
        """
        Retrieve an invite token for user creation.

        Returns:
            Invite token string

        Raises:
            OperationalError: If invite token retrieval fails
        """
        get_invite_token_query = """
            query getInviteToken($input: GetInviteTokenInput!) {
                getInviteToken(input: $input) {
                    inviteToken
                }
            }
        """

        try:
            invite_token_response = self.execute_graphql(
                query=get_invite_token_query,
                variables={"input": {}},
            )
            invite_token = invite_token_response.get("getInviteToken", {}).get(
                "inviteToken"
            )
            if not invite_token:
                raise OperationalError(
                    "Failed to retrieve invite token. Ensure you have admin permissions.",
                    {},
                )
            return invite_token
        except Exception as e:
            raise OperationalError(
                f"Failed to retrieve invite token: {str(e)}", {}
            ) from e

    def _create_user_with_token(
        self,
        user_urn: str,
        email: str,
        display_name: str,
        password: str,
        invite_token: str,
    ) -> None:
        """
        Create a user using the signup endpoint.

        Args:
            user_urn: User URN (urn:li:corpuser:{user_id})
            email: User's email address
            display_name: Full display name for the user
            password: User's password
            invite_token: Invite token for user creation

        Raises:
            OperationalError: If user creation fails
        """
        frontend_url = guess_frontend_url_from_gms_url(self._gms_server)
        signup_url = f"{frontend_url}/signUp"
        signup_payload = {
            "userUrn": user_urn,
            "email": email,
            "fullName": display_name,
            "password": password,
            "title": "Other",
            "inviteToken": invite_token,
        }

        logger.debug(
            f"Creating user with URN={user_urn}, email={email} at URL: {signup_url}"
        )
        logger.debug(
            f"Signup payload: {json.dumps({**signup_payload, 'password': '***'})}"
        )

        try:
            response = self._session.post(signup_url, json=signup_payload)
            logger.debug(f"Response status code: {response.status_code}")
            logger.debug(f"Response headers: {dict(response.headers)}")
            logger.debug(f"Response content length: {len(response.text)}")

            response.raise_for_status()

            # The /signUp endpoint returns 200 with empty body on success
            logger.debug("User created successfully")

        except HTTPError as http_err:
            error_details = {
                "url": signup_url,
                "status_code": response.status_code,
                "response_text": response.text[:500],
            }
            try:
                error_json = response.json()
                error_details["error_response"] = error_json
                error_msg = error_json.get("message", str(http_err))
            except JSONDecodeError:
                error_msg = f"HTTP {response.status_code}: {response.text[:200]}"

            raise OperationalError(
                f"Failed to create user: {error_msg}",
                error_details,
            ) from http_err
        except Exception as e:
            raise OperationalError(
                f"Failed to create user: {str(e)}",
                {"url": signup_url, "error_type": type(e).__name__},
            ) from e

    def _assign_role_to_user(self, user_urn: str, role: str) -> None:
        """
        Assign a role to a user.

        Args:
            user_urn: User URN
            role: Role to assign (Admin, Editor, or Reader)

        Raises:
            ValueError: If role is invalid
        """
        normalized_role = role.capitalize()
        valid_roles = ["Admin", "Editor", "Reader"]
        if normalized_role not in valid_roles:
            raise ValueError(
                f"Invalid role '{role}'. Must be one of: {', '.join(valid_roles)}"
            )

        role_urn = f"urn:li:dataHubRole:{normalized_role}"

        batch_assign_role_mutation = """
            mutation batchAssignRole($input: BatchAssignRoleInput!) {
                batchAssignRole(input: $input)
            }
        """

        try:
            self.execute_graphql(
                query=batch_assign_role_mutation,
                variables={"input": {"roleUrn": role_urn, "actors": [user_urn]}},
            )
        except Exception as e:
            logger.warning(f"Role assignment failed for user {user_urn}: {str(e)}")
            raise

    def create_native_user(
        self,
        user_id: str,
        email: str,
        display_name: str,
        password: str,
        role: Optional[str] = None,
    ) -> str:
        """
        Create a native DataHub user with email/password authentication.

        Args:
            user_id: User identifier (will be used in the URN)
            email: User's email address
            display_name: Full display name for the user
            password: User's password
            role: Optional role to assign (Admin, Editor, or Reader)

        Returns:
            User URN of the created user (urn:li:corpuser:{user_id})

        Raises:
            OperationalError: If user creation fails
            ValueError: If role is invalid
        """
        # Validate role before creating user
        if role:
            normalized_role = role.capitalize()
            valid_roles = ["Admin", "Editor", "Reader"]
            if normalized_role not in valid_roles:
                raise ValueError(
                    f"Invalid role '{role}'. Must be one of: {', '.join(valid_roles)}"
                )

        user_urn = f"urn:li:corpuser:{user_id}"

        invite_token = self._get_invite_token()
        self._create_user_with_token(
            user_urn, email, display_name, password, invite_token
        )

        if role:
            try:
                self._assign_role_to_user(user_urn, role)
            except Exception as e:
                logger.warning(
                    f"User {email} created successfully, but role assignment failed: {str(e)}"
                )

        return user_urn

    def close(self) -> None:
        self._make_schema_resolver.cache_clear()
        super().close()


@functools.lru_cache(maxsize=None)
def get_default_graph(
    client_mode: Optional[ClientMode] = None,
    datahub_component: Optional[str] = None,
) -> DataHubGraph:
    # This graph is cached for the life of the process, so an OAuth session's
    # token must be refreshed per request rather than once here.
    graph_config = config_utils.load_client_config(refresh_per_request=True)
    graph_config.client_mode = client_mode
    graph_config.datahub_component = datahub_component
    graph = DataHubGraph(graph_config)
    graph.test_connection()
    telemetry_instance.set_context(server=graph)
    return graph
