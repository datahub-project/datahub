from __future__ import annotations

import functools
import json
import logging
import os
import re
import socket
import time
import warnings
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from enum import IntEnum, auto
from json.decoder import JSONDecodeError
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Dict,
    List,
    Mapping,
    Optional,
    Sequence,
    Tuple,
    Type,
    Union,
    cast,
    overload,
)

import pydantic
import requests
from requests.adapters import HTTPAdapter, Retry
from requests.exceptions import HTTPError, RequestException
from typing_extensions import deprecated
from urllib3 import HTTPResponse

from datahub._version import nice_version_name
from datahub.cli import config_utils
from datahub.cli.cli_utils import (
    ensure_has_system_metadata,
    fixup_gms_url,
    get_or_else,
    is_same_gms_origin,
    resolve_env_auth_config,
)
from datahub.configuration.common import (
    ConfigEnum,
    ConfigModel,
    ConfigurationError,
    OperationalError,
    TraceTimeoutError,
    TraceValidationError,
)
from datahub.configuration.env_vars import (
    get_emit_mode,
    get_emitter_trace,
    get_rest_emitter_429_retry_multiplier,
    get_rest_emitter_batch_max_payload_bytes,
    get_rest_emitter_batch_max_payload_length,
    get_rest_emitter_default_endpoint,
    get_rest_emitter_default_pool_connections,
    get_rest_emitter_default_pool_maxsize,
    get_rest_emitter_default_retry_max_times,
    get_rest_emitter_fail_on_rejected_proposals,
    get_rest_sink_default_tcp_keepalive,
)

# Re-exported (`as EmitMode`) so existing `from datahub.emitter.rest_emitter import
# EmitMode` imports keep working; the class now lives in its own leaf module so
# graph.config can reference it for the default_emit_mode field without a cycle.
from datahub.emitter.emit_mode import EmitMode as EmitMode
from datahub.emitter.generic_emitter import (
    MCE_DEPRECATION_MESSAGE,
    Emitter,
    warn_mce_deprecated,
)
from datahub.emitter.mcp import (
    MetadataChangeProposalWrapper,
    mcps_from_mce,
    validate_emitted_mcp,
)
from datahub.emitter.request_helper import (
    OpenApiRequest,
    has_sync_emit_marker,
    make_curl_command,
)
from datahub.emitter.response_helper import (
    RejectedProposal,
    TraceData,
    extract_trace_data,
    extract_trace_data_from_mcps,
    parse_rejected_proposals,
)
from datahub.emitter.serialization_helper import pre_json_transform
from datahub.emitter.token_provider import TokenProviderAuth
from datahub.errors import DataHubDeprecationWarning
from datahub.ingestion.api.closeable import Closeable
from datahub.ingestion.auth.registry import build_token_provider
from datahub.ingestion.graph.config import (
    DATAHUB_COMPONENT_ENV,
    ClientMode,
)
from datahub.metadata.com.linkedin.pegasus2avro.mxe import (
    MetadataChangeEvent,
    MetadataChangeProposal,
)
from datahub.metadata.com.linkedin.pegasus2avro.usage import UsageAggregation
from datahub.metadata.schema_classes import (
    KEY_ASPECT_NAMES,
    ChangeTypeClass,
)
from datahub.utilities.caller_context import identify_caller
from datahub.utilities.deprecation import find_stack_level
from datahub.utilities.server_config_util import RestServiceConfig, ServiceFeature

if TYPE_CHECKING:
    from datahub.ingestion.graph.client import DataHubGraph

logger = logging.getLogger(__name__)


_DEFAULT_TIMEOUT_SEC = 30  # 30 seconds should be plenty to connect
_TIMEOUT_LOWER_BOUND_SEC = 1  # if below this, we log a warning
_DEFAULT_RETRY_STATUS_CODES = [  # Additional status codes to retry on
    429,
    500,
    502,
    503,
    504,
]
_DEFAULT_RETRY_METHODS = ["HEAD", "GET", "POST", "PUT", "DELETE", "OPTIONS", "TRACE"]
_DEFAULT_RETRY_MAX_TIMES = int(get_rest_emitter_default_retry_max_times())
_DEFAULT_POOL_CONNECTIONS = get_rest_emitter_default_pool_connections()
_DEFAULT_POOL_MAXSIZE = get_rest_emitter_default_pool_maxsize()
_DEFAULT_TCP_KEEPALIVE = get_rest_sink_default_tcp_keepalive()

# Multiplier to increase number of retries on 429s
_429_RETRY_MULTIPLIER = get_rest_emitter_429_retry_multiplier()

_DATAHUB_EMITTER_TRACE = get_emitter_trace()

_DEFAULT_CLIENT_MODE: ClientMode = ClientMode.SDK

# Servers already warned about not receiving system credentials. The rest sink builds one
# emitter per worker thread, so without this the same warning repeats per thread. It is
# process-wide and never cleared; a test asserting the warning must clear it first.
_SYSTEM_AUTH_SKIPPED_SERVERS: set[str] = set()

TRACE_PENDING_STATUS = "PENDING"
# UNKNOWN is reported with success=true when no consumer offset is visible yet.
# That is not a primary-storage write; wait_for_completion must keep polling.
_TRACE_PRIMARY_UNRESOLVED_STATUSES = frozenset({TRACE_PENDING_STATUS, "UNKNOWN"})
# Older servers report a search-index ERROR with this message when the search consumer
# has committed past the write but the indexed document is not visible yet. It turns
# into a confirmed write within seconds, so it is waited out for a bounded time
# (newer servers report PENDING themselves for this case) before it counts as a failure.
# The same servers also send it when no MCL message was found for the aspect, a real
# failure that the grace delays too; newer servers make the same trade-off.
TRACE_SEARCH_PROCESSED_PAST_MESSAGE = "Consumer has processed past the offset"
TRACE_SEARCH_VISIBILITY_GRACE = timedelta(seconds=30)
# A trace id whose embedded time is older than this is not a recent DataHub write
# (a random or external id decodes to an arbitrary time), so it is not trusted.
_TRACE_WRITE_TIME_MAX_AGE = timedelta(hours=1)
_TRACE_PRIMARY_WRITTEN_STATUSES = frozenset({"ACTIVE_STATE", "HISTORIC_STATE", "NO_OP"})
TRACE_INITIAL_BACKOFF = 1.0  # Start with 1 second
TRACE_MAX_BACKOFF = 300.0  # Cap at 5 minutes
TRACE_BACKOFF_FACTOR = 2.0  # Double the wait time each attempt
# The server finds a write whose trace ID has no DataHub timestamp only by an exact ID match, and
# cannot report its failure. Bound the wait so a failed write does not hold the caller for the full
# wait_timeout; an hour leaves room for a slow queue.
TRACE_UNTIMESTAMPED_MAX_WAIT = timedelta(hours=1)

# The limit is 16,000,000 bytes. We will use a max of 15mb to have some space
# for overhead like request headers.
# This applies to pretty much all calls to GMS.
INGEST_MAX_PAYLOAD_BYTES = get_rest_emitter_batch_max_payload_bytes()

# This limit is somewhat arbitrary. All GMS endpoints will timeout
# and return a 500 if processing takes too long. To avoid sending
# too much to the backend and hitting a timeout, we try to limit
# the number of MCPs we send in a batch.
BATCH_INGEST_MAX_PAYLOAD_LENGTH = get_rest_emitter_batch_max_payload_length()


class _KeepAliveHTTPAdapter(HTTPAdapter):
    """HTTPAdapter that sets TCP keepalive on pooled connections to prevent SSLEOFError on idle connections.

    Degrades gracefully: if keepalive socket options are unavailable on this platform,
    the adapter behaves identically to the default HTTPAdapter.
    """

    # TCP_KEEPIDLE / TCP_KEEPINTVL / TCP_KEEPCNT are Linux/macOS only; skipped on other platforms.
    _TUNING_OPTS = [("TCP_KEEPIDLE", 60), ("TCP_KEEPINTVL", 10), ("TCP_KEEPCNT", 5)]

    @classmethod
    def _socket_options(cls) -> Optional[List[tuple]]:
        try:
            opts: List[tuple] = [(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)]
            for attr, val in cls._TUNING_OPTS:
                if hasattr(socket, attr):
                    opts.append((socket.IPPROTO_TCP, getattr(socket, attr), val))
            logger.debug("Resolved %d TCP keepalive socket option(s)", len(opts))
            return opts
        except Exception as e:
            logger.debug(
                "TCP keepalive unavailable on this platform, idle connections will not be kept alive: %s",
                e,
            )
            return None

    def init_poolmanager(self, *args: Any, **kwargs: Any) -> None:
        if opts := self._socket_options():
            kwargs["socket_options"] = opts
            logger.debug(
                "Applying %d TCP keepalive socket option(s) to pool manager", len(opts)
            )
        else:
            logger.debug(
                "No TCP keepalive socket options applied to pool manager (resolution failed)"
            )
        super().init_poolmanager(*args, **kwargs)

    def proxy_manager_for(self, proxy: Any, **proxy_kwargs: Any) -> Any:
        if opts := self._socket_options():
            proxy_kwargs["socket_options"] = opts
            logger.debug(
                "Applying %d TCP keepalive socket option(s) to proxy manager for %s",
                len(opts),
                proxy,
            )
        else:
            logger.debug(
                "No TCP keepalive socket options applied to proxy manager for %s (resolution failed)",
                proxy,
            )
        return super().proxy_manager_for(proxy, **proxy_kwargs)

    def send(self, request: Any, *args: Any, **kwargs: Any) -> Any:
        try:
            return super().send(request, *args, **kwargs)
        except requests.exceptions.SSLError:
            logger.debug(
                "SSL error on pooled connection, retrying with fresh connection"
            )
            self.close()
            return super().send(request, *args, **kwargs)


class _WeightedRetry(Retry):
    _429_count: Optional[int]

    def increment(
        self,
        method: Optional[str] = None,
        url: Optional[str] = None,
        response: Optional[HTTPResponse] = None,
        error: Optional[Exception] = None,
        _pool: Any = None,
        _stacktrace: Any = None,
    ) -> _WeightedRetry:
        if handle_429 := (
            response and response.status == 429 and isinstance(self.total, int)
        ):
            _429_count = getattr(self, "_429_count", 0)

            num_retries_left = (self.total - 1) * _429_RETRY_MULTIPLIER + (
                (_429_RETRY_MULTIPLIER - 1) - (_429_count % _429_RETRY_MULTIPLIER)
            )
            logger.debug(
                f"Retrying after 429, ~{num_retries_left} retries left. "
                f"total={self.total}, _429_count={_429_count}"
                + (
                    f" after {response.headers['Retry-After']}s"
                    if "Retry-After" in response.headers
                    else ""
                )
            )

        r = cast(
            _WeightedRetry,
            super().increment(method, url, response, error, _pool, _stacktrace),
        )

        if hasattr(self, "_429_count"):
            r._429_count = self._429_count

        if handle_429:
            r._429_count = getattr(r, "_429_count", 0) + 1
            if r._429_count % _429_RETRY_MULTIPLIER != 0 and isinstance(r.total, int):
                r.total += 1

        return r


def preserve_unicode_escapes(obj: Any) -> Any:
    """Recursively convert unicode characters back to escape sequences"""
    if isinstance(obj, dict):
        return {k: preserve_unicode_escapes(v) for k, v in obj.items()}
    elif isinstance(obj, list):
        return [preserve_unicode_escapes(item) for item in obj]
    elif isinstance(obj, str):
        # Convert non-ASCII characters back to \u escapes
        def escape_unicode(match: Any) -> Any:
            return f"\\u{ord(match.group(0)):04x}"

        return re.sub(r"[^\x00-\x7F]", escape_unicode, obj)
    else:
        return obj


_DEFAULT_EMIT_MODE = pydantic.TypeAdapter(EmitMode).validate_python(
    get_emit_mode() or EmitMode.SYNC_PRIMARY,
)


class RestSinkEndpoint(ConfigEnum):
    RESTLI = auto()
    OPENAPI = auto()


DEFAULT_REST_EMITTER_ENDPOINT = pydantic.TypeAdapter(RestSinkEndpoint).validate_python(
    get_rest_emitter_default_endpoint() or RestSinkEndpoint.RESTLI,
)


class RequestsSessionConfig(ConfigModel):
    timeout: Union[float, Tuple[float, float], None] = _DEFAULT_TIMEOUT_SEC

    retry_status_codes: List[int] = _DEFAULT_RETRY_STATUS_CODES
    retry_methods: List[str] = _DEFAULT_RETRY_METHODS
    retry_max_times: int = _DEFAULT_RETRY_MAX_TIMES

    pool_connections: int = _DEFAULT_POOL_CONNECTIONS
    pool_maxsize: int = _DEFAULT_POOL_MAXSIZE

    extra_headers: Dict[str, str] = {}

    ca_certificate_path: Optional[str] = None
    client_certificate_path: Optional[str] = None
    client_key_path: Optional[str] = None
    disable_ssl_verification: bool = False
    client_mode: Optional[ClientMode] = _DEFAULT_CLIENT_MODE
    datahub_component: Optional[str] = None

    tcp_keepalive: bool = _DEFAULT_TCP_KEEPALIVE

    def build_session(self, *, retry: Optional[Retry] = None) -> requests.Session:
        session = requests.Session()

        user_agent = self._get_user_agent_string(session)

        base_headers = {
            "User-Agent": user_agent,
            "X-DataHub-Client-Mode": self.client_mode.name
            if self.client_mode
            else _DEFAULT_CLIENT_MODE.name,
            "X-DataHub-Py-Cli-Version": nice_version_name(),
        }

        headers = {**base_headers, **self.extra_headers}
        session.headers.update(headers)

        cert_path = self.client_certificate_path or os.environ.get(
            "DATAHUB_CLIENT_CERT_PATH"
        )
        key_path = self.client_key_path or os.environ.get("DATAHUB_CLIENT_KEY_PATH")

        if cert_path:
            # requests accepts either a single PEM file (cert + key concatenated)
            # or a (cert_path, key_path) tuple.
            if key_path:
                session.cert = (cert_path, key_path)
            else:
                session.cert = cert_path

        if self.ca_certificate_path:
            session.verify = self.ca_certificate_path

        if self.disable_ssl_verification:
            session.verify = False

        try:
            # Set raise_on_status to False to propagate errors:
            # https://stackoverflow.com/questions/70189330/determine-status-code-from-python-retry-exception
            # Must call `raise_for_status` after making a request, which we do
            retry_strategy = _WeightedRetry(
                total=self.retry_max_times,
                status_forcelist=self.retry_status_codes,
                backoff_factor=2,
                allowed_methods=self.retry_methods,
                raise_on_status=False,
            )
        except TypeError:
            # Prior to urllib3 1.26, the Retry class used `method_whitelist` instead of `allowed_methods`.
            retry_strategy = _WeightedRetry(
                total=self.retry_max_times,
                status_forcelist=self.retry_status_codes,
                backoff_factor=2,
                method_whitelist=self.retry_methods,
                raise_on_status=False,
            )

        logger.debug(
            "Building session with tcp_keepalive=%s; using %s",
            self.tcp_keepalive,
            "_KeepAliveHTTPAdapter" if self.tcp_keepalive else "HTTPAdapter",
        )
        adapter_cls = _KeepAliveHTTPAdapter if self.tcp_keepalive else HTTPAdapter
        adapter = adapter_cls(
            pool_connections=self.pool_connections,
            pool_maxsize=self.pool_maxsize,
            max_retries=retry if retry is not None else retry_strategy,
        )
        session.mount("http://", adapter)
        session.mount("https://", adapter)

        if self.timeout is not None:
            # Shim session.request to apply default timeout values.
            # Via https://stackoverflow.com/a/59317604.
            session.request = functools.partial(  # type: ignore
                session.request,
                timeout=self.timeout,
            )

        return session

    @classmethod
    def get_client_mode_from_session(
        cls, session: requests.Session
    ) -> Optional[ClientMode]:
        """
        Extract the ClientMode enum from a requests Session by checking the headers.

        Args:
            session: The requests.Session object to check

        Returns:
            The corresponding ClientMode enum value if found, None otherwise
        """
        # Check if the session has the X-DataHub-Client-Mode header
        mode_str = session.headers.get("X-DataHub-Client-Mode")

        if not mode_str:
            return None

        # Try to convert the string value to enum
        try:
            # First ensure we're working with a str value
            if isinstance(mode_str, bytes):
                mode_str = mode_str.decode("utf-8")

            # Then find the matching enum value
            for mode in ClientMode:
                if mode.name == mode_str:
                    return mode

            # If we got here, no matching enum was found
            return None
        except Exception:
            # Handle any other errors
            return None

    def _get_user_agent_string(self, session: requests.Session) -> str:
        """Generate appropriate user agent string based on client mode"""
        version = nice_version_name()
        client_mode = self.client_mode if self.client_mode else _DEFAULT_CLIENT_MODE

        if "User-Agent" in session.headers:
            user_agent = session.headers["User-Agent"]
            if isinstance(user_agent, bytes):
                requests_user_agent = " " + user_agent.decode("utf-8")
            else:
                requests_user_agent = " " + user_agent
        else:
            requests_user_agent = ""

        # 1.0 refers to the user agent string version
        component = (
            self.datahub_component if self.datahub_component else DATAHUB_COMPONENT_ENV
        )
        caller = identify_caller()
        return f"DataHub-Client/1.0 ({client_mode.name.lower()}; {component}/{caller}; {version}){requests_user_agent}"


class RejectedProposalsError(OperationalError):
    """GMS left proposals out of a Rest.li request it wrote.

    emit_mcps raises it when failing on rejected proposals is switched on, after
    every chunk of the call has been sent. The datahub-rest sink also uses it to
    report a record's rejected proposals, or the proposals of a request GMS
    refused as a whole, with no trace data.
    """

    def __init__(
        self,
        message: str,
        rejected: List[RejectedProposal],
        trace_data: List[TraceData],
    ):
        super().__init__(
            message, {"message": message, "rejected": [str(r) for r in rejected]}
        )
        self.rejected = rejected
        self.trace_data = trace_data


def resolve_fail_on_rejected_proposals(configured: Optional[bool]) -> bool:
    """A client's fail_on_rejected_proposals, or the environment variable when unset."""
    if configured is not None:
        return configured
    return get_rest_emitter_fail_on_rejected_proposals()


# Start of the 400 GMS answers when it rejects every proposal of a request
# (Constants.ALL_PROPOSALS_REJECTED_MESSAGE).
_ALL_PROPOSALS_REJECTED_MESSAGE = "Every proposal was rejected"


def is_all_proposals_rejected_error(e: BaseException) -> bool:
    """Whether e is GMS refusing a request because it rejected every proposal of it."""
    return (
        isinstance(e, OperationalError)
        and e.info.get("status") == 400
        and _ALL_PROPOSALS_REJECTED_MESSAGE in str(e.info.get("message") or "")
    )


# The reason given to each proposal of a request GMS refused as a whole. The
# server's message names the errors of up to ten proposals, so it is logged once
# rather than repeated as every proposal's reason.
REFUSED_REQUEST_REASON = (
    "GMS refused the request it was sent in, because it rejected every proposal "
    "of it; the log names their errors"
)


class ProposalOutcome(IntEnum):
    """What GMS did with one proposal; a higher value is worse."""

    WRITTEN = 0
    # Its request had a rejection that names none of its proposals.
    UNCONFIRMED = 1
    # GMS left it out of a request it wrote.
    REJECTED = 2
    # GMS refused its request as a whole (a 400), so nothing of it was written.
    REFUSED = 3


@dataclass
class RestliBatchResult:
    trace_data: List[TraceData]
    # One per proposal sent, in order.
    outcomes: List[ProposalOutcome] = field(default_factory=list)
    # Proposals GMS left out of requests it wrote; one naming no proposal (urn
    # None) leaves its request's proposals unconfirmed.
    rejected: List[RejectedProposal] = field(default_factory=list)
    # Proposals of requests GMS refused as a whole; such a request has always
    # failed the call.
    refused: List[RejectedProposal] = field(default_factory=list)
    # The error of each refused request, in order.
    refused_errors: List[OperationalError] = field(default_factory=list)


def _restli_response_value(response: requests.Response) -> object:
    try:
        body = response.json()
    except ValueError:
        body = None
    value = body.get("value") if isinstance(body, dict) else None
    if not isinstance(value, str):
        # Rejected proposals are read from this value; without it none can be seen.
        logger.warning(
            "GMS answered a batch with status %s and content type %s but no "
            "response value; rejected proposals, if any, can't be reported",
            response.status_code,
            response.headers.get("Content-Type"),
        )
    return value


def _log_rejected_before_failure(rejected: List[RejectedProposal]) -> None:
    # A later chunk failed, so the call raises without returning these; don't lose them.
    if rejected:
        logger.warning(
            "GMS rejected %d proposal(s) of earlier chunks before the batch failed: %s",
            len(rejected),
            "; ".join(str(r) for r in rejected),
        )


@dataclass
class _ChunkItem:
    """A single serialized item in a batch chunk."""

    payload: str
    urn: Optional[str] = None
    aspect_name: Optional[str] = None

    @property
    def byte_size(self) -> int:
        return len(self.payload.encode())


@dataclass
class _Chunk:
    items: List[_ChunkItem] = field(default_factory=list)
    total_bytes: int = 0

    def add_item(
        self,
        payload: str,
        urn: Optional[str] = None,
        aspect_name: Optional[str] = None,
    ) -> None:
        item = _ChunkItem(payload=payload, urn=urn, aspect_name=aspect_name)
        self.items.append(item)
        self.total_bytes += item.byte_size

    @staticmethod
    def join(chunk: "_Chunk") -> str:
        return "[" + ",".join(item.payload for item in chunk.items) + "]"


def _is_search_visibility_lag(aspect_status: Mapping[str, object]) -> bool:
    """A trace status whose only problem is a search document not visible yet.

    The primary store holds the write; only the search index reports the
    "processed past the offset" error that a lagging index refresh produces.
    """
    primary = aspect_status.get("primaryStorage")
    search = aspect_status.get("searchStorage")
    if not isinstance(primary, dict) or not isinstance(search, dict):
        return False
    return (
        primary.get("writeStatus") in _TRACE_PRIMARY_WRITTEN_STATUSES
        and search.get("writeStatus") == "ERROR"
        and str(search.get("writeMessage") or "").startswith(
            TRACE_SEARCH_PROCESSED_PAST_MESSAGE
        )
    )


def _trace_write_time(trace: TraceData, now: datetime) -> Optional[datetime]:
    """When the server accepted the write, in UTC, if the trace id says so."""
    try:
        extracted = trace.extract_timestamp()
        if extracted is None:
            return None
        write_time = extracted.astimezone(timezone.utc)
    except (ValueError, OverflowError, OSError):
        return None
    if write_time < now - _TRACE_WRITE_TIME_MAX_AGE:
        return None
    return write_time


def _search_lag_deadline(
    deadlines: Dict[Tuple[str, str], datetime],
    key: Tuple[str, str],
    now: datetime,
    write_time: Optional[datetime],
    await_start: datetime,
) -> datetime:
    """When the search-visibility grace for an aspect runs out.

    Like the server, the grace counts from the write. It never runs past the grace
    from when the lag was first seen, so a server clock ahead of this one can't
    stretch it, and never starts before this client began waiting, so a server
    clock behind this one can't use it up before the first poll.
    """
    if key not in deadlines:
        start = now if write_time is None else min(now, write_time)
        start = max(start, await_start)
        deadlines[key] = start + TRACE_SEARCH_VISIBILITY_GRACE
        logger.debug(
            "search index not showing %s %s yet; waiting up to %.0fs",
            key[0],
            key[1],
            max((deadlines[key] - now).total_seconds(), 0.0),
        )
    return deadlines[key]


class ServerConfigFetchError(ConfigurationError):
    """The GMS `/config` endpoint answered with a non-200 HTTP status."""

    def __init__(self, message: str, status_code: int) -> None:
        super().__init__(message)
        self.status_code = status_code

    def __reduce__(self) -> Tuple[Type["ServerConfigFetchError"], Tuple[str, int]]:
        return (type(self), (self.args[0], self.status_code))


class DataHubRestEmitter(Closeable, Emitter):
    _gms_server: str
    _token: Optional[str]
    _session: requests.Session
    _openapi_ingestion: Optional[bool]
    _server_config: Optional[RestServiceConfig]

    def __init__(
        self,
        gms_server: str,
        token: Optional[str] = None,
        auth: Optional["requests.auth.AuthBase"] = None,
        timeout_sec: Optional[float] = None,
        connect_timeout_sec: Optional[float] = None,
        read_timeout_sec: Optional[float] = None,
        retry_status_codes: Optional[List[int]] = None,
        retry_methods: Optional[List[str]] = None,
        retry_max_times: Optional[int] = None,
        pool_connections: Optional[int] = None,
        pool_maxsize: Optional[int] = None,
        extra_headers: Optional[Dict[str, str]] = None,
        ca_certificate_path: Optional[str] = None,
        client_certificate_path: Optional[str] = None,
        client_key_path: Optional[str] = None,
        disable_ssl_verification: bool = False,
        openapi_ingestion: Optional[bool] = None,
        respect_mcp_sync_marker: Optional[bool] = None,
        client_mode: Optional[ClientMode] = None,
        datahub_component: Optional[str] = None,
        server_config_refresh_interval: Optional[int] = None,
        tcp_keepalive: Optional[bool] = None,
        default_emit_mode: Optional[EmitMode] = None,
        resolve_env_auth: bool = True,
        fail_on_rejected_proposals: Optional[bool] = None,
    ):
        if not gms_server:
            raise ConfigurationError("gms server is required")
        # Truthiness, not `is not None`: an empty-string token (a blank password
        # from a URI/env-defined Airflow connection) is not a credential and must
        # not suppress env-OAuth resolution. Matches the `elif token:` check below.
        caller_supplied_creds = bool(token) or auth is not None
        if gms_server == "__from_env__":
            # The sentinel resolves the server (and, when the caller gave no
            # credentials, the token) from the environment. The server always
            # resolves here so an explicit-credential caller does not leave the
            # sentinel string to reach fixup_gms_url.
            gms_server, env_token = config_utils.require_config_from_env()
            if not caller_supplied_creds:
                token = env_token  # may be overridden by env OAuth below
        # Env OAuth for a credential-free client of the env-configured GMS.
        # It wins over DATAHUB_SYSTEM_CLIENT_* below, as in load_client_config.
        if not caller_supplied_creds and resolve_env_auth:
            env_auth_config = resolve_env_auth_config(gms_server)
            if env_auth_config is not None:
                auth = TokenProviderAuth(build_token_provider(env_auth_config))
                token = None

        self._gms_server = fixup_gms_url(gms_server)
        self._token = token
        # Per-instance default emit mode. Falls back to the global default
        # (env-driven _DEFAULT_EMIT_MODE) when not set, so SDK behavior is
        # unchanged unless a caller (e.g. a high-volume plugin) opts in.
        self._default_emit_mode = default_emit_mode or _DEFAULT_EMIT_MODE
        self._session = requests.Session()
        self._openapi_ingestion = (
            openapi_ingestion  # Re-evaluated after test connection
        )
        # Marker-aware sync routing: enabled only when set explicitly via config
        # or constructor, never implicit. When enabled, a batch is upgraded to
        # synchronous if any of its MCPs carries an emit-mode marker requesting
        # sync (emitModeMarker=sync) in its system metadata; otherwise the
        # configured emit_mode is honored unchanged. This only ever forces more
        # synchronicity, never less. The marker is read, not produced, here: a
        # producer must populate the emitModeMarker system-metadata property on
        # the MCPs that must remain synchronous (e.g. via a custom aspect
        # mutator/validator, or an upstream processing step).
        self.respect_mcp_sync_marker = respect_mcp_sync_marker is True
        # GMS can write a Rest.li batch without the proposals it rejects (for example
        # an invalid urn) and name them in the response. Warn by default for now;
        # DATAHUB_REST_EMITTER_FAIL_ON_REJECTED_PROPOSALS=true raises instead.
        self._fail_on_rejected_proposals = resolve_fail_on_rejected_proposals(
            fail_on_rejected_proposals
        )
        self._server_config_refresh_interval = server_config_refresh_interval
        self._server_config: Optional[RestServiceConfig] = None
        self._config_fetch_time: Optional[float] = None

        headers = {
            "X-RestLi-Protocol-Version": "2.0.0",
            "Content-Type": "application/json",
        }
        if auth is not None:
            # An AuthBase sets Authorization fresh per request; do not bake a header.
            pass
        elif token:
            headers["Authorization"] = f"Bearer {token}"
        else:
            # HACK: When no token is provided but system auth env variables are set, we use them.
            # Ideally this should simply get passed in as config, instead of being sneakily injected
            # in as part of this constructor.
            # It works because everything goes through here. The DatahubGraph inherits from the
            # rest emitter, and the rest sink uses the rest emitter under the hood.
            #
            # The system credentials belong to the env-configured GMS, so they are only sent
            # there. A server that comes from a recipe or other config and points anywhere else
            # gets no credentials, the same rule the rest sink applies to env OAuth.
            system_auth = config_utils.get_system_auth()
            if system_auth is not None:
                env_url = config_utils.get_url_from_env()
                if env_url is not None and is_same_gms_origin(
                    env_url, self._gms_server
                ):
                    headers["Authorization"] = system_auth
                elif self._gms_server not in _SYSTEM_AUTH_SKIPPED_SERVERS:
                    _SYSTEM_AUTH_SKIPPED_SERVERS.add(self._gms_server)
                    logger.warning(
                        "Not sending DATAHUB_SYSTEM_CLIENT_ID/DATAHUB_SYSTEM_CLIENT_SECRET "
                        "credentials to %s: it does not match the env-configured server %s. "
                        "Set DATAHUB_GMS_URL to this server, or configure a token for it.",
                        self._gms_server,
                        env_url,
                    )

        timeout: float | tuple[float, float]
        if connect_timeout_sec is not None or read_timeout_sec is not None:
            timeout = (
                connect_timeout_sec or timeout_sec or _DEFAULT_TIMEOUT_SEC,
                read_timeout_sec or timeout_sec or _DEFAULT_TIMEOUT_SEC,
            )
            if (
                timeout[0] < _TIMEOUT_LOWER_BOUND_SEC
                or timeout[1] < _TIMEOUT_LOWER_BOUND_SEC
            ):
                logger.warning(
                    f"Setting timeout values lower than {_TIMEOUT_LOWER_BOUND_SEC} second is not recommended. Your configuration is (connect_timeout, read_timeout) = {timeout} seconds"
                )
        else:
            timeout = get_or_else(timeout_sec, _DEFAULT_TIMEOUT_SEC)
            if timeout < _TIMEOUT_LOWER_BOUND_SEC:
                logger.warning(
                    f"Setting timeout values lower than {_TIMEOUT_LOWER_BOUND_SEC} second is not recommended. Your configuration is timeout = {timeout} seconds"
                )

        self._session_config = RequestsSessionConfig(
            timeout=timeout,
            retry_status_codes=get_or_else(
                retry_status_codes, _DEFAULT_RETRY_STATUS_CODES
            ),
            retry_methods=get_or_else(retry_methods, _DEFAULT_RETRY_METHODS),
            retry_max_times=get_or_else(retry_max_times, _DEFAULT_RETRY_MAX_TIMES),
            pool_connections=get_or_else(pool_connections, _DEFAULT_POOL_CONNECTIONS),
            pool_maxsize=get_or_else(pool_maxsize, _DEFAULT_POOL_MAXSIZE),
            extra_headers={**headers, **(extra_headers or {})},
            ca_certificate_path=ca_certificate_path,
            client_certificate_path=client_certificate_path,
            client_key_path=client_key_path,
            disable_ssl_verification=disable_ssl_verification,
            client_mode=client_mode,
            datahub_component=datahub_component,
            tcp_keepalive=get_or_else(tcp_keepalive, _DEFAULT_TCP_KEEPALIVE),
        )

        self._session = self._session_config.build_session()
        if auth is not None:
            self._session.auth = auth

    @property
    def session(self) -> requests.Session:
        """The authenticated requests session used by this client.

        Custom REST calls (e.g. polling an endpoint the SDK does not wrap) must
        go through this session so per-request authentication applies — an OAuth
        token provider lives in ``session.auth`` and is bypassed by requests
        built from copied headers.
        """
        return self._session

    def create_session(self, *, retry: Optional[Retry] = None) -> requests.Session:
        """Create an owned transport with this client's settings and live auth hook."""
        session = self._session_config.build_session(retry=retry)
        session.headers.update(self.session.headers)
        session.auth = self.session.auth
        return session

    @property
    def server_config(self) -> RestServiceConfig:
        return self.fetch_server_config()

    # TODO: This should move to DataHubGraph once it no longer inherits from DataHubRestEmitter
    def fetch_server_config(self) -> RestServiceConfig:
        """
        Fetch configuration from the server if not already loaded.

        Returns:
            The configuration dictionary

        Raises:
            ConfigurationError: If there's an error fetching or validating the configuration
            ServerConfigFetchError: If the server answers with a non-200 status
        """

        if self._server_config is None or (
            self._server_config_refresh_interval is not None
            and self._config_fetch_time is not None
            and (time.time() - self._config_fetch_time)
            > self._server_config_refresh_interval
        ):
            if self._session is None or self._gms_server is None:
                raise ConfigurationError(
                    "Session and URL are required to load configuration"
                )

            url = f"{self._gms_server}/config"
            response = self._session.get(url)

            if response.status_code == 200:
                raw_config = response.json()

                # Validate that we're connected to the correct service
                if not raw_config.get("noCode") == "true":
                    raise ConfigurationError(
                        "You seem to have connected to the frontend service instead of the GMS endpoint. "
                        "The rest emitter should connect to DataHub GMS (usually <datahub-gms-host>:8080) or Frontend GMS API (usually <frontend>:9002/api/gms). "
                        "For Acryl users, the endpoint should be https://<name>.acryl.io/gms"
                    )

                self._server_config = RestServiceConfig(raw_config=raw_config)
                self._config_fetch_time = time.time()
                self._post_fetch_server_config()

            else:
                logger.debug(
                    f"Unable to connect to {url} with status_code: {response.status_code}. Response: {response.text}"
                )

                if response.status_code == 401:
                    message = f"Unable to connect to {url} - got an authentication error: {response.text}."
                else:
                    message = f"Unable to connect to {url} with status_code: {response.status_code}."

                message += "\nPlease check your configuration and make sure you are talking to the DataHub GMS (usually <datahub-gms-host>:8080) or Frontend GMS API (usually <frontend>:9002/api/gms)."
                raise ServerConfigFetchError(message, response.status_code)

        return self._server_config

    def _post_fetch_server_config(self) -> None:
        assert self._server_config is not None
        # Determine OpenAPI mode
        if self._openapi_ingestion is None:
            # No constructor parameter
            if (
                not get_rest_emitter_default_endpoint()
                # MCP servers are SDK clients that report a distinct mode for usage
                # attribution, so they get the same OpenAPI default.
                and self._session_config.client_mode in (ClientMode.SDK, ClientMode.MCP)
                and self._server_config.supports_feature(ServiceFeature.OPEN_API_SDK)
            ):
                # Enable if SDK client and no environment variable specified
                self._openapi_ingestion = True
            else:
                # The system env is specifying the value
                self._openapi_ingestion = (
                    DEFAULT_REST_EMITTER_ENDPOINT == RestSinkEndpoint.OPENAPI
                )

    def test_connection(self) -> None:
        self.fetch_server_config()
        logger.debug(
            f"Using {'OpenAPI' if self._openapi_ingestion else 'Restli'} for ingestion."
        )
        logger.debug(
            f"{EmitMode.ASYNC_WAIT} {'IS' if self._should_trace(emit_mode=EmitMode.ASYNC_WAIT, warn=False) else 'IS NOT'} supported."
        )

    def get_server_config(self) -> dict:
        return self.server_config.raw_config

    def invalidate_config_cache(self) -> None:
        """Manually invalidate the configuration cache."""
        if (
            self._server_config is not None
            and self._server_config_refresh_interval is not None
        ):
            # Set fetch time to beyond TTL in the past to force refresh on next access
            self._config_fetch_time = (
                time.time() - self._server_config_refresh_interval - 1
            )

    def to_graph(self) -> "DataHubGraph":
        from datahub.ingestion.graph.client import DataHubGraph

        return DataHubGraph.from_emitter(self)

    def _is_batch_async(
        self,
        mcps: Sequence[Union[MetadataChangeProposal, MetadataChangeProposalWrapper]],
        emit_mode: EmitMode,
    ) -> bool:
        """
        Resolve the async flag actually sent on the wire. The default is exactly
        emit_mode.is_async — the historical wire format, unchanged. The one
        exception: when the client has opted in to marker-aware sync routing and
        any MCP in this batch carries an emit-mode marker requesting sync, the
        whole batch is upgraded to synchronous. This only ever forces more
        synchronicity, never less, so it is safe regardless of the configured
        emit_mode.
        """
        if self.respect_mcp_sync_marker and any(
            has_sync_emit_marker(mcp) for mcp in mcps
        ):
            return False
        return emit_mode.is_async

    def _to_openapi_request(
        self,
        mcp: Union[MetadataChangeProposal, MetadataChangeProposalWrapper],
        emit_mode: EmitMode,
        async_flag: Optional[bool] = None,
    ) -> Optional[OpenApiRequest]:
        """
        Convert a MetadataChangeProposal to an OpenAPI request format.

        Args:
            mcp: The metadata change proposal
            emit_mode: Client emit mode

        Returns:
            An OpenApiRequest object or None if the MCP doesn't have required fields
        """
        return OpenApiRequest.from_mcp(
            mcp=mcp,
            gms_server=self._gms_server,
            async_flag=async_flag if async_flag is not None else emit_mode.is_async,
            search_sync_flag=emit_mode == EmitMode.SYNC_WAIT,
        )

    def emit(
        self,
        item: Union[
            MetadataChangeEvent,
            MetadataChangeProposal,
            MetadataChangeProposalWrapper,
            UsageAggregation,
        ],
        callback: Optional[Callable[[Exception, str], None]] = None,
        emit_mode: Optional[EmitMode] = None,
    ) -> None:
        if emit_mode is None:
            emit_mode = self._default_emit_mode
        try:
            if isinstance(item, UsageAggregation):
                self.emit_usage(item)
            elif isinstance(
                item, (MetadataChangeProposal, MetadataChangeProposalWrapper)
            ):
                self.emit_mcp(item, emit_mode=emit_mode)
            else:
                warnings.warn(
                    MCE_DEPRECATION_MESSAGE,
                    DataHubDeprecationWarning,
                    stacklevel=find_stack_level(),
                )
                self._emit_mce(item, emit_mode)
        except Exception as e:
            if callback:
                callback(e, str(e))
            raise
        else:
            if callback:
                callback(None, "success")  # type: ignore

    @deprecated(MCE_DEPRECATION_MESSAGE, category=DataHubDeprecationWarning)
    def emit_mce(self, mce: MetadataChangeEvent) -> None:
        """Emit an MCE as one MCP per aspect, with the default emit mode."""
        self._emit_mce(mce, self._default_emit_mode)

    def _emit_mce(self, mce: MetadataChangeEvent, emit_mode: EmitMode) -> None:
        """Sends the MCE's aspects in one batch, which GMS stamps as one change unless an oversized MCE is split across requests."""
        warn_mce_deprecated()
        mcps = list(mcps_from_mce(mce))
        if not mcps:
            logger.warning(f"MCE for {mce.proposedSnapshot.urn} produced zero MCPs")
            return
        self.emit_mcps(mcps, emit_mode=emit_mode)

    @overload
    @deprecated("Use emit_mode instead of async_flag")
    def emit_mcp(
        self,
        mcp: Union[MetadataChangeProposal, MetadataChangeProposalWrapper],
        *,
        async_flag: Optional[bool] = None,
    ) -> Optional[TraceData]: ...

    @overload
    def emit_mcp(
        self,
        mcp: Union[MetadataChangeProposal, MetadataChangeProposalWrapper],
        *,
        emit_mode: Optional[EmitMode] = None,
        wait_timeout: Optional[timedelta] = timedelta(seconds=3600),
    ) -> Optional[TraceData]: ...

    def emit_mcp(
        self,
        mcp: Union[MetadataChangeProposal, MetadataChangeProposalWrapper],
        async_flag: Optional[bool] = None,
        emit_mode: Optional[EmitMode] = None,
        wait_timeout: Optional[timedelta] = timedelta(seconds=3600),
    ) -> Optional[TraceData]:
        if async_flag is True:
            emit_mode = EmitMode.ASYNC
        elif async_flag is False:
            # Deprecated async_flag takes precedence over the default emit mode, so an
            # explicit async_flag=False still forces sync even when the emitter's
            # default is ASYNC (e.g. plugin emitters).
            emit_mode = EmitMode.SYNC_PRIMARY
        elif emit_mode is None:
            emit_mode = self._default_emit_mode

        validate_emitted_mcp(mcp)
        ensure_has_system_metadata(mcp)
        effective_async = self._is_batch_async([mcp], emit_mode)

        trace_data: Optional[TraceData] = None
        response: Optional[requests.Response] = None

        if self._openapi_ingestion:
            request = self._to_openapi_request(mcp, emit_mode, effective_async)
            if request:
                response = self._emit_generic(
                    request.url, payload=request.payload, method=request.method
                )
                trace_data = (
                    extract_trace_data(
                        response, warn_on_missing=self._should_trace(emit_mode)
                    )
                    if response
                    else None
                )

        else:
            if mcp.changeType == ChangeTypeClass.DELETE:
                if mcp.aspectName not in KEY_ASPECT_NAMES:
                    raise OperationalError(
                        f"Delete not supported for non key aspect: {mcp.aspectName} for urn: "
                        f"{mcp.entityUrn}"
                    )

                url = f"{self._gms_server}/entities?action=delete"
                payload_dict = {
                    "urn": mcp.entityUrn,
                }
            else:
                url = f"{self._gms_server}/aspects?action=ingestProposal"

                mcp_obj = preserve_unicode_escapes(pre_json_transform(mcp.to_obj()))
                payload_dict = {
                    "proposal": mcp_obj,
                    "async": "true" if effective_async else "false",
                }

            payload = json.dumps(payload_dict)

            response = self._emit_generic(url, payload)
            trace_data = (
                extract_trace_data_from_mcps(
                    response, [mcp], warn_on_missing=self._should_trace(emit_mode)
                )
                if response
                else None
            )

        if response is not None:
            logger.debug(
                "Sent MCP successfully urn=%s aspect=%s status=%d trace_id=%s",
                mcp.entityUrn,
                mcp.aspectName,
                response.status_code,
                trace_data.trace_id if trace_data else None,
            )

        if trace_data:
            if _DATAHUB_EMITTER_TRACE:
                try:
                    logger.info(
                        f"MCP trace_id={trace_data.trace_id} "
                        f"timestamp={trace_data.extract_timestamp()} "
                        f"urn={mcp.entityUrn} aspect={mcp.aspectName}"
                    )
                except Exception as e:
                    logger.debug(f"Failed to log trace data: {e}")
            if self._should_trace(emit_mode):
                self._await_status(
                    [trace_data],
                    wait_timeout,
                )

        return trace_data

    def emit_mcps(
        self,
        mcps: Sequence[Union[MetadataChangeProposal, MetadataChangeProposalWrapper]],
        emit_mode: Optional[EmitMode] = None,
        wait_timeout: Optional[timedelta] = timedelta(seconds=3600),
    ) -> List[TraceData]:
        if emit_mode is None:
            emit_mode = self._default_emit_mode
        if _DATAHUB_EMITTER_TRACE:
            logger.debug(f"Attempting to emit MCP batch of size {len(mcps)}")

        result = self._emit_mcps_with_rejections(mcps, emit_mode, wait_timeout)
        if result.refused_errors:
            # A request GMS refused as a whole has always failed the call, whatever
            # the setting. Raise its error either way, so callers handle one type,
            # with the other requests' rejections attached.
            error = result.refused_errors[0]
            if result.rejected:
                _log_rejected_before_failure(result.rejected)
                error.info["rejected"] = [str(r) for r in result.rejected]
            raise error
        if result.rejected:
            message = (
                f"GMS rejected {len(result.rejected)} proposal(s) and wrote the rest "
                f"of their requests: {'; '.join(str(r) for r in result.rejected)}"
            )
            if self._fail_on_rejected_proposals:
                raise RejectedProposalsError(
                    message, result.rejected, result.trace_data
                )
            logger.warning(
                "%s. Pass fail_on_rejected_proposals=True or set "
                "DATAHUB_REST_EMITTER_FAIL_ON_REJECTED_PROPOSALS=true to raise an "
                "error instead.",
                message,
            )
        return result.trace_data

    def _emit_mcps_with_rejections(
        self,
        mcps: Sequence[Union[MetadataChangeProposal, MetadataChangeProposalWrapper]],
        emit_mode: Optional[EmitMode] = None,
        wait_timeout: Optional[timedelta] = timedelta(seconds=3600),
    ) -> RestliBatchResult:
        """emit_mcps without its rejected-proposal policy: return what GMS did with
        each proposal, and the proposals it rejected or refused.

        For callers that report rejections per proposal (the datahub-rest sink).
        OpenAPI rejects a batch with an invalid proposal as a whole, so it raises.
        """
        if emit_mode is None:
            emit_mode = self._default_emit_mode
        for mcp in mcps:
            validate_emitted_mcp(mcp)
            ensure_has_system_metadata(mcp)
        if self._openapi_ingestion:
            return RestliBatchResult(
                trace_data=self._emit_openapi_mcps(mcps, emit_mode, wait_timeout),
                outcomes=[ProposalOutcome.WRITTEN] * len(mcps),
            )
        return self._emit_restli_mcps(mcps, emit_mode)

    def _emit_openapi_mcps(
        self,
        mcps: Sequence[Union[MetadataChangeProposal, MetadataChangeProposalWrapper]],
        emit_mode: EmitMode,
        wait_timeout: Optional[timedelta] = timedelta(seconds=3600),
    ) -> List[TraceData]:
        """
        1. Grouping MCPs by their HTTP method and entity URL and HTTP method
        2. Breaking down large batches into smaller chunks based on both:
         * Total byte size (INGEST_MAX_PAYLOAD_BYTES)
         * Maximum number of items (BATCH_INGEST_MAX_PAYLOAD_LENGTH)

        The Chunk class encapsulates both the items and their byte size tracking
        Serializing the items only once with json.dumps(request.payload) and reusing that
        The chunking logic handles edge cases (always accepting at least one item per chunk)
        The joining logic is efficient with a simple string concatenation

        :param mcps: metadata change proposals to transmit
        :param emit_mode: the mode to emit the MCPs
        :param wait_timeout: timeout for blocking queue
        :return: list of TraceData objects for each request
        """
        # A single sync-marked MCP upgrades the whole batch to sync, so resolve
        # the async flag once across all MCPs rather than per-request.
        batch_async = self._is_batch_async(mcps, emit_mode)

        # Convert (and validate) the whole batch before sending anything, so
        # an invalid proposal rejects the batch with nothing written.
        requests: List[Tuple[OpenApiRequest, Optional[str], Optional[str]]] = []
        for mcp in mcps:
            request = self._to_openapi_request(mcp, emit_mode, batch_async)
            if request:
                requests.append((request, mcp.entityUrn, mcp.aspectName))

        trace_data: List[TraceData] = []

        def flush_batches(
            batches: Dict[Tuple[str, str], List[_Chunk]],
        ) -> None:
            # Chunks are grouped by (method, url), so track a global
            # index/total to keep chunk=i/total truthful across all groups.
            total_chunks = sum(len(group) for group in batches.values())
            chunk_index = 0
            for (method, url), chunks in batches.items():
                for chunk in chunks:
                    chunk_index += 1
                    response = self._emit_generic(
                        url, payload=_Chunk.join(chunk), method=method
                    )
                    data = (
                        extract_trace_data(
                            response, warn_on_missing=self._should_trace(emit_mode)
                        )
                        if response
                        else None
                    )
                    logger.debug(
                        "Sent MCP batch chunk=%d/%d method=%s items=%d status=%d trace_id=%s urns=%s",
                        chunk_index,
                        total_chunks,
                        method,
                        len(chunk.items),
                        response.status_code,
                        data.trace_id if data else None,
                        [(item.urn, item.aspect_name) for item in chunk.items],
                    )
                    if data is not None:
                        if _DATAHUB_EMITTER_TRACE:
                            try:
                                logger.info(
                                    f"MCP batch trace_id={data.trace_id} "
                                    f"timestamp={data.extract_timestamp()} "
                                    f"urns={list(data.data.keys())}"
                                )
                            except Exception as e:
                                logger.debug(f"Failed to log trace data: {e}")
                        trace_data.append(data)

        # Group by entity URL and HTTP method. DELETE requests have no
        # payload item to chunk and are emitted individually; flush the
        # accumulated chunks first so a delete is never reordered after
        # upserts that followed it in the batch (e.g. delete-then-recreate).
        batches: Dict[Tuple[str, str], List[_Chunk]] = defaultdict(
            lambda: [_Chunk()]
        )  # Initialize with one empty Chunk
        for request, entity_urn, aspect_name in requests:
            if request.method == "delete":
                flush_batches(batches)
                batches = defaultdict(lambda: [_Chunk()])
                response = self._emit_generic(
                    request.url, payload=request.payload, method=request.method
                )
                data = (
                    extract_trace_data(
                        response, warn_on_missing=self._should_trace(emit_mode)
                    )
                    if response
                    else None
                )
                logger.debug(
                    "Sent MCP delete url=%s status=%d trace_id=%s urn=%s",
                    request.url,
                    response.status_code,
                    data.trace_id if data else None,
                    entity_urn,
                )
                if data is not None:
                    trace_data.append(data)
                continue

            # Create a composite key with both method and URL
            key = (request.method, request.url)
            current_chunk = batches[key][-1]  # Get the last chunk

            # Only serialize once - we're serializing a single payload item
            serialized_item = json.dumps(request.payload[0])
            item_bytes = len(serialized_item.encode())

            # If adding this item would exceed max_bytes, create a new chunk
            # Unless the chunk is empty (always add at least one item)
            if current_chunk.items and (
                current_chunk.total_bytes + item_bytes > INGEST_MAX_PAYLOAD_BYTES
                or len(current_chunk.items) >= BATCH_INGEST_MAX_PAYLOAD_LENGTH
            ):
                new_chunk = _Chunk()
                batches[key].append(new_chunk)
                current_chunk = new_chunk

            current_chunk.add_item(serialized_item, entity_urn, aspect_name)

        flush_batches(batches)

        if trace_data and self._should_trace(emit_mode):
            self._await_status(trace_data, wait_timeout)

        return trace_data

    def _emit_restli_mcps(
        self,
        mcps: Sequence[Union[MetadataChangeProposal, MetadataChangeProposalWrapper]],
        emit_mode: EmitMode,
    ) -> RestliBatchResult:
        """Send mcps to ingestProposalBatch and collect what GMS rejected.

        Unlike emit_mcps this raises nothing for rejected proposals, so callers that
        report them per proposal (the datahub-rest sink) apply their own policy. A
        chunk GMS refuses as a whole has its proposals listed as refused, and the
        later chunks are still sent.
        """
        url = f"{self._gms_server}/aspects?action=ingestProposalBatch"

        if len(mcps) == 0:
            return RestliBatchResult(trace_data=[])

        # As a safety mechanism, we need to make sure we don't exceed the max payload size for GMS.
        # If we will exceed the limit, we need to break it up into chunks.
        # Track both the serialized objects and original MCPs for each chunk.
        chunks: List[
            Tuple[
                List[Any],
                List[Union[MetadataChangeProposal, MetadataChangeProposalWrapper]],
            ]
        ] = [([], [])]
        current_chunk_size = 0

        for mcp in mcps:
            mcp_obj = pre_json_transform(mcp.to_obj())
            mcp_identifier = f"{mcp_obj.get('entityUrn')}-{mcp_obj.get('aspectName')}"
            mcp_obj_size = len(json.dumps(mcp_obj))
            if _DATAHUB_EMITTER_TRACE:
                logger.debug(
                    f"Iterating through object ({mcp_identifier}) with size {mcp_obj_size}"
                )
            if mcp_obj_size > INGEST_MAX_PAYLOAD_BYTES:
                logger.warning(
                    f"MCP object {mcp_identifier} has size {mcp_obj_size} that exceeds the max payload size of {INGEST_MAX_PAYLOAD_BYTES}, "
                    "so this metadata will likely fail to be emitted."
                )

            if (
                mcp_obj_size + current_chunk_size > INGEST_MAX_PAYLOAD_BYTES
                or len(chunks[-1][0]) >= BATCH_INGEST_MAX_PAYLOAD_LENGTH
            ):
                if _DATAHUB_EMITTER_TRACE:
                    logger.debug("Decided to create new chunk")
                chunks.append(([], []))
                current_chunk_size = 0
            chunks[-1][0].append(mcp_obj)
            chunks[-1][1].append(mcp)
            current_chunk_size += mcp_obj_size

        if len(chunks) > 1 or _DATAHUB_EMITTER_TRACE:
            logger.debug(
                f"Decided to send {len(mcps)} MCP batch in {len(chunks)} chunks"
            )

        result = RestliBatchResult(trace_data=[])
        for chunk_index, (mcp_obj_chunk, mcp_chunk) in enumerate(chunks, start=1):
            # Chunks hold consecutive mcps, so this chunk's outcomes are appended next.
            outcomes = [ProposalOutcome.WRITTEN] * len(mcp_chunk)
            # TODO: We're calling json.dumps on each MCP object twice, once to estimate
            # the size when chunking, and again for the actual request.
            payload_dict: dict = {
                "proposals": mcp_obj_chunk,
                "async": "true"
                if self._is_batch_async(mcp_chunk, emit_mode)
                else "false",
            }

            payload = json.dumps(payload_dict)
            try:
                response = self._emit_generic(url, payload)
            except OperationalError as e:
                if not is_all_proposals_rejected_error(e):
                    _log_rejected_before_failure(result.rejected)
                    raise
                logger.warning(
                    "GMS refused a request of %d proposal(s): %s",
                    len(mcp_chunk),
                    e.info.get("message"),
                )
                result.refused_errors.append(e)
                result.outcomes.extend([ProposalOutcome.REFUSED] * len(mcp_chunk))
                result.refused.extend(
                    RejectedProposal(
                        urn=mcp.entityUrn,
                        aspect_name=mcp.aspectName,
                        reason=REFUSED_REQUEST_REASON,
                    )
                    if mcp.entityUrn is not None and mcp.aspectName is not None
                    # A proposal sent without a urn, identified by its key aspect.
                    else RejectedProposal(
                        urn=None, aspect_name=None, reason=REFUSED_REQUEST_REASON
                    )
                    for mcp in mcp_chunk
                )
                continue
            except Exception:
                _log_rejected_before_failure(result.rejected)
                raise
            data = (
                extract_trace_data_from_mcps(
                    response, mcp_chunk, warn_on_missing=self._should_trace(emit_mode)
                )
                if response
                else None
            )
            logger.debug(
                "Sent MCP batch chunk=%d/%d items=%d status=%d trace_id=%s urns=%s",
                chunk_index,
                len(chunks),
                len(mcp_chunk),
                response.status_code,
                data.trace_id if data else None,
                [(mcp.entityUrn, mcp.aspectName) for mcp in mcp_chunk],
            )
            if data is not None:
                result.trace_data.append(data)
            for r in parse_rejected_proposals(_restli_response_value(response)):
                named = [
                    i
                    for i, mcp in enumerate(mcp_chunk)
                    if r.urn is not None
                    and (mcp.entityUrn, mcp.aspectName) == (r.urn, r.aspect_name)
                ]
                if not named:
                    # Names no proposal this request sent (say, a urn GMS spells
                    # differently), so it could be any of them.
                    r = RejectedProposal(urn=None, aspect_name=None, reason=str(r))
                    named = list(range(len(mcp_chunk)))
                    outcome = ProposalOutcome.UNCONFIRMED
                else:
                    # Two proposals with the same urn and aspect both match.
                    outcome = ProposalOutcome.REJECTED
                for i in named:
                    outcomes[i] = max(outcomes[i], outcome)
                result.rejected.append(r)
            result.outcomes.extend(outcomes)

        return result

    @deprecated("Use emit with a datasetUsageStatistics aspect instead")
    def emit_usage(self, usageStats: UsageAggregation) -> None:
        url = f"{self._gms_server}/usageStats?action=batchIngest"

        raw_usage_obj = usageStats.to_obj()
        usage_obj = pre_json_transform(raw_usage_obj)

        snapshot = {"buckets": [usage_obj]}
        payload = json.dumps(snapshot)
        response = self._emit_generic(url, payload)
        logger.debug(
            "Sent usage stats successfully resource=%s bucket=%s status=%d",
            usageStats.resource,
            usageStats.bucket,
            response.status_code,
        )

    def _emit_generic(
        self, url: str, payload: Union[str, Any], method: str = "POST"
    ) -> requests.Response:
        if not isinstance(payload, str):
            payload = json.dumps(payload)

        payload_size = len(payload)
        if payload_size > INGEST_MAX_PAYLOAD_BYTES:
            # since we know total payload size here, we could simply avoid sending such payload at all and report a warning, with current approach we are going to cause whole ingestion to fail
            logger.warning(
                f"Apparent payload size exceeded {INGEST_MAX_PAYLOAD_BYTES}, might fail with an exception due to the size"
            )
        if _DATAHUB_EMITTER_TRACE:
            logger.debug(
                "Attempting to emit aspect (size: %s) to DataHub GMS; using curl equivalent to:\n%s",
                payload_size,
                make_curl_command(self._session, method, url, payload),
            )
        try:
            method_func = getattr(self._session, method.lower())
            response = method_func(url, data=payload) if payload else method_func(url)
            response.raise_for_status()
            return response
        except HTTPError as e:
            # When tracing is on the curl equivalent was already logged before the
            # request, so only log it here to avoid emitting it twice on failure.
            if not _DATAHUB_EMITTER_TRACE:
                logger.debug(
                    "Failed to emit to DataHub GMS (status=%s, payload_size=%d bytes); curl equivalent:\n%s",
                    response.status_code,
                    payload_size,
                    make_curl_command(self._session, method, url, payload),
                )
            try:
                info: Dict = response.json()

                if info.get("stackTrace"):
                    logger.debug(
                        "Full stack trace from DataHub:\n%s", info.get("stackTrace")
                    )
                    info.pop("stackTrace", None)

                # Callers classify failures by status (a failed If-Version-Match precondition
                # is a 412 the caller can retry, not a rejected write). The restli error body
                # carries it; the OpenAPI one does not, so fill it in from the response.
                info.setdefault("status", response.status_code)

                hint = ""
                if "unrecognized field found but not allowed" in (
                    info.get("message") or ""
                ):
                    hint = ", likely because the server version is too old relative to the client"

                raise OperationalError(
                    f"Unable to emit metadata to DataHub GMS{hint}: {info.get('message')}",
                    info,
                ) from e
            except JSONDecodeError:
                # If we can't parse the JSON, just raise the original error.
                raise OperationalError(
                    "Unable to emit metadata to DataHub GMS", {"message": str(e)}
                ) from e
        except RequestException as e:
            if not _DATAHUB_EMITTER_TRACE:
                logger.debug(
                    "Failed to emit to DataHub GMS (no response received, payload_size=%d bytes); curl equivalent:\n%s",
                    payload_size,
                    make_curl_command(self._session, method, url, payload),
                )
            raise OperationalError(
                "Unable to emit metadata to DataHub GMS", {"message": str(e)}
            ) from e

    def _await_status(
        self,
        trace_data: List[TraceData],
        wait_timeout: Optional[timedelta] = timedelta(seconds=3600),
    ) -> None:
        """Verify the status of asynchronous write operations.
        Args:
            trace_data: List of trace data to verify
            trace_timeout: Maximum time to wait for verification.
        Raises:
            TraceTimeoutError: If verification fails or times out
            TraceValidationError: Expected write was not completed successfully
        """
        if wait_timeout is None:
            raise ValueError("wait_timeout cannot be None")

        try:
            if not trace_data:
                logger.debug("No trace data to verify")
                return

            start_time = datetime.now(timezone.utc)

            for trace in trace_data:
                logger.debug(
                    "awaiting async write trace_id=%s urns=%d",
                    trace.trace_id,
                    len(trace.data),
                )
                current_backoff = TRACE_INITIAL_BACKOFF
                # (urn, aspect) -> when its search-visibility grace runs out
                search_lag_deadlines: Dict[Tuple[str, str], datetime] = {}
                write_time = _trace_write_time(trace, datetime.now(timezone.utc))

                trace_wait_limit: Optional[timedelta] = None
                trace_started = datetime.now(timezone.utc)
                if trace.extract_timestamp() is None:
                    trace_wait_limit = min(wait_timeout, TRACE_UNTIMESTAMPED_MAX_WAIT)
                    logger.warning(
                        "Trace ID %s has no DataHub timestamp, so DataHub cannot report "
                        "failures for this write. Waiting at most %g seconds for it.",
                        trace.trace_id,
                        trace_wait_limit.total_seconds(),
                    )

                while trace.data:
                    if datetime.now(timezone.utc) - start_time > wait_timeout:
                        raise TraceTimeoutError(
                            f"Timeout waiting for async write completion after {wait_timeout.total_seconds()} seconds"
                        )
                    if (
                        trace_wait_limit is not None
                        and datetime.now(timezone.utc) - trace_started
                        > trace_wait_limit
                    ):
                        raise TraceTimeoutError(
                            f"Timeout waiting for async write {trace.trace_id} after "
                            f"{trace_wait_limit.total_seconds()} seconds: its trace ID has no "
                            "DataHub timestamp, so a failed write cannot be told from a pending one"
                        )

                    base_url = f"{self._gms_server}/openapi/v1/trace/write"
                    url = f"{base_url}/{trace.trace_id}?onlyIncludeErrors=false&detailed=true"

                    response = self._emit_generic(url, payload=trace.data)
                    json_data = response.json()

                    lagging_deadlines: List[datetime] = []
                    for urn, aspects in json_data.items():
                        for aspect_name, aspect_status in aspects.items():
                            lag_note = ""
                            if not aspect_status[
                                "success"
                            ] and _is_search_visibility_lag(aspect_status):
                                now = datetime.now(timezone.utc)
                                deadline = _search_lag_deadline(
                                    search_lag_deadlines,
                                    (urn, aspect_name),
                                    now,
                                    write_time,
                                    start_time,
                                )
                                if now < deadline:
                                    lagging_deadlines.append(deadline)
                                    continue  # still in the grace window: poll again
                                waited = now - (
                                    deadline - TRACE_SEARCH_VISIBILITY_GRACE
                                )
                                lag_note = f" (search index still lagging after {waited.total_seconds():.0f}s)"
                            if not aspect_status["success"]:
                                trace_time = trace.extract_timestamp()
                                trace_label = (
                                    f"{trace.trace_id} ({trace_time})"
                                    if trace_time
                                    else trace.trace_id
                                )
                                error_msg = (
                                    f"Unable to validate async write {trace_label} to DataHub GMS: "
                                    f"Persistence failure for URN '{urn}' aspect '{aspect_name}'. "
                                    f"Status: {aspect_status}{lag_note}"
                                )
                                raise TraceValidationError(error_msg, aspect_status)

                            primary_storage = aspect_status["primaryStorage"][
                                "writeStatus"
                            ]
                            search_storage = aspect_status["searchStorage"][
                                "writeStatus"
                            ]

                            # A primary row is ACTIVE_STATE, NO_OP, or HISTORIC_STATE.
                            # PENDING is in flight. UNKNOWN means the offset was
                            # not visible yet, which happens before the SQL write.
                            if (
                                primary_storage
                                not in _TRACE_PRIMARY_UNRESOLVED_STATUSES
                                and search_storage != TRACE_PENDING_STATUS
                            ):
                                trace.data[urn].remove(aspect_name)
                                search_lag_deadlines.pop((urn, aspect_name), None)

                        # Remove urns with all statuses resolved
                        if not trace.data[urn]:
                            trace.data.pop(urn)

                    # Adjust backoff based on response
                    if trace.data:
                        # If we still have pending items, increase backoff
                        current_backoff = min(
                            current_backoff * TRACE_BACKOFF_FACTOR, TRACE_MAX_BACKOFF
                        )
                        sleep_seconds = current_backoff
                        # Without this cap the doubling backoff would stretch the
                        # grace to the next power of two, e.g. 30s to 60s.
                        if lagging_deadlines:
                            grace_left = (
                                min(lagging_deadlines) - datetime.now(timezone.utc)
                            ).total_seconds()
                            sleep_seconds = min(current_backoff, max(grace_left, 0.0))
                        logger.debug(
                            f"Waiting {sleep_seconds} seconds before next check"
                        )
                        time.sleep(sleep_seconds)

        except Exception as e:
            logger.error(f"Error during status verification: {str(e)}")
            raise

    def get_trace_status(
        self,
        trace: TraceData,
        only_include_errors: bool = False,
        detailed: bool = True,
    ) -> Optional[Dict[str, Any]]:
        """Query the status of a traced write operation.

        Args:
            trace: TraceData object returned from emit_mcp() or emit_mcps()
            only_include_errors: Only return aspects with errors (default: False)
            detailed: Include detailed status information (default: True)

        Returns:
            Dict with URN -> aspect -> status structure, or None if server doesn't support tracing
        """
        if self._server_config is None or not self._server_config.supports_feature(
            ServiceFeature.API_TRACING
        ):
            logger.warning(
                "get_trace_status() is only available with a newer GMS version that supports API tracing."
            )
            return None

        base_url = f"{self._gms_server}/openapi/v1/trace/write"
        only_errors_param = "true" if only_include_errors else "false"
        detailed_param = "true" if detailed else "false"
        url = f"{base_url}/{trace.trace_id}?onlyIncludeErrors={only_errors_param}&detailed={detailed_param}"

        response = self._emit_generic(url, payload=trace.data)
        return response.json()

    def _should_trace(self, emit_mode: EmitMode, warn: bool = True) -> bool:
        if emit_mode == EmitMode.ASYNC_WAIT:
            if not bool(self._openapi_ingestion):
                if warn:
                    logger.warning(
                        f"{emit_mode} requested but is only available when using OpenAPI."
                    )
                return False
            elif getattr(
                self, "server_config", None
            ) is None or not self.server_config.supports_feature(
                ServiceFeature.API_TRACING
            ):
                if warn:
                    logger.warning(
                        f"{emit_mode} requested but is only available with a newer GMS version."
                    )
                return False
            else:
                return True
        else:
            return False

    def __repr__(self) -> str:
        token_str = (
            f" with token: {self._token[:4]}**********{self._token[-4:]}"
            if self._token
            else ""
        )
        return f"{self.__class__.__name__}: configured to talk to {self._gms_server}{token_str}"

    def flush(self) -> None:
        # No-op, but present to keep the interface consistent with the Kafka emitter.
        pass

    def close(self) -> None:
        self._session.close()


"""This class exists as a pass-through for backwards compatibility"""
DatahubRestEmitter = DataHubRestEmitter
