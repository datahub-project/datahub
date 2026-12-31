"""Tool-call telemetry: the product ping and the observer seam.

Observers and sinks can never fail or slow a call.
"""

import dataclasses
import threading
import time
from typing import Any, Callable, Optional, Protocol, Sequence

from datahub.metadata.schema_classes import TelemetryClientIdClass
from loguru import logger

from datahub_core_mcp_tools.gms_server_info import GmsServerInfo
from datahub_core_mcp_tools.telemetry import (
    Dispatch,
    Ping,
    TelemetryPing,
    ToolCall,
    ToolCallRecorder,
    add_global_property,
    ping_server_start,
    run_in_background,
    sdk_ping,
)

from .._version import __version__
from ..config import AiServiceConfig
from .auth_mode import GmsAuth
from .caller import current_caller
from .client_factory import CallerClientFactory

DEPLOYMENT = "datahub-ai-service"

# Where GMS keeps its anonymous telemetry id: the SDK reports it as server_id.
TELEMETRY_CLIENT_ID_URN = "urn:li:telemetry:clientId"
SERVER_ID_RETRY_SECONDS = 300.0

ReadServerId = Callable[[Optional[str]], Optional[str]]


def read_server_id(client_factory: CallerClientFactory) -> ReadServerId:
    """Reads GMS's telemetry id with a caller's token, as the SDK does for its
    own clients (``DataHubGraph.test_connection``)."""

    def read(token: Optional[str]) -> Optional[str]:
        client = client_factory.build(token)
        try:
            aspect = client._graph.get_aspect(
                TELEMETRY_CLIENT_ID_URN, TelemetryClientIdClass
            )
            return aspect.clientId if aspect is not None else None
        finally:
            client._graph.close()

    return read


class GmsServerId:
    """GMS's anonymous telemetry id, for the ``server_id`` of product telemetry.

    The SDK sends it for the clients it builds, so the standalone
    ``mcp-server-datahub`` and ``datahub-mcp-stdio`` report it. This service builds
    one client per caller and holds no credential of its own, while the id is an
    aspect that needs one when GMS auth is on. So a recorded tool call queues a
    read with its caller's token (none while GMS auth is off), on the telemetry
    thread and ahead of that call's event. The id never changes, so once read it
    is kept; a read that fails (GMS down, a caller GMS won't show it to) is tried
    again with a later caller after ``retry_seconds``. Events sent before then
    keep the SDK's "n/a".
    """

    def __init__(
        self,
        read: ReadServerId,
        *,
        dispatch: Dispatch = run_in_background,
        retry_seconds: float = SERVER_ID_RETRY_SECONDS,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._read = read
        self._dispatch = dispatch
        self._retry_seconds = retry_seconds
        self._clock = clock
        self._lock = threading.Lock()
        self._value: Optional[str] = None
        self._next_read_at = float("-inf")

    def get(self) -> Optional[str]:
        return self._value

    def learn(self, token: Optional[str]) -> None:
        """Queue a read with ``token`` unless the id is known or a read is too
        recent. Quick: called inside the request."""
        with self._lock:
            now = self._clock()
            if self._value is not None or now < self._next_read_at:
                return
            # Also covers a read still queued, or dropped from a full queue.
            self._next_read_at = now + self._retry_seconds
        self._dispatch(lambda: self._read_with(token))

    def _read_with(self, token: Optional[str]) -> None:
        try:
            value = self._read(token)
        except Exception as e:
            logger.debug(f"Could not read the GMS telemetry id: {e}")
            return
        if value:
            with self._lock:
                self._value = value


@dataclasses.dataclass(frozen=True)
class ToolCallEvent:
    tool_name: str
    actor_urn: Optional[str]
    duration_seconds: float
    error_type: Optional[str]
    """The exception class name when the call failed, never its message: messages
    can carry user data."""

    cancelled: bool = False
    """The client cancelled the call or went away before it finished."""

    call: Optional[ToolCall] = None
    """Everything else recorded about the call."""


class ToolCallObserver(Protocol):
    def on_tool_call(self, event: ToolCallEvent) -> None: ...


class ToolCallTelemetryMiddleware(ToolCallRecorder):
    """Records each tool call for the observers, with the caller's identity,
    and for any further sinks (the product ping)."""

    def __init__(
        self,
        observers: Sequence[ToolCallObserver],
        *,
        sinks: Sequence[Callable[[ToolCall], None]] = (),
    ) -> None:
        self._observers = tuple(observers)
        super().__init__([*([self._notify] if self._observers else []), *sinks])

    def _notify(self, call: ToolCall) -> None:
        caller = current_caller()
        event = ToolCallEvent(
            tool_name=call.tool,
            actor_urn=caller.actor_urn if caller else None,
            duration_seconds=call.duration_seconds,
            error_type=call.error_type,
            cancelled=call.cancelled,
            call=call,
        )
        for observer in self._observers:
            try:
                observer.on_tool_call(event)
            except Exception:
                logger.exception(f"Tool-call observer {type(observer).__name__} failed")


def _auth_properties() -> dict[str, Any]:
    caller = current_caller()
    if caller is None:
        return {}
    # Never the actor: product telemetry is anonymous.
    return {"auth_mode": "token" if caller.gms_auth is GmsAuth.ON else "off"}


def product_ping(
    config: AiServiceConfig,
    server_info: Callable[[], GmsServerInfo],
    *,
    server_id: Optional[GmsServerId] = None,
    ping: Ping = sdk_ping,
) -> TelemetryPing:
    """The sink that sends each tool call to DataHub's product telemetry."""
    add_global_property("datahub_ai_service_version", __version__)
    response_mode = config.mcp_response_mode

    def request_properties() -> dict[str, Any]:
        if server_id is not None:
            caller = current_caller()
            if caller is not None:
                server_id.learn(caller.token)
        return {**_auth_properties(), "response_mode": response_mode}

    return TelemetryPing(
        deployment=DEPLOYMENT,
        request_properties=request_properties,
        server_info=server_info,
        server_id=server_id.get if server_id is not None else None,
        ping=ping,
    )


def ping_service_start(
    config: AiServiceConfig,
    server_info: Callable[[], GmsServerInfo],
    *,
    ping: Ping = sdk_ping,
) -> None:
    add_global_property("datahub_ai_service_version", __version__)
    ping_server_start(
        deployment=DEPLOYMENT,
        properties={
            "mcp_enabled": config.mcp_enabled,
            "response_mode": config.mcp_response_mode,
            "configured_auth_mode": config.auth_mode,
        },
        server_info=server_info,
        ping=ping,
    )
