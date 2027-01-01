"""DataHub usage events for MCP tool calls, posted to GMS's tracking endpoint.

Each tool call becomes one ``ToolInvocation`` event in DataHub's own usage
analytics (the ``DataHubUsageEvent`` stream), attributed to the caller. It is
posted with the caller's own credential, and its ``actorUrn`` is the identity
GMS verified for that credential, never anything the client sent. Events carry
no tool arguments or results.

Sending is fire-and-forget: events wait in a bounded queue for a background
sender, are dropped (and counted) when it is full, and a GMS error never
reaches the call. The actor and credential are captured when the call
finishes, inside its own request, so an event can never borrow another
request's identity.
"""

import threading
import time
from typing import Any, Callable, Optional

import requests
from loguru import logger

from datahub_core_mcp_tools.mcp_server import ToolType
from datahub_core_mcp_tools.telemetry import BackgroundDispatcher, ToolCall

from ._version import __version__
from .mcp.auth import Caller
from .mcp.auth_mode import GmsAuth
from .mcp.caller import current_caller
from .metrics import ServiceMetrics

TRACK_PATH = "/openapi/v1/tracking/track"
EVENT_TYPE = "ToolInvocation"
# GMS runs every request as its system user while its auth is off.
SYSTEM_ACTOR_URN = "urn:li:corpuser:__datahub_system"
_MAX_PENDING_EVENTS = 1000
_SEND_TIMEOUT_SECONDS = 5.0

UsageEventPost = Callable[[dict[str, Any], Optional[str]], None]
"""Posts one event with the caller's credential (None when they sent none)."""


def actor_for(caller: Caller) -> Optional[str]:
    """Who GMS says made the call, or None when that isn't known."""
    if caller.gms_auth is GmsAuth.ON:
        return caller.actor_urn
    if caller.gms_auth is GmsAuth.OFF:
        return SYSTEM_ACTOR_URN
    return None


def usage_event(call: ToolCall, actor_urn: str, *, timestamp_ms: int) -> dict[str, Any]:
    tags = call.tags or frozenset()
    event: dict[str, Any] = {
        "type": EVENT_TYPE,
        "surface": "mcp",
        "actorUrn": actor_urn,
        "timestamp": timestamp_ms,
        "toolServer": "datahub",
        "toolName": call.tool,
        "toolGroup": "write"
        if ToolType.MUTATION.value in tags or call.read_only is False
        else "read",
        "durationMs": round(call.duration_seconds * 1000),
        "isError": call.result_is_error or call.cancelled,
    }
    optional = {
        "clientName": call.client_name,
        "clientVersion": call.client_version,
        "userAgent": call.http_user_agent,
        "resultLength": call.result_length,
        "errorType": "Cancelled" if call.cancelled else call.error_type,
    }
    event.update({k: v for k, v in optional.items() if v is not None})
    return event


class UsageEventSender:
    """A ToolCallRecorder sink posting one usage event per call to GMS."""

    def __init__(
        self,
        gms_url: str,
        *,
        metrics: Optional[ServiceMetrics] = None,
        max_pending: int = _MAX_PENDING_EVENTS,
        timeout_seconds: float = _SEND_TIMEOUT_SECONDS,
        post: Optional[UsageEventPost] = None,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self._url = f"{gms_url.rstrip('/')}{TRACK_PATH}"
        self._timeout_seconds = timeout_seconds
        self._clock = clock
        self._timestamp_lock = threading.Lock()
        self._last_timestamp_ms = 0
        self._post = post or self._post_to_gms
        self._session: Optional[requests.Session] = None
        self._failed = metrics.usage_events_failed.inc if metrics is not None else None
        # Not 0.0: the monotonic clock can be under a minute old at boot.
        self._last_failure_warning = float("-inf")
        dropped = metrics.usage_events_dropped.inc if metrics is not None else None
        self._dispatch = BackgroundDispatcher(
            max_pending, name="datahub-usage-events", on_drop=dropped
        )

    def __call__(self, call: ToolCall) -> None:
        if call.tags is None:
            # No such tool: the name is whatever the client sent.
            return
        caller = current_caller()
        actor_urn = actor_for(caller) if caller is not None else None
        if caller is None or actor_urn is None:
            return
        event = usage_event(call, actor_urn, timestamp_ms=self._next_timestamp_ms())
        token, post = caller.token, self._post

        def send() -> None:
            try:
                post(event, token)
            except Exception as e:
                self._on_send_failed(e)

        self._dispatch(send)

    def _on_send_failed(self, error: Exception) -> None:
        if self._failed is not None:
            self._failed()
        # At most one warning a minute, so a GMS that's down doesn't flood the log.
        now = time.monotonic()
        if now - self._last_failure_warning >= 60:
            self._last_failure_warning = now
            logger.warning(
                f"Could not send a usage event to GMS ({error}); see "
                "datahub_ai_usage_events_failed_total for how many failed"
            )

    def _next_timestamp_ms(self) -> int:
        # GMS indexes a usage event under its type, actor and timestamp, so two
        # calls by one user in the same millisecond (agents call tools in
        # parallel) would overwrite each other. Each event this sender makes gets
        # its own millisecond.
        with self._timestamp_lock:
            timestamp_ms = max(round(self._clock() * 1000), self._last_timestamp_ms + 1)
            self._last_timestamp_ms = timestamp_ms
            return timestamp_ms

    def close(self) -> None:
        # A send still running would use the session, so keep it open then.
        if self._dispatch.close() and self._session is not None:
            self._session.close()

    def _post_to_gms(self, event: dict[str, Any], token: Optional[str]) -> None:
        # Only the worker thread posts, so it can keep one session.
        if self._session is None:
            self._session = requests.Session()
        headers = {"User-Agent": f"datahub-ai-service/{__version__}"}
        if token:
            headers["Authorization"] = f"Bearer {token}"
        try:
            response = self._session.post(
                self._url, json=event, headers=headers, timeout=self._timeout_seconds
            )
        except requests.RequestException as e:
            # The class only: the message can carry the GMS URL.
            raise RuntimeError(type(e).__name__) from None
        if response.status_code >= 400:
            raise RuntimeError(f"GMS answered HTTP {response.status_code}")
