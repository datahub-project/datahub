import asyncio
import threading
from typing import Any, Optional

from datahub.telemetry import telemetry
from fastmcp import Client
from fastmcp.client.transports import StreamableHttpTransport
from helpers import FakeClientFactory, FakeGms, serve

from datahub_ai_service._version import __version__
from datahub_ai_service.app import create_app
from datahub_ai_service.config import AiServiceConfig
from datahub_ai_service.mcp.telemetry import GmsServerId


class Pings:
    """Collects events the background dispatcher sends."""

    def __init__(self) -> None:
        self.events: list[tuple[str, dict[str, Any]]] = []
        self._lock = threading.Lock()

    def __call__(self, name: str, properties: dict[str, Any]) -> None:
        with self._lock:
            self.events.append((name, properties))

    async def wait_for(self, name: str, count: int = 1) -> list[dict[str, Any]]:
        for _ in range(100):
            with self._lock:
                found = [p for n, p in self.events if n == name]
            if len(found) >= count:
                return found
            await asyncio.sleep(0.05)
        raise AssertionError(f"no {name} event in {self.events}")


def _app(gms: FakeGms, pings: Pings, **config: Any) -> Any:
    return create_app(
        AiServiceConfig(gms_url="http://gms.invalid:8080", **config),
        client_factory=FakeClientFactory(gms),
        server_info=lambda: gms.server_info(),
        telemetry_ping=pings,
        usage_event_post=lambda event, token: None,
    )


def _client(url: str, token: Optional[str]) -> Client:
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    return Client(StreamableHttpTransport(f"{url}/mcp", headers=headers))


async def test_tool_calls_and_startup_are_pinged(gms: FakeGms) -> None:
    pings = Pings()
    async with serve(_app(gms, pings, mcp_response_mode="json")) as url:
        [start] = await pings.wait_for("mcp-server-start")
        async with _client(url, "alice-token") as client:
            await client.call_tool("get_me")
        [call] = await pings.wait_for("mcp-server-tool-call")

    assert start["deployment"] == "datahub-ai-service"
    assert start["response_mode"] == "json"
    assert call["tool"] == "get_me"
    assert call["deployment"] == "datahub-ai-service"
    assert call["auth_mode"] == "token"
    assert call["response_mode"] == "json"
    assert call["server_version"] == "v1.7.0"
    assert call["server_env"] == "core"
    assert call["server_type"] == "quickstart"
    assert start["server_type"] == "quickstart"
    assert call["client_name"]
    assert call["http_user_agent"]
    # Product telemetry is anonymous: no caller identity or credential.
    assert "alice" not in str(call)
    assert (
        telemetry.telemetry_instance.global_properties["datahub_ai_service_version"]
        == __version__
    )


async def test_tool_calls_carry_the_gms_telemetry_id(gms: FakeGms) -> None:
    pings = Pings()
    async with serve(_app(gms, pings)) as url:
        async with _client(url, "alice-token") as client:
            await client.call_tool("get_me")
            await client.call_tool("get_me")
        calls = await pings.wait_for("mcp-server-tool-call", count=2)

    # Read before the first call's event is sent, and once: it never changes.
    assert [call["server_id"] for call in calls] == ["gms-telemetry-id"] * 2
    assert gms.telemetry_client_id_reads == 1
    assert "alice" not in str(calls)


async def test_gms_telemetry_id_read_without_a_token_when_gms_auth_is_off(
    gms: FakeGms,
) -> None:
    gms.auth_enabled = False
    pings = Pings()
    async with serve(_app(gms, pings)) as url, _client(url, None) as client:
        await client.call_tool("get_me")
        [call] = await pings.wait_for("mcp-server-tool-call")

    assert call["server_id"] == "gms-telemetry-id"


async def test_tool_calls_still_pinged_when_the_telemetry_id_cant_be_read(
    gms: FakeGms,
) -> None:
    gms.telemetry_client_id = None
    pings = Pings()
    async with serve(_app(gms, pings)) as url:
        async with _client(url, "alice-token") as client:
            await client.call_tool("get_me")
        [call] = await pings.wait_for("mcp-server-tool-call")

    # The SDK's own server_id (not set by this ping) stays in place.
    assert "server_id" not in call


def test_server_id_read_once_and_retried_after_a_failure() -> None:
    now = [0.0]
    answers: list[Any] = [RuntimeError("GMS down"), "gms-id"]
    tokens: list[Optional[str]] = []

    def read(token: Optional[str]) -> Optional[str]:
        tokens.append(token)
        answer = answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer

    server_id = GmsServerId(
        read, dispatch=lambda task: task(), retry_seconds=60, clock=lambda: now[0]
    )
    server_id.learn("alice-token")
    assert server_id.get() is None
    server_id.learn("bob-token")  # Too soon after the failed read.
    assert tokens == ["alice-token"]

    now[0] = 61
    server_id.learn("bob-token")
    assert server_id.get() == "gms-id"
    now[0] = 1000
    server_id.learn("alice-token")  # Known: never read again.
    assert tokens == ["alice-token", "bob-token"]


def test_a_dropped_read_is_retried_later() -> None:
    now = [0.0]
    queued: list[Any] = []
    server_id = GmsServerId(
        lambda token: "gms-id",
        dispatch=lambda task: None,  # A full telemetry queue drops it.
        retry_seconds=60,
        clock=lambda: now[0],
    )
    server_id.learn(None)
    server_id._dispatch = queued.append
    server_id.learn(None)
    assert queued == []

    now[0] = 61
    server_id.learn(None)
    [task] = queued
    task()
    assert server_id.get() == "gms-id"


async def test_auth_mode_off_when_gms_auth_is_off(gms: FakeGms) -> None:
    gms.auth_enabled = False
    pings = Pings()
    async with serve(_app(gms, pings)) as url, _client(url, None) as client:
        await client.call_tool("get_me")
        [call] = await pings.wait_for("mcp-server-tool-call")

    assert call["auth_mode"] == "off"
