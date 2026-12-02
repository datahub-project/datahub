"""Serve DataHub's MCP tools over stdio, for one local user.

``uvx --from datahub-core-mcp-tools datahub-mcp-stdio`` runs the same tools the
datahub-ai-service serves, without installing the service: an MCP client (an
IDE, Claude Desktop, an agent) starts it as a subprocess and talks to it over
stdin/stdout. It calls DataHub as one user, with ``DATAHUB_GMS_URL`` and
``DATAHUB_GMS_TOKEN`` or the ``~/.datahubenv`` that ``datahub init`` writes (no
token is needed when DataHub's authentication is off).

The same environment switches as the service choose the tools
(``TOOLS_IS_MUTATION_ENABLED``, ``INGESTION_TOOLS_ENABLED``,
``SEMANTIC_SEARCH_ENABLED`` and the per-tool flags), and tools the connected DataHub is too old for are hidden. With no
settings page, ``DATAHUB_MCP_TOOL_GROUPS`` (comma-separated group ids, e.g.
``read_metadata,write_metadata``) chooses the tool groups; unset, every group,
``ingestion`` included, as on DataHub Core's own server (the tools are
registered as DataHub Core's, ``is_oss=True``). Each tool call sends anonymous
product telemetry with ``deployment: "stdio"``
(``DATAHUB_TELEMETRY_ENABLED=false`` turns it off); there are no usage events
and no MCP settings.
"""

import os
import sys
from typing import Any, Callable, Collection, Optional

import anyio
from datahub.ingestion.graph.config import ClientMode
from datahub.sdk.main_client import DataHubClient
from fastmcp import FastMCP
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from loguru import logger

from ._version import __version__
from .client_retries import use_no_replay_retries
from .gms_server_info import GmsServerInfo, GmsServerInfoCache, fetch_gms_config
from .graphql_helpers import with_datahub_client
from .mcp_instructions import InstructionSize, build_instructions
from .mcp_server import register_tools
from .telemetry import (
    Ping,
    TelemetryMiddleware,
    flush_telemetry,
    ping_server_start,
    sdk_ping,
)
from .tool_context import ToolContext
from .tool_groups import TOOL_GROUPS
from .version_filter import VersionFilterMiddleware

DEPLOYMENT = "stdio"
TOOL_GROUPS_ENV_VAR = "DATAHUB_MCP_TOOL_GROUPS"


class _ClientMiddleware(Middleware):
    """Runs every MCP message with the one local client, and the GMS's version
    in the tool context so tools compile their queries for it."""

    def __init__(
        self, client: DataHubClient, server_info: Callable[[], GmsServerInfo]
    ) -> None:
        self._client = client
        self._server_info = server_info

    def _tool_context(self) -> ToolContext:
        try:
            return ToolContext([self._server_info()])
        except Exception as e:
            # Tools then run as if the version were unknown: every selection is
            # kept and the SDK strips what GMS lacks.
            # The class only: a requests error can carry the GMS URL, credentials included.
            logger.warning(
                f"Could not read the GMS version ({type(e).__name__}); continuing without it"
            )
            return ToolContext()

    async def on_message(
        self, context: MiddlewareContext[Any], call_next: CallNext[Any, Any]
    ) -> Any:
        tool_context = await anyio.to_thread.run_sync(self._tool_context)
        with with_datahub_client(self._client, tool_context):
            return await call_next(context)


def _gms_url(client: DataHubClient) -> str:
    return client._graph.config.server


def _server_info_for(client: DataHubClient) -> Callable[[], GmsServerInfo]:
    """The client's GMS, from its /config (cached), read through the client's own
    session so its TLS settings (a custom CA, a client certificate) apply."""
    session = getattr(client._graph, "_session", None)
    cache = GmsServerInfoCache(
        fetch_config=lambda url: fetch_gms_config(url, session=session)
    )
    gms_url = _gms_url(client)
    return lambda: cache.get(gms_url)


def client_from_env() -> DataHubClient:
    """The local user's DataHub client, from the environment or ~/.datahubenv.

    It retries only requests GMS never ran, so a write tool never applies twice.
    """
    client = DataHubClient.from_env(
        client_mode=ClientMode.SDK,
        datahub_component=f"datahub-mcp-stdio/{__version__}",
    )
    use_no_replay_retries(client)
    return client


def build_stdio_server(
    client: DataHubClient,
    *,
    groups: Optional[Collection[str]] = None,
    server_info: Optional[Callable[[], GmsServerInfo]] = None,
    telemetry_ping: Ping = sdk_ping,
) -> FastMCP:
    """A FastMCP server with DataHub's tools, calling DataHub through ``client``.

    Hosts that embed the tools (an agent, a test) can run it on any transport;
    ``main`` runs it over stdio.

    Args:
        client: The DataHub client every tool call uses.
        groups: Register only these tool groups (see tool_groups); by default,
            every group.
        server_info: The connected GMS; read from its /config (cached) by default.
        telemetry_ping: Sends product telemetry; the SDK's by default.
    """
    # Embedders may pass any client; it must never replay a write either.
    use_no_replay_retries(client)
    if server_info is None:
        server_info = _server_info_for(client)

    mcp = FastMCP[None](name="datahub", version=__version__)
    served = register_tools(mcp, is_oss=True, groups=groups)
    mcp.instructions = build_instructions(InstructionSize.LARGE, served)
    # The client must be in place before anything that calls DataHub.
    mcp.add_middleware(_ClientMiddleware(client, server_info))
    mcp.add_middleware(VersionFilterMiddleware(server_info))
    mcp.add_middleware(
        TelemetryMiddleware(
            deployment=DEPLOYMENT, server_info=server_info, ping=telemetry_ping
        )
    )
    return mcp


def groups_from_env() -> Optional[list[str]]:
    """The tool groups ``DATAHUB_MCP_TOOL_GROUPS`` names; None when it is unset."""
    raw = os.environ.get(TOOL_GROUPS_ENV_VAR)
    if raw is None or not raw.strip():
        return None
    groups = [group.strip() for group in raw.split(",") if group.strip()]
    unknown = sorted(set(groups) - {group.id for group in TOOL_GROUPS})
    if unknown:
        logger.warning(f"{TOOL_GROUPS_ENV_VAR} names unknown tool groups: {unknown}")
    return groups


def main() -> None:
    """``datahub-mcp-stdio``: serve DataHub's tools over stdin/stdout."""
    if any(arg in ("-V", "--version") for arg in sys.argv[1:]):
        print(f"datahub-mcp-stdio {__version__}")
        return
    # stdout carries the protocol, so logs go to stderr; clients show them as
    # the server's log, where per-call debug lines are noise.
    logger.remove()
    logger.add(sys.stderr, level="INFO")
    client = client_from_env()
    server_info = _server_info_for(client)
    mcp = build_stdio_server(client, groups=groups_from_env(), server_info=server_info)
    ping_server_start(deployment=DEPLOYMENT, server_info=server_info)
    try:
        mcp.run(transport="stdio", show_banner=False)
    finally:
        # Send the last calls' events before the process exits.
        flush_telemetry()


if __name__ == "__main__":
    main()
