from typing import Any, Optional

import pytest
from fastmcp import Client, FastMCP
from fastmcp.exceptions import ToolError

from datahub_core_mcp_tools.gms_server_info import GmsServerInfo
from datahub_core_mcp_tools.mcp_server import ToolType, register_tool
from datahub_core_mcp_tools.version_filter import (
    VersionFilterMiddleware,
    is_feature_enabled,
    is_tool_available,
)
from datahub_core_mcp_tools.version_requirements import (
    GmsFeature,
    VersionRequirement,
    min_version,
    requires_feature,
)

OSS_1_7 = GmsServerInfo(version="v1.7.0", server_env="core")
OSS_DEV = GmsServerInfo(version="v0.0.0-dev", server_env="core")
CLOUD = GmsServerInfo(version="v0.3.16", server_env="cloud")


@pytest.mark.parametrize(
    ("requirement", "info", "available"),
    [
        (None, OSS_1_7, True),
        (VersionRequirement(oss_min=(1, 7, 0, 0)), OSS_1_7, True),
        (VersionRequirement(oss_min=(1, 8, 0, 0)), OSS_1_7, False),
        # Unreleased builds don't know their version: only the deployment counts.
        (VersionRequirement(oss_min=(9, 0, 0, 0)), OSS_DEV, True),
        (VersionRequirement(cloud_min=(0, 3, 0, 0)), OSS_DEV, False),
        (VersionRequirement(oss_min=(1, 0, 0, 0)), CLOUD, False),
        (VersionRequirement(cloud_min=(0, 3, 16, 0)), CLOUD, True),
    ],
)
def test_is_tool_available(
    requirement: VersionRequirement | None, info: GmsServerInfo, available: bool
) -> None:
    assert is_tool_available(requirement, info) == available


@min_version(oss="1.7.0", cloud="0.3.16")
def everywhere() -> str:
    """Available on 1.7.0."""
    return "ok"


@min_version(oss="1.9.0")
def newer() -> str:
    """Needs 1.9.0."""
    return "ok"


def unmarked() -> str:
    """No requirement."""
    return "ok"


def _server(info: Any) -> FastMCP:
    mcp = FastMCP("t")
    for fn in (everywhere, newer, unmarked):
        register_tool(mcp, fn.__name__, fn, tool_type=ToolType.READ_ONLY)
    mcp.add_middleware(VersionFilterMiddleware(info))
    return mcp


async def test_lists_and_calls_only_supported_tools() -> None:
    async with Client(_server(lambda: OSS_1_7)) as client:
        names = {tool.name for tool in await client.list_tools()}
        assert (await client.call_tool("everywhere")).data == "ok"
        with pytest.raises(ToolError, match="not available"):
            await client.call_tool("newer")

    assert names == {"everywhere", "unmarked"}


async def test_unreadable_version_does_not_filter() -> None:
    def broken() -> GmsServerInfo:
        raise ConnectionError("GMS is down")

    async with Client(_server(broken)) as client:
        names = {tool.name for tool in await client.list_tools()}
        assert (await client.call_tool("newer")).data == "ok"

    assert names == {"everywhere", "newer", "unmarked"}


async def test_servers_filter_independently() -> None:
    old, new = _server(lambda: OSS_1_7), _server(lambda: OSS_DEV)

    async with Client(old) as a, Client(new) as b:
        assert len(await a.list_tools()) == 2
        assert len(await b.list_tools()) == 3


@pytest.mark.parametrize(
    ("reported", "env", "enabled"),
    [
        (True, None, True),
        (False, None, False),
        # A GMS from before it reported the flag: off unless the service says so.
        (None, None, False),
        (None, "true", True),
        # The service's own setting wins either way.
        (False, "true", True),
        (True, "false", False),
    ],
)
def test_is_feature_enabled(
    monkeypatch: pytest.MonkeyPatch,
    reported: Optional[bool],
    env: Optional[str],
    enabled: bool,
) -> None:
    if env is None:
        monkeypatch.delenv("ENTITY_VERSIONING_ENABLED", raising=False)
    else:
        monkeypatch.setenv("ENTITY_VERSIONING_ENABLED", env)
    info = GmsServerInfo(
        version="v1.10.0", server_env="core", entity_versioning_enabled=reported
    )

    assert is_feature_enabled(GmsFeature.ENTITY_VERSIONING, info) is enabled


@requires_feature(GmsFeature.ENTITY_VERSIONING)
def versioned() -> str:
    """Needs entity versioning."""
    return "ok"


def _feature_server(info: Any) -> FastMCP:
    mcp = FastMCP("t")
    for fn in (versioned, unmarked):
        register_tool(mcp, fn.__name__, fn, tool_type=ToolType.READ_ONLY)
    mcp.add_middleware(VersionFilterMiddleware(info))
    return mcp


@pytest.mark.parametrize("reported", [True, False])
async def test_lists_and_calls_feature_tools_only_while_gms_has_it_on(
    monkeypatch: pytest.MonkeyPatch, reported: bool
) -> None:
    monkeypatch.delenv("ENTITY_VERSIONING_ENABLED", raising=False)
    info = GmsServerInfo(
        version="v1.10.0", server_env="core", entity_versioning_enabled=reported
    )

    async with Client(_feature_server(lambda: info)) as client:
        names = {tool.name for tool in await client.list_tools()}
        if reported:
            assert (await client.call_tool("versioned")).data == "ok"
        else:
            with pytest.raises(ToolError, match="ENTITY_VERSIONING_ENABLED"):
                await client.call_tool("versioned")

    assert ("versioned" in names) is reported
    assert "unmarked" in names
