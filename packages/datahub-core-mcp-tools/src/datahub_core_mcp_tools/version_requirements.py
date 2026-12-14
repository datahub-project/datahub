"""Markers that tool functions carry into registration.

``@min_version`` declares the oldest DataHub a tool works on, and
``@requires_feature`` a GMS feature flag it needs; the version filter reads both.
``@read_only``,
``@destructive``, ``@idempotent`` and ``@open_world`` become the tool's MCP
annotations. ``@pre_approval_validator`` names a check for hosts that ask a human
to approve a call.

Version schemes:
- Cloud versions use 4 parts: 0.x.y.z (e.g. "0.3.16" or "0.3.16.1")
- OSS versions use 3 parts: x.y.z (e.g. "1.4.0")

``@min_version(cloud="0.3.16", oss="1.4.0")`` means available on Cloud >= 0.3.16
and OSS >= 1.4.0; omitting one side makes the tool unavailable there.
"""

import dataclasses
import enum
import re
from typing import Callable, Optional

from mcp.types import ToolAnnotations


@dataclasses.dataclass(frozen=True)
class VersionRequirement:
    """Minimum DataHub version for a tool; None means not available there."""

    cloud_min: tuple[int, int, int, int] | None = None
    oss_min: tuple[int, int, int, int] | None = None


def parse_version(version_str: str) -> tuple[int, int, int, int]:
    """Parse "1.4.0", "v1.4.0rc1" or "0.3.16.1" into (major, minor, patch, build)."""
    s = version_str[1:] if version_str.startswith("v") else version_str
    match = re.match(r"(\d+)\.(\d+)\.(\d+)(?:\.(\d+))?(?:rc\d+|-.*)?$", s)
    if not match:
        raise ValueError(f"Invalid version format: {version_str!r}")
    return (
        int(match.group(1)),
        int(match.group(2)),
        int(match.group(3)),
        int(match.group(4)) if match.group(4) else 0,
    )


# These decorators set attributes on the function itself instead of wrapping it.
# They are stacked (e.g. @read_only over @min_version), and wrapping would hide the
# attributes that inner decorators set from the registration code that reads them.


def min_version(cloud: str | None = None, oss: str | None = None) -> Callable:
    """Declare the minimum DataHub version a tool requires."""
    req = VersionRequirement(
        cloud_min=parse_version(cloud) if cloud else None,
        oss_min=parse_version(oss) if oss else None,
    )

    def decorator(fn: Callable) -> Callable:
        fn._version_requirement = req  # type: ignore[attr-defined]
        return fn

    return decorator


def get_version_requirement(fn: Callable) -> VersionRequirement | None:
    return getattr(fn, "_version_requirement", None)


class GmsFeature(enum.Enum):
    """A GMS feature flag that tools can depend on.

    Each names the service env var that overrides it and the ``GmsServerInfo``
    field that holds what GMS reports for it.
    """

    ENTITY_VERSIONING = ("ENTITY_VERSIONING_ENABLED", "entity_versioning_enabled")

    def __init__(self, env_var: str, info_field: str) -> None:
        self.env_var = env_var
        self.info_field = info_field


def requires_feature(feature: GmsFeature) -> Callable:
    """Declare that a tool works only while GMS has ``feature`` on."""

    def decorator(fn: Callable) -> Callable:
        fn._required_feature = feature  # type: ignore[attr-defined]
        return fn

    return decorator


def get_required_feature(fn: Callable) -> GmsFeature | None:
    return getattr(fn, "_required_feature", None)


def read_only(fn: Callable) -> Callable:
    """Declare that a tool changes nothing (MCP ``readOnlyHint``)."""
    fn._read_only_hint = True  # type: ignore[attr-defined]
    return fn


def destructive(fn: Callable) -> Callable:
    """Declare that a tool may remove or overwrite data (MCP ``destructiveHint``)."""
    fn._destructive_hint = True  # type: ignore[attr-defined]
    return fn


def idempotent(fn: Callable) -> Callable:
    """Declare that calling a write tool again with the same arguments changes
    nothing more (MCP ``idempotentHint``)."""
    fn._idempotent_hint = True  # type: ignore[attr-defined]
    return fn


def open_world(fn: Callable) -> Callable:
    """Declare that a tool may reach systems outside DataHub (MCP ``openWorldHint``)."""
    fn._open_world_hint = True  # type: ignore[attr-defined]
    return fn


def pre_approval_validator(
    validator: Callable[[dict], Optional[str]],
) -> Callable[[Callable], Callable]:
    """Declare a check to run before a human approves a call to the tool.

    ``validator`` takes the call's arguments and returns an error message, or None
    when the call may go ahead. Agent hosts that ask a human to approve writes run
    it first, so a call the tool would refuse goes back to the model instead of
    being approved and then failing. MCP clients never call it, so the tool runs
    the same check itself.
    """

    def decorator(fn: Callable) -> Callable:
        # The attribute name is the one such hosts read.
        fn._tool_validator = validator  # type: ignore[attr-defined]
        return fn

    return decorator


def tool_annotations(fn: Callable, *, read_only: bool | None = None) -> ToolAnnotations:
    """Build a tool's MCP annotations from its markers.

    All three hints are always explicit booleans: clients bucket tools without
    hints as unknown, and some client reviews reject tools that omit any of them.
    The MCP spec ignores destructiveHint on read-only tools, so False there is
    harmless. ``read_only`` overrides the @read_only marker.

    A write tool also gets an explicit idempotentHint from @idempotent; the spec
    gives it no meaning on read-only tools, so they leave it out.
    """
    if read_only is None:
        read_only = bool(getattr(fn, "_read_only_hint", False))
    return ToolAnnotations(
        read_only_hint=read_only,
        destructive_hint=not read_only
        and bool(getattr(fn, "_destructive_hint", False)),
        idempotent_hint=None
        if read_only
        else bool(getattr(fn, "_idempotent_hint", False)),
        open_world_hint=bool(getattr(fn, "_open_world_hint", False)),
    )
