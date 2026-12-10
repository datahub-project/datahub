# ABOUTME: Declaration and read API for environment variables the CLI and Python SDK use.
# ABOUTME: Variables declared with a Doc are rendered into the public reference page.

"""Declaring an environment variable.

``os.getenv`` and ``os.environ`` are banned by ruff (TID251), so this is the one way to read
one. That ban, rather than a scanner, is what keeps variables from escaping notice: it matches
the API instead of the shapes of its use, so a read through a loop variable or an aliased
import cannot slip past. A read that genuinely belongs to another tool carries a
``# noqa: TID251`` with its reason, and RUF100 removes that comment when it goes stale.

Documenting is opt-in. ``doc=None`` means the variable is declared but unpublished, which is a
decision someone made rather than something nobody got round to. The generator reports how many
are in that state.

Values are strings, because that is what an environment variable is. ``default`` is the string
``os.getenv`` would fall back to, so a switch that is on unless disabled simply has
``default="true"`` -- no separate notion of an inverted flag. ``get_as_bool`` and ``get_as_int``
are conveniences for callers that want one; they do not change what the variable accepts.
"""

import dataclasses
import os
from enum import Enum
from typing import Dict, List, Optional, Sequence, Tuple


class EnvVarGroup(Enum):
    """Sections of the reference page, rendered in definition order."""

    CONNECTION = "Connection and authentication"
    OAUTH = "Environment-configured OAuth"
    SINK = "Default ingestion sink"
    REST_SINK = "REST sink tuning"
    EMITTER = "REST emitter tuning"
    REPORTING = "Ingestion reporting"
    LOGGING = "Logging and debugging"
    SQL = "SQL parsing and lineage"
    CONNECTORS = "Connector-specific"
    RECORDING = "Recording and replay"
    EXECUTOR = "Ingestion executor"
    TELEMETRY = "Telemetry"
    CLOUD = "Cloud runtime detection"
    DOCKER = "Docker and local development"
    MISC = "Other"

    @property
    def order(self) -> int:
        return list(type(self)).index(self)


class EnvVarTier(Enum):
    BASIC = "basic"
    """What most people need: where DataHub is, how to authenticate, how noisy to be."""

    ADVANCED = "advanced"
    """Tuning and escape hatches. Safe to set, but the defaults suit nearly everyone."""

    EXPERIMENTAL = "experimental"
    """May change or disappear without a deprecation cycle."""

    @property
    def order(self) -> int:
        return list(type(self)).index(self)

    @property
    def display_name(self) -> str:
        return self.value.title()


@dataclasses.dataclass(frozen=True)
class Doc:
    """How the reference page describes a variable. Its absence means "do not publish"."""

    summary: str
    group: EnvVarGroup
    tier: EnvVarTier = EnvVarTier.ADVANCED
    format: Optional[str] = None
    """Shape of the value where the accepted values cannot be listed: "integer", "URL", "JSON"."""

    secret: bool = False
    detected: bool = False
    """Set by DataHub or the surrounding platform; the SDK only reads it."""

    risky: bool = False
    """Changing it has a consequence the name does not suggest. The summary must say what."""

    recipe_field: Optional[str] = None
    deprecated: bool = False
    replaced_by: Optional[str] = None


@dataclasses.dataclass(frozen=True)
class EnvVar:
    name: str
    default: Optional[str] = None
    """The string ``os.getenv`` falls back to, or None when there is none."""

    accepts: Optional[Tuple[str, ...]] = None
    """Values that count as set, for ``get_as_bool``. Also what the page lists."""

    case_insensitive: bool = False
    doc: Optional[Doc] = None

    def get(self) -> Optional[str]:
        """The raw value, or ``default`` when unset.

        Deliberately the whole of the read path: one os.getenv and nothing else. A registry
        bug here would break every import, as one once did under ``python -OO``.
        """
        value = os.environ.get(self.name)  # the one sanctioned read
        return self.default if value is None else value

    def get_as_str(self) -> str:
        """The value or the default, for a variable that always has one.

        Separate from ``get`` so an accessor that returns ``str`` keeps its precise type
        instead of leaking Optional to every caller.
        """
        value = self.get()
        if value is None:
            raise ValueError(
                f"Environment variable {self.name} has no value or default."
            )
        return value

    def get_as_bool(self) -> bool:
        """Whether the value is one this variable accepts.

        A variable that is on unless disabled has ``default="true"``, so unset falls back to a
        value that is in ``accepts`` and the answer is True without a special case.
        """
        raw = self.get() or ""
        candidate = raw.lower() if self.case_insensitive else raw
        return candidate in (self.accepts or ())

    def get_as_int(self) -> int:
        """The value as an integer, or ``default`` when unset or blank.

        The error names the variable: a bare ``invalid literal for int()`` leaves an operator
        with no way to tell which setting is wrong.
        """
        raw = self.get()
        if raw is None or raw.strip() == "":
            raw = self.default
        if raw is None or raw.strip() == "":
            raise ValueError(
                f"Environment variable {self.name} has no value or default."
            )
        try:
            return int(raw)
        except ValueError:
            raise ValueError(
                f"Environment variable {self.name}={raw!r} is not a valid integer."
            ) from None

    @property
    def is_boolean(self) -> bool:
        """Whether the accepted values are all boolean words.

        Distinguishes a switch from an enum such as http/https, which also has a default that
        happens to be one of its accepted values.
        """
        return bool(self.accepts) and set(self.accepts or ()) <= _BOOL_TOKENS

    @property
    def keeps_enabled(self) -> bool:
        """A switch that is on unless set to something else.

        Its default is the one value that keeps it on, so the page has to say that anything
        else turns it off. Derived, so it cannot disagree with the code.
        """
        return (
            self.is_boolean
            and len(self.accepts or ()) == 1
            and (self.default or "") in (self.accepts or ())
        )

    @property
    def boolean_default(self) -> bool:
        """What an unset boolean variable evaluates to, for the Default column."""
        candidate = (
            (self.default or "").lower()
            if self.case_insensitive
            else (self.default or "")
        )
        return candidate in (self.accepts or ())

    @property
    def renders_as_switch(self) -> bool:
        """Whether the Default column should show true/false rather than the raw fallback.

        Only when every accepted value turns it on. A variable accepting both `true` and
        `false` carries its answer in the default already, so showing it literally is clearer.
        """
        return bool(self.accepts) and set(self.accepts or ()) <= _TRUTHY_TOKENS


_TRUTHY_TOKENS = frozenset({"true", "1", "yes", "on"})
_BOOL_TOKENS = _TRUTHY_TOKENS | frozenset({"false", "0", "no", "off"})

_REGISTRY: Dict[str, EnvVar] = {}
_CONFLICTS: Dict[str, List[EnvVar]] = {}


def declare_env_var(
    name: str,
    *,
    default: Optional[str] = None,
    accepts: Optional[Sequence[str]] = None,
    case_insensitive: bool = False,
    doc: Optional[Doc] = None,
) -> EnvVar:
    """Declare an environment variable and register it.

    Returns the EnvVar to read through, which is the only sanctioned way to read one: ruff
    bans os.getenv and os.environ elsewhere in the package.
    """
    var = EnvVar(
        name=name,
        default=default,
        accepts=tuple(accepts) if accepts is not None else None,
        case_insensitive=case_insensitive,
        doc=doc,
    )
    existing = _REGISTRY.get(name)
    if existing is not None:
        if existing != var:
            # Recorded rather than raised: nothing reads the registry at runtime, so a
            # conflict is an authoring mistake and must not break anyone's import.
            _CONFLICTS.setdefault(name, []).append(var)
        return existing
    _REGISTRY[name] = var
    return var


def all_declared() -> List[EnvVar]:
    """Every declared variable, documented or not."""
    return list(_REGISTRY.values())


def documented() -> List[EnvVar]:
    """Declared variables with a Doc, ordered as the page renders them."""
    return sorted(
        (var for var in _REGISTRY.values() if var.doc is not None),
        key=lambda var: (var.doc.group.order, var.doc.tier.order, var.name),  # type: ignore[union-attr]
    )


def conflicts() -> Dict[str, List[EnvVar]]:
    return dict(_CONFLICTS)
