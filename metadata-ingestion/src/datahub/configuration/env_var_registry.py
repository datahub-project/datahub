# ABOUTME: Declaration API for the environment variables the CLI and Python SDK read.
# ABOUTME: Specs registered here are rendered into the public environment variable reference docs.

from __future__ import annotations

import dataclasses
import os
from enum import Enum
from typing import Callable, Dict, List, Optional, Sequence, Tuple, TypeVar

_UNSET = object()


class EnvVarGroup(Enum):
    """Sections of the generated reference page, rendered in definition order."""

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
    """Variables most users will reach for: where DataHub is, how to authenticate, how noisy to be."""

    ADVANCED = "advanced"
    """Tuning and escape hatches. Safe to set, but the defaults suit nearly everyone."""

    EXPERIMENTAL = "experimental"
    """Subject to change or removal without a deprecation cycle. Do not depend on these."""

    @property
    def order(self) -> int:
        return list(type(self)).index(self)

    @property
    def display_name(self) -> str:
        return self.value.title()


class EnvVarOwner(Enum):
    DATAHUB = "datahub"
    """Ours. Documented on the reference page."""

    THIRD_PARTY = "third-party"
    """Belongs to a library or tool we use. We read or set it, but its own documentation is
    authoritative, so it is declared to be accounted for and never published."""

    PLATFORM = "platform"
    """Belongs to another DataHub component (GMS, the compose stack). We may set it; we do not
    own its meaning."""


class DeclaredOnly(Enum):
    """Why a variable has no spec-owned read. Required when nothing in Python reads it."""

    NO_PYTHON_READ = "no-python-read"
    """Consumed outside Python -- the compose stack reads it from the environment."""

    REGISTRY_UNAVAILABLE = "registry-unavailable"
    """The read runs before this module can be imported (a .pth at interpreter startup)."""

    WRITTEN_FOR_ANOTHER_COMPONENT = "written-for-another-component"
    """We only set it; GMS or a subprocess reads it."""

    NAME_NOT_CONSTANT = "name-not-constant"
    """The name is built at runtime or swept by prefix, so no single spec can own the read."""


class EnvVarAudience(Enum):
    USER = "user"
    """You set this."""

    AUTO_DETECTED = "auto-detected"
    """DataHub or the surrounding platform sets this; the SDK only reads it. Setting it by hand is
    usually a mistake, and in some cases (quickstart port mappings) actively breaks things."""

    INTERNAL = "internal"
    """Test and development only. Never rendered on the reference page."""


@dataclasses.dataclass(frozen=True)
class EnvVarSpec:
    """One environment variable, as the docs should describe it.

    ``default`` holds the real Python default the reading code falls back to, so that
    ``tests/unit/configuration/test_env_var_registry.py`` can call the accessor with a cleared
    environment and catch the spec drifting away from the ``os.getenv`` call it describes.
    """

    name: str
    description: str
    group: EnvVarGroup
    default: object = None
    format: Optional[str] = None
    """Shape of the value where ``choices`` cannot express it -- "integer", "JSON", "path".
    Every environment variable is a string; this says what the string must look like."""

    case_insensitive: bool = False
    """Whether ``choices`` match regardless of case. Derived and asserted by the tests."""

    other_values_disable: bool = False
    """Whether a value outside ``choices`` turns the feature off rather than being ignored.
    True for switches that default on and compare against one literal."""

    owner: EnvVarOwner = EnvVarOwner.DATAHUB
    declared_only: Optional[DeclaredOnly] = None
    tier: EnvVarTier = EnvVarTier.ADVANCED
    audience: EnvVarAudience = EnvVarAudience.USER
    secret: bool = False
    risky: bool = False
    """Changing this has a consequence a user would not expect from the name alone --
    duplicate entities, dropped lineage, credentials in logs. Rendered with a warning mark,
    and the description must say what actually goes wrong."""
    choices: Optional[Tuple[str, ...]] = None
    recipe_field: Optional[str] = None
    since: Optional[str] = None
    deprecated: bool = False
    deprecated_in: Optional[str] = None
    replaced_by: Optional[str] = None
    hidden: bool = False

    def get(self) -> Optional[str]:
        """The raw value, or ``default`` when unset.

        Deliberately dumb: one ``os.getenv`` and nothing else. This runs on every read in the
        SDK, so authoring checks belong in the tests and the docs generator -- a registry bug
        on this path once took the whole package down under ``python -OO``.
        """
        value = os.getenv(self.name)
        return self.default if value is None else value  # type: ignore[return-value]

    def get_str(self) -> str:
        """The value, or the declared default, for a variable that always has one.

        Separate from ``get()`` so the common "string with a default" accessor keeps its
        precise return type instead of leaking Optional to every caller.
        """
        value = os.getenv(self.name)
        if value is not None:
            return value
        if self.default is None:
            raise ValueError(
                f"{self.name} has no declared default; use get() for an optional value."
            )
        return str(self.default)

    def get_bool(self) -> bool:
        """``True`` when the value is one this variable accepts.

        Parsing follows ``choices`` and ``case_insensitive``, which the tests derive from the
        code, so this preserves each variable's existing behaviour rather than imposing one
        rule.

        ``other_values_disable`` plays no part here: a switch that defaults on and one that
        defaults off differ only in what an unset variable means. Once a value is present, both
        are "did it match". The flag exists so the page can say so.
        """
        raw = os.getenv(self.name)
        if raw is None:
            return bool(self.default)
        candidate = raw.lower() if self.case_insensitive else raw
        return candidate in (self.choices or ())

    def get_int(self) -> int:
        """The value as an integer, or ``default`` when unset or blank.

        The error names the variable: a bare ``invalid literal for int()`` leaves an operator
        with no way to tell which ConfigMap key is wrong.
        """
        raw = os.getenv(self.name)
        if raw is None or raw.strip() == "":
            return int(self.default)  # type: ignore[call-overload]
        try:
            return int(raw)
        except ValueError:
            raise ValueError(
                f"Environment variable {self.name}={raw!r} is not a valid integer."
            ) from None

    @property
    def is_documented(self) -> bool:
        """Whether the reference page shows it.

        ``hidden`` is the editorial override -- do not publish this, whatever it is -- while
        ``audience`` and ``owner`` are classifications that happen to imply the same.
        """
        return (
            not self.hidden
            and self.audience is not EnvVarAudience.INTERNAL
            and self.owner is EnvVarOwner.DATAHUB
        )


_REGISTRY: Dict[str, EnvVarSpec] = {}
_ACCESSORS: Dict[str, Callable[[], object]] = {}
_CONFLICTS: Dict[str, List[EnvVarSpec]] = {}

F = TypeVar("F", bound=Callable[..., object])


def register_env_var(spec: EnvVarSpec) -> EnvVarSpec:
    """Declare a variable without decorating an accessor.

    For module-level reads that happen at import time, and for
    ``DATAHUB_SQLGLOT_DISABLE_C``, whose read site runs from a ``.pth`` file before this
    module is importable.

    A conflicting re-declaration keeps the first and is recorded in ``get_conflicts()``, which
    the unit tests and the docs generator check. It deliberately does not raise: the registry
    is inert at runtime -- nothing but the generator reads it, and the env var reads themselves
    go straight to ``os.getenv`` -- so a conflict is an authoring mistake, and raising here
    would fail every process that imported both modules over a docs detail.
    """
    existing = _REGISTRY.get(spec.name)
    if existing is not None:
        if existing != spec:
            _CONFLICTS.setdefault(spec.name, []).append(spec)
        return existing
    _REGISTRY[spec.name] = spec
    return spec


def env_var(
    *,
    name: str,
    description: str,
    group: EnvVarGroup,
    default: object = _UNSET,
    tier: EnvVarTier = EnvVarTier.ADVANCED,
    audience: EnvVarAudience = EnvVarAudience.USER,
    secret: bool = False,
    risky: bool = False,
    choices: Optional[Sequence[str]] = None,
    format: Optional[str] = None,
    case_insensitive: bool = False,
    other_values_disable: bool = False,
    owner: EnvVarOwner = EnvVarOwner.DATAHUB,
    declared_only: Optional[DeclaredOnly] = None,
    recipe_field: Optional[str] = None,
    since: Optional[str] = None,
    deprecated: bool = False,
    deprecated_in: Optional[str] = None,
    replaced_by: Optional[str] = None,
    hidden: bool = False,
) -> Callable[[F], F]:
    """Declare the environment variable an accessor function reads.

    Applies anywhere -- the decorator goes to the code that does the read, rather than
    forcing the read into one module. ``datahub.configuration.env_vars`` remains the
    conventional home for variables with no better one.

    ``description`` is the text the reference page shows. It is passed explicitly rather than
    read from the accessor's docstring: ``python -OO`` strips docstrings, so a docstring-derived
    description made the whole SDK fail to import under it. Keeping the text here also keeps it
    in one place -- a docstring repeating it would be free to drift.

    Whether a description is present or usable is checked by the unit tests and the docs
    generator, never at import time.
    """

    def wrapper(func: F) -> F:
        spec = EnvVarSpec(
            name=name,
            description=description,
            group=group,
            default=None if default is _UNSET else default,
            tier=tier,
            audience=audience,
            secret=secret,
            risky=risky,
            choices=tuple(choices) if choices is not None else None,
            format=format,
            case_insensitive=case_insensitive,
            other_values_disable=other_values_disable,
            owner=owner,
            declared_only=declared_only,
            recipe_field=recipe_field,
            since=since,
            deprecated=deprecated,
            deprecated_in=deprecated_in,
            replaced_by=replaced_by,
            hidden=hidden,
        )
        register_env_var(spec)
        _ACCESSORS[name] = func
        return func

    return wrapper


def declare_env_var(
    *,
    name: str,
    description: str,
    group: EnvVarGroup,
    default: object = None,
    tier: EnvVarTier = EnvVarTier.ADVANCED,
    audience: EnvVarAudience = EnvVarAudience.USER,
    secret: bool = False,
    risky: bool = False,
    choices: Optional[Sequence[str]] = None,
    format: Optional[str] = None,
    case_insensitive: bool = False,
    other_values_disable: bool = False,
    owner: EnvVarOwner = EnvVarOwner.DATAHUB,
    declared_only: Optional[DeclaredOnly] = None,
    recipe_field: Optional[str] = None,
    since: Optional[str] = None,
    deprecated: bool = False,
    deprecated_in: Optional[str] = None,
    replaced_by: Optional[str] = None,
    hidden: bool = False,
) -> EnvVarSpec:
    """Declare a variable that is read inline rather than through an accessor function.

    Call this at module level, next to the read, so the declaration and the
    ``os.getenv`` it describes move together.
    """
    return register_env_var(
        EnvVarSpec(
            name=name,
            description=description,
            group=group,
            default=default,
            tier=tier,
            audience=audience,
            secret=secret,
            risky=risky,
            choices=tuple(choices) if choices is not None else None,
            format=format,
            case_insensitive=case_insensitive,
            other_values_disable=other_values_disable,
            owner=owner,
            declared_only=declared_only,
            recipe_field=recipe_field,
            since=since,
            deprecated=deprecated,
            deprecated_in=deprecated_in,
            replaced_by=replaced_by,
            hidden=hidden,
        )
    )


def get_registry(*, include_undocumented: bool = False) -> List[EnvVarSpec]:
    """All declared variables, ordered as the reference page renders them."""
    specs = [
        spec
        for spec in _REGISTRY.values()
        if include_undocumented or spec.is_documented
    ]
    return sorted(
        specs, key=lambda spec: (spec.group.order, spec.tier.order, spec.name)
    )


def get_conflicts() -> Dict[str, List[EnvVarSpec]]:
    """Declarations that lost to an earlier, differing one for the same variable."""
    return dict(_CONFLICTS)


def get_accessor(name: str) -> Optional[Callable[[], object]]:
    """The decorated reader for a variable, when it was declared via the decorator."""
    return _ACCESSORS.get(name)
