import contextlib
import contextvars
import logging
import re
from typing import Annotated, Dict, Iterator, Optional, Set

import pydantic
from pydantic.fields import Field

from datahub.configuration.common import ConfigModel
from datahub.emitter.mce_builder import ALL_ENV_TYPES, DEFAULT_ENV

logger = logging.getLogger(__name__)

# The shape of a custom environment id, as the server checks it (FabricTypeNames).
# Used with fullmatch: `$` alone would also accept a trailing newline.
_CUSTOM_ENV_PATTERN = re.compile(r"[A-Z][A-Z0-9_]{0,63}")

_custom_envs: contextvars.ContextVar[Optional[Set[str]]] = contextvars.ContextVar(
    "custom_envs", default=None
)


@contextlib.contextmanager
def collect_custom_envs() -> Iterator[Set[str]]:
    """The custom envs of every config parsed inside this context, so that the
    pipeline can compare them with the ones the server knows."""
    envs: Set[str] = set()
    token = _custom_envs.set(envs)
    try:
        yield envs
    finally:
        _custom_envs.reset(token)


def is_env_name(env: str) -> bool:
    """Whether a value, exactly as written, can be an env in a URN: a built-in FabricType
    value or shaped like a custom environment id. URNs are identity, so `prod` is not."""
    return env in ALL_ENV_TYPES or _CUSTOM_ENV_PATTERN.fullmatch(env) is not None


def validate_env(env: str) -> str:
    """Normalize an env from a config: a built-in FabricType value or a custom env id.

    The value is upper-cased, as built-in values always have been. A custom value must
    have the shape of an environment id; whether it is registered, and whether custom
    environments are enabled, is checked by the server when metadata is written.

    Raises:
        ValueError: if the value is neither built-in nor shaped like an environment id.
    """
    normalized = env.upper()
    if normalized in ALL_ENV_TYPES:
        return normalized
    if is_env_name(normalized):
        logger.info(
            f"env {normalized!r} is not a built-in environment; DataHub accepts it only "
            "if it is a registered custom environment"
        )
        collected = _custom_envs.get()
        if collected is not None:
            collected.add(normalized)
        return normalized
    raise ValueError(
        f"env must be one of {sorted(ALL_ENV_TYPES)}, or a custom environment id "
        "(letters, digits and underscores, starting with a letter, at most 64 "
        f"characters); found {env!r}"
    )


# The type of every config field that holds an env. EnvConfigMixin and PlatformDetail
# keep a validator instead: a subclass that redeclares `env: str` inherits a validator,
# but would lose this type.
Env = Annotated[str, pydantic.AfterValidator(validate_env)]


class PlatformInstanceConfigMixin(ConfigModel):
    """
    Any source that connects to a platform should inherit this class
    """

    platform_instance: Optional[str] = Field(
        default=None,
        description="The instance of the platform that all assets produced by this recipe belong to. "
        "This should be unique within the platform. "
        "See https://docs.datahub.com/docs/platform-instances/ for more details.",
    )


class EnvConfigMixin(ConfigModel):
    """
    Any source that produces dataset urns in a single environment should inherit this class
    """

    env: str = Field(
        default=DEFAULT_ENV,
        description="The environment that all assets produced by this connector belong to",
    )

    @pydantic.field_validator("env", mode="after")
    @classmethod
    def env_must_be_one_of(cls, v: str) -> str:
        return validate_env(v)


class DatasetSourceConfigMixin(PlatformInstanceConfigMixin, EnvConfigMixin):
    """
    Any source that is a primary producer of Dataset metadata should inherit this class
    """

    # TODO: Deprecate this in favor of the more granular config mixins in order
    # to flatten our config inheritance hierarchies.


class LowerCaseDatasetUrnConfigMixin(ConfigModel):
    convert_urns_to_lowercase: bool = Field(
        default=False,
        description="Whether to convert dataset urns to lowercase. "
        "This value is part of each dataset's URN identity, so it must stay fixed for "
        "the life of a deployment. Changing it after data has been ingested re-keys "
        "every dataset (e.g. `MyDb.MyTable` becomes `mydb.mytable`); with stateful "
        "ingestion enabled the old-cased URNs are then soft-deleted as stale while the "
        "new-cased ones are created, producing duplicate or orphaned entities. Pick one "
        "value before the first run and leave it unchanged.",
    )


class DatasetLineageProviderConfigBase(EnvConfigMixin):
    """
    Any non-Dataset source that produces lineage to Datasets should inherit this class.
    e.g. Orchestrators, Pipelines, BI Tools etc.
    """

    platform_instance_map: Optional[Dict[str, str]] = Field(
        default=None,
        description="A holder for platform -> platform_instance mappings to generate correct dataset urns",
    )


class PlatformDetail(ConfigModel):
    platform_instance: Optional[str] = Field(
        default=None,
        description="DataHub platform instance name. To generate correct urn for upstream dataset, this should match "
        "with platform instance name used in ingestion "
        "recipe of other datahub sources.",
    )
    env: str = Field(
        default=DEFAULT_ENV,
        description="The environment that all assets produced by DataHub platform ingestion source belong to",
    )

    @pydantic.field_validator("env", mode="after")
    @classmethod
    def env_must_be_one_of(cls, v: str) -> str:
        return validate_env(v)
