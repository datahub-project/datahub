import ast
import inspect
import pathlib
import re
from typing import Callable, Dict

import pytest
from pydantic import BaseModel

from datahub.configuration.source_common import (
    EnvConfigMixin,
    PlatformDetail,
    is_env_name,
    validate_env,
)
from datahub.ingestion.source.aws.glue import TargetPlatformConfig
from datahub.ingestion.source.common.m_query.config import AthenaPlatformOverride
from datahub.ingestion.source.dlt.config import DestinationPlatformConfig
from datahub.ingestion.source.fivetran.config import PlatformDetail as FivetranDetail
from datahub.ingestion.source.hightouch.config import PlatformDetail as HightouchDetail
from datahub.ingestion.source.kinesis.kinesis_config import DestinationPlatformDetail
from datahub.ingestion.source.odcs.odcs_config import ServerMapping
from datahub.ingestion.source.sap_datasphere.config import ConnectionPlatformConfig
from datahub.ingestion.source.unity.config import FederationConnectionDetail

# Config models with an env field, built from just that env.
ENV_SITES: Dict[str, Callable[[str], BaseModel]] = {
    "EnvConfigMixin": lambda env: EnvConfigMixin(env=env),
    "PlatformDetail": lambda env: PlatformDetail(env=env),
    "dlt": lambda env: DestinationPlatformConfig(env=env),
    "fivetran": lambda env: FivetranDetail(env=env),
    "glue": lambda env: TargetPlatformConfig(env=env),
    "hightouch": lambda env: HightouchDetail(env=env),
    "kinesis": lambda env: DestinationPlatformDetail(env=env),
    "odcs": lambda env: ServerMapping(server="s", env=env),
    "powerbi_athena": lambda env: AthenaPlatformOverride(
        database="d", table="t", platform="mysql", env=env
    ),
    "sap_datasphere": lambda env: ConnectionPlatformConfig(platform="p", env=env),
    "unity": lambda env: FederationConnectionDetail(env=env),
}

# Bases whose env validator also runs for a subclass that redeclares `env: str`.
ENV_CHECKING_BASES = {
    "DatasetLineageProviderConfigBase",
    "DatasetSourceConfigMixin",
    "EnvConfigMixin",
    "PlatformDetail",
}

# Config fields that look like an unchecked env, and why each is fine.
NOT_AN_UNCHECKED_ENV = {
    "ingestion/source/aws_messaging/config.py LinkedPlatformDetail.env": "inherits "
    "the validator of DestinationPlatformDetail",
    "ingestion/source/gc/soft_deleted_entity_cleanup.py "
    "SoftDeletedEntitiesCleanupConfig.env": "a search filter; upper-casing it could "
    "make a cleanup that matches nothing today start deleting",
    "ingestion/source/pinecone/config.py PineconeConfig.environment": "a Pinecone region",
    "ingestion/source/preset.py PresetConfig.env": "inherits the validator of "
    "EnvConfigMixin through SupersetConfig",
    "ingestion/source/rdf/rdf_config.py RDFSourceConfig.environment": "never read",
    "ingestion/source/sqlmesh/sqlmesh_config.py SqlmeshSourceConfig.environment": "a SQLMesh "
    "environment",
}

# Still unchecked. Annotate the field with `Env` rather than adding to this list.
UNCHECKED_ENVS = {
    "ingestion/source/airbyte/config.py PlatformDetail.env",
    "ingestion/source/bigid/config.py ConnectionPlatformConfig.env",
    "ingestion/source/cube/config.py CubeSourceConfig.warehouse_env",
    "ingestion/source/matillion_dpc/config.py NamespacePlatformMapping.env",
    "ingestion/source/microstrategy/config.py ConnectionPlatformConfig.env",
}


def _checks_env(config: ast.ClassDef, field: str) -> bool:
    """Whether the class has a validator for the field that calls the shared check."""
    return any(
        isinstance(method, ast.FunctionDef)
        and any(f"'{field}'" in ast.unparse(d) for d in method.decorator_list)
        and any(
            isinstance(node, ast.Call)
            and re.search(r"validate_env|env_must_be_one_of", ast.unparse(node.func))
            for node in ast.walk(method)
        )
        for method in config.body
    )


def test_built_in_envs_are_upper_cased_as_before() -> None:
    assert validate_env("PROD") == "PROD"
    assert validate_env("prod") == "PROD"
    assert validate_env("Dev") == "DEV"


def test_custom_env_ids_are_accepted_and_upper_cased() -> None:
    assert validate_env("MY_ENV") == "MY_ENV"
    assert validate_env("my_env") == "MY_ENV"
    assert validate_env("E" + "1" * 63) == "E" + "1" * 63


@pytest.mark.parametrize(
    "env", ["my-env", "1ENV", "_ENV", "MY ENV", "", "E" * 65, "MY_ENV\n"]
)
def test_malformed_envs_are_rejected(env: str) -> None:
    with pytest.raises(ValueError, match="env must be one of"):
        validate_env(env)


def test_custom_env_is_logged(caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level("INFO"):
        validate_env("MY_ENV")
        validate_env("PROD")

    assert "'MY_ENV' is not a built-in environment" in caplog.text
    assert "PROD" not in caplog.text


def test_urn_env_names_are_exact() -> None:
    assert is_env_name("PROD")
    assert is_env_name("MY_ENV")
    assert not is_env_name("prod")
    assert not is_env_name("my-env")


@pytest.mark.parametrize("site", sorted(ENV_SITES))
def test_every_config_site_accepts_a_custom_env(site: str) -> None:
    config = ENV_SITES[site]("my_env")
    assert config.model_dump()["env"] == "MY_ENV"


@pytest.mark.parametrize("site", sorted(ENV_SITES))
def test_every_config_site_rejects_a_malformed_env(site: str) -> None:
    with pytest.raises(ValueError, match="env must be one of"):
        ENV_SITES[site]("my-env")


def test_every_env_config_field_is_checked() -> None:
    # Read from the source, so no connector's dependencies are needed.
    root = pathlib.Path(inspect.getfile(EnvConfigMixin)).parents[1]
    unchecked = set()
    own_rules = set()
    for path in [
        *(root / "configuration").rglob("*.py"),
        *(root / "ingestion").rglob("*.py"),
    ]:
        name = path.relative_to(root).as_posix()
        source = path.read_text()
        if re.search(r"not in (\w+\.)*ALL_ENV_TYPES", source):
            own_rules.add(name)
        for config in ast.walk(ast.parse(source)):
            # Dataclasses and other internal models are filled from checked configs.
            if not isinstance(config, ast.ClassDef) or config.decorator_list:
                continue
            bases = {ast.unparse(base) for base in config.bases}
            if not any(re.search("Config|Mixin|Detail|Mapping", b) for b in bases):
                continue
            for field in config.body:
                if (
                    isinstance(field, ast.AnnAssign)
                    and isinstance(field.target, ast.Name)
                    and re.fullmatch(r"(\w+_)?env|environment", field.target.id)
                    and re.search(r"\bstr\b", ast.unparse(field.annotation))
                    and not (field.target.id == "env" and bases & ENV_CHECKING_BASES)
                    and not _checks_env(config, field.target.id)
                ):
                    unchecked.add(f"{name} {config.name}.{field.target.id}")

    assert unchecked == UNCHECKED_ENVS | set(NOT_AN_UNCHECKED_ENV), (
        "Annotate the env field of a new config class with `Env` from source_common"
    )
    # A copy of the rule refuses the custom environments that validate_env accepts.
    assert own_rules == set()
