"""Tableau resolves an upstream table's platform instance from the registry when the
recipe maps none for that database server."""

from typing import Dict, Optional

from datahub.ingestion.connection_registry.namespace import make_connection_key
from datahub.ingestion.connection_registry.resolver import PlatformInstanceResolver
from datahub.ingestion.source.tableau.tableau_common import (
    get_overridden_info,
    upstream_env,
)

_DB_ID = "db-1"
_HOSTNAMES = {_DB_ID: "acme-prod.snowflakecomputing.com"}


def _resolver(instance: Optional[str]) -> PlatformInstanceResolver:
    key = make_connection_key("ACME_PROD", platform="snowflake")
    assert key is not None
    return PlatformInstanceResolver.from_snapshot(
        {
            "entries": [
                {
                    "platform": "snowflake",
                    "key": key.id,
                    "instance": instance,
                    "env": "DEV",
                }
            ]
        }
    )


def _instance(
    resolver: Optional[PlatformInstanceResolver],
    platform_instance_map: Optional[Dict[str, str]] = None,
    hostnames: Optional[Dict[str, str]] = None,
) -> Optional[str]:
    _, platform_instance, platform, _, _ = get_overridden_info(
        connection_type="snowflake",
        upstream_db="ANALYTICS",
        upstream_db_id=_DB_ID,
        platform_instance_map=platform_instance_map,
        database_server_hostname_map=_HOSTNAMES if hostnames is None else hostnames,
        platform_instance_resolver=resolver,
    )
    assert platform == "snowflake"
    return platform_instance


def test_unmapped_server_resolves_to_claimed_instance() -> None:
    assert _instance(_resolver("prod_a")) == "prod_a"


def test_recipe_mapping_wins_over_registry() -> None:
    resolver = _resolver("prod_a")
    assert (
        _instance(resolver, platform_instance_map={"snowflake": "legacy"}) == "legacy"
    )
    assert len(resolver.report.drift) == 1


def test_without_resolver_or_hostname_nothing_changes() -> None:
    assert _instance(None) is None
    assert _instance(_resolver("prod_a"), hostnames={}) is None


def _env(
    recipe_env: str,
    env_is_default: bool,
    platform_instance_map: Optional[Dict[str, str]] = None,
) -> str:
    *_, claim = get_overridden_info(
        connection_type="snowflake",
        upstream_db="ANALYTICS",
        upstream_db_id=_DB_ID,
        platform_instance_map=platform_instance_map,
        database_server_hostname_map=_HOSTNAMES,
        platform_instance_resolver=_resolver("prod_a"),
    )
    return upstream_env(claim, recipe_env, env_is_default)


def test_claim_env_is_used_when_recipe_left_env_at_default() -> None:
    assert _env("PROD", env_is_default=True) == "DEV"


def test_env_set_in_recipe_is_kept() -> None:
    assert _env("PROD", env_is_default=False) == "PROD"


def test_claim_env_is_not_used_when_recipe_mapping_decided_the_instance() -> None:
    assert (
        _env("PROD", env_is_default=True, platform_instance_map={"snowflake": "legacy"})
        == "PROD"
    )
