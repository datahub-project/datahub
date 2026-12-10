"""Tableau resolves an upstream table's platform instance from the registry when the
recipe maps none for that database server."""

from typing import Any, Dict, Iterator, Optional
from unittest import mock

from datahub.ingestion.connection_registry.namespace import make_connection_key
from datahub.ingestion.connection_registry.resolver import PlatformInstanceResolver
from datahub.ingestion.source.tableau.tableau import TableauSiteSource
from datahub.ingestion.source.tableau.tableau_common import (
    get_overridden_info,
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
    info = get_overridden_info(
        connection_type="snowflake",
        upstream_db="ANALYTICS",
        upstream_db_id=_DB_ID,
        platform_instance_map=platform_instance_map,
        database_server_hostname_map=_HOSTNAMES if hostnames is None else hostnames,
        platform_instance_resolver=resolver,
    )
    assert info.platform == "snowflake"
    return info.platform_instance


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
    info = get_overridden_info(
        connection_type="snowflake",
        upstream_db="ANALYTICS",
        upstream_db_id=_DB_ID,
        platform_instance_map=platform_instance_map,
        database_server_hostname_map=_HOSTNAMES,
        platform_instance_resolver=_resolver("prod_a"),
    )
    return info.claim.env_or(recipe_env, env_is_default)


def test_claim_env_is_used_when_recipe_left_env_at_default() -> None:
    assert _env("PROD", env_is_default=True) == "DEV"


def test_env_set_in_recipe_is_kept() -> None:
    assert _env("PROD", env_is_default=False) == "PROD"


def test_claim_env_is_not_used_when_recipe_mapping_decided_the_instance() -> None:
    assert (
        _env("PROD", env_is_default=True, platform_instance_map={"snowflake": "legacy"})
        == "PROD"
    )


_TABLE = {
    "id": "t1",
    "name": "orders",
    "schema": "public",
    "fullName": "[public].[orders]",
    "connectionType": "snowflake",
    "database": {"name": "ANALYTICS", "id": _DB_ID},
    "columnsConnection": {"totalCount": 1},
}


def _upstream_urn(source: TableauSiteSource) -> str:
    source.platform_instance_resolver = _resolver("prod_a")
    source.database_server_hostname_map = dict(_HOSTNAMES)
    upstreams, _ = source.get_upstream_tables([_TABLE], "ds", None, False)
    assert len(upstreams) == 1
    return upstreams[0].dataset


def test_upstream_table_takes_the_claims_env(site_source: Any) -> None:
    assert _upstream_urn(site_source()) == (
        "urn:li:dataset:(urn:li:dataPlatform:snowflake,"
        "prod_a.analytics.public.orders,DEV)"
    )


def test_upstream_table_keeps_the_env_the_recipe_sets(site_source: Any) -> None:
    assert _upstream_urn(site_source(env="PROD")).endswith(",PROD)")


def _servers_then_failure(**kwargs: Any) -> Iterator[Dict[str, Any]]:
    yield {"id": _DB_ID, "hostName": "acme-prod.snowflakecomputing.com"}
    raise RuntimeError("Query databaseServersConnection error: retries exhausted")


def test_failed_server_read_for_the_registry_only_warns(site_source: Any) -> None:
    source = site_source()
    with mock.patch.object(
        source, "get_connection_objects", side_effect=_servers_then_failure
    ):
        source._populate_database_server_hostname_map_for_registry()

    # Half a map would resolve some servers and not others.
    assert source.database_server_hostname_map == {}
    assert any(
        w.title == "Platform instances not resolved from the registry"
        for w in source.report.warnings
    )
