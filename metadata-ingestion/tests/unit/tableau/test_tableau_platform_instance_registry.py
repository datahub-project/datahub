"""Tableau resolves an upstream table's platform instance from the registry when the
recipe maps none for that database server."""

import logging
from typing import Any, Dict, Iterator, List, Optional
from unittest import mock

import pytest

from datahub.ingestion.connection_registry.namespace import make_connection_key
from datahub.ingestion.connection_registry.resolver import PlatformInstanceResolver
from datahub.ingestion.graph.client import PlatformInstanceSnapshotEntry
from datahub.ingestion.source.tableau.tableau import TableauSiteSource, loggable_name
from datahub.ingestion.source.tableau.tableau_common import (
    database_server_address,
    get_overridden_info,
    split_server_address,
)
from datahub.ingestion.source.tableau.tableau_initial_sql import (
    extract_initial_sql_connections,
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
    source.database_server_address_map = dict(_HOSTNAMES)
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


def test_failed_server_read_turns_the_registry_off_for_initial_sql_too(
    site_source: Any,
) -> None:
    source = site_source(
        ingest_initial_sql=True, initial_sql_as_lineage=True, platform_instance_map={}
    )
    source.platform_instance_resolver = _postgres_resolver()

    with mock.patch.object(
        source, "get_connection_objects", side_effect=_servers_then_failure
    ):
        source._populate_database_server_hostname_map_for_registry()
    result = source._initial_sql_result_from_connections(
        extract_initial_sql_connections(_TDS_WITH_INITIAL_SQL_ON_A_PORT),
        "urn:li:dataset:(urn:li:dataPlatform:tableau,ds,PROD)",
    )

    # Table lineage can no longer resolve. Initial SQL carries its own server address,
    # and resolving it would name the same table under two instances in one run.
    assert result.upstreams
    assert all("pg_reporting" not in u.dataset for u in result.upstreams)


def _postgres_resolver() -> PlatformInstanceResolver:
    """Two servers on one host, told apart by their port."""
    entries: List[PlatformInstanceSnapshotEntry] = []
    for port, instance in (("5432", "pg_main"), ("5440", "pg_reporting")):
        key = make_connection_key(f"db.example.com:{port}", platform="postgres")
        assert key is not None
        entries.append(
            {"platform": "postgres", "key": key.id, "instance": instance, "env": "DEV"}
        )
    return PlatformInstanceResolver.from_snapshot({"entries": entries})


def test_server_address_keeps_the_port_the_host_name_drops() -> None:
    reported = "postgresql://db.example.com:5440/catalog"
    assert database_server_address(reported) == "db.example.com:5440"
    assert database_server_address("postgresql://db.example.com/catalog") == (
        "db.example.com"
    )
    assert database_server_address("db.example.com") == "db.example.com"


def test_server_address_brackets_ipv6_and_keeps_one_port() -> None:
    assert database_server_address("2001:db8::1", "5440") == "[2001:db8::1]:5440"
    assert database_server_address("[2001:db8::1]:5440", "5440") == "[2001:db8::1]:5440"
    # A server that already names its port is not given a second one.
    assert (
        database_server_address("db.example.com:5440", "5440") == "db.example.com:5440"
    )
    assert database_server_address("db.example.com", None) == "db.example.com"
    assert database_server_address("2001:db8::1") == "[2001:db8::1]"


def test_sql_server_host_comma_port_reads_as_host_and_port() -> None:
    # Tableau reports a SQL Server on a non-default port the way SQL Server writes it.
    assert database_server_address("db.example.com,1533") == "db.example.com:1533"
    assert database_server_address("[2001:db8::1],1533") == "[2001:db8::1]:1533"
    # Two hosts are a list: the registry reads each, a recipe hostname key neither.
    assert (
        database_server_address("db1.example.com,db2.example.com")
        == "db1.example.com,db2.example.com"
    )
    with pytest.raises(ValueError):
        split_server_address("db1.example.com,db2.example.com")


def test_only_a_name_that_cannot_carry_credentials_is_logged() -> None:
    assert loggable_name("Sales warehouse") == "Sales warehouse"
    assert loggable_name("db.example.com:5432") == "db.example.com:5432"
    assert loggable_name("10.0.0.5:5432") == "10.0.0.5:5432"
    assert loggable_name("scott:1234") == "<not a plain name, not shown>"


def _servers_on_two_ports(**kwargs: Any) -> Iterator[Dict[str, Any]]:
    yield {"id": "pg-main", "hostName": "postgresql://db.example.com:5432/catalog"}
    yield {"id": "pg-reporting", "hostName": "postgresql://db.example.com:5440/catalog"}


def test_servers_on_one_host_resolve_to_the_claim_on_their_port(
    site_source: Any,
) -> None:
    source = site_source()
    with mock.patch.object(
        source, "get_connection_objects", side_effect=_servers_on_two_ports
    ):
        source._populate_database_server_hostname_map_for_registry()
    # The recipe's hostname map keeps matching on the bare host name.
    assert set(source.database_server_hostname_map.values()) == {"db.example.com"}

    resolver = _postgres_resolver()
    for server_id, instance in (
        ("pg-main", "pg_main"),
        ("pg-reporting", "pg_reporting"),
    ):
        info = get_overridden_info(
            connection_type="postgres",
            upstream_db="catalog",
            upstream_db_id=server_id,
            platform_instance_map=None,
            database_server_hostname_map=source.database_server_hostname_map,
            database_server_address_map=source.database_server_address_map,
            platform_instance_resolver=resolver,
        )
        assert info.platform_instance == instance


def _servers_with_a_port_field(**kwargs: Any) -> Iterator[Dict[str, Any]]:
    yield {"id": "pg-reporting", "hostName": "db.example.com", "port": 5440}
    # A port in the address wins over the port field.
    yield {"id": "pg-main", "hostName": "db.example.com:5432", "port": 5440}


def test_server_port_field_is_used_when_the_host_name_has_none(
    site_source: Any,
) -> None:
    source = site_source()
    with mock.patch.object(
        source, "get_connection_objects", side_effect=_servers_with_a_port_field
    ):
        source._populate_database_server_hostname_map_for_registry()

    assert source.database_server_address_map == {
        "pg-reporting": "db.example.com:5440",
        "pg-main": "db.example.com:5432",
    }
    info = get_overridden_info(
        connection_type="postgres",
        upstream_db="catalog",
        upstream_db_id="pg-reporting",
        platform_instance_map=None,
        database_server_hostname_map=source.database_server_hostname_map,
        database_server_address_map=source.database_server_address_map,
        platform_instance_resolver=_postgres_resolver(),
    )
    assert info.platform_instance == "pg_reporting"


_TDS_WITH_INITIAL_SQL_ON_A_PORT = b"""<?xml version='1.0' encoding='utf-8' ?>
<datasource formatted-name='federated.test' inline='true' version='18.1'>
  <connection class='federated'>
    <named-connections>
      <named-connection caption='example' name='postgres.test'>
        <connection class='postgres' dbname='catalog' port='5440' schema='public' server='db.example.com' one-time-sql='CREATE TEMPORARY TABLE tmp AS SELECT * FROM catalog.public.orders' />
      </named-connection>
    </named-connections>
  </connection>
</datasource>"""


def test_initial_sql_upstream_takes_the_claimed_instance_and_env(
    site_source: Any,
) -> None:
    source = site_source(
        ingest_initial_sql=True, initial_sql_as_lineage=True, platform_instance_map={}
    )
    source.platform_instance_resolver = _postgres_resolver()

    result = source._initial_sql_result_from_connections(
        extract_initial_sql_connections(_TDS_WITH_INITIAL_SQL_ON_A_PORT),
        "urn:li:dataset:(urn:li:dataPlatform:tableau,ds,PROD)",
    )

    assert [u.dataset for u in result.upstreams] == [
        "urn:li:dataset:(urn:li:dataPlatform:postgres,"
        "pg_reporting.catalog.public.orders,DEV)"
    ]


_POSTGRES_TABLE = {
    "id": "t2",
    "name": "orders",
    "schema": "public",
    "fullName": "[public].[orders]",
    "connectionType": "postgres",
    "database": {"name": "catalog", "id": "pg-reporting"},
    "columnsConnection": {"totalCount": 1},
}


def _source_mapping_the_host(
    site_source: Any, host: str = "db.example.com"
) -> TableauSiteSource:
    source = site_source(
        ingest_initial_sql=True,
        initial_sql_as_lineage=True,
        platform_instance_map={},
        database_hostname_to_platform_instance_map={host: "pg_recipe"},
    )
    source.platform_instance_resolver = _postgres_resolver()
    return source


def test_hostname_mapping_wins_over_a_conflicting_claim_in_table_lineage(
    site_source: Any,
) -> None:
    source = _source_mapping_the_host(site_source)
    source.database_server_hostname_map = {"pg-reporting": "db.example.com"}
    source.database_server_address_map = {"pg-reporting": "db.example.com:5440"}

    upstreams, _ = source.get_upstream_tables([_POSTGRES_TABLE], "ds", None, False)

    assert [u.dataset for u in upstreams] == [
        "urn:li:dataset:(urn:li:dataPlatform:postgres,"
        "pg_recipe.catalog.public.orders,PROD)"
    ]
    assert source.platform_instance_resolver is not None
    assert len(source.platform_instance_resolver.report.drift) == 1


def test_hostname_mapping_wins_over_a_conflicting_claim_in_initial_sql(
    site_source: Any,
) -> None:
    source = _source_mapping_the_host(site_source)

    result = source._initial_sql_result_from_connections(
        extract_initial_sql_connections(_TDS_WITH_INITIAL_SQL_ON_A_PORT),
        "urn:li:dataset:(urn:li:dataPlatform:tableau,ds,PROD)",
    )

    assert [u.dataset for u in result.upstreams] == [
        "urn:li:dataset:(urn:li:dataPlatform:postgres,"
        "pg_recipe.catalog.public.orders,PROD)"
    ]
    assert source.platform_instance_resolver is not None
    assert len(source.platform_instance_resolver.report.drift) == 1


def test_mixed_case_hostname_mapping_wins_on_both_lineage_paths(
    site_source: Any,
) -> None:
    source = _source_mapping_the_host(site_source, host="DB.Example.com")
    # Tableau reports the bare host name as the recipe spells it.
    source.database_server_hostname_map = {"pg-reporting": "DB.Example.com"}
    source.database_server_address_map = {"pg-reporting": "DB.Example.com:5440"}

    table_upstreams, _ = source.get_upstream_tables(
        [_POSTGRES_TABLE], "ds", None, False
    )
    initial_sql = source._initial_sql_result_from_connections(
        extract_initial_sql_connections(
            _TDS_WITH_INITIAL_SQL_ON_A_PORT.replace(
                b"server='db.example.com'", b"server='DB.Example.com'"
            )
        ),
        "urn:li:dataset:(urn:li:dataPlatform:tableau,ds,PROD)",
    )

    expected = (
        "urn:li:dataset:(urn:li:dataPlatform:postgres,"
        "pg_recipe.catalog.public.orders,PROD)"
    )
    assert [u.dataset for u in table_upstreams] == [expected]
    assert [u.dataset for u in initial_sql.upstreams] == [expected]
    # Both paths see the same connection, which the resolver reports once.
    assert source.platform_instance_resolver is not None
    assert len(source.platform_instance_resolver.report.drift) == 1


@pytest.mark.parametrize(
    "server, recipe_key",
    [
        ("jdbc:postgresql://DB.Example.com:5440/catalog", "DB.Example.com"),
        ("jdbc:postgresql://DB.Example.com:5440/catalog", "DB.Example.com:5440"),
        ("jdbc:postgresql://DB.Example.com:5440/catalog", "db.example.com"),
        ("jdbc:oracle:thin:@DB.Example.com:5440/catalog", "DB.Example.com"),
        ("jdbc:sqlserver://DB.Example.com;instanceName=inst", "DB.Example.com"),
    ],
)
def test_a_jdbc_host_matches_a_recipe_key_as_written_or_lowercased(
    site_source: Any, server: str, recipe_key: str
) -> None:
    source = _source_mapping_the_host(site_source, host=recipe_key)

    def servers(**kwargs: Any) -> Iterator[Dict[str, Any]]:
        yield {"id": "pg-reporting", "hostName": server}

    with mock.patch.object(source, "get_connection_objects", side_effect=servers):
        source._populate_database_server_hostname_map()
    table_upstreams, _ = source.get_upstream_tables(
        [_POSTGRES_TABLE], "ds", None, False
    )
    initial_sql = source._initial_sql_result_from_connections(
        extract_initial_sql_connections(
            _TDS_WITH_INITIAL_SQL_ON_A_PORT.replace(
                b"server='db.example.com'", f"server='{server}'".encode()
            )
        ),
        "urn:li:dataset:(urn:li:dataPlatform:tableau,ds,PROD)",
    )

    expected = (
        "urn:li:dataset:(urn:li:dataPlatform:postgres,"
        "pg_recipe.catalog.public.orders,PROD)"
    )
    assert [u.dataset for u in table_upstreams] == [expected]
    assert [u.dataset for u in initial_sql.upstreams] == [expected]


@pytest.mark.parametrize("port_key", ["DB.Example.com:5440", "db.example.com:5440"])
@pytest.mark.parametrize("bare_key", ["DB.Example.com", "db.example.com"])
@pytest.mark.parametrize(
    "server, port",
    [
        ("jdbc:postgresql://DB.Example.com:5440/catalog", None),
        ("jdbc:postgresql://DB.Example.com/catalog", 5440),
        ("jdbc:oracle:thin:@DB.Example.com:5440/catalog", None),
        ("jdbc:oracle:thin:@DB.Example.com/catalog", 5440),
    ],
)
def test_a_key_with_the_port_wins_over_a_bare_host_key_in_any_case(
    site_source: Any, server: str, port: Optional[int], bare_key: str, port_key: str
) -> None:
    source = _source_mapping_the_host(site_source, host=port_key)
    mapping = source.config.database_hostname_to_platform_instance_map
    assert mapping is not None
    mapping[bare_key] = "pg_other_port"

    def servers(**kwargs: Any) -> Iterator[Dict[str, Any]]:
        yield {"id": "pg-reporting", "hostName": server, "port": port}

    with mock.patch.object(source, "get_connection_objects", side_effect=servers):
        source._populate_database_server_hostname_map()
    table_upstreams, _ = source.get_upstream_tables(
        [_POSTGRES_TABLE], "ds", None, False
    )
    # The .tds always carries the port in its own attribute, 5440.
    initial_sql = source._initial_sql_result_from_connections(
        extract_initial_sql_connections(
            _TDS_WITH_INITIAL_SQL_ON_A_PORT.replace(
                b"server='db.example.com'", f"server='{server}'".encode()
            )
        ),
        "urn:li:dataset:(urn:li:dataPlatform:tableau,ds,PROD)",
    )

    expected = (
        "urn:li:dataset:(urn:li:dataPlatform:postgres,"
        "pg_recipe.catalog.public.orders,PROD)"
    )
    assert [u.dataset for u in table_upstreams] == [expected]
    assert [u.dataset for u in initial_sql.upstreams] == [expected]


def test_a_named_instance_matches_a_host_name_key_on_both_lineage_paths(
    site_source: Any,
) -> None:
    # Recipes written before the registry key a named instance by its host name.
    server = "jdbc:sqlserver://db.example.com;instanceName=inst"
    source = _source_mapping_the_host(site_source)
    source.database_server_hostname_map = {"pg-reporting": server}
    source.database_server_address_map = {"pg-reporting": "db.example.com\\inst"}

    table_upstreams, _ = source.get_upstream_tables(
        [_POSTGRES_TABLE], "ds", None, False
    )
    initial_sql = source._initial_sql_result_from_connections(
        extract_initial_sql_connections(
            _TDS_WITH_INITIAL_SQL_ON_A_PORT.replace(
                b"server='db.example.com'", f"server='{server}'".encode()
            )
        ),
        "urn:li:dataset:(urn:li:dataPlatform:tableau,ds,PROD)",
    )

    expected = (
        "urn:li:dataset:(urn:li:dataPlatform:postgres,"
        "pg_recipe.catalog.public.orders,PROD)"
    )
    assert [u.dataset for u in table_upstreams] == [expected]
    assert [u.dataset for u in initial_sql.upstreams] == [expected]


def test_unreadable_initial_sql_server_keeps_the_configured_lineage(
    site_source: Any,
    caplog: pytest.LogCaptureFixture,
) -> None:
    source = site_source(
        ingest_initial_sql=True, initial_sql_as_lineage=True, platform_instance_map={}
    )
    source.platform_instance_resolver = _postgres_resolver()

    caplog.set_level(logging.INFO)
    result = source._initial_sql_result_from_connections(
        extract_initial_sql_connections(
            _TDS_WITH_INITIAL_SQL_ON_A_PORT.replace(
                b"server='db.example.com'", b"server='[2001:db8::1'"
            )
        ),
        "urn:li:dataset:(urn:li:dataPlatform:tableau,ds,PROD)",
    )

    assert [u.dataset for u in result.upstreams] == [
        "urn:li:dataset:(urn:li:dataPlatform:postgres,catalog.public.orders,PROD)"
    ]
    # The upstream keeps the recipe's instance, which is not a problem with the run.
    assert any(
        i.title == "Unreadable database server address" for i in source.report.infos
    )
    assert not source.report.warnings
    # Kept in the report, not logged: several call sites can meet the same address.
    assert "Unreadable database server address" not in caplog.text


def _server_with_an_unreadable_address(**kwargs: Any) -> Iterator[Dict[str, Any]]:
    yield {"id": "pg-broken", "hostName": "[2001:db8::1", "port": 5432}
    yield {"id": "pg-reporting", "hostName": "db.example.com", "port": 5440}


def test_unreadable_server_address_does_not_stop_the_server_read(
    site_source: Any,
) -> None:
    source = site_source()
    source.platform_instance_resolver = _postgres_resolver()
    with mock.patch.object(
        source, "get_connection_objects", side_effect=_server_with_an_unreadable_address
    ):
        source._populate_database_server_hostname_map_for_registry()

    assert source.database_server_address_map == {"pg-reporting": "db.example.com:5440"}
    # The upstream keeps the recipe's instance, which is not a problem with the run.
    assert any(
        i.title == "Unreadable database server address" for i in source.report.infos
    )
    assert not source.report.warnings


def test_unreadable_server_address_without_the_registry_is_not_reported(
    site_source: Any,
) -> None:
    source = site_source(database_hostname_to_platform_instance_map={"x": "y"})
    with mock.patch.object(
        source, "get_connection_objects", side_effect=_server_with_an_unreadable_address
    ):
        source._populate_database_server_hostname_map()

    assert source.database_server_address_map == {"pg-reporting": "db.example.com:5440"}
    assert not source.report.warnings


def test_a_server_no_recipe_hostname_key_can_match_is_counted(
    site_source: Any,
) -> None:
    source = site_source(database_hostname_to_platform_instance_map={"x": "y"})

    def servers(**kwargs: Any) -> Iterator[Dict[str, Any]]:
        yield {"id": "pg-broken", "hostName": "postgresql://[2001:db8::1/app"}

    with mock.patch.object(source, "get_connection_objects", side_effect=servers):
        source._populate_database_server_hostname_map()

    assert source.database_server_hostname_map == {}
    assert source.report.num_unreadable_server_hostnames == 1


@pytest.mark.parametrize(
    "server, expected",
    [
        # Tableau reports a missing port as -1.
        (("db.example.com", -1), "db.example.com"),
        (("db.example.com", 0), "db.example.com"),
        (("db.example.com:5440", -1), "db.example.com:5440"),
        # An @ in a property or query value is not userinfo.
        (("db.example.com:5432;user=me@corp.com", None), "db.example.com:5432"),
        (("svc:hunter2@db.example.com/app?password=x", 5432), "db.example.com:5432"),
        (("jdbc:postgresql://db.example.com:5432/app", None), "db.example.com:5432"),
        (
            ("jdbc:sqlserver://DB.example.com:1433;user=me@corp.com", None),
            "db.example.com:1433",
        ),
        # Oracle thin URLs have no :// and always put an @ before the host.
        (("jdbc:oracle:thin:@ORA.example.com:1521:ORCL", None), "ora.example.com:1521"),
        (
            ("jdbc:oracle:thin:svc/hunter2@//ora.example.com/svc", 1522),
            "ora.example.com:1522",
        ),
        # A ] in a password makes urlsplit raise; there is no second reading then.
        (("postgres://u:p]x@db.example.com:5432/db", None), "db.example.com:5432"),
    ],
)
def test_server_address_takes_the_host_after_the_userinfo(
    server: Any, expected: str
) -> None:
    assert database_server_address(*server) == expected


@pytest.mark.parametrize(
    "server",
    [
        "svc:pa@ss@db.example.com;password=x@y",
        # A password right before ? reads like host:port without the userinfo rules.
        "svc_user:1234?k=v@db.example.com",
        "db.example.com?user=me@corp.com&password=pa@ss",
        # Neither names one host: host:port:SID is not IPv6, a TNS descriptor can
        # list several addresses.
        "ora.example.com:1521:ORCL",
        "jdbc:oracle:thin:@(DESCRIPTION=(ADDRESS=(HOST=ora.example.com)))",
        # An @ after a / is a password's or the path's: the two readings disagree.
        "postgres://admin:1234/x@db.example.com:5432",
        "postgresql://db.example.com/tenant@archive",
        # ... and so are a password and a property after a ;.
        "postgres://svc_user;user=x@db.example.com/db",
        # Text after a colon that is not a port leaves the part before it unexplained.
        "svc_user:not-a-port",
        # One unreadable host in a list makes the list unreadable.
        "db1.example.com:9042,svc_user:not-a-port",
    ],
)
def test_an_address_without_one_readable_host_is_unreadable(server: str) -> None:
    with pytest.raises(ValueError):
        database_server_address(server)


@pytest.mark.parametrize(
    ("server", "expected"),
    [
        # A PostgreSQL JDBC failover list, as Tableau reports it.
        (
            ("jdbc:postgresql://PG1.internal:5432,pg2.internal:5433/sales", None),
            "pg1.internal:5432,pg2.internal:5433",
        ),
        # The port attribute fills in a host that names none.
        (
            ("db1.example.com:9042,db2.example.com", 9043),
            "db1.example.com:9042,db2.example.com:9043",
        ),
    ],
)
def test_a_host_list_is_read_for_the_registry(server: Any, expected: str) -> None:
    assert database_server_address(*server) == expected


def test_a_host_list_resolves_through_the_servers_its_recipe_claimed() -> None:
    entries: List[PlatformInstanceSnapshotEntry] = []
    for host in ("pg1.internal:5432", "pg2.internal:5432"):
        key = make_connection_key(host, platform="postgres")
        assert key is not None
        entries.append(
            {"platform": "postgres", "key": key.id, "instance": "pg_core", "env": None}
        )
    resolver = PlatformInstanceResolver.from_snapshot({"entries": entries})

    address = database_server_address(
        "jdbc:postgresql://pg1.internal:5432,pg2.internal:5432/sales"
    )
    found = resolver.resolve("postgres", address, label="sales")

    assert (found.resolved, found.instance) == (True, "pg_core")


@pytest.mark.parametrize(
    "server_attributes",
    [
        # The port as its own attribute, as Tableau usually writes it.
        b"port='5440' schema='public' server='DB.Example.com'",
        # The port inside the server attribute.
        b"schema='public' server='DB.Example.com:5440'",
    ],
)
def test_port_qualified_hostname_mapping_wins_on_both_lineage_paths(
    site_source: Any, server_attributes: bytes
) -> None:
    source = _source_mapping_the_host(site_source, host="DB.Example.com:5440")
    # The Metadata API reports a bare host:port, which is the recipe's key as is.
    source.database_server_hostname_map = {"pg-reporting": "DB.Example.com:5440"}
    source.database_server_address_map = {"pg-reporting": "DB.Example.com:5440"}

    table_upstreams, _ = source.get_upstream_tables(
        [_POSTGRES_TABLE], "ds", None, False
    )
    initial_sql = source._initial_sql_result_from_connections(
        extract_initial_sql_connections(
            _TDS_WITH_INITIAL_SQL_ON_A_PORT.replace(
                b"port='5440' schema='public' server='db.example.com'",
                server_attributes,
            )
        ),
        "urn:li:dataset:(urn:li:dataPlatform:tableau,ds,PROD)",
    )

    expected = (
        "urn:li:dataset:(urn:li:dataPlatform:postgres,"
        "pg_recipe.catalog.public.orders,PROD)"
    )
    assert [u.dataset for u in table_upstreams] == [expected]
    assert [u.dataset for u in initial_sql.upstreams] == [expected]


def test_port_qualified_hostname_mapping_wins_when_the_port_is_its_own_field(
    site_source: Any,
) -> None:
    source = _source_mapping_the_host(site_source, host="DB.Example.com:5440")
    # hostName carries no port; the server's port field supplies it.
    source.database_server_hostname_map = {"pg-reporting": "DB.Example.com"}
    source.database_server_address_map = {"pg-reporting": "DB.Example.com:5440"}

    upstreams, _ = source.get_upstream_tables([_POSTGRES_TABLE], "ds", None, False)

    assert [u.dataset for u in upstreams] == [
        "urn:li:dataset:(urn:li:dataPlatform:postgres,"
        "pg_recipe.catalog.public.orders,PROD)"
    ]


def test_bare_hostname_mapping_matches_when_hostname_carries_the_port(
    site_source: Any,
) -> None:
    source = _source_mapping_the_host(site_source, host="DB.Example.com")
    source.database_server_hostname_map = {"pg-reporting": "DB.Example.com:5440"}
    source.database_server_address_map = {"pg-reporting": "DB.Example.com:5440"}

    upstreams, _ = source.get_upstream_tables([_POSTGRES_TABLE], "ds", None, False)

    assert [u.dataset for u in upstreams] == [
        "urn:li:dataset:(urn:li:dataPlatform:postgres,"
        "pg_recipe.catalog.public.orders,PROD)"
    ]


@pytest.mark.parametrize(
    "host_name",
    [
        "svc_user:hunter2@db.example.com:5432",
        "jdbc:sqlserver://db.example.com:1433;user=svc_user;password=hunter2",
        "db.example.com/app?user=svc_user&password=hunter2",
        # An Oracle thin URL with user/password and no host.
        "jdbc:oracle:thin:svc_user/hunter2",
        "svc_user/hunter2",
    ],
)
def test_server_credentials_stay_out_of_the_server_log(
    site_source: Any, caplog: pytest.LogCaptureFixture, host_name: str
) -> None:
    source = site_source(platform_instance_map={})

    def servers(**kwargs: Any) -> Iterator[Dict[str, Any]]:
        yield {"id": "pg-1", "hostName": "db.example.com:5432", "name": "Reporting DB"}
        # Tableau often names a server after its address.
        yield {"id": "pg-2", "hostName": host_name, "name": host_name}

    with (
        mock.patch.object(source, "get_connection_objects", side_effect=servers),
        caplog.at_level(logging.INFO),
    ):
        source._populate_database_server_hostname_map()

    assert "id=pg-1 name='Reporting DB' connectionType=" in caplog.text
    assert "id=pg-2" in caplog.text
    assert "hunter2" not in caplog.text
    assert "svc_user" not in caplog.text


def test_the_server_log_never_shows_the_address(
    site_source: Any, caplog: pytest.LogCaptureFixture
) -> None:
    source = site_source(platform_instance_map={})

    def servers(**kwargs: Any) -> Iterator[Dict[str, Any]]:
        yield {
            "id": "pg-1",
            "hostName": "postgresql://svc_user:hunter2" + "@db.example.com:5432/app",
        }

    with (
        mock.patch.object(source, "get_connection_objects", side_effect=servers),
        caplog.at_level(logging.INFO),
    ):
        source._populate_database_server_hostname_map()

    assert "id=pg-1 name='' connectionType=" in caplog.text
    # Not even the host: some addresses cannot be told from credentials.
    assert "example.com" not in caplog.text
    assert "svc_user" not in caplog.text


# An unbalanced [ after a scheme makes urlparse raise.
_UNPARSEABLE_SERVER = "postgresql://svc_user:hunter2" + "@[2001:db8::1"


def test_an_unparseable_server_neither_stops_nor_logs_the_server_map(
    site_source: Any, caplog: pytest.LogCaptureFixture
) -> None:
    source = site_source(platform_instance_map={})

    def servers(**kwargs: Any) -> Iterator[Dict[str, Any]]:
        yield {"id": "pg-broken", "hostName": _UNPARSEABLE_SERVER}
        yield {"id": "pg-1", "hostName": "db.example.com:5432"}

    with (
        mock.patch.object(source, "get_connection_objects", side_effect=servers),
        caplog.at_level(logging.INFO),
    ):
        source._populate_database_server_hostname_map()

    assert source.database_server_hostname_map == {"pg-1": "db.example.com:5432"}
    assert "id=pg-broken" in caplog.text
    assert "hunter2" not in caplog.text
    assert "svc_user" not in caplog.text


def test_an_unparseable_initial_sql_server_keeps_the_recipe_instance(
    site_source: Any,
) -> None:
    source = _source_mapping_the_host(site_source)

    result = source._initial_sql_result_from_connections(
        extract_initial_sql_connections(
            _TDS_WITH_INITIAL_SQL_ON_A_PORT.replace(
                b"server='db.example.com'",
                f"server='{_UNPARSEABLE_SERVER}'".encode(),
            )
        ),
        "urn:li:dataset:(urn:li:dataPlatform:tableau,ds,PROD)",
    )

    assert result.upstreams
    assert "hunter2" not in repr(list(source.report.warnings))


def test_initial_sql_uses_the_hostname_mapping_without_the_registry(
    site_source: Any,
) -> None:
    source = _source_mapping_the_host(site_source, host="db.example.com:5440")
    source.platform_instance_resolver = None

    result = source._initial_sql_result_from_connections(
        extract_initial_sql_connections(_TDS_WITH_INITIAL_SQL_ON_A_PORT),
        "urn:li:dataset:(urn:li:dataPlatform:tableau,ds,PROD)",
    )

    assert [u.dataset for u in result.upstreams] == [
        "urn:li:dataset:(urn:li:dataPlatform:postgres,"
        "pg_recipe.catalog.public.orders,PROD)"
    ]
    assert not source.report.warnings


def test_unreadable_address_with_credentials_stays_out_of_the_report(
    site_source: Any,
) -> None:
    source = site_source(
        ingest_initial_sql=True, initial_sql_as_lineage=True, platform_instance_map={}
    )
    source.platform_instance_resolver = _postgres_resolver()
    source._initial_sql_result_from_connections(
        extract_initial_sql_connections(
            _TDS_WITH_INITIAL_SQL_ON_A_PORT.replace(
                b"server='db.example.com'", b"server='svc_user:hunter2@[2001:db8::1'"
            )
        ),
        "urn:li:dataset:(urn:li:dataPlatform:tableau,ds,PROD)",
    )

    def servers(**kwargs: Any) -> Iterator[Dict[str, Any]]:
        yield {
            "id": "pg-broken",
            "hostName": "svc_user:hunter2@[2001:db8::1",
        }

    with mock.patch.object(source, "get_connection_objects", side_effect=servers):
        source._populate_database_server_hostname_map_for_registry()

    # The report merges the two notes under one title, one context each.
    [note] = [
        i
        for i in source.report.infos
        if i.title == "Unreadable database server address"
    ]
    assert list(note.context) == [
        "datasource=urn:li:dataset:(urn:li:dataPlatform:tableau,ds,PROD)",
        "database_server_id=pg-broken",
    ]
    reported = repr(list(source.report.infos) + list(source.report.warnings))
    assert "hunter2" not in reported
    assert "svc_user" not in reported


@pytest.mark.parametrize(
    "host_name, fragment",
    [
        # urlparse ends the authority at ?, so its host is the user name.
        ("postgresql://svc_user:1234?k=v@db.example.com", "svc_user"),
        # ... and at #.
        ("postgresql://svc_user:hunter#2@db.example.com", "svc_user"),
        # ... and at the first @ and /, so its host is a piece of the password.
        # Split so the secret scanner does not take the fixture for a credential.
        ("postgresql://admin:12" + "@frag34/x@db.example.com", "frag34"),
    ],
)
def test_user_info_stays_out_of_the_registry_and_the_log(
    site_source: Any, caplog: pytest.LogCaptureFixture, host_name: str, fragment: str
) -> None:
    source = site_source(platform_instance_map={})
    source.platform_instance_resolver = _postgres_resolver()

    def servers(**kwargs: Any) -> Iterator[Dict[str, Any]]:
        yield {"id": "pg-reporting", "hostName": host_name, "name": "Reporting DB"}

    with (
        mock.patch.object(source, "get_connection_objects", side_effect=servers),
        caplog.at_level(logging.DEBUG),
    ):
        source._populate_database_server_hostname_map_for_registry()
        source.get_upstream_tables([_POSTGRES_TABLE], "ds", None, False)

    # The recipe map keeps urlparse's reading, as before the registry; only a map
    # lookup uses it. The registry, the report and the log do not.
    assert source.database_server_address_map == {}
    assert fragment not in caplog.text
    assert fragment not in repr(list(source.report.warnings))
    assert source.platform_instance_resolver is not None
    assert fragment not in repr(list(source.platform_instance_resolver.report.drift))
    assert not list(source.platform_instance_resolver.report.unresolved_connections)


def test_an_at_in_the_path_keeps_the_hostname_mapping(site_source: Any) -> None:
    source = _source_mapping_the_host(site_source)

    def servers(**kwargs: Any) -> Iterator[Dict[str, Any]]:
        yield {
            "id": "pg-reporting",
            "hostName": "postgresql://db.example.com/tenant@archive",
        }

    with mock.patch.object(source, "get_connection_objects", side_effect=servers):
        source._populate_database_server_hostname_map_for_registry()
    upstreams, _ = source.get_upstream_tables([_POSTGRES_TABLE], "ds", None, False)

    assert [u.dataset for u in upstreams] == [
        "urn:li:dataset:(urn:li:dataPlatform:postgres,"
        "pg_recipe.catalog.public.orders,PROD)"
    ]
    assert source.platform_instance_resolver is not None
    assert not list(source.platform_instance_resolver.report.unresolved_connections)


def test_an_at_in_the_path_keeps_the_hostname_mapping_in_initial_sql(
    site_source: Any,
) -> None:
    source = _source_mapping_the_host(site_source)

    result = source._initial_sql_result_from_connections(
        extract_initial_sql_connections(
            _TDS_WITH_INITIAL_SQL_ON_A_PORT.replace(
                b"server='db.example.com'",
                b"server='postgresql://db.example.com/tenant@archive'",
            )
        ),
        "urn:li:dataset:(urn:li:dataPlatform:tableau,ds,PROD)",
    )

    assert [u.dataset for u in result.upstreams] == [
        "urn:li:dataset:(urn:li:dataPlatform:postgres,"
        "pg_recipe.catalog.public.orders,PROD)"
    ]


def test_bracketed_ipv6_hostname_mapping_matches_a_server_with_a_port() -> None:
    info = get_overridden_info(
        connection_type="postgres",
        upstream_db="catalog",
        upstream_db_id="pg-v6",
        platform_instance_map={},
        database_hostname_to_platform_instance_map={"[2001:db8::1]": "pg_recipe"},
        database_server_hostname_map={"pg-v6": "[2001:db8::1]:5440"},
        database_server_address_map={"pg-v6": "[2001:db8::1]:5440"},
    )
    assert info.platform_instance == "pg_recipe"
