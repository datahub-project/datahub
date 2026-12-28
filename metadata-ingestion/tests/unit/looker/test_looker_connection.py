"""Resolving a LookML ``connection:`` name to a platform definition, from the
recipe's ``connection_to_platform_map`` or, failing that, the Looker API."""

import pathlib
from typing import Optional, Set
from unittest import mock

from looker_sdk.error import SDKError
from looker_sdk.sdk.api40.models import DBConnection

from datahub.ingestion.connection_registry.namespace import make_connection_key
from datahub.ingestion.connection_registry.resolver import PlatformInstanceResolver
from datahub.ingestion.source.looker.looker_connection import (
    get_connection_def_based_on_connection_string,
)
from datahub.ingestion.source.looker.looker_lib_wrapper import LookerAPI
from datahub.ingestion.source.looker.lookml_config import (
    LookMLSourceConfig,
    LookMLSourceReport,
)


def _config(tmp_path: pathlib.Path, with_map: bool) -> LookMLSourceConfig:
    raw = {
        "base_folder": str(tmp_path),
        "project_name": "p",
        "api": {
            "client_id": "id",
            "client_secret": "secret",
            "base_url": "https://looker.example.com",
        },
    }
    if with_map:
        raw["connection_to_platform_map"] = {"warehouse": "snowflake"}
    return LookMLSourceConfig.model_validate(raw)


def _client(connection: Optional[DBConnection]) -> mock.MagicMock:
    client = mock.MagicMock(spec=LookerAPI)
    if connection is None:
        client.connection.side_effect = SDKError("forbidden")
    else:
        client.connection.return_value = connection
    return client


def test_configured_mapping_wins_without_api_call(tmp_path: pathlib.Path) -> None:
    client = _client(DBConnection(name="warehouse", dialect_name="postgres"))
    definition = get_connection_def_based_on_connection_string(
        connection="warehouse",
        source_config=_config(tmp_path, with_map=True),
        looker_client=client,
        reporter=LookMLSourceReport(),
        platform_instance_resolver=None,
        checked_connections=set(),
    )
    assert definition is not None
    assert definition.platform == "snowflake"
    client.connection.assert_not_called()


def test_api_connection_is_cached_in_config(tmp_path: pathlib.Path) -> None:
    """A connection fetched from the API is written back into the config map so
    every later view on the same connection skips the API call."""
    client = _client(
        DBConnection(name="warehouse", dialect_name="postgres", database="db")
    )
    config = _config(tmp_path, with_map=False)
    definition = get_connection_def_based_on_connection_string(
        connection="warehouse",
        source_config=config,
        looker_client=client,
        reporter=LookMLSourceReport(),
        platform_instance_resolver=None,
        checked_connections=set(),
    )
    assert definition is not None
    assert definition.platform == "postgres"
    assert config.connection_to_platform_map == {"warehouse": definition}

    get_connection_def_based_on_connection_string(
        connection="warehouse",
        source_config=config,
        looker_client=client,
        reporter=LookMLSourceReport(),
        platform_instance_resolver=None,
        checked_connections=set(),
    )
    client.connection.assert_called_once()


def test_api_error_yields_no_definition(tmp_path: pathlib.Path) -> None:
    assert (
        get_connection_def_based_on_connection_string(
            connection="warehouse",
            source_config=_config(tmp_path, with_map=False),
            looker_client=_client(None),
            reporter=LookMLSourceReport(),
            platform_instance_resolver=None,
            checked_connections=set(),
        )
        is None
    )


def test_connection_without_dialect_is_reported(tmp_path: pathlib.Path) -> None:
    reporter = LookMLSourceReport()
    definition = get_connection_def_based_on_connection_string(
        connection="warehouse",
        source_config=_config(tmp_path, with_map=False),
        looker_client=_client(DBConnection(name="warehouse", dialect_name=None)),
        reporter=reporter,
        platform_instance_resolver=None,
        checked_connections=set(),
    )
    assert definition is None
    # The warning's message carries the connection key; its wording is not pinned.
    assert any("warehouse" in (w.message or "") for w in reporter.warnings)


def test_no_api_and_no_mapping_yields_none(tmp_path: pathlib.Path) -> None:
    assert (
        get_connection_def_based_on_connection_string(
            connection="warehouse",
            source_config=_config(tmp_path, with_map=False),
            looker_client=None,
            reporter=LookMLSourceReport(),
            platform_instance_resolver=None,
            checked_connections=set(),
        )
        is None
    )


def _registry(instance: str, env: str) -> PlatformInstanceResolver:
    key = make_connection_key("acme-prod", platform="snowflake")
    assert key is not None
    return PlatformInstanceResolver.from_snapshot(
        {
            "entries": [
                {
                    "platform": "snowflake",
                    "key": key.id,
                    "instance": instance,
                    "env": env,
                }
            ]
        }
    )


def test_api_connection_resolves_instance_from_registry(tmp_path: pathlib.Path) -> None:
    client = _client(
        DBConnection(
            name="warehouse",
            dialect_name="snowflake",
            host="acme-prod.snowflakecomputing.com",
            database="analytics",
        )
    )
    definition = get_connection_def_based_on_connection_string(
        connection="warehouse",
        source_config=_config(tmp_path, with_map=False),
        looker_client=client,
        reporter=LookMLSourceReport(),
        platform_instance_resolver=_registry("prod_a", "DEV"),
        checked_connections=set(),
    )
    assert definition is not None
    assert definition.platform_instance == "prod_a"
    # The recipe set no env, so the claim's env is used.
    assert definition.platform_env == "DEV"


_WAREHOUSE = DBConnection(
    name="warehouse",
    dialect_name="snowflake",
    host="acme-prod.snowflakecomputing.com",
    database="analytics",
)


def _mapped_config(
    tmp_path: pathlib.Path, platform_instance: Optional[str] = None
) -> LookMLSourceConfig:
    config = _config(tmp_path, with_map=True)
    assert config.connection_to_platform_map is not None
    config.connection_to_platform_map["warehouse"].platform_instance = platform_instance
    return config


def test_mapped_connection_without_instance_is_filled_from_registry(
    tmp_path: pathlib.Path,
) -> None:
    client = _client(_WAREHOUSE)
    config = _mapped_config(tmp_path)
    resolver = _registry("prod_a", "DEV")
    checked: Set[str] = set()
    for _ in range(2):
        definition = get_connection_def_based_on_connection_string(
            connection="warehouse",
            source_config=config,
            looker_client=client,
            reporter=LookMLSourceReport(),
            platform_instance_resolver=resolver,
            checked_connections=checked,
        )
    assert definition is not None
    assert definition.platform_instance == "prod_a"
    assert definition.platform_env == "DEV"
    # The host is read once per run, not once per view.
    client.connection.assert_called_once_with("warehouse")


def test_mapped_instance_wins_and_a_disagreeing_claim_is_reported(
    tmp_path: pathlib.Path,
) -> None:
    resolver = _registry("prod_a", "DEV")
    definition = get_connection_def_based_on_connection_string(
        connection="warehouse",
        source_config=_mapped_config(tmp_path, platform_instance="legacy"),
        looker_client=_client(_WAREHOUSE),
        reporter=LookMLSourceReport(),
        platform_instance_resolver=resolver,
        checked_connections=set(),
    )
    assert definition is not None
    assert definition.platform_instance == "legacy"
    assert definition.platform_env is None
    assert len(resolver.report.drift) == 1


def test_registry_overrides_mapped_instance_when_asked(tmp_path: pathlib.Path) -> None:
    resolver = _registry("prod_a", "DEV")
    resolver.registry_overrides_config = True
    definition = get_connection_def_based_on_connection_string(
        connection="warehouse",
        source_config=_mapped_config(tmp_path, platform_instance="legacy"),
        looker_client=_client(_WAREHOUSE),
        reporter=LookMLSourceReport(),
        platform_instance_resolver=resolver,
        checked_connections=set(),
    )
    assert definition is not None
    assert definition.platform_instance == "prod_a"
    assert len(resolver.report.drift) == 1


def test_mapped_connection_is_kept_when_looker_does_not_give_the_host(
    tmp_path: pathlib.Path,
) -> None:
    # Reading a connection needs admin credentials; without them, or when the call
    # fails some other way, the mapping stands.
    failing = mock.MagicMock(spec=LookerAPI)
    failing.connection.side_effect = ConnectionError("timed out")
    for client in (_client(None), failing, None):
        resolver = _registry("prod_a", "PROD")
        reporter = LookMLSourceReport()
        definition = get_connection_def_based_on_connection_string(
            connection="warehouse",
            source_config=_mapped_config(tmp_path),
            looker_client=client,
            reporter=reporter,
            platform_instance_resolver=resolver,
            checked_connections=set(),
        )
        assert definition is not None
        assert definition.platform_instance is None
        assert "warehouse" in resolver.report.not_checked
        assert not reporter.warnings and not reporter.failures


def test_ipv6_connection_resolves_and_an_unnamed_one_is_reported_by_its_key(
    tmp_path: pathlib.Path,
) -> None:
    # Looker gives an IPv6 host unbracketed, and may give a missing port as 0.
    key = make_connection_key("[2001:db8::1]", platform="postgres")
    assert key is not None
    resolver = PlatformInstanceResolver.from_snapshot(
        {"entries": [{"platform": "postgres", "key": key.id, "instance": "pg_a"}]}
    )
    found = get_connection_def_based_on_connection_string(
        connection="pg",
        source_config=_config(tmp_path, with_map=False),
        looker_client=_client(
            DBConnection(
                dialect_name="postgres", host="2001:db8::1", port="0", database="app"
            )
        ),
        reporter=LookMLSourceReport(),
        platform_instance_resolver=resolver,
        checked_connections=set(),
    )
    assert found is not None and found.platform_instance == "pg_a"

    missing = get_connection_def_based_on_connection_string(
        connection="pg_other",
        source_config=_config(tmp_path, with_map=False),
        looker_client=_client(
            DBConnection(
                dialect_name="postgres", host="2001:db8::2", port="5432", database="app"
            )
        ),
        reporter=LookMLSourceReport(),
        platform_instance_resolver=resolver,
        checked_connections=set(),
    )
    assert missing is not None and missing.platform_instance is None
    assert list(resolver.report.unresolved_connections) == [
        "Looker connection pg_other"
    ]


def test_a_host_that_carries_its_port_resolves(tmp_path: pathlib.Path) -> None:
    key = make_connection_key("db.example.com:5433", platform="postgres")
    assert key is not None
    resolver = PlatformInstanceResolver.from_snapshot(
        {"entries": [{"platform": "postgres", "key": key.id, "instance": "pg_a"}]}
    )
    found = get_connection_def_based_on_connection_string(
        connection="pg",
        source_config=_config(tmp_path, with_map=False),
        looker_client=_client(
            DBConnection(
                dialect_name="postgres",
                host="db.example.com:5433",
                port="5433",
                database="app",
            )
        ),
        reporter=LookMLSourceReport(),
        platform_instance_resolver=resolver,
        checked_connections=set(),
    )
    assert found is not None and found.platform_instance == "pg_a"
