"""Generated server addresses against every Tableau reader of a database server's
address: the registry address, the server log line, the server query as a whole and
Initial SQL. See ``address_strategies`` for the two properties each must hold."""

import logging
from typing import Any, Dict, Iterator, Optional
from unittest import mock

import pytest
from hypothesis import HealthCheck, given, settings, strategies as st

from datahub.ingestion.source.tableau.tableau import _loggable_server_address
from datahub.ingestion.source.tableau.tableau_common import database_server_address
from datahub.ingestion.source.tableau.tableau_initial_sql import (
    extract_initial_sql_connections,
)
from tests.unit.connection_registry.address_strategies import (
    HOSTS,
    PASSWORD_MARKERS,
    USER_MARKER,
    Address,
    addresses,
    leaked_markers,
)
from tests.unit.tableau.test_tableau_platform_instance_registry import (
    _TDS_WITH_INITIAL_SQL_ON_A_PORT,
    _postgres_resolver,
)

# Deterministic, so a CI failure reproduces locally.
_SETTINGS = settings(
    max_examples=3000,
    derandomize=True,
    deadline=None,
    suppress_health_check=[HealthCheck.too_slow],
)
# Fewer for the paths that build a source per example.
_SOURCE_SETTINGS = settings(
    max_examples=300,
    derandomize=True,
    deadline=None,
    suppress_health_check=[HealthCheck.too_slow, HealthCheck.function_scoped_fixture],
)

# How Tableau's hostName and the .tds server attribute spell a server.
_SCHEMES = (
    "",
    "postgresql://",
    "jdbc:postgresql://",
    "jdbc:sqlserver://",
    "jdbc:mysql://",
)


def _registry_address(address: Address) -> str:
    try:
        return str(database_server_address(address.text))
    except ValueError:
        return "<unreadable>"


@_SETTINGS
@given(addresses(schemes=_SCHEMES))
def test_the_registry_address_never_holds_user_info(address: Address) -> None:
    assert not leaked_markers(_registry_address(address)), address.text


@_SETTINGS
@given(addresses(schemes=_SCHEMES))
def test_the_server_log_never_holds_user_info(address: Address) -> None:
    assert not leaked_markers(_loggable_server_address(address.text)), address.text


@_SETTINGS
@given(addresses(schemes=_SCHEMES))
def test_a_plain_address_reads_as_its_host_or_not_at_all(address: Address) -> None:
    if not address.plain_user_info or (
        # SQL Server's grammar has only ;key=value after the server.
        address.scheme == "jdbc:sqlserver://" and address.tail[:1] in ("/", "?")
    ):
        return
    expected = address.expected_host + (
        f":{address.port}" if address.port is not None else ""
    )

    got = _registry_address(address).lower()

    # An @ after the host can belong to a database name, a query value or a property,
    # and some readings cannot tell; refusing is allowed, a wrong host is not.
    assert got in (expected, "<unreadable>"), address.text
    # A ; property is part of SQL Server's grammar only; after user info elsewhere it
    # cannot be told from a password (svc_user;user=x@host).
    foreign_property = (
        address.user_info is not None
        and address.tail.startswith(";")
        and address.scheme not in ("", "jdbc:sqlserver://")
    )
    if "@" not in address.tail and not foreign_property:
        assert got == expected, address.text


@_SETTINGS
@given(
    addresses(
        schemes=("jdbc:sqlserver://",), tails=(";user=me@corp.com", ";databaseName=x")
    )
)
def test_a_sql_server_property_keeps_its_at(address: Address) -> None:
    # After user info a further @ is ambiguous wherever it is, so only an address
    # without user info is sure to read.
    if address.user_info is not None:
        return
    expected = address.expected_host + (
        f":{address.port}" if address.port is not None else ""
    )

    assert _registry_address(address).lower() == expected, address.text


# Credentials written where the server goes, with no @ to mark them, and the real host
# after a separator: user:1234;db.example.com. Only SQL Server's grammar (;key=value
# properties and nothing else) can tell this from a server; for other schemes
# host:port/database looks the same.
_misplaced_credentials = st.builds(
    lambda scheme, password, separator, host: (
        f"{scheme}{USER_MARKER}:{password}{separator}{host}"
    ),
    st.sampled_from(("jdbc:sqlserver://", "jdbc:jtds:sqlserver://")),
    st.sampled_from(PASSWORD_MARKERS),
    st.sampled_from((";", ";;", "?", "#", ";k;")),
    st.sampled_from(HOSTS),
)


@_SETTINGS
@given(_misplaced_credentials)
def test_misplaced_sql_server_credentials_are_never_read_or_logged(
    server: str,
) -> None:
    with pytest.raises(ValueError):
        database_server_address(server)
    assert not leaked_markers(_loggable_server_address(server)), server


@_SOURCE_SETTINGS
@given(addresses(schemes=_SCHEMES))
def test_the_server_query_never_logs_or_reports_user_info(
    site_source: Any, caplog: pytest.LogCaptureFixture, address: Address
) -> None:
    caplog.clear()
    source = site_source(platform_instance_map={})
    source.platform_instance_resolver = _postgres_resolver()

    def servers(**kwargs: Any) -> Iterator[Dict[str, Any]]:
        # Tableau often names a server after its address.
        yield {"id": "pg-1", "hostName": address.text, "name": address.text}

    with (
        mock.patch.object(source, "get_connection_objects", side_effect=servers),
        caplog.at_level(logging.DEBUG),
    ):
        source._populate_database_server_hostname_map()
        source._populate_database_server_hostname_map_for_registry()

    resolver_report = source.platform_instance_resolver.report
    assert not leaked_markers(
        caplog.text,
        list(source.report.warnings),
        list(resolver_report.drift),
        list(resolver_report.unresolved_namespaces),
        source.database_server_address_map,
    ), address.text


@_SOURCE_SETTINGS
@given(addresses(schemes=_SCHEMES))
def test_initial_sql_never_fails_logs_or_reports_user_info(
    site_source: Any, caplog: pytest.LogCaptureFixture, address: Address
) -> None:
    caplog.clear()
    source = site_source(
        ingest_initial_sql=True, initial_sql_as_lineage=True, platform_instance_map={}
    )
    source.platform_instance_resolver = _postgres_resolver()
    # An XML attribute cannot hold a raw quote; the generator writes none.
    tds = _TDS_WITH_INITIAL_SQL_ON_A_PORT.replace(
        b"server='db.example.com'",
        b"server='" + address.text.replace("&", "&amp;").encode() + b"'",
    )

    with caplog.at_level(logging.DEBUG):
        source._initial_sql_result_from_connections(
            extract_initial_sql_connections(tds),
            "urn:li:dataset:(urn:li:dataPlatform:tableau,ds,PROD)",
        )

    resolver_report = source.platform_instance_resolver.report
    assert not leaked_markers(
        caplog.text,
        list(source.report.warnings),
        list(resolver_report.drift),
        list(resolver_report.unresolved_namespaces),
    ), address.text


# Every Tableau server address a review raised. Built in parts where the secret scanner
# would take a fixture for a credential.
@pytest.mark.parametrize(
    "server, expected",
    [
        ("postgresql://db.example.com/tenant@archive", None),
        ("db.example.com/tenant@archive", None),
        ("jdbc:sqlserver://svc_user:12" + "34;db.example.com", None),
        ("jdbc:sqlserver://svc_user:12" + "34;x@db.example.com", None),
        ("postgres://u:p]x@db.example.com:5432/db", "db.example.com:5432"),
        ("postgresql://admin:12" + "@frag34/x@db.example.com", None),
        ("postgresql://svc_user:1234?k=v@db.example.com", None),
        (
            "jdbc:sqlserver://DB.example.com:1433;user=me@corp.com",
            "db.example.com:1433",
        ),
        ("jdbc:sqlserver://db.example.com;password={a;b}", "db.example.com"),
        (
            "jdbc:jtds:sqlserver://db.example.com:1433/app;user=me",
            "db.example.com:1433",
        ),
        ("db.example.com:5432;user=me@corp.com", "db.example.com:5432"),
    ],
)
def test_tableau_addresses_from_reviews(server: str, expected: Optional[str]) -> None:
    if expected is None:
        with pytest.raises(ValueError):
            database_server_address(server)
    else:
        assert database_server_address(server) == expected
