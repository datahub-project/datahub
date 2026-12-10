"""Generated server addresses against every Tableau reader of a database server's
address: the registry lookup, the server log line, the server query as a whole and
Initial SQL. See ``address_strategies`` for the properties each must hold.

What may hold user info is the lookup key alone, which is hashed and never shown:
``svc_user:1234;user=x@db.example.com`` and ``dbhost:1433;user=me@corp.com`` have one
shape, so the second must still resolve. What is shown (the log, the run's warnings,
the registry report) holds none, for any address with an @ in it. An address without
an @ has no user info by any grammar; a driver connects to what it names."""

import logging
from typing import Any, Dict, Iterator, Optional
from unittest import mock

import pytest
from hypothesis import HealthCheck, given, settings, strategies as st

from datahub.ingestion.connection_registry.resolver import NOT_SHOWN
from datahub.ingestion.source.tableau.tableau import _loggable_server_address
from datahub.ingestion.source.tableau.tableau_common import (
    UnshownAddress,
    database_server_address,
)
from datahub.ingestion.source.tableau.tableau_initial_sql import (
    extract_initial_sql_connections,
)
from tests.unit.connection_registry.address_strategies import (
    HOSTS,
    PASSWORD_MARKERS,
    TAILS,
    USER_MARKER,
    Address,
    addresses,
    leaked_markers,
)
from tests.unit.tableau.test_tableau_platform_instance_registry import (
    _POSTGRES_TABLE,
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
    max_examples=400,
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
    "jdbc:jtds:sqlserver://",
    "jdbc:mysql://",
)
# SQL Server escapes a } inside a braced value as }}.
_TAILS = (*TAILS, ";password={a;b}}c}")

# Credentials written where the server goes, then the real host after a separator.
# With an @ (user:1234;user=x@db.example.com) the shape is a server's with a user
# property; without one (user:1234;db.example.com) only SQL Server's grammar tells.
_SEPARATORS_WITH_AN_AT = (";user=x@", ";k=v@", "/x@", "?k=v@", "#x@", ";@", "/@")
_SEPARATORS_WITHOUT = (";", ";;", "?", "#", ";k;")


def _misplaced(separators: tuple, schemes: tuple = _SCHEMES) -> st.SearchStrategy:
    return st.builds(
        lambda scheme, password, separator, host, tail: (
            f"{scheme}{USER_MARKER}:{password}{separator}{host}{tail}"
        ),
        st.sampled_from(schemes),
        st.sampled_from(PASSWORD_MARKERS),
        st.sampled_from(separators),
        st.sampled_from(HOSTS),
        st.sampled_from(("", ";databaseName=app", "/app")),
    )


# Keyword strings (libpq, ODBC) are not URLs: their @ sits in a value, and the text
# before it holds the password's start.
_keyword_strings = st.builds(
    lambda prefix, host_key, user_key, password_key, separator, host, password: (
        prefix
        + separator.join(
            [
                f"{host_key}={host}",
                f"{user_key}={USER_MARKER}",
                f"{password_key}={password}",
            ]
        )
    ),
    st.sampled_from(("", "postgresql://", "jdbc:postgresql://")),
    st.sampled_from(("host", "Server")),
    st.sampled_from(("user", "Uid")),
    st.sampled_from(("password", "Pwd")),
    st.sampled_from((" ", ";", "  ")),
    st.sampled_from(HOSTS),
    st.sampled_from(
        [f"{a}@{b}" for a in PASSWORD_MARKERS for b in PASSWORD_MARKERS]
        + [f"{PASSWORD_MARKERS[0]}@db.example.com"]
    ),
)

_servers = st.one_of(
    addresses(schemes=_SCHEMES, tails=_TAILS).map(lambda a: a.text),
    _misplaced(_SEPARATORS_WITH_AN_AT),
    _keyword_strings,
)


def _registry_address(server: str) -> Optional[str]:
    try:
        return database_server_address(server)
    except ValueError:
        return "<unreadable>"


@_SETTINGS
@given(_servers)
def test_only_an_unshown_lookup_key_holds_user_info(server: str) -> None:
    address = _registry_address(server)

    if leaked_markers(address):
        assert isinstance(address, UnshownAddress), server


@_SETTINGS
@given(_servers)
def test_the_server_log_never_holds_user_info(server: str) -> None:
    if "@" in server:
        assert not leaked_markers(_loggable_server_address(server)), server


@_SETTINGS
@given(_misplaced(_SEPARATORS_WITHOUT, ("jdbc:sqlserver://", "jdbc:jtds:sqlserver://")))
def test_sql_server_credentials_without_an_at_are_never_read(server: str) -> None:
    with pytest.raises(ValueError):
        database_server_address(server)


@_SETTINGS
@given(addresses(schemes=_SCHEMES, tails=_TAILS))
def test_a_plain_address_reads_as_its_host_or_not_at_all(address: Address) -> None:
    sql_server = address.scheme in ("jdbc:sqlserver://", "jdbc:jtds:sqlserver://")
    if not address.plain_user_info or (
        # SQL Server's grammar has only ;key=value after the server, and jTDS one
        # /database before them.
        sql_server and address.tail[:1] in ("/", "?")
    ):
        return
    expected = address.expected_host + (
        f":{address.port}" if address.port is not None else ""
    )

    got = str(_registry_address(address.text)).lower()

    # An @ after the host can belong to a database name, a query value or a property,
    # and some readings cannot tell; refusing is allowed, a wrong host is not.
    assert got in (expected, "<unreadable>"), address.text
    # A ; property is part of SQL Server's grammar only; after user info elsewhere it
    # cannot be told from a password (svc_user;user=x@host).
    foreign_property = address.tail.startswith(";") and (
        (address.user_info is not None and address.scheme not in ("", *_SQL_SERVER))
        or (address.scheme not in ("", *_SQL_SERVER) and "{" in address.tail)
    )
    # SQL Server's grammar has no user info at all.
    sql_server_user_info = sql_server and address.user_info is not None
    if "@" not in address.tail and not foreign_property and not sql_server_user_info:
        assert got == expected, address.text


_SQL_SERVER = ("jdbc:sqlserver://", "jdbc:jtds:sqlserver://")


@_SETTINGS
@given(
    addresses(
        schemes=_SQL_SERVER,
        tails=(";user=me@corp.com", ";databaseName=x", ";password={a;b}}c}"),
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

    assert str(_registry_address(address.text)).lower() == expected, address.text


@_SETTINGS
@given(
    st.sampled_from(HOSTS),
    st.sampled_from((None, 1433)),
    st.sampled_from(("", ";databaseName=app", ";user=me@corp.com")),
)
def test_a_sql_server_name_property_reads_as_its_host(
    host: str, port: Optional[int], extra: str
) -> None:
    server = f"jdbc:sqlserver://;serverName={host}" + (
        f";portNumber={port}" if port else ""
    )
    expected = host.lower() + (f":{port}" if port else "")

    assert str(database_server_address(server + extra)).lower() == expected


@_SETTINGS
@given(
    st.sampled_from(HOSTS),
    st.sampled_from((None, "inst", "SQL2019")),
    st.sampled_from((None, 1433, 1500)),
    st.sampled_from(("server", "instance", "port", "all")),
    st.booleans(),
    st.sampled_from(("jdbc:sqlserver://", "jdbc:jtds:sqlserver://")),
)
def test_a_sql_server_instance_and_port_read_alike_wherever_written(
    host: str,
    instance: Optional[str],
    port: Optional[int],
    in_properties: str,
    braced: bool,
    scheme: str,
) -> None:
    # The driver connects to the same server whether the instance and port follow
    # the server name or come as properties, so both read as host\instance:port.
    def value(text: str) -> str:
        return "{" + text.replace("}", "}}") + "}" if braced else text

    instance_key = "instance" if "jtds" in scheme else "instanceName"
    server, properties = host, ""
    if instance:
        if in_properties in ("instance", "all"):
            properties += f";{instance_key}={value(instance)}"
        else:
            server += f"\\{instance}"
    if port:
        if in_properties in ("port", "all"):
            properties += f";portNumber={value(str(port))}"
        else:
            server += f":{port}"
    if in_properties == "all" and "jtds" not in scheme:
        properties = f";serverName={value(server)}" + properties
        server = ""
    text = f"{scheme}{server}{properties};databaseName=app"

    if host.startswith("[") and instance:
        # An IPv6 server with a named instance has no key.
        with pytest.raises(ValueError):
            database_server_address(text)
        return
    expected = (
        host.lower()
        + (f"\\{instance.lower()}" if instance else "")
        + (f":{port}" if port else "")
    )
    assert str(database_server_address(text)).lower() == expected, text


def _shown(source: Any, caplog: pytest.LogCaptureFixture) -> tuple:
    resolver_report = source.platform_instance_resolver.report
    return (
        caplog.text,
        list(source.report.warnings),
        list(resolver_report.drift),
        list(resolver_report.unresolved_namespaces),
    )


@_SOURCE_SETTINGS
@given(_servers)
def test_the_server_query_and_its_lookups_never_show_user_info(
    site_source: Any, caplog: pytest.LogCaptureFixture, server: str
) -> None:
    caplog.clear()
    source = site_source(platform_instance_map={})
    source.platform_instance_resolver = _postgres_resolver()

    def servers(**kwargs: Any) -> Iterator[Dict[str, Any]]:
        # Tableau often names a server after its address. The id is the upstream
        # table's database, so the lookup below runs on this address.
        yield {"id": "pg-reporting", "hostName": server, "name": server}

    with (
        mock.patch.object(source, "get_connection_objects", side_effect=servers),
        caplog.at_level(logging.DEBUG),
    ):
        source._populate_database_server_hostname_map()
        source._populate_database_server_hostname_map_for_registry()
        source.get_upstream_tables([_POSTGRES_TABLE], "ds", None, False)

    if "@" in server:
        assert not leaked_markers(*_shown(source, caplog)), server


@_SOURCE_SETTINGS
@given(_servers)
def test_initial_sql_never_fails_or_shows_user_info(
    site_source: Any, caplog: pytest.LogCaptureFixture, server: str
) -> None:
    caplog.clear()
    source = site_source(
        ingest_initial_sql=True, initial_sql_as_lineage=True, platform_instance_map={}
    )
    source.platform_instance_resolver = _postgres_resolver()
    # An XML attribute cannot hold a raw quote; the generators write none.
    tds = _TDS_WITH_INITIAL_SQL_ON_A_PORT.replace(
        b"server='db.example.com'",
        b"server='" + server.replace("&", "&amp;").encode() + b"'",
    )

    with caplog.at_level(logging.DEBUG):
        source._initial_sql_result_from_connections(
            extract_initial_sql_connections(tds),
            "urn:li:dataset:(urn:li:dataPlatform:tableau,ds,PROD)",
        )

    if "@" in server:
        assert not leaked_markers(*_shown(source, caplog)), server


def test_an_address_not_shown_still_resolves_and_reports_a_placeholder(
    site_source: Any, caplog: pytest.LogCaptureFixture
) -> None:
    # A server with a user property: the shape credentials before a property have.
    server = "db.example.com:5432;user=me@corp.com"
    source = site_source(platform_instance_map={"postgres": "recipe_pg"})
    source.platform_instance_resolver = _postgres_resolver()

    def servers(**kwargs: Any) -> Iterator[Dict[str, Any]]:
        yield {"id": "pg-reporting", "hostName": server, "name": "Reporting DB"}

    with (
        mock.patch.object(source, "get_connection_objects", side_effect=servers),
        caplog.at_level(logging.DEBUG),
    ):
        source._populate_database_server_hostname_map_for_registry()
        source.get_upstream_tables([_POSTGRES_TABLE], "ds", None, False)

    resolver_report = source.platform_instance_resolver.report
    # The claim was found: the recipe's instance disagrees with it, which is drift.
    assert [m.split(":", 1)[0] for m in resolver_report.drift] == [NOT_SHOWN]
    assert "corp.com" not in repr(_shown(source, caplog))


# Every Tableau server address a review raised: the address the registry looks up,
# whether it may be shown, or None for unreadable. Built in parts where the secret
# scanner would take a fixture for a credential.
@pytest.mark.parametrize(
    "server, expected, shown",
    [
        ("postgresql://db.example.com/tenant@archive", None, False),
        ("db.example.com/tenant@archive", None, False),
        ("jdbc:sqlserver://svc_user:12" + "34;db.example.com", None, False),
        ("jdbc:sqlserver://svc_user:12" + "34;x@db.example.com", None, False),
        # Looked up as written (a server with a user property has this shape), never
        # shown.
        (
            "jdbc:sqlserver://svc_user:12" + "34;user=x@db.example.com",
            "svc_user:12" + "34",
            False,
        ),
        ("postgres://u:p]x@db.example.com:5432/db", "db.example.com:5432", True),
        ("postgresql://admin:12" + "@frag34/x@db.example.com", None, False),
        ("postgresql://svc_user:1234?k=v@db.example.com", None, False),
        (
            "jdbc:sqlserver://DB.example.com:1433;user=me@corp.com",
            "db.example.com:1433",
            False,
        ),
        ("jdbc:sqlserver://db.example.com;password={a;b}", "db.example.com", True),
        ("jdbc:sqlserver://db.example.com;password={a}}b}", "db.example.com", True),
        (
            "jdbc:jtds:sqlserver://db.example.com:1433/app;user=me",
            "db.example.com:1433",
            True,
        ),
        ("db.example.com:5432;user=me@corp.com", "db.example.com:5432", False),
        (
            "postgresql://svc:pw" + "@db.example.com:5432/app",
            "db.example.com:5432",
            True,
        ),
        # Keyword strings, SQL Server's grammar, a trailing space.
        ("host=db.example.com user=usrx password=pwa" + "@pwz", "pwz", False),
        ("Server=db.example.com Uid=usrx Pwd=pwa" + "@pwz", "pwz", False),
        (
            "jdbc:sqlserver://;serverName=db.example.com;databaseName=x",
            "db.example.com",
            True,
        ),
        (
            "jdbc:sqlserver://;serverName=[2001:db8::1];portNumber=1433",
            "[2001:db8::1]:1433",
            True,
        ),
        (
            "jdbc:sqlserver://db.example.com:1433;integratedSecurity=true;"
            "serverSpn=MSSQLSvc/db.example.com:1433@CORP.COM",
            "db.example.com:1433",
            False,
        ),
        ("jdbc:sqlserver://svc" + "@db.example.com", None, False),
        ("jdbc:jtds:sqlserver://svc_user:12" + "34?db.example.com", None, False),
        ("postgresql://db.example.com ", "db.example.com", True),
        # SQL Server's instance and port properties, and braced values.
        (
            "jdbc:sqlserver://db.example.com;instanceName=inst",
            "db.example.com\\inst",
            True,
        ),
        (
            "jdbc:sqlserver://db.example.com;portNumber=1500",
            "db.example.com:1500",
            True,
        ),
        (
            "jdbc:sqlserver://;serverName={db.example.com};portNumber=1500",
            "db.example.com:1500",
            True,
        ),
        (
            "jdbc:jtds:sqlserver://db.example.com/app;instance=inst",
            "db.example.com\\inst",
            True,
        ),
        ("jdbc:sqlserver://[2001:db8::1]\\inst", None, False),
        ("jdbc:sqlserver://[2001:db8::1];instanceName=inst", None, False),
        ("jdbc:sqlserver://;serverName={db;x}", None, False),
        ("jdbc:sqlserver://;serverName={svc" + "@db.example.com}", None, False),
    ],
)
def test_tableau_addresses_from_reviews(
    server: str, expected: Optional[str], shown: bool
) -> None:
    if expected is None:
        with pytest.raises(ValueError):
            database_server_address(server)
        return
    address = database_server_address(server)
    assert isinstance(address, UnshownAddress) is not shown
    assert address == expected
    if not shown:
        assert "<" in str(_loggable_server_address(server))
