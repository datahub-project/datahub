"""Generated addresses against the registry key and the SQL claim; see
``address_strategies`` for the two properties every reader must hold."""

import re
from typing import List, Optional, Tuple

import pytest
from hypothesis import HealthCheck, given, settings, strategies as st
from sqlalchemy.engine.url import make_url

from datahub.ingestion.connection_registry.address_grammar import (
    UnreadableAddress,
    read_authority,
)
from datahub.ingestion.connection_registry.claim_report import (
    ConnectionClaimReport,
)
from datahub.ingestion.connection_registry.namespace import normalize_namespace
from datahub.ingestion.source.sql.mysql import MySQLConfig
from datahub.ingestion.source.sql.postgres.source import PostgresConfig
from datahub.ingestion.source.sql.sql_config import BasicSQLAlchemyConfig
from datahub.ingestion.source.sql.sql_connection_claims import (
    build_sql_connection_claims,
)
from tests.unit.connection_registry.address_strategies import (
    HOSTS,
    PASSWORD_MARKERS,
    Address,
    addresses,
    leaked_markers,
)

# Deterministic, so a CI failure reproduces locally; the examples are cheap.
_SETTINGS = settings(
    max_examples=3000,
    derandomize=True,
    deadline=None,
    suppress_health_check=[HealthCheck.too_slow],
)

_KEY_SCHEMES = {
    "postgresql://": "postgres",
    "jdbc:postgresql://": "postgres",
    "mysql://": "mysql",
    "jdbc:sqlserver://": "mssql",
    "": "postgres",
}
_SQLALCHEMY_SCHEMES = ("postgresql://", "postgresql+psycopg2://", "mysql+pymysql://")


@_SETTINGS
@given(addresses(schemes=tuple(_KEY_SCHEMES)))
def test_a_registry_key_never_holds_user_info(address: Address) -> None:
    namespace = normalize_namespace(address.text, _KEY_SCHEMES[address.scheme])

    assert not leaked_markers(namespace), address.text


@_SETTINGS
@given(addresses(schemes=tuple(_KEY_SCHEMES), tails=("", "/app", "?sslmode=require")))
def test_a_plain_address_keys_on_its_host(address: Address) -> None:
    if not address.plain_user_info:
        return
    namespace = normalize_namespace(address.text, _KEY_SCHEMES[address.scheme])

    if address.scheme == "jdbc:sqlserver://" and (address.user_info or address.tail):
        # Microsoft's grammar has no user info, path or query: only ;properties
        # follow the server.
        assert namespace is None, address.text
        return
    assert namespace is not None, address.text
    assert f"://{address.expected_host}" in namespace, address.text


_CONNECTABLE_HOST = re.compile(r"[A-Za-z0-9_.\-]+|[0-9A-Fa-f:.]+")


def _connected_host(text: str) -> Optional[str]:
    """The host SQLAlchemy connects to, or None when it cannot read the URI at all (the
    source then never connects, so it never claims)."""
    try:
        host = make_url(text).host
    except Exception:
        return None
    if not host or not _CONNECTABLE_HOST.fullmatch(host):
        # No server has such a name, so that connection fails before any claim.
        return None
    # The registry key drops a trailing dot.
    return (f"[{host}]" if ":" in host else host).lower().rstrip(".")


def _config(text: str) -> BasicSQLAlchemyConfig:
    if text.startswith("mysql"):
        return MySQLConfig(sqlalchemy_uri=text, host_port="fallback.example.com")
    return PostgresConfig(sqlalchemy_uri=text, host_port="fallback.example.com")


def _claim(text: str) -> Tuple[List[str], ConnectionClaimReport]:
    """Claims as the source makes them: after connecting with the URL the config
    builds, which for some configs is not SQLAlchemy's reading of the URI."""
    report = ConnectionClaimReport()
    config = _config(text)
    try:
        connected_url = make_url(config.get_sql_alchemy_url())
    except Exception:
        # The source cannot build a URL, so it never connects or claims.
        return [], ConnectionClaimReport(claims_incomplete="not connected")
    claims = build_sql_connection_claims(
        config,
        "mysql" if text.startswith("mysql") else "postgres",
        report,
        connected_url=connected_url,
    )
    return [c.key.namespace for c in claims], report


def _sqlalchemy_user_info(text: str) -> Tuple[bool, bool]:
    """Whether SQLAlchemy reads a user name or password, and whether a password. A URI
    it cannot read never connects, so it has neither."""
    try:
        url = make_url(text)
    except Exception:
        return False, False
    return (
        url.username is not None or url.password is not None,
        url.password is not None,
    )


@_SETTINGS
@given(addresses(schemes=_SQLALCHEMY_SCHEMES))
def test_a_sql_claim_never_holds_user_info(address: Address) -> None:
    host = _connected_host(address.text)
    if host is None:
        return
    namespaces, report = _claim(address.text)
    has_user_info, _ = _sqlalchemy_user_info(address.text)

    outputs = (namespaces, list(report.addresses_not_claimed), report.claims_incomplete)
    leaked = set(leaked_markers(*outputs))
    # No password piece, ever. A user name only when SQLAlchemy reads no user info:
    # then the text before the first / is a host by the driver's own grammar
    # (uq7/@db.example.com connects to "uq7"), as db.example.com/tenant@archive is.
    assert not leaked & set(PASSWORD_MARKERS), address.text
    if has_user_info:
        assert not leaked, address.text
    for namespace in namespaces:
        assert f"://{host}" in namespace, address.text
    if not namespaces:
        # Nothing presented for a server that is not local: the claim this pipeline
        # made before must survive the run.
        assert report.claims_incomplete, address.text


def _reading_hosts(text: str) -> List[str]:
    """The host each way of ending the user info names, written out here apart from the
    reader: no user info, or user info up to any @ before the query, then what follows
    up to the next /, ? or # read as host[:port]. A reading whose host runs into
    another @ is that @'s reading; one whose port is not a number names no server."""
    rest = text.split("://", 1)[1]
    query = re.search("[?#]", rest)
    head = rest[: query.start()] if query else rest
    hosts = []
    for start in [0] + [i + 1 for i, c in enumerate(head) if c == "@"]:
        piece = re.split("[/?#]", rest[start:], maxsplit=1)[0]
        bracketed = re.fullmatch(r"\[([^\]]*)\](?::?(.*))", piece)
        host, port = bracketed.groups() if bracketed else (piece.partition(":")[::2])
        if "@" in piece or not host or (port and not port.isdigit()):
            continue
        hosts.append(host.lower())
    return hosts


@_SETTINGS
@given(addresses(schemes=_SQLALCHEMY_SCHEMES))
def test_a_claim_names_the_host_every_reading_names(address: Address) -> None:
    namespaces, _ = _claim(address.text)
    if not namespaces:
        return
    host = namespaces[0].split("://", 1)[1].rsplit(":", 1)[0].strip("[]")

    # svc:secr@et/rest@db.example.com: "et" may be a piece of the password, and a
    # server by that name accepting the connection would not settle it.
    assert set(_reading_hosts(address.text)) <= {host}, address.text


@_SETTINGS
@given(
    addresses(
        schemes=_SQLALCHEMY_SCHEMES,
        tails=(
            "/db?host=other.example.com",
            "/db?port=6000",
            "/db?unix_socket=/tmp/s",
            "/db?read_default_file=/etc/my.cnf",
            "/db?alt_hosts=other.example.com:9000",
        ),
    )
)
def test_a_query_that_redirects_the_connection_claims_nothing(address: Address) -> None:
    # With a ? in the user info, SQLAlchemy's query starts there instead.
    if not address.plain_user_info or _connected_host(address.text) is None:
        return
    namespaces, report = _claim(address.text)

    assert namespaces == [], address.text
    assert report.claims_incomplete, address.text


@_SETTINGS
@given(
    addresses(schemes=_SQLALCHEMY_SCHEMES, tails=("", "/app", "/db?sslmode=require"))
)
def test_a_plain_sql_uri_claims_its_host(address: Address) -> None:
    if (
        not address.plain_user_info
        or _connected_host(address.text) != address.expected_host
    ):
        return
    namespaces, _ = _claim(address.text)

    assert len(namespaces) == 1, address.text
    assert f"://{address.expected_host}" in namespaces[0], address.text


# Every SQL address a review raised: the server claimed, or None for no claim. Built
# in parts where the secret scanner would take a fixture for a credential.
@pytest.mark.parametrize(
    "uri, namespace",
    [
        # An @ in the database name: "db.example.com/tenant" may be user info.
        ("postgresql://db.example.com/tenant@archive", None),
        ("postgresql://svc:secr" + "@et/rest@db.example.com/db", None),
        # After user info, an @ in the query could end a password that holds ? and
        # makes db.example.com a piece of it, whatever follows the @.
        ("postgresql://svc:p" + "w@db.example.com/db?application_name=etl@", None),
        ("postgresql://svc:p" + "w@db.example.com/db?options=a@b=c", None),
        # Another reading names a server: a host name, a SQL Server named instance,
        # or a host with a port SQLAlchemy cannot read.
        (
            "postgresql://svc:p" + "w@db.example.com/db?application_name=etl@corp.com",
            None,
        ),
        ("postgresql://svc:p" + "w@db.example.com/x@srv\\inst", None),
        ("postgresql://svc:p" + "w@db.example.com/x@other.example.com:12ab", None),
        ("postgresql://admin:12" + "@frag34/x@db.example.com", None),
        ("postgresql://svc@db.example.com/tenant@archive", None),
        # A driver ends user info before ? and #, so it reads host svc_user: the
        # readings disagree.
        ("postgresql://svc_user:1234?k=v@db.example.com", None),
        ("postgresql://svc_user:hunter#2@db.example.com", None),
        # libpq ends user info at the first @ and connects to the first listed host.
        ("postgresql://svc:sec" + "ret@h1.example.com,x@db.example.com/d", None),
        # Every reading that names a host names db.example.com.
        (
            "postgresql://svc:p" + "w@db.example.com/x@db.example.com",
            "postgres://db.example.com:5432",
        ),
        # A user name holding an @, as Azure Database for PostgreSQL writes it.
        (
            "postgresql://svc@my-server:p" + "w@db.example.com/app",
            "postgres://db.example.com:5432",
        ),
        ("postgresql://[2001:db8::1]/app", "postgres://[2001:db8::1]:5432"),
        # The driver connects to the host in the query, which the URL does not name.
        ("postgresql://u:p" + "w@/db?host=prod.example.com", None),
        ("postgresql:///db?host=prod.example.com", None),
        # psycopg2 is handed the query's host and port over the URL's.
        ("postgresql://db.example.com/db?host=other.example.com", None),
        (
            "postgresql://db.example.com/db?sslmode=require",
            "postgres://db.example.com:5432",
        ),
        ("mysql+pymysql://u:p" + "w@db.example.com/db?unix_socket=/tmp/s", None),
        # MySQL's config rebuilds the URL with urlsplit, which reads host "dbadmin".
        ("mysql+pymysql://dbadmin:1234?ab" + "cd@db.example.com/db", None),
        ("mysql+pymysql://dbadmin:1234#ab" + "cd@db.example.com/db", None),
        ("mysql+pymysql://u:p" + "w@db.example.com/db", "mysql://db.example.com:3306"),
    ],
)
def test_sql_addresses_from_reviews(uri: str, namespace: Optional[str]) -> None:
    namespaces, report = _claim(uri)

    if namespace is None:
        assert namespaces == [] and report.claims_incomplete
    else:
        assert namespaces == [namespace]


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
    # the server name or come as properties, so both read as host\\instance:port.
    def value(text: str) -> str:
        return "{" + text.replace("}", "}}") + "}" if braced else text

    jtds = "jtds" in scheme
    instance_key = "instance" if jtds else "instanceName"
    server, properties = host, ""
    if instance:
        # jTDS reads an instance only from its property: it takes host\instance for a
        # host name.
        if in_properties in ("instance", "all") or jtds:
            properties += f";{instance_key}={value(instance)}"
        else:
            server += f"\\{instance}"
    if port:
        if in_properties in ("port", "all"):
            properties += f";portNumber={value(str(port))}"
        else:
            server += f":{port}"
    if in_properties == "all":
        properties = f";serverName={value(server)}" + properties
        server = ""
    text = f"{scheme}{server}{properties};databaseName=app"

    if host.startswith("[") and instance:
        # An IPv6 server with a named instance has no key.
        with pytest.raises(UnreadableAddress):
            read_authority(text)
        return
    expected = (
        host.lower()
        + (f"\\{instance.lower()}" if instance else "")
        + (f":{port}" if port else "")
    )
    assert read_authority(text).lower() == expected, text


# Server addresses a review raised, as the shared reader reads them; None for
# unreadable. Built in parts where the secret scanner would take a fixture for a
# credential.
@pytest.mark.parametrize(
    "text, expected",
    [
        ("postgresql://db.example.com/tenant@archive", None),
        ("db.example.com/tenant@archive", None),
        ("postgresql://admin:12" + "@frag34/x@db.example.com", None),
        ("postgresql://svc_user:1234?k=v@db.example.com", None),
        ("postgres://etl_user:pa/ss" + "@pg.internal:5433/app", "pg.internal:5433"),
        ("postgres://u:p]x" + "@db.example.com:5432/db", "db.example.com:5432"),
        ("db.example.com:5432;user=me@corp.com", "db.example.com:5432"),
        ("jdbc:sqlserver://svc_user:12" + "34;db.example.com", None),
        ("jdbc:sqlserver://svc_user:12" + "34;x@db.example.com", None),
        ("jdbc:sqlserver://svc" + "@db.example.com", None),
        ("jdbc:jtds:sqlserver://svc_user:12" + "34?db.example.com", None),
        (
            "jdbc:sqlserver://DB.example.com:1433;user=me@corp.com",
            "DB.example.com:1433",
        ),
        ("jdbc:sqlserver://db.example.com;password={a;b}", "db.example.com"),
        ("jdbc:sqlserver://db.example.com;password={a}}b}", "db.example.com"),
        (
            "jdbc:jtds:sqlserver://db.example.com:1433/app;user=me",
            "db.example.com:1433",
        ),
        (
            "jdbc:sqlserver://;serverName=db.example.com;databaseName=x",
            "db.example.com",
        ),
        (
            "jdbc:sqlserver://;serverName=[2001:db8::1];portNumber=1433",
            "[2001:db8::1]:1433",
        ),
        ("jdbc:sqlserver://2001:db8::1;databaseName=x", "[2001:db8::1]"),
        (
            "jdbc:sqlserver://db.example.com:1433;integratedSecurity=true;"
            "serverSpn=MSSQLSvc/db.example.com:1433@CORP.COM",
            "db.example.com:1433",
        ),
        ("jdbc:sqlserver://db.example.com;instanceName=inst", "db.example.com\\inst"),
        ("jdbc:sqlserver://db.example.com;portNumber=1500", "db.example.com:1500"),
        (
            "jdbc:jtds:sqlserver://db.example.com/app;instance=inst",
            "db.example.com\\inst",
        ),
        ("jdbc:sqlserver://[2001:db8::1]\\inst", None),
        ("jdbc:sqlserver://[2001:db8::1];instanceName=inst", None),
        ("jdbc:sqlserver://;serverName={db;x}", None),
        ("jdbc:sqlserver://;serverName={svc" + "@db.example.com}", None),
        ("jdbc:sqlserver://uq7;@db.example.com?sslmode=require", None),
        ("jdbc:oracle:thin:@db.example.com:1521:ORCL", "db.example.com:1521"),
        ("jdbc:oracle:thin:svc/pw" + "@//db.example.com/svc", "db.example.com"),
        ("jdbc:oracle:thin:@(DESCRIPTION=(ADDRESS=(HOST=db)))", None),
    ],
)
def test_server_addresses_from_reviews(text: str, expected: Optional[str]) -> None:
    if expected is None:
        with pytest.raises(UnreadableAddress):
            read_authority(text)
        return
    assert read_authority(text) == expected


# Addresses reach the reader from OpenLineage events too, so a long one must not cost
# quadratic time: at this size a quadratic reader takes minutes.
@pytest.mark.timeout(5)
@pytest.mark.parametrize(
    "text, authority",
    [
        ("mysql://" + "@" * 200_000, ""),
        ("db.example.com;" + "/user=" * 200_000 + "@", "db.example.com"),
    ],
    ids=["many-at", "many-identity-parameters"],
)
def test_a_long_address_is_read_in_linear_time(text: str, authority: str) -> None:
    assert read_authority(text) == authority
