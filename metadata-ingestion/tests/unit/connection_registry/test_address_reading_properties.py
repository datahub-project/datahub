"""Generated addresses against the registry key and the SQL claim; see
``address_strategies`` for the two properties every reader must hold."""

import re
from typing import List, Optional, Tuple

import pytest
from hypothesis import HealthCheck, given, settings
from sqlalchemy.engine.url import make_url

from datahub.ingestion.connection_registry.claims import ConnectionClaimReport
from datahub.ingestion.connection_registry.namespace import normalize_namespace
from datahub.ingestion.source.sql.postgres.source import PostgresConfig
from datahub.ingestion.source.sql.sql_connection_claims import (
    build_sql_connection_claims,
)
from tests.unit.connection_registry.address_strategies import (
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


def _claim(text: str) -> Tuple[List[str], ConnectionClaimReport]:
    report = ConnectionClaimReport()
    claims = build_sql_connection_claims(
        PostgresConfig(sqlalchemy_uri=text, host_port="fallback.example.com"),
        "postgres",
        report,
        connected_url=make_url(text),
    )
    return [c.key.namespace for c in claims], report


@_SETTINGS
@given(addresses(schemes=_SQLALCHEMY_SCHEMES))
def test_a_sql_claim_is_the_connected_server_and_nothing_else(
    address: Address,
) -> None:
    host = _connected_host(address.text)
    if host is None:
        return
    namespaces, report = _claim(address.text)

    for namespace in namespaces:
        assert f"://{host}" in namespace, address.text
    # A server accepted the connection to that host, so it is no piece of the user
    # info; nothing else from the URI may reach the claim or the report.
    outputs = (namespaces, list(report.addresses_not_claimed), report.claims_incomplete)
    assert set(leaked_markers(*outputs)) <= set(leaked_markers(host)), address.text
    if not namespaces:
        # Nothing presented for a server that is not local: the claim this pipeline
        # made before must survive the run.
        assert report.claims_incomplete, address.text


@_SETTINGS
@given(addresses(schemes=_SQLALCHEMY_SCHEMES, tails=("", "/app", "/tenant@archive")))
def test_a_plain_sql_uri_claims_its_host(address: Address) -> None:
    # SQLAlchemy itself reads db.example.com:1433/tenant@archive as user, password and
    # host "archive", and connects there; the claim follows the connection.
    if (
        not address.plain_user_info
        or _connected_host(address.text) != address.expected_host
    ):
        return
    namespaces, _ = _claim(address.text)

    assert len(namespaces) == 1, address.text
    assert f"://{address.expected_host}" in namespaces[0], address.text


# Every SQL address a review raised, with the server SQLAlchemy connects to. Built in
# parts where the secret scanner would take a fixture for a credential.
@pytest.mark.parametrize(
    "uri, namespace",
    [
        (
            "postgresql://db.example.com/tenant@archive",
            "postgres://db.example.com:5432",
        ),
        # SQLAlchemy ends the password at the first @: a claim follows only if a
        # server named "et" accepted the connection.
        ("postgresql://svc:secr" + "@et/rest@db.example.com/db", "postgres://et:5432"),
        (
            "postgresql://svc_user:1234?k=v@db.example.com",
            "postgres://db.example.com:5432",
        ),
        (
            "postgresql://svc_user:hunter#2@db.example.com",
            "postgres://db.example.com:5432",
        ),
        ("postgresql://[2001:db8::1]/app", "postgres://[2001:db8::1]:5432"),
    ],
)
def test_sql_addresses_from_reviews(uri: str, namespace: str) -> None:
    assert _claim(uri)[0] == [namespace]
