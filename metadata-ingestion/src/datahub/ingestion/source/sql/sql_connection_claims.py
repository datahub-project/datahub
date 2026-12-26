import logging
from dataclasses import dataclass
from typing import List, Optional, Sequence

from sqlalchemy import text
from sqlalchemy.engine import Engine
from sqlalchemy.engine.url import URL

from datahub.ingestion.connection_registry.address_grammar import (
    UnreadableAddress,
    host_of_authority,
    read_authority,
)
from datahub.ingestion.connection_registry.claim_report import (
    ConnectionClaimReport,
)
from datahub.ingestion.connection_registry.claims import (
    ConnectionClaim,
    drop_local_addresses,
    make_fingerprint,
)
from datahub.ingestion.connection_registry.namespace import (
    ConnectionKey,
    make_connection_key,
    redshift_openlineage_namespace,
)
from datahub.ingestion.source.sql.sql_config import BasicSQLAlchemyConfig

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class FingerprintQuery:
    """A query returning one value that identifies the server itself, so a host rename
    can be recognized later. The claim records it as ``{kind}:{value}``."""

    kind: str
    sql: str
    # What the run report suggests when the query fails, usually a missing grant.
    hint: str


def read_fingerprint(engine: Engine, query: FingerprintQuery) -> str:
    # A connection of its own: on Postgres a failed query aborts the transaction it
    # ran in, which must not be the one ingestion goes on to use.
    with engine.connect() as conn:
        value = conn.execute(text(query.sql)).scalar()
    if value is None:
        raise ValueError(f"{query.sql} returned no value")
    return make_fingerprint(query.kind, value)


# Reported in place of a sqlalchemy_uri whose host may be a piece of its password.
UNREADABLE_URI_ADDRESS = "<sqlalchemy_uri: host not readable, not shown>"


def _url_address(url: URL) -> Optional[str]:
    if not url.host:
        return None
    # SQLAlchemy strips the brackets from an IPv6 host, and without them the port
    # cannot be told apart from the address.
    host = f"[{url.host}]" if ":" in url.host else url.host
    return f"{host}:{url.port}" if url.port else host


# Query parameters that send the driver somewhere other than the URL's host and port:
# libpq's, pymysql's (an option file can set host and port), ODBC's connect string and
# ClickHouse's failover hosts.
_REDIRECTING_QUERY_KEYS = frozenset(
    {
        "alt_hosts",
        "host",
        "hostaddr",
        "odbc_connect",
        "port",
        "read_default_file",
        "read_default_group",
        "service",
        "unix_socket",
    }
)


def _uri_names_the_connected_host(uri: str, connected_url: URL) -> bool:
    """Whether ``uri`` names the host the engine connected to however its user info is
    read. SQLAlchemy ends a password at its first @, so a password written with an
    unencoded @ connects somewhere else than meant (svc:secr@et/rest@db.example.com
    connects to "et"), and a successful connection does not tell which was meant. The
    registry's reader names a host only when every reading of the user info that names
    one names the same; the claim uses the connected host only when that is it. Some
    configs also rebuild the URL with another parser (urlsplit reads
    mysql://dbadmin:1234?x@db.example.com as host "dbadmin"), and then the connection
    does not settle which part was the password either."""
    try:
        authority = read_authority(uri)
    except UnreadableAddress:
        return False
    # Host names are compared without case: urlsplit lowercases them.
    return host_of_authority(authority) == (connected_url.host or "").lower()


def _not_claimable(report: ConnectionClaimReport, shown: str) -> List[ConnectionClaim]:
    report.addresses_not_claimed.append(shown)
    # The run cannot tell which server it presents, so it must not retire the claim it
    # made when the address could still be read.
    report.claims_incomplete = "The connection address could not be read."
    return []


def build_sql_connection_claims(
    config: BasicSQLAlchemyConfig,
    platform: str,
    report: ConnectionClaimReport,
    fingerprints: Sequence[str] = (),
    connected_url: Optional[URL] = None,
) -> List[ConnectionClaim]:
    """One claim for the whole server, whichever databases the recipe reads: a platform
    instance is the server, and dataset names already tell its databases apart. A
    local address is not claimed (see ``is_local_address``). A Redshift endpoint also
    claims its OpenLineage spelling, which jobs report instead of the endpoint.

    ``connected_url`` is the URL the source's engine connected with. Its host is the
    claim: a server accepted that connection, which settles a ``sqlalchemy_uri`` whose
    unencoded password or database name holds an ``@`` and could be read more than one
    way. A source that connects to ``host_port`` without SQLAlchemy passes None."""
    if connected_url is not None:
        if config.sqlalchemy_uri and not _uri_names_the_connected_host(
            config.sqlalchemy_uri, connected_url
        ):
            return _not_claimable(report, UNREADABLE_URI_ADDRESS)
        connected = _url_address(connected_url)
        redirected = _REDIRECTING_QUERY_KEYS & {k.lower() for k in connected_url.query}
        if connected is None or redirected:
            # The driver reached a host the URL does not name, or not the one it names:
            # SQLAlchemy passes query parameters over the URL's host and port (libpq's
            # host=, hostaddr=, service=; pymysql's unix_socket=), and an ODBC connect
            # string names its own. host_port may not be it either.
            return _not_claimable(report, "<connection URL without a usable host>")
        address = connected
    elif config.sqlalchemy_uri:
        # Nothing says which host the URI was read as.
        return _not_claimable(report, "<sqlalchemy_uri without a connection>")
    else:
        address = config.host_port
    key = make_connection_key(address, platform=platform)
    if key is None:
        # Only what follows the last @: an unencoded @ in a password leaves the rest of
        # it in the host SQLAlchemy reads.
        return _not_claimable(report, address.rpartition("@")[2])
    keys: List[ConnectionKey] = [key]
    alias = redshift_openlineage_namespace(key.namespace)
    alias_key = make_connection_key(alias) if alias else None
    if alias_key is not None:
        keys.append(alias_key)
    return drop_local_addresses(
        [
            ConnectionClaim(
                key=k,
                instance=config.platform_instance,
                env=config.env,
                fingerprints=tuple(fingerprints),
            )
            for k in keys
        ],
        report,
    )
