import logging
from dataclasses import dataclass
from typing import List, Optional, Sequence

from sqlalchemy import text
from sqlalchemy.engine import Engine
from sqlalchemy.engine.url import make_url

from datahub.ingestion.connection_registry.claims import (
    ConnectionClaim,
    ConnectionClaimReport,
    drop_local_addresses,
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
    return f"{query.kind}:{value}".lower()


# Reported in place of an address whose user info and host cannot be told apart: any
# part of it may be a piece of the password.
UNREADABLE_URI_ADDRESS = "<sqlalchemy_uri: host not readable, not shown>"


def _uri_address(config: BasicSQLAlchemyConfig) -> Optional[str]:
    """The host and port SQLAlchemy connects to from ``sqlalchemy_uri``, or None when
    the URI names no host."""
    if not config.sqlalchemy_uri:
        return None
    try:
        url = make_url(config.sqlalchemy_uri)
    except Exception as e:
        logger.debug(f"Cannot read the host from sqlalchemy_uri: {e}")
        return None
    if not url.host:
        return None
    # SQLAlchemy strips the brackets from an IPv6 host, and without them the port
    # cannot be told apart from the address.
    host = f"[{url.host}]" if ":" in url.host else url.host
    return f"{host}:{url.port}" if url.port else host


def connection_address(config: BasicSQLAlchemyConfig) -> str:
    """The host and port the source connects to: ``sqlalchemy_uri`` takes precedence over
    ``host_port`` for connecting, so it does for the claim too."""
    return _uri_address(config) or config.host_port


def build_sql_connection_claims(
    config: BasicSQLAlchemyConfig,
    platform: str,
    report: ConnectionClaimReport,
    fingerprints: Sequence[str] = (),
) -> List[ConnectionClaim]:
    """One claim for the whole server, whichever databases the recipe reads: a platform
    instance is the server, and dataset names already tell its databases apart. A
    local address is not claimed (see ``is_local_address``). A Redshift endpoint also
    claims its OpenLineage spelling, which jobs report instead of the endpoint."""
    uri_address = _uri_address(config)
    address = uri_address or config.host_port
    key = make_connection_key(address, platform=platform)
    if (
        uri_address is not None
        and config.sqlalchemy_uri
        and make_connection_key(config.sqlalchemy_uri, platform=platform) != key
    ):
        # SQLAlchemy ends the password at the first @, the claim rule at the last one.
        # When they read different hosts from an unencoded password, either may be a
        # piece of it, so neither is claimed or shown.
        report.addresses_not_claimed.append(UNREADABLE_URI_ADDRESS)
        return []
    if key is None:
        # Only what follows the last @: an unencoded @ in a password leaves the rest of
        # it in the host SQLAlchemy reads.
        report.addresses_not_claimed.append(address.rpartition("@")[2])
        return []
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
