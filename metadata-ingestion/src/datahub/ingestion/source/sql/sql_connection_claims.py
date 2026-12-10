import logging
from dataclasses import dataclass
from typing import List, Sequence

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


def connection_address(config: BasicSQLAlchemyConfig) -> str:
    """The host and port the source connects to: ``sqlalchemy_uri`` takes precedence over
    ``host_port`` for connecting, so it does for the claim too."""
    if config.sqlalchemy_uri:
        try:
            url = make_url(config.sqlalchemy_uri)
        except Exception as e:
            logger.debug(f"Cannot read the host from sqlalchemy_uri: {e}")
            return config.host_port
        if url.host:
            # SQLAlchemy strips the brackets from an IPv6 host, and without them the
            # port cannot be told apart from the address.
            host = f"[{url.host}]" if ":" in url.host else url.host
            return f"{host}:{url.port}" if url.port else host
    return config.host_port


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
    address = connection_address(config)
    key = make_connection_key(address, platform=platform)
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
