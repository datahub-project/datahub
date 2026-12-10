import logging
from dataclasses import dataclass
from typing import List, Optional, Sequence

from sqlalchemy import text
from sqlalchemy.engine import Engine
from sqlalchemy.engine.url import URL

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


def _url_address(url: URL) -> Optional[str]:
    if not url.host:
        return None
    # SQLAlchemy strips the brackets from an IPv6 host, and without them the port
    # cannot be told apart from the address.
    host = f"[{url.host}]" if ":" in url.host else url.host
    return f"{host}:{url.port}" if url.port else host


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
        address = _url_address(connected_url) or config.host_port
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
