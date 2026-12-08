"""Connection claims for sources configured with ``host_port``: the server a recipe
connects to belongs to the recipe's platform instance."""

import logging
from dataclasses import dataclass
from typing import List, Sequence

from sqlalchemy import text
from sqlalchemy.engine import Engine
from sqlalchemy.engine.url import make_url

from datahub.ingestion.connection_registry.claims import (
    ConnectionClaim,
    ConnectionClaimReport,
    drop_shared_addresses,
)
from datahub.ingestion.connection_registry.namespace import make_connection_key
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
            return f"{url.host}:{url.port}" if url.port else url.host
    return config.host_port


def build_sql_connection_claims(
    config: BasicSQLAlchemyConfig,
    platform: str,
    report: ConnectionClaimReport,
    fingerprints: Sequence[str] = (),
) -> List[ConnectionClaim]:
    """One claim for the whole server, whichever databases the recipe reads: a platform
    instance is the server, and dataset names already tell its databases apart. A
    loopback or single-label host is not claimed (see ``names_one_server``)."""
    key = make_connection_key(connection_address(config), platform=platform)
    if key is None:
        return []
    return drop_shared_addresses(
        [
            ConnectionClaim(
                key=key,
                instance=config.platform_instance,
                env=config.env,
                fingerprints=tuple(fingerprints),
            )
        ],
        report,
    )
