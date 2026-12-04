"""Connection claims for sources configured with ``host_port``: the server a recipe
connects to belongs to the recipe's platform instance."""

import logging
from typing import List, Optional

from sqlalchemy.engine.url import make_url

from datahub.ingestion.connection_registry.claims import ConnectionClaim
from datahub.ingestion.connection_registry.namespace import make_connection_key
from datahub.ingestion.source.sql.sql_config import BasicSQLAlchemyConfig

logger = logging.getLogger(__name__)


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


def sqlalchemy_uri_database(config: BasicSQLAlchemyConfig) -> Optional[str]:
    if not config.sqlalchemy_uri:
        return None
    try:
        return make_url(config.sqlalchemy_uri).database or None
    except Exception:
        return None


def build_sql_connection_claims(
    config: BasicSQLAlchemyConfig, platform: str, scope: Optional[str]
) -> List[ConnectionClaim]:
    """One claim for the server, scoped to the database when the recipe ingests only
    that one. The scope must be the first segment of the dataset names the source
    emits, since that is what a consumer looks up."""
    key = make_connection_key(
        connection_address(config), platform=platform, scope=scope
    )
    if key is None:
        return []
    return [ConnectionClaim(key=key, instance=config.platform_instance, env=config.env)]
