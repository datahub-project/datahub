import logging
from typing import Optional

from looker_sdk.error import SDKError
from looker_sdk.sdk.api40.models import DBConnection

from datahub.configuration.common import ConfigurationError
from datahub.ingestion.connection_registry.resolver import PlatformInstanceResolver
from datahub.ingestion.source.looker.looker_config import LookerConnectionDefinition
from datahub.ingestion.source.looker.looker_lib_wrapper import LookerAPI
from datahub.ingestion.source.looker.lookml_config import (
    LookMLSourceConfig,
    LookMLSourceReport,
)

logger = logging.getLogger(__name__)


def get_connection_def_based_on_connection_string(
    connection: str,
    source_config: LookMLSourceConfig,
    looker_client: Optional[LookerAPI],
    reporter: LookMLSourceReport,
    platform_instance_resolver: Optional[PlatformInstanceResolver] = None,
) -> Optional[LookerConnectionDefinition]:
    if source_config.connection_to_platform_map is None:
        source_config.connection_to_platform_map = {}

    assert source_config.connection_to_platform_map is not None

    connection_def: Optional[LookerConnectionDefinition] = None

    if connection in source_config.connection_to_platform_map:
        connection_def = source_config.connection_to_platform_map[connection]
    elif looker_client:
        try:
            looker_connection: DBConnection = looker_client.connection(connection)
        except SDKError:
            logger.error(
                f"Failed to retrieve connection {connection} from Looker. This usually happens when the "
                f"credentials provided are not admin credentials."
            )
        else:
            try:
                connection_def = LookerConnectionDefinition.from_looker_connection(
                    looker_connection
                )
                if platform_instance_resolver is not None:
                    _resolve_platform_instance(
                        connection_def,
                        looker_connection,
                        platform_instance_resolver,
                        env_is_default="env" not in source_config.model_fields_set,
                    )

                # Populate the cache (using the config map) to avoid calling looker again for this connection
                source_config.connection_to_platform_map[connection] = connection_def
            except ConfigurationError:
                reporter.warning(
                    f"connection-{connection}",
                    "Failed to load connection from Looker",
                    log=False,
                )

    return connection_def


def _resolve_platform_instance(
    connection_def: LookerConnectionDefinition,
    looker_connection: DBConnection,
    resolver: PlatformInstanceResolver,
    env_is_default: bool,
) -> None:
    """Fills the instance (and env) of a connection the recipe did not map, from the
    claim the upstream platform's own connector made for the same server."""
    if not looker_connection.host:
        return
    host = looker_connection.host
    if looker_connection.port:
        host = f"{host}:{looker_connection.port}"
    resolution = resolver.resolve(
        platform=connection_def.platform,
        connection=host,
        scope=connection_def.default_db,
    )
    if not resolution.resolved:
        return
    connection_def.platform_instance = resolution.instance
    connection_def.platform_env = resolution.env_or(
        connection_def.platform_env, env_is_default
    )
