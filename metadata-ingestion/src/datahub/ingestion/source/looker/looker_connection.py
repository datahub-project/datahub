import ipaddress
import logging
from typing import Optional, Set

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
    platform_instance_resolver: Optional[PlatformInstanceResolver],
    checked_connections: Set[str],
) -> Optional[LookerConnectionDefinition]:
    """``checked_connections`` holds the connections this run already compared with
    the registry, so the Looker API is asked for each one's host only once. The
    caller keeps it for the whole run."""
    if source_config.connection_to_platform_map is None:
        source_config.connection_to_platform_map = {}

    assert source_config.connection_to_platform_map is not None

    connection_def: Optional[LookerConnectionDefinition] = None
    env_is_default = "env" not in source_config.model_fields_set

    if connection in source_config.connection_to_platform_map:
        connection_def = source_config.connection_to_platform_map[connection]
        if (
            platform_instance_resolver is not None
            and connection not in checked_connections
        ):
            checked_connections.add(connection)
            _check_mapped_connection(
                connection,
                connection_def,
                looker_client,
                platform_instance_resolver,
                env_is_default,
            )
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
                checked_connections.add(connection)
                if platform_instance_resolver is not None:
                    _resolve_platform_instance(
                        connection,
                        connection_def,
                        looker_connection,
                        platform_instance_resolver,
                        env_is_default,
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


def _check_mapped_connection(
    connection: str,
    connection_def: LookerConnectionDefinition,
    looker_client: Optional[LookerAPI],
    resolver: PlatformInstanceResolver,
    env_is_default: bool,
) -> None:
    """Compares a connection the recipe maps itself with the registry. The mapping
    names no host, so the Looker API is asked for it when there is a client. A mapped
    instance still wins unless registry_overrides_config is set, but a claim that
    disagrees with it is reported as drift. Without a client, or when the call fails,
    the mapping is used as it is: it already answers the question, so this is never
    an error."""
    looker_connection: Optional[DBConnection] = None
    if looker_client is not None:
        try:
            looker_connection = looker_client.connection(connection)
        except Exception as e:
            logger.debug(f"Could not read connection {connection} from Looker: {e}")
    if looker_connection is None or not looker_connection.host:
        resolver.report.not_checked.add(connection)
        return
    _resolve_platform_instance(
        connection, connection_def, looker_connection, resolver, env_is_default
    )


def _resolve_platform_instance(
    connection: str,
    connection_def: LookerConnectionDefinition,
    looker_connection: DBConnection,
    resolver: PlatformInstanceResolver,
    env_is_default: bool,
) -> None:
    """Fills the instance (and env) of a connection from the claim the upstream
    platform's own connector made for the same server. An instance or env the recipe
    mapped is kept; the resolver reports a claim that disagrees with it as drift."""
    if not looker_connection.host:
        return
    host = looker_connection.host.strip()
    if _is_ipv6(host):
        host = f"[{host}]"
    port = (looker_connection.port or "").strip()
    # Looker may report a missing port as 0 or -1, as Tableau does. A host that already
    # carries its port keeps it.
    if port.isascii() and port.isdigit() and int(port) > 0 and _has_no_port(host):
        host = f"{host}:{port}"
    resolution = resolver.resolve(
        platform=connection_def.platform,
        connection=host,
        configured_instance=connection_def.platform_instance,
        label=f"Looker connection {looker_connection.name or connection}",
    )
    if not resolution.resolved:
        return
    connection_def.platform_instance = resolution.instance
    connection_def.platform_env = resolution.env_or(
        connection_def.platform_env,
        env_is_default and connection_def.platform_env is None,
    )


def _is_ipv6(text: str) -> bool:
    try:
        ipaddress.IPv6Address(text)
    except ValueError:
        return False
    return True


def _has_no_port(host: str) -> bool:
    return ":" not in (host.rpartition("]")[2] if host.startswith("[") else host)
