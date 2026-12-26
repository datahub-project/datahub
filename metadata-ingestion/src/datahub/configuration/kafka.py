import ipaddress
import re
from typing import Any, Optional, Tuple

from pydantic import Field, field_validator, model_validator

from datahub.configuration.common import ConfigModel, ConfigurationError
from datahub.configuration.env_vars import (
    get_gms_base_path,
    get_kafka_auto_register_schemas,
    get_kafka_schema_registry_url,
)
from datahub.configuration.kafka_consumer_config import KafkaOAuthCallbackResolver
from datahub.configuration.validate_host_port import validate_host_port


def _get_schema_registry_url() -> str:
    """Get schema registry URL with proper base path handling."""
    explicit_url = get_kafka_schema_registry_url()
    if explicit_url:
        return explicit_url

    base_path = get_gms_base_path()
    if base_path in ("/", ""):
        base_path = ""

    return f"http://localhost:8080{base_path}/schema-registry/api/"


def _resolve_kafka_oauth_callback(config: dict) -> dict:
    """
    Resolve OAuth callback string paths to callable functions.

    This helper resolves the oauth_cb configuration parameter from a string
    path (e.g., "module:function") to an actual callable function. This is
    used for OAuth authentication mechanisms like AWS MSK IAM.

    Args:
        config: Dictionary that may contain an oauth_cb key with a string value

    Returns:
        The config dictionary with oauth_cb resolved to a callable if present

    Raises:
        ConfigurationError: If oauth_cb validation or resolution fails
    """
    if KafkaOAuthCallbackResolver.is_callable_config(config):
        try:
            config = KafkaOAuthCallbackResolver(config).callable_config()
        except Exception as e:
            raise ConfigurationError(e) from e
    return config


class _KafkaConnectionConfig(ConfigModel):
    # bootstrap servers
    bootstrap: str = "localhost:9092"

    # schema registry location
    schema_registry_url: str = Field(
        default_factory=_get_schema_registry_url,
        description="Schema registry URL. Can be overridden with KAFKA_SCHEMAREGISTRY_URL environment variable, or will use DATAHUB_GMS_BASE_PATH if not set.",
    )

    schema_registry_config: dict = Field(
        default_factory=dict,
        description="Extra schema registry config serialized as JSON. These options will be passed into Kafka's SchemaRegistryClient. https://docs.confluent.io/platform/current/clients/confluent-kafka-python/html/index.html?#schemaregistryclient",
    )

    client_timeout_seconds: int = Field(
        default=60,
        description="The request timeout used when interacting with the Kafka APIs.",
    )

    @field_validator("bootstrap", mode="after")
    @classmethod
    def bootstrap_host_colon_port_comma(cls, val: str) -> str:
        for entry in val.split(","):
            # The sink, the emitter, Actions and Airflow share this validator, so it
            # keeps accepting what it accepted before and adds the IPv6 forms the
            # client reads. Connection claims parse strictly and drop the rest.
            try:
                validate_host_port(entry)
            except AssertionError:
                if not _is_ipv6_bootstrap_entry(entry):
                    raise
        return val


class KafkaConsumerConnectionConfig(_KafkaConnectionConfig):
    """Configuration class for holding connectivity information for Kafka consumers"""

    consumer_config: dict = Field(
        default_factory=dict,
        description="Extra consumer config serialized as JSON. These options will be passed into Kafka's DeserializingConsumer. See https://docs.confluent.io/platform/current/clients/confluent-kafka-python/html/index.html#deserializingconsumer and https://github.com/edenhill/librdkafka/blob/master/CONFIGURATION.md .",
    )

    @field_validator("consumer_config", mode="after")
    @classmethod
    def resolve_callback(cls, value: dict) -> dict:
        return _resolve_kafka_oauth_callback(value)


class KafkaProducerConnectionConfig(_KafkaConnectionConfig):
    """Configuration class for holding connectivity information for Kafka producers"""

    producer_config: dict = Field(
        default_factory=dict,
        description="Extra producer config serialized as JSON. These options will be passed into Kafka's SerializingProducer. See https://docs.confluent.io/platform/current/clients/confluent-kafka-python/html/index.html#serializingproducer and https://github.com/edenhill/librdkafka/blob/master/CONFIGURATION.md .",
    )

    auto_register_schemas: bool = Field(
        default=True,
        description=(
            "Whether to automatically register the MetadataChangeProposal schema "
            "with the Schema Registry. Set to false when the Schema Registry is "
            "read-only for the ingestion user; the schema must then be pre-registered "
            "under the '<topic>-value' subject, and the emitter verifies it exists "
            "at startup. MetadataChangeEvents are published as MCPs. "
            "Can also be set via the DATAHUB_KAFKA_AUTO_REGISTER_SCHEMAS environment "
            "variable; an explicit recipe value takes precedence."
        ),
    )

    @model_validator(mode="before")
    @classmethod
    def _apply_env_var_defaults(cls, values: Any) -> Any:
        # Pydantic cannot serialize a default_factory into the config schema, so the
        # field default is the literal True (what the docs table shows). The env var
        # applies only when the recipe omits the field; an explicit value wins.
        if isinstance(values, dict) and "auto_register_schemas" not in values:
            # Copy so applying the env-var default does not mutate the caller's mapping.
            values = dict(values)
            values["auto_register_schemas"] = get_kafka_auto_register_schemas()
        return values

    @field_validator("producer_config", mode="after")
    @classmethod
    def resolve_callback(cls, value: dict) -> dict:
        return _resolve_kafka_oauth_callback(value)


# librdkafka's port for a bootstrap entry that names none.
KAFKA_DEFAULT_PORT = 9092

_HOSTNAME = re.compile(r"^[\w\-\.]+$")


def parse_kafka_bootstrap_entry(entry: str) -> Tuple[str, Optional[int]]:
    """One bootstrap entry as librdkafka reads it: ``host``, ``host:port``, ``[ipv6]``
    or ``[ipv6]:port``, and an unbracketed entry with several colons as one IPv6 host
    on the default port. Raises ValueError for an entry the client can't read, so
    validation and connection claims agree on which server an entry names."""
    # librdkafka skips ASCII spaces before an entry ("a:9092, b:9092") and keeps any
    # other whitespace, so a host or port with whitespace left in it names no server
    # we can claim.
    entry = entry.lstrip(" ")
    if any(c.isspace() for c in entry):
        raise ValueError(f"whitespace inside or after the entry, found {entry!r}")
    if entry.startswith("["):
        host, bracket, rest = entry[1:].partition("]")
        if not bracket:
            raise ValueError(f"unclosed bracket in {entry}")
        ipaddress.IPv6Address(host)
        if not rest:
            return host, None
        if not rest.startswith(":"):
            raise ValueError(f"expected :port after the bracket, found {rest}")
        return host, _port(rest[1:])
    if entry.count(":") > 1:
        ipaddress.IPv6Address(entry)
        return entry, None
    host, colon, port = entry.partition(":")
    if not _HOSTNAME.match(host):
        raise ValueError(f"host contains bad characters, found {host}")
    if not colon:
        return host, None
    return host, _port(port)


def _port(port: str) -> int:
    """An explicit port as librdkafka reads it: ASCII digits only. Anything else,
    including an empty port, reads as port 0, which no broker listens on, so it is
    rejected rather than taken as the default."""
    if not (port.isascii() and port.isdigit()) or not 1 <= int(port) <= 65535:
        raise ValueError(f"port must be 1-65535 in ASCII digits, found {port!r}")
    return int(port)


def _is_ipv6_bootstrap_entry(entry: str) -> bool:
    """``[ipv6]``, ``[ipv6]:port`` or a bare IPv6 host, written with no spaces: the
    forms the Kafka client reads that the older host:port check rejects."""
    if entry != entry.strip() or not (entry.startswith("[") or entry.count(":") > 1):
        return False
    try:
        parse_kafka_bootstrap_entry(entry)
    except ValueError:
        return False
    return True
