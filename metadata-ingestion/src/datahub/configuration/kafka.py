from typing import Any

from pydantic import Field, field_validator, model_validator

from datahub.configuration.common import ConfigModel, ConfigurationError
from datahub.configuration.env_vars import (
    GMS_BASE_PATH,
    KAFKA_AUTO_REGISTER_SCHEMAS,
    KAFKA_SCHEMAREGISTRY_URL,
)
from datahub.configuration.kafka_consumer_config import KafkaOAuthCallbackResolver
from datahub.configuration.validate_host_port import validate_host_port


def _get_schema_registry_url() -> str:
    """Get schema registry URL with proper base path handling."""
    explicit_url = KAFKA_SCHEMAREGISTRY_URL.get()
    if explicit_url:
        return explicit_url

    base_path = GMS_BASE_PATH.get_as_str()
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
            validate_host_port(entry)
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
            values["auto_register_schemas"] = KAFKA_AUTO_REGISTER_SCHEMAS.get_as_bool()
        return values

    @field_validator("producer_config", mode="after")
    @classmethod
    def resolve_callback(cls, value: dict) -> dict:
        return _resolve_kafka_oauth_callback(value)
