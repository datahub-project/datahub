import warnings
from typing import Any, Dict, Optional

from pydantic import (
    Field,
    PositiveFloat,
    PositiveInt,
    SecretStr,
    field_validator,
    model_validator,
)
from typing_extensions import Annotated

from datahub.configuration.common import (
    AllowDenyPattern,
    ConfigModel,
    ConfigurationWarning,
    Filters,
)
from datahub.configuration.kafka import KafkaConsumerConnectionConfig
from datahub.configuration.source_common import (
    DatasetSourceConfigMixin,
    LowerCaseDatasetUrnConfigMixin,
)
from datahub.ingestion.connection_registry.config import (
    PlatformInstanceRegistryProducerConfigMixin,
)
from datahub.ingestion.source.common.subtypes import DatasetSubTypes
from datahub.ingestion.source.confluent.config import ConfluentStreamCatalogConfig
from datahub.ingestion.source.kafka.kafka_constants import (
    DEFAULT_BATCH_SIZE,
    DEFAULT_MAX_MESSAGES_PER_TOPIC,
    DEFAULT_MAX_SAMPLE_TIME_SECONDS,
    DEFAULT_SAMPLE_SIZE,
    SCHEMA_REGISTRY_BASIC_AUTH_KEY,
    OffsetResetStrategy,
    SamplingStrategy,
    WriteSemantics,
)
from datahub.ingestion.source.profiling.config import ProfilingConfig
from datahub.ingestion.source.state.stale_entity_removal_handler import (
    StatefulStaleMetadataRemovalConfig,
)
from datahub.ingestion.source.state.stateful_ingestion_base import (
    StatefulIngestionConfigBase,
)
from datahub.ingestion.source_config.operation_config import is_profiling_enabled
from datahub.masking.secret_registry import SecretRegistry
from datahub.utilities.global_warning_util import add_global_warning
from datahub.utilities.str_enum import StrEnum


class ConfluentCloudProvider(StrEnum):
    AWS = "aws"
    GCP = "gcp"
    AZURE = "azure"


def _normalize_endpoint(endpoint: str, field: str, *, require_https: bool) -> str:
    if require_https and not endpoint.lower().startswith("https://"):
        raise ValueError(
            f"Configuration error: '{field}' must use HTTPS "
            f"to protect credentials in transit. Got: '{endpoint}'."
        )
    return endpoint.rstrip("/")


def _secret_configured(value: Optional[SecretStr]) -> bool:
    return value is not None and bool(value.get_secret_value().strip())


def _require_secret_pair(
    api_key: Optional[SecretStr],
    api_secret: Optional[SecretStr],
    prefix: str,
    *,
    required: bool,
) -> None:
    key_set = _secret_configured(api_key)
    secret_set = _secret_configured(api_secret)
    if required and not (key_set and secret_set):
        raise ValueError(
            f"Configuration error: '{prefix}.api_key' and '{prefix}.api_secret' must both be set."
        )
    if key_set != secret_set:
        raise ValueError(
            f"Configuration error: '{prefix}.api_key' and '{prefix}.api_secret' must be provided together."
        )


class SchemaResolutionFallback(ConfigModel):
    enabled: bool = Field(
        default=False,
        description="Enable comprehensive schema resolution with multiple fallback strategies for topics where schema registry lookup fails.",
    )

    sample_timeout_seconds: PositiveFloat = Field(
        default=2.0,
        description="Maximum time to spend sampling messages from a single topic (in seconds) for record name extraction and schema inference. Must be positive.",
    )
    offset_reset_strategy: OffsetResetStrategy = Field(
        default=OffsetResetStrategy.HYBRID,
        description="Where to start reading when sampling messages for schema inference: 'earliest' (scan from beginning), 'latest' (recent messages only), or 'hybrid' (try latest first, fallback to earliest). Distinct from the profiler's `sampling_strategy`.",
    )
    max_messages_per_topic: PositiveInt = Field(
        default=DEFAULT_MAX_MESSAGES_PER_TOPIC,
        description="Maximum number of messages to sample per topic for record name extraction and schema inference. Must be positive.",
    )


class ProfilerConfig(ProfilingConfig):
    max_sample_time_seconds: PositiveInt = Field(
        default=DEFAULT_MAX_SAMPLE_TIME_SECONDS,
        description="Maximum time to spend sampling messages in seconds. Must be positive.",
    )
    sampling_strategy: SamplingStrategy = Field(
        default=SamplingStrategy.LATEST,
        description="Strategy for sampling messages: 'latest' (from end of topic), 'random' (random offsets), 'stratified' (evenly distributed), 'full' (entire topic, respects sample_size)",
    )
    batch_size: PositiveInt = Field(
        default=DEFAULT_BATCH_SIZE,
        description="Number of messages to fetch in a single batch (for more efficient reading). Must be positive.",
    )

    sample_size: PositiveInt = Field(
        default=DEFAULT_SAMPLE_SIZE,
        description="Number of messages to sample for profiling. Higher values provide more accurate statistics but take longer to process. Must be positive.",
    )


class FlinkLineageConfig(ConfigModel):
    enabled: bool = Field(
        default=False,
        description="Emit topic-to-topic lineage from Confluent Cloud Flink SQL statements. Each "
        "`INSERT INTO sink SELECT ... FROM source` statement is a DataJob on the `flink` "
        "platform mapping the source topics to the sink topic. Requires a Flink API key.",
    )
    organization_id: Optional[str] = Field(
        default=None, description="Confluent Cloud organization id."
    )
    environment_id: Optional[str] = Field(
        default=None,
        description="Confluent Cloud environment id, e.g. `env-xxxxx`. Flink calls an "
        "environment a catalog.",
    )
    environment_name: Optional[str] = Field(
        default=None,
        description="Display name of the environment, if statements refer to the Flink "
        "catalog by name rather than by id.",
    )
    kafka_cluster_id: Optional[str] = Field(
        default=None,
        description="Id of the Kafka cluster this recipe ingests, e.g. `lkc-xxxxx`. Flink "
        "calls a cluster a database. Only tables in this environment and cluster are "
        "mapped to topics; statements reading or writing other clusters lose those edges. "
        "Defaults to `confluent_catalog.cluster_id`.",
    )
    kafka_cluster_name: Optional[str] = Field(
        default=None,
        description="Display name of the Kafka cluster, if statements refer to the Flink "
        "database by name rather than by id.",
    )
    include_non_running_statements: bool = Field(
        default=False,
        description="Also emit lineage for statements that no longer run (STOPPED, "
        "COMPLETED, FAILED, DELETING). Off by default so lineage reflects live "
        "pipelines; PENDING, RUNNING, DEGRADED, FAILING and STOPPING statements are "
        "always read.",
    )
    region: Optional[str] = Field(
        default=None,
        description="Confluent Cloud region, e.g. `us-east-1`. Used to build the Flink REST host "
        "`https://flink.<region>.<cloud>.confluent.cloud` unless `endpoint` is set.",
    )
    cloud: Optional[ConfluentCloudProvider] = Field(
        default=None, description="Confluent Cloud provider: `aws`, `gcp`, or `azure`."
    )
    endpoint: Optional[str] = Field(
        default=None,
        description="Optional explicit Flink REST base URL, overriding the region/cloud-derived host.",
    )
    compute_pool_id: Optional[str] = Field(
        default=None,
        description="Optional Flink compute pool id to restrict statements to a single pool.",
    )
    api_key: Optional[SecretStr] = Field(
        default=None,
        description="Flink API key for the environment's cloud region (Basic auth against "
        "the Flink REST API). A Cloud resource-management or Kafka cluster key is rejected.",
    )
    api_secret: Optional[SecretStr] = Field(
        default=None, description="Secret of the Flink API key."
    )
    timeout_seconds: PositiveInt = Field(
        default=30, description="Timeout in seconds for each Flink REST request."
    )

    @field_validator("cloud", mode="before")
    @classmethod
    def lowercase_cloud(cls, value: object) -> object:
        return value.lower() if isinstance(value, str) else value

    @model_validator(mode="after")
    def validate_flink(self) -> "FlinkLineageConfig":
        if not self.enabled:
            return self
        if self.endpoint:
            self.endpoint = _normalize_endpoint(
                self.endpoint,
                "stream_processing_lineage.flink.endpoint",
                require_https=True,
            )
        elif not (self.region and self.cloud):
            raise ValueError(
                "Configuration error: 'stream_processing_lineage.flink.enabled' is true but the "
                "Flink REST host cannot be resolved. Set either 'endpoint' or both 'region' and 'cloud'."
            )
        missing = [
            name
            for name, value in (
                ("organization_id", self.organization_id),
                ("environment_id", self.environment_id),
            )
            if not value
        ]
        if missing:
            raise ValueError(
                "Configuration error: 'stream_processing_lineage.flink.enabled' is true but "
                f"{', '.join(repr(f'stream_processing_lineage.flink.{name}') for name in missing)} "
                f"{'is' if len(missing) == 1 else 'are'} not set."
            )
        _require_secret_pair(
            self.api_key,
            self.api_secret,
            "stream_processing_lineage.flink",
            required=True,
        )
        return self


class StreamProcessingLineageConfig(ConfigModel):
    flink: FlinkLineageConfig = Field(
        default_factory=FlinkLineageConfig,
        description="Confluent Cloud Flink SQL statements to read topic lineage from.",
    )
    include_column_lineage: bool = Field(
        default=True,
        description="Parse Flink SQL to emit best-effort column-level lineage, resolving "
        "topic schemas from DataHub when available.",
    )


class KafkaConfluentCatalogConfig(ConfluentStreamCatalogConfig):
    cluster_id: Optional[str] = Field(
        default=None,
        description="Kafka cluster id, e.g. `lkc-xxxxx`. Only needed when the environment "
        "behind this Schema Registry holds more than one Kafka cluster, since the catalog "
        "covers the whole environment and topic names can repeat across clusters.",
    )
    include_lineage: bool = Field(
        default=False,
        description="Emit topic-to-topic lineage from Stream Catalog cluster links (mirror "
        "topics). A mirror topic gets an upstream edge to its source topic only when the "
        "source topic's cluster is `cluster_id` or is listed in "
        "`cluster_id_to_platform_instance`; other mirror topics are skipped and reported. "
        "Connector and external-system lineage is handled by the kafka-connect source.",
    )
    cluster_id_to_platform_instance: Dict[str, str] = Field(
        default_factory=dict,
        description="Map of source Kafka cluster id (e.g. `lkc-xxxxx`) to the "
        "`platform_instance` that the recipe ingesting that cluster uses. Mirror topics "
        "live in a different cluster from their source, so the upstream topic URN needs "
        "the source cluster's platform instance (an empty string if that recipe sets "
        "none); without a mapping no edge is emitted. The upstream URN uses this "
        "recipe's `env`, so both recipes must use the same `env`.",
    )
    include_owners: bool = Field(
        default=False,
        description="Emit the Stream Catalog topic owner as a DataHub technical owner. Requires "
        "the topic's `ownerEmail` to be set in Confluent, since the owner display name alone "
        "cannot identify a user. Honours `strip_user_ids_from_email`, and is merged with "
        "`meta_mapping` owners. Off by default because the emitted ownership aspect replaces "
        "owners added in the DataHub UI.",
    )
    include_descriptions: bool = Field(
        default=True,
        description="Use the Stream Catalog topic description as the dataset description "
        "for topics whose schema does not supply one. A description parsed from the Avro "
        "schema's `doc` field takes precedence, so enabling this only fills gaps.",
    )
    include_timestamps: bool = Field(
        default=True,
        description="Emit the Stream Catalog topic's creation and last-modified times as "
        "the dataset's source-platform timestamps.",
    )

    @model_validator(mode="after")
    def validate_mirror_lineage(self) -> "KafkaConfluentCatalogConfig":
        if not self.include_lineage:
            return self
        if not self.enabled:
            message = (
                "confluent_catalog.include_lineage is set but confluent_catalog.enabled "
                "is false, so no mirror-topic lineage is emitted."
            )
            add_global_warning(message)
            warnings.warn(message, ConfigurationWarning, stacklevel=2)
            return self
        if not self.cluster_id and not self.cluster_id_to_platform_instance:
            raise ValueError(
                "confluent_catalog.include_lineage needs "
                "confluent_catalog.cluster_id_to_platform_instance (or cluster_id): "
                "without them no mirror topic's source cluster can be placed."
            )
        return self


class KafkaSourceConfig(
    StatefulIngestionConfigBase,
    DatasetSourceConfigMixin,
    LowerCaseDatasetUrnConfigMixin,
    PlatformInstanceRegistryProducerConfigMixin,
):
    connection: KafkaConsumerConnectionConfig = Field(
        default_factory=KafkaConsumerConnectionConfig
    )

    topic_patterns: Annotated[AllowDenyPattern, Filters(DatasetSubTypes.TOPIC)] = Field(
        default_factory=lambda: AllowDenyPattern(allow=[".*"], deny=["^_.*"])
    )

    domain: Dict[str, AllowDenyPattern] = Field(
        default={},
        description="A map of domain names to allow deny patterns. Domains can be urn-based (`urn:li:domain:13ae4d85-d955-49fc-8474-9004c663a810`) or bare (`13ae4d85-d955-49fc-8474-9004c663a810`).",
    )
    topic_subject_map: Dict[str, str] = Field(
        default={},
        description="Provides the mapping for the `key` and the `value` schemas of a topic to the corresponding schema registry subject name. Each entry of this map has the form `<topic_name>-key`:`<schema_registry_subject_name_for_key_schema>` and `<topic_name>-value`:`<schema_registry_subject_name_for_value_schema>` for the key and the value schemas associated with the topic, respectively. This parameter is mandatory when the [RecordNameStrategy](https://docs.confluent.io/platform/current/schema-registry/serdes-develop/index.html#how-the-naming-strategies-work) is used as the subject naming strategy in the kafka schema registry. NOTE: When provided, this overrides the default subject name resolution even when the `TopicNameStrategy` or the `TopicRecordNameStrategy` are used.",
    )
    stateful_ingestion: Optional[StatefulStaleMetadataRemovalConfig] = None
    schema_registry_class: str = Field(
        default="datahub.ingestion.source.confluent_schema_registry.ConfluentSchemaRegistry",
        description="The fully qualified implementation class(custom) that implements the KafkaSchemaRegistryBase interface.",
    )
    schema_tags_field: str = Field(
        default="tags",
        description="The field name in the schema metadata that contains the tags to be added to the dataset. "
        "Read from Avro props, JSON Schema keywords and Protobuf custom options, at topic and field level. "
        "A dotted path reaches into nested annotations, e.g. `acme.event.tags`.",
    )
    write_semantics: WriteSemantics = Field(
        default=WriteSemantics.OVERRIDE,
        description="How topic-level tags, glossary terms, owners and structured properties from the schema "
        "meet the ones already in DataHub. `OVERRIDE` (the default, and how earlier releases behave) replaces "
        "them with the schema's. `PATCH` merges with what is already there and replaces only what it treats "
        "as this source's: owners with the `SERVICE` source type (including ones another service-type source "
        "added) and, when `tag_prefix` is set, tags carrying it. `PATCH` reads the current values from "
        "DataHub, so it needs a DataHub connection (the `datahub-rest` sink or `datahub_api`); without one the run "
        "fails rather than replace values silently.",
    )
    enable_meta_mapping: bool = Field(
        default=True,
        description="When enabled, applies the mappings that are defined through the meta_mapping directives.",
    )

    meta_mapping: Dict = Field(
        default={},
        description="mapping rules that will be executed against top-level schema properties. Refer to the section below on meta automated mappings.",
    )
    field_meta_mapping: Dict = Field(
        default={},
        description="mapping rules that will be executed against field-level schema properties. Refer to the section below on meta automated mappings.",
    )
    strip_user_ids_from_email: bool = Field(
        default=False,
        description="Whether or not to strip email id while adding owners using meta mappings "
        "or from the Confluent Stream Catalog (`confluent_catalog.include_owners`).",
    )
    tag_prefix: str = Field(
        default="", description="Prefix added to tags during ingestion."
    )
    ignore_warnings_on_schema_type: bool = Field(
        default=False,
        description="Disables warnings reported for non-AVRO/Protobuf value or key schemas if set.",
    )
    schema_resolution: SchemaResolutionFallback = Field(
        default_factory=SchemaResolutionFallback,
        description="Configuration for comprehensive schema resolution with multiple fallback strategies.",
    )
    disable_topic_record_naming_strategy: bool = Field(
        default=False,
        description="Disables the utilization of the TopicRecordNameStrategy for Schema Registry subjects. For more information, visit: https://docs.confluent.io/platform/current/schema-registry/serdes-develop/index.html#handling-differences-between-preregistered-and-client-derived-schemas:~:text=io.confluent.kafka.serializers.subject.TopicRecordNameStrategy",
    )
    ingest_schemas_as_entities: bool = Field(
        default=False,
        description="Enables ingesting schemas from schema registry as separate entities, in addition to the topics",
    )
    external_url_base: Optional[str] = Field(
        default=None,
        description="Base URL for external platform (e.g. Aiven) where topics can be viewed. The topic name will be appended to this base URL. Schema Registry subjects ingested with `ingest_schemas_as_entities` get no external URL.",
    )
    profiling: ProfilerConfig = Field(
        default_factory=ProfilerConfig,
        description="Settings for message sampling and profiling",
    )
    confluent_catalog: KafkaConfluentCatalogConfig = Field(
        default_factory=KafkaConfluentCatalogConfig,
        description="Read topic tags and business metadata from the Confluent Cloud Stream Catalog. "
        "Connection details default to the Schema Registry ones already set under `connection`.",
    )
    stream_processing_lineage: StreamProcessingLineageConfig = Field(
        default_factory=StreamProcessingLineageConfig,
        description="Emit topic-to-topic transform lineage from Confluent Cloud Flink SQL "
        "statements, each modeled as a DataJob with input and output topics.",
    )

    @model_validator(mode="after")
    def resolve_flink_kafka_cluster_id(self) -> "KafkaSourceConfig":
        flink = self.stream_processing_lineage.flink
        if not flink.enabled:
            return self
        catalog_cluster_id = self.confluent_catalog.cluster_id
        if (
            flink.kafka_cluster_id
            and catalog_cluster_id
            and flink.kafka_cluster_id != catalog_cluster_id
        ):
            raise ValueError(
                "Configuration error: 'stream_processing_lineage.flink.kafka_cluster_id' "
                "and 'confluent_catalog.cluster_id' name different Kafka clusters."
            )
        flink.kafka_cluster_id = flink.kafka_cluster_id or catalog_cluster_id
        if not flink.kafka_cluster_id:
            raise ValueError(
                "Configuration error: 'stream_processing_lineage.flink.enabled' is true but "
                "no Kafka cluster id is set. Set 'stream_processing_lineage.flink."
                "kafka_cluster_id' or 'confluent_catalog.cluster_id'."
            )
        return self

    @model_validator(mode="after")
    def inherit_catalog_connection_from_schema_registry(self) -> "KafkaSourceConfig":
        if not self.confluent_catalog.enabled:
            return self

        catalog = self.confluent_catalog
        if not catalog.schema_registry_url:
            catalog.schema_registry_url = self.connection.schema_registry_url

        basic_auth = self.connection.schema_registry_config.get(
            SCHEMA_REGISTRY_BASIC_AUTH_KEY
        )
        if isinstance(basic_auth, str) and ":" in basic_auth:
            key, _, secret = basic_auth.partition(":")
            if not catalog.api_key:
                catalog.api_key = SecretStr(key)
            if not catalog.api_secret:
                catalog.api_secret = SecretStr(secret)
            # _register_secret_fields already ran (it is a mode="after" validator),
            # so credentials inherited here must be registered for redaction by hand.
            SecretRegistry.get_instance().register_secrets_batch(
                {
                    "confluent_catalog.api_key": key,
                    "confluent_catalog.api_secret": secret,
                }
            )

        catalog.validate_connection()
        return self

    def is_profiling_enabled(self) -> bool:
        """Check if profiling is enabled, respecting operation_config like SQL connectors."""
        return self.profiling.enabled and is_profiling_enabled(
            self.profiling.operation_config
        )

    @classmethod
    def probe_provider_class(cls) -> type:
        from datahub.ingestion.source.kafka.kafka_probe import KafkaMetadataProbe

        return KafkaMetadataProbe


def kafka_consumer_settings(
    connection: KafkaConsumerConnectionConfig,
) -> Dict[str, Any]:
    """The settings the source's consumer is built with, in the order it sets them."""
    return {
        "group.id": "datahub-kafka-ingestion",
        "bootstrap.servers": connection.bootstrap,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        **connection.consumer_config,
    }
