import concurrent.futures
import io
import json
import logging
import random
import threading
import warnings
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from functools import partial
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Dict,
    Iterable,
    List,
    Optional,
    Tuple,
    Type,
    TypeVar,
    Union,
    cast,
)

from typing_extensions import LiteralString

from datahub.ingestion.connection_registry.claims import (
    claim_platform_instance_connections,
)
from datahub.ingestion.source.kafka.kafka_connection_claims import (
    build_kafka_connection_claims,
)
from datahub.ingestion.source.kafka.kafka_constants import (
    CONFLUENT_MAGIC_BYTE,
    CONFLUENT_WIRE_HEADER_LENGTH,
    DEFAULT_CONSUMER_TIMEOUT_SECONDS,
    OAUTH_CALLBACK_POLL_TIMEOUT_SECONDS,
    SCHEMA_RECORD_NAME_PROPERTY,
    SCHEMA_TYPE_AVRO,
    SamplingStrategy,
    WriteSemantics,
)
from datahub.ingestion.source.kafka.kafka_schema_inference import (
    KafkaSchemaInference,
)
from datahub.ingestion.source.kafka.kafka_utils import (
    decode_kafka_message_value,
    flatten_json,
)
from datahub.ingestion.source.kafka.schema_resolution import (
    KafkaSchemaResolver,
)

if TYPE_CHECKING:
    from confluent_kafka.schema_registry.schema_registry_client import Schema

    from datahub.metadata.com.linkedin.pegasus2avro.schema import SchemaField

import avro.errors
import avro.io
import avro.schema
import confluent_kafka
import confluent_kafka.admin
import requests
from confluent_kafka.admin import (
    AdminClient,
    ConfigEntry,
    ConfigResource,
    TopicMetadata,
)

from datahub.configuration.common import GraphError
from datahub.configuration.kafka import KafkaConsumerConnectionConfig
from datahub.configuration.kafka_consumer_config import KafkaOAuthCallbackResolver
from datahub.emitter.mce_builder import (
    make_data_platform_urn,
    make_dataset_urn_with_platform_instance,
    make_domain_urn,
    make_schema_field_urn,
    make_tag_urn,
    make_user_urn,
)
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.mcp_builder import (
    StructuredPropertyWriteMode,
    add_structured_properties_to_entity_wu,
)
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.decorators import (
    SupportStatus,
    capability,
    config_class,
    platform_name,
    support_status,
)
from datahub.ingestion.api.registry import import_path
from datahub.ingestion.api.source import (
    CapabilityReport,
    SourceCapability,
    TestableSource,
    TestConnectionReport,
)
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.extractor.schema_util import get_schema_prop
from datahub.ingestion.graph.client import DataHubGraph
from datahub.ingestion.source.common.subtypes import DatasetSubTypes
from datahub.ingestion.source.confluent.models import (
    BM_COLLISION_WITH_BROKER_TOPIC_PROPERTIES,
    non_colliding_business_metadata,
)
from datahub.ingestion.source.kafka.confluent_catalog import KafkaTopicCatalog
from datahub.ingestion.source.kafka.kafka_config import (
    KafkaConfluentCatalogConfig,
    KafkaSourceConfig,
)
from datahub.ingestion.source.kafka.kafka_profiler import (
    KafkaProfiler,
)
from datahub.ingestion.source.kafka.kafka_report import KafkaSourceReport
from datahub.ingestion.source.kafka.kafka_schema_registry_base import (
    DocumentSchemaMeta,
    KafkaSchemaRegistryBase,
    SchemaAndFields,
)
from datahub.ingestion.source.kafka.kafka_write_semantics import (
    drop_prefixed_tags,
    drop_source_owners,
    merge_owners,
    merge_tags,
    merge_terms,
)
from datahub.ingestion.source.kafka.stream_processing.builder import (
    build_flink_workunits,
)
from datahub.ingestion.source.kafka.stream_processing.flink import (
    FlinkLineageExtractor,
    build_flink_client,
)
from datahub.ingestion.source.kafka.stream_processing.models import FlinkJob
from datahub.ingestion.source.state.stateful_ingestion_base import (
    StatefulIngestionSourceBase,
)
from datahub.metadata.schema_classes import (
    BrowsePathEntryClass,
    BrowsePathsV2Class,
    DatasetLineageTypeClass,
    DatasetProfileClass,
    KafkaSchemaClass,
    OwnerClass,
    OwnershipClass,
    OwnershipSourceClass,
    OwnershipSourceTypeClass,
    OwnershipTypeClass,
    SchemaMetadataClass,
    StatusClass,
    StructuredPropertiesClass,
    UpstreamClass,
    UpstreamLineageClass,
)
from datahub.metadata.urns import StructuredPropertyUrn
from datahub.sdk.dataset import Dataset
from datahub.sdk.entity import Entity
from datahub.utilities.mapping import Constants, OperationProcessor
from datahub.utilities.registries.domain_registry import DomainRegistry
from datahub.utilities.str_enum import StrEnum

logger = logging.getLogger(__name__)

# Suppress Avro logical type warnings - these are expected when schemas use custom logical types
warnings.filterwarnings(
    "ignore",
    category=UserWarning,
    module="avro.schema",
    message=".*Unknown .*, using .*",
)


def _needs_schema_resolution(schema_and_fields: Optional[SchemaAndFields]) -> bool:
    return schema_and_fields is None or (
        schema_and_fields.schema is None and not schema_and_fields.fields
    )


# Returned by _decode_message_part for a payload that could not be decoded, so a
# skipped message stays distinguishable from a legitimately null value (an Avro
# null or a JSON `null`), which must still yield a key-only sample.
_UNDECODABLE = object()

# (low, high, sample_size) -> (start_offset, expected_message_count)
OffsetFn = Callable[[int, int, int], Tuple[int, int]]
_T = TypeVar("_T")


def _latest_offset(low: int, high: int, sample_size: int) -> Tuple[int, int]:
    start = max(low, high - sample_size)
    return start, high - start


def _full_offset(low: int, high: int, sample_size: int) -> Tuple[int, int]:
    return low, high - low


def _random_offset(low: int, high: int, sample_size: int) -> Tuple[int, int]:
    range_size = high - low
    if range_size <= sample_size:
        return low, range_size
    start = low + random.randint(0, range_size - sample_size)
    return start, sample_size


class KafkaConnectivityError(Exception):
    pass


class KafkaTopicConfigKeys(StrEnum):
    MIN_INSYNC_REPLICAS_CONFIG = "min.insync.replicas"
    RETENTION_SIZE_CONFIG = "retention.bytes"
    RETENTION_TIME_CONFIG = "retention.ms"
    CLEANUP_POLICY_CONFIG = "cleanup.policy"
    MAX_MESSAGE_SIZE_CONFIG = "max.message.bytes"
    UNCLEAN_LEADER_ELECTION_CONFIG = "unclean.leader.election.enable"


def get_kafka_consumer(
    connection: KafkaConsumerConnectionConfig,
) -> confluent_kafka.Consumer:
    consumer = confluent_kafka.Consumer(
        {
            "group.id": "datahub-kafka-ingestion",
            "bootstrap.servers": connection.bootstrap,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            **connection.consumer_config,
        }
    )

    if KafkaOAuthCallbackResolver.is_callable_config(connection.consumer_config):
        # As per documentation, we need to explicitly call the poll method to make sure OAuth callback gets executed
        # https://docs.confluent.io/platform/current/clients/confluent-kafka-python/html/index.html#kafka-client-configuration
        logger.debug("Initiating polling for kafka consumer")
        consumer.poll(timeout=OAUTH_CALLBACK_POLL_TIMEOUT_SECONDS)
        logger.debug("Initiated polling for kafka consumer")

    return consumer


def get_kafka_admin_client(
    connection: KafkaConsumerConnectionConfig,
) -> AdminClient:
    client = AdminClient(
        {
            "group.id": "datahub-kafka-ingestion",
            "bootstrap.servers": connection.bootstrap,
            **connection.consumer_config,
        }
    )
    if KafkaOAuthCallbackResolver.is_callable_config(connection.consumer_config):
        # As per documentation, we need to explicitly call the poll method to make sure OAuth callback gets executed
        # https://docs.confluent.io/platform/current/clients/confluent-kafka-python/html/index.html#kafka-client-configuration
        logger.debug("Initiating polling for kafka admin client")
        client.poll(timeout=OAUTH_CALLBACK_POLL_TIMEOUT_SECONDS)
        logger.debug("Initiated polling for kafka admin client")
    return client


def validate_kafka_connectivity(connection: KafkaConsumerConnectionConfig) -> None:
    logger.info(f"Validating connectivity to Kafka at {connection.bootstrap}")
    consumer = get_kafka_consumer(connection)
    try:
        # Get cluster metadata with a short timeout.
        # By passing an empty string as the topic parameter, we get cluster metadata
        # without enumerating all topics, which is much faster for large clusters.
        metadata = consumer.list_topics(
            topic="", timeout=max(10, connection.client_timeout_seconds)
        )

        # Verify we got valid metadata with at least one broker
        if not metadata or not metadata.brokers:
            raise KafkaConnectivityError("No brokers found in cluster metadata")

        broker_count = len(metadata.brokers)
        logger.info(
            f"Successfully connected to Kafka cluster with {broker_count} broker(s)"
        )
    except KafkaConnectivityError:
        # Re-raise our own exceptions
        raise
    except Exception as e:
        separator = "=" * 80
        error_msg = (
            f"\n{separator}\n"
            f"[FATAL] Failed to connect to Kafka\n"
            f"  Bootstrap servers: {connection.bootstrap}\n"
            f"  Error: {str(e)}\n"
            f"{separator}\n"
        )
        logger.error(error_msg)
        raise KafkaConnectivityError(error_msg) from e
    finally:
        # Always close the consumer, even on the error/timeout paths.
        consumer.close()


@dataclass
class _CatalogTopicMetadata:
    """What the Stream Catalog contributes to a topic, beyond tags and properties.

    Tags and custom properties are merged in place because they combine with values
    from other sources; these four replace or fill dataset-level fields, so they come
    back for the caller to apply against what the schema already supplied.
    """

    owners: List[str] = field(default_factory=list)
    description: Optional[str] = None
    created: Optional[datetime] = None
    last_modified: Optional[datetime] = None


class KafkaConnectionTest:
    def __init__(self, config_dict: dict):
        self.config = KafkaSourceConfig.parse_obj_allow_extras(config_dict)
        self.report = KafkaSourceReport()
        self.consumer: confluent_kafka.Consumer = get_kafka_consumer(
            self.config.connection
        )

    def get_connection_test(self) -> TestConnectionReport:
        try:
            capability_report = {
                SourceCapability.SCHEMA_METADATA: self.schema_registry_connectivity(),
            }
            return TestConnectionReport(
                basic_connectivity=self.basic_connectivity(),
                capability_report={
                    k: v for k, v in capability_report.items() if v is not None
                },
            )
        finally:
            # The consumer is only needed for the connectivity check; always close it.
            self.consumer.close()

    def basic_connectivity(self) -> CapabilityReport:
        try:
            self.consumer.list_topics(timeout=10)
            return CapabilityReport(capable=True)
        except Exception as e:
            return CapabilityReport(capable=False, failure_reason=str(e))

    def schema_registry_connectivity(self) -> CapabilityReport:
        try:
            # Function-scoped: confluent_schema_registry imports from this module,
            # so a module-level import back here would create a cycle.
            from datahub.ingestion.source.confluent_schema_registry import (
                get_kafka_schema_registry_client,
            )

            get_kafka_schema_registry_client(self.config.connection).get_subjects()
            return CapabilityReport(capable=True)
        except Exception as e:
            return CapabilityReport(capable=False, failure_reason=str(e))


@platform_name("Kafka")
@config_class(KafkaSourceConfig)
@support_status(SupportStatus.GA)
@capability(
    SourceCapability.DESCRIPTIONS,
    "Set dataset description to top level doc field for Avro schema",
)
@capability(
    SourceCapability.PLATFORM_INSTANCE,
    "For multiple Kafka clusters, use the platform_instance configuration",
)
@capability(
    SourceCapability.SCHEMA_METADATA,
    "Schemas associated with each topic are extracted from the schema registry. Avro and Protobuf (certified), JSON (incubating). Schema references are supported.",
)
@capability(
    SourceCapability.DATA_PROFILING,
    "Optionally enabled via configuration `profiling.enabled`.",
)
@capability(
    SourceCapability.LINEAGE_COARSE,
    "Optionally emits topic-to-topic lineage from Stream Catalog cluster links / mirror "
    "topics via `confluent_catalog.include_lineage`, and from Confluent Cloud Flink SQL "
    "via `stream_processing_lineage.flink.enabled`. For source/sink lineage to external "
    "systems, use the kafka-connect source.",
    supported=True,
)
@capability(
    SourceCapability.LINEAGE_FINE,
    "Optionally emits column-level lineage from Confluent Cloud Flink SQL statements "
    "(`stream_processing_lineage.flink.enabled`, with "
    "`stream_processing_lineage.include_column_lineage`).",
    supported=True,
)
@capability(
    SourceCapability.TAGS,
    "Requires Confluent Cloud Stream Governance; enable via `confluent_catalog`",
    supported=True,
)
@capability(SourceCapability.TEST_CONNECTION, "Enabled by default")
@capability(
    SourceCapability.PROBE,
    "Check what a recipe would ingest before running it, with `datahub recipe probe`",
)
class KafkaSource(StatefulIngestionSourceBase, TestableSource):
    """
    This plugin extracts the following:
    - Topics from the Kafka broker
    - Schemas associated with each topic from the schema registry (Avro, Protobuf and JSON schemas are supported)
    """

    platform: str = "kafka"

    @classmethod
    def create_schema_registry(
        cls, config: KafkaSourceConfig, report: KafkaSourceReport
    ) -> KafkaSchemaRegistryBase:
        try:
            schema_registry_class: Type = import_path(config.schema_registry_class)
            return schema_registry_class.create(config, report)
        except Exception as e:
            logger.debug(e, exc_info=e)
            raise ImportError(config.schema_registry_class) from e

    def __init__(self, config: KafkaSourceConfig, ctx: PipelineContext):
        super().__init__(config, ctx)
        self.source_config: KafkaSourceConfig = config
        self.report: KafkaSourceReport = KafkaSourceReport()
        # Profiling runs across a thread pool; report counters and warnings are
        # read-modify-write, so serialize every mutation from a worker thread.
        self._report_lock = threading.Lock()
        self._schema_resolver: Optional[KafkaSchemaResolver] = None
        self.topic_catalog: Optional[KafkaTopicCatalog] = None
        # globalTags is a replacement aspect: a topic dropped by a partial catalog read
        # would be re-emitted without its catalog tags, deleting them. Warn once.
        self._warned_partial_catalog = False
        self.consumer: confluent_kafka.Consumer = get_kafka_consumer(
            self.source_config.connection
        )
        # The consumer holds a broker connection and a consumer-group slot; close it
        # if any later init step raises so we don't leak either.
        try:
            self.init_kafka_admin_client()
            self.schema_registry_client: KafkaSchemaRegistryBase = (
                KafkaSource.create_schema_registry(config, self.report)
            )

            if self.source_config.schema_resolution.enabled:
                self.schema_inference = KafkaSchemaInference(
                    bootstrap_servers=self.source_config.connection.bootstrap,
                    consumer_config=self.source_config.connection.consumer_config,
                    fallback_config=self.source_config.schema_resolution,
                    max_workers=self.source_config.profiling.max_workers,
                    report=self.report,
                )
            if self.source_config.domain:
                self.domain_registry = DomainRegistry(
                    cached_domains=[k for k in self.source_config.domain],
                    graph=self.ctx.graph,
                )

            self.meta_processor = OperationProcessor(
                self.source_config.meta_mapping,
                self.source_config.tag_prefix,
                OwnershipSourceTypeClass.SERVICE,
                self.source_config.strip_user_ids_from_email,
                match_nested_props=True,
            )
            self.field_meta_processor = OperationProcessor(
                self.source_config.field_meta_mapping,
                self.source_config.tag_prefix,
                OwnershipSourceTypeClass.SERVICE,
                self.source_config.strip_user_ids_from_email,
                match_nested_props=True,
            )

            catalog_config = self.source_config.confluent_catalog
            self.topic_catalog = self._create_topic_catalog(catalog_config)
        except Exception:
            try:
                self.consumer.close()
            except Exception as e:
                logger.debug(f"Failed to close consumer during failed init: {e}")
            raise

    def _create_topic_catalog(
        self, catalog_config: KafkaConfluentCatalogConfig
    ) -> Optional[KafkaTopicCatalog]:
        if not catalog_config.enabled:
            return None
        if not catalog_config.check_confluent_cloud_endpoint(self.report):
            return None
        return KafkaTopicCatalog(catalog_config, self.report)

    def init_kafka_admin_client(self) -> None:
        try:
            # TODO: Do we require separate config than existing consumer_config ?
            self.admin_client = get_kafka_admin_client(self.source_config.connection)
        except Exception as e:
            logger.debug(e, exc_info=e)
            self.report.warning(
                message="Failed to create Kafka Admin Client",
                context="kafka-admin-client",
                exc=e,
                log=False,
            )

    @staticmethod
    def test_connection(config_dict: dict) -> TestConnectionReport:
        return KafkaConnectionTest(config_dict).get_connection_test()

    @classmethod
    def create(cls, config_dict: Dict, ctx: PipelineContext) -> "KafkaSource":
        config: KafkaSourceConfig = KafkaSourceConfig.model_validate(config_dict)
        return cls(config, ctx)

    def get_workunits_internal(self) -> Iterable[Union[MetadataWorkUnit, Entity]]:
        if self.source_config.write_semantics == WriteSemantics.PATCH:
            # PATCH merges with what DataHub holds; without reading it, the
            # schema's values would silently replace UI edits.
            self.ctx.require_graph("Using kafka with write_semantics=PATCH")
        cluster_metadata = self.consumer.list_topics(
            timeout=self.source_config.connection.client_timeout_seconds
        )
        claim_platform_instance_connections(
            self.ctx,
            self.report,
            lambda: build_kafka_connection_claims(
                self.source_config,
                cluster_metadata,
                self.report.platform_instance_claims,
            ),
            "Kafka cluster",
            enabled=self.source_config.claim_platform_instance_connections,
        )
        topics = cluster_metadata.topics
        extra_topic_details = self.fetch_extra_topic_details(topics.keys())

        # Filter allowed topics upfront
        allowed_topics = [
            (topic, topic_detail)
            for topic, topic_detail in topics.items()
            if self.source_config.topic_patterns.allowed(topic)
        ]

        # Report scanned and dropped topics
        for topic, _ in topics.items():
            self.report.report_topic_scanned()
            if not self.source_config.topic_patterns.allowed(topic):
                self.report.report_dropped(topic)

        logger.info(f"Processing {len(allowed_topics)} allowed topics")

        # Fetch every topic's schema up front so per-topic processing below has no
        # further registry round-trips.
        topic_names = [topic for topic, _ in allowed_topics]
        logger.info(f"Retrieving schemas for {len(topic_names)} topics in batch")

        topic_value_schemas = self.schema_registry_client.get_schema_and_fields_batch(
            topic_names, is_key_schema=False
        )
        topic_key_schemas = self.schema_registry_client.get_schema_and_fields_batch(
            topic_names, is_key_schema=True
        )

        # Handle comprehensive schema resolution for topics without schemas
        if self.source_config.schema_resolution.enabled:
            self._resolve_missing_schemas(
                topic_names, topic_value_schemas, topic_key_schemas
            )

        # Process topics sequentially (schemas are pre-fetched) and collect profiling tasks
        collection_tasks: List[Tuple[str, str, Optional[SchemaMetadataClass]]] = []

        for topic, topic_detail in allowed_topics:
            try:
                value_sf = topic_value_schemas.get(topic) or SchemaAndFields()
                key_sf = topic_key_schemas.get(topic) or SchemaAndFields()
                value_schema, value_fields = value_sf.schema, value_sf.fields
                key_schema, key_fields = key_sf.schema, key_sf.fields

                # Extract metadata work units
                yield from self._extract_record_with_schemas(
                    topic,
                    False,
                    topic_detail,
                    extra_topic_details.get(topic),
                    value_schema,
                    value_fields,
                    key_schema,
                    key_fields,
                )

                # Collect profiling task if profiling is enabled and we have schema information
                if (
                    self.source_config.profiling.enabled
                    and self.source_config.is_profiling_enabled()
                ):
                    has_schema_info = (
                        value_schema is not None
                        or key_schema is not None
                        or value_fields
                        or key_fields
                    )

                    if not has_schema_info:
                        logger.debug(
                            f"Skipping profiling for topic {topic} - no schema information available "
                            f"(not in schema registry and schemaless fallback failed/disabled)"
                        )
                        continue

                    dataset_urn = make_dataset_urn_with_platform_instance(
                        platform=self.platform,
                        name=topic,
                        platform_instance=self.source_config.platform_instance,
                        env=self.source_config.env,
                    )

                    schema_metadata = (
                        self.schema_registry_client.build_schema_metadata_with_key(
                            topic,
                            make_data_platform_urn(self.platform),
                            value_schema,
                            value_fields,
                            key_schema,
                            key_fields,
                        )
                    )

                    collection_tasks.append((dataset_urn, topic, schema_metadata))
                    logger.debug(f"Queued profiling task for topic {topic}")

            except Exception as e:
                logger.warning(f"Failed to extract topic {topic}", exc_info=True)
                self.report.warning(
                    message="Exception while extracting topic",
                    context=topic,
                    exc=e,
                    log=False,
                )

        # Collect samples and compute profiles in parallel — each worker owns its consumer
        if collection_tasks:
            yield from self.generate_profiles_in_parallel(collection_tasks)

        yield from self._emit_stream_processing_lineage()

        if self.source_config.ingest_schemas_as_entities:
            # Get all subjects from schema registry and ingest them as SCHEMA DatasetSubTypes
            for subject in self.schema_registry_client.get_subjects():
                try:
                    yield from self._extract_record(
                        subject, True, topic_detail=None, extra_topic_config=None
                    )
                except Exception as e:
                    logger.warning(
                        f"Failed to extract subject {subject}", exc_info=True
                    )
                    self.report.warning(
                        message="Exception while extracting subject",
                        context=subject,
                        exc=e,
                        log=False,
                    )

    def _emit_stream_processing_lineage(self) -> Iterable[MetadataWorkUnit]:
        config = self.source_config.stream_processing_lineage
        if (
            not config.flink.enabled
            or not config.flink.environment_id
            or not config.flink.kafka_cluster_id
        ):
            return

        jobs: List[FlinkJob] = []
        flink_client = build_flink_client(config.flink, self.report)
        try:
            jobs = FlinkLineageExtractor(
                flink_client, self.report, config.flink
            ).extract()
        except requests.HTTPError as e:
            # A failure, not a warning: with no jobs this run, stale-entity removal
            # would otherwise soft-delete every Flink job emitted before.
            status = e.response.status_code if e.response is not None else None
            if status in (401, 403):
                self.report.failure(
                    title="Flink API key rejected",
                    message="Confluent Cloud rejected the Flink API key. The statements "
                    "API needs a Flink API key for this environment's cloud region, "
                    "not a Cloud resource-management or cluster key.",
                    context=f"status={status}",
                    exc=e,
                )
            else:
                self._report_flink_listing_failure(e)
        except Exception as e:
            self._report_flink_listing_failure(e)
        finally:
            flink_client.close()

        yield from build_flink_workunits(
            jobs=jobs,
            environment_id=config.flink.environment_id,
            kafka_cluster_id=config.flink.kafka_cluster_id,
            topic_platform=self.platform,
            platform_instance=self.source_config.platform_instance,
            env=self.source_config.env,
            report=self.report,
            topic_allowed=self.source_config.topic_patterns.allowed,
            graph=self.ctx.graph,
            include_column_lineage=config.include_column_lineage,
        )

    def _report_flink_listing_failure(self, exc: Exception) -> None:
        self.report.failure(
            title="Flink lineage extraction failed",
            message="Failed to list Confluent Cloud Flink statements; no Flink lineage "
            "was emitted this run",
            context="flink-lineage",
            exc=exc,
        )

    def _locked_warning(self, message: LiteralString, context: str) -> None:
        # report.warning is not thread-safe; serialize the profiling worker calls.
        with self._report_lock:
            self.report.warning(message=message, context=context, log=False)

    def get_sample_messages(
        self,
        topic: str,
        consumer: Optional[confluent_kafka.Consumer] = None,
        schema_metadata: Optional[SchemaMetadataClass] = None,
    ) -> Optional[List[Dict[str, Any]]]:
        """Get sample messages from a topic using the configured sampling strategy."""

        _consumer = consumer if consumer is not None else self.consumer

        logger.info(
            f"Collecting samples from topic {topic} using {self.source_config.profiling.sampling_strategy} strategy"
        )
        samples: List[Dict[str, Any]] = []

        # Use provided schema_metadata or fetch it
        if schema_metadata is None:
            schema_metadata = self.schema_registry_client.get_schema_metadata(
                topic, make_data_platform_urn(self.platform), False
            )

        try:
            # Get metadata for all partitions
            topic_metadata = _consumer.list_topics(
                topic, timeout=self.source_config.connection.client_timeout_seconds
            ).topics[topic]
            partitions = [
                confluent_kafka.TopicPartition(topic, p)
                for p in topic_metadata.partitions
            ]

            if not partitions:
                self._locked_warning("No partitions found for topic", topic)
                return samples

            # Calculate optimal sample distribution
            total_sample_size = self.source_config.profiling.sample_size
            partition_sample_size = max(
                total_sample_size // len(partitions),
                min(50, total_sample_size),
            )

            # Get watermark offsets for all partitions
            watermarks = {}
            for partition in partitions:
                low, high = _consumer.get_watermark_offsets(partition)
                watermarks[partition.partition] = (low, high)

            # The three offset-based strategies differ only in the start offset
            # they pick, so they share one method parameterized by offset_fn.
            strategy = self.source_config.profiling.sampling_strategy
            samplers: Dict[SamplingStrategy, Callable[..., None]] = {
                SamplingStrategy.LATEST: partial(
                    self._get_offset_based_samples, offset_fn=_latest_offset
                ),
                SamplingStrategy.RANDOM: partial(
                    self._get_offset_based_samples, offset_fn=_random_offset
                ),
                SamplingStrategy.FULL: partial(
                    self._get_offset_based_samples, offset_fn=_full_offset
                ),
                SamplingStrategy.STRATIFIED: self._get_stratified_samples,
            }
            sampler = samplers[strategy]

            sampler(
                partitions,
                watermarks,
                partition_sample_size,
                samples,
                topic,
                schema_metadata,
                consumer=_consumer,
            )

            logger.info(f"Collected {len(samples)} samples from topic {topic}")

        except (
            confluent_kafka.KafkaException,
            ValueError,
            TypeError,
            KeyError,
            json.JSONDecodeError,
        ):
            self._locked_warning("Failed to collect samples from topic", topic)
        finally:
            try:
                _consumer.unassign()
            except Exception:
                self._locked_warning("Failed to unassign consumer", "profiling")

        return samples

    def _get_offset_based_samples(
        self,
        partitions: List[confluent_kafka.TopicPartition],
        watermarks: Dict[int, Tuple[int, int]],
        partition_sample_size: int,
        samples: List[Dict[str, Any]],
        topic: str,
        schema_metadata: Optional[SchemaMetadataClass],
        consumer: Optional[confluent_kafka.Consumer] = None,
        *,
        offset_fn: OffsetFn,
    ) -> None:
        total_available = 0
        for partition in partitions:
            low, high = watermarks[partition.partition]
            if high <= low:
                continue
            partition.offset, available = offset_fn(low, high, partition_sample_size)
            total_available += available

        self._read_messages_in_batches(
            partitions,
            samples,
            topic,
            schema_metadata,
            consumer=consumer,
            max_available=total_available,
        )

    def _get_stratified_samples(
        self,
        partitions: List[confluent_kafka.TopicPartition],
        watermarks: Dict[int, Tuple[int, int]],
        partition_sample_size: int,
        samples: List[Dict[str, Any]],
        topic: str,
        schema_metadata: Optional[SchemaMetadataClass],
        consumer: Optional[confluent_kafka.Consumer] = None,
    ) -> None:
        _consumer = consumer or self.consumer
        for partition in partitions:
            low, high = watermarks[partition.partition]
            if high <= low:
                continue

            range_size = high - low
            if range_size <= partition_sample_size:
                partition.offset = low
                self._read_messages_in_batches(
                    [partition],
                    samples,
                    topic,
                    schema_metadata,
                    consumer=_consumer,
                    max_available=range_size,
                )
            else:
                num_samples = min(partition_sample_size, range_size)
                stride = range_size / num_samples

                # Single assign for the partition; seek to each stratum start to avoid
                # the cost of N/10 redundant assign() round-trips to the broker.
                first_tp = confluent_kafka.TopicPartition(
                    partition.topic, partition.partition, low
                )
                _consumer.assign([first_tp])

                for i in range(0, num_samples, 10):
                    batch_end = min(i + 10, num_samples)
                    start_offset = low + int(i * stride)
                    seek_tp = confluent_kafka.TopicPartition(
                        partition.topic, partition.partition, start_offset
                    )
                    _consumer.seek(seek_tp)
                    for _ in range(batch_end - i):
                        msg = _consumer.poll(timeout=1.0)
                        if msg is None:
                            continue
                        if msg.error():
                            self._locked_warning(
                                "Error while consuming from topic", topic
                            )
                            continue
                        self._process_message_to_sample(
                            msg, samples, topic, schema_metadata
                        )

    def _read_messages_in_batches(
        self,
        partitions: List[confluent_kafka.TopicPartition],
        samples: List[Dict[str, Any]],
        topic: str,
        schema_metadata: Optional[SchemaMetadataClass],
        consumer: Optional[confluent_kafka.Consumer] = None,
        max_available: Optional[int] = None,
    ) -> None:
        _consumer = consumer or self.consumer
        _consumer.assign(partitions)

        end_time = datetime.now() + timedelta(
            seconds=float(self.source_config.profiling.max_sample_time_seconds)
        )
        batch_size = self.source_config.profiling.batch_size
        # Clamp to the number of messages actually available so we don't block
        # on consume() waiting for messages that will never arrive.
        total_needed = self.source_config.profiling.sample_size
        if max_available is not None:
            total_needed = min(total_needed, max_available)
        samples_attempted = 0
        samples_failed = 0

        while len(samples) < total_needed and datetime.now() < end_time:
            batch_count = min(batch_size, total_needed - len(samples))
            messages = _consumer.consume(
                num_messages=batch_count, timeout=DEFAULT_CONSUMER_TIMEOUT_SECONDS
            )

            if not messages:
                break

            # Process the batch of messages
            for msg in messages:
                if msg.error():
                    self._locked_warning("Error while consuming from topic", topic)
                    continue

                before_count = len(samples)
                samples_attempted += 1
                self._process_message_to_sample(msg, samples, topic, schema_metadata)
                if len(samples) == before_count:
                    samples_failed += 1

                # Early exit if we have enough samples
                if len(samples) >= total_needed:
                    break

        # Log sample processing stats
        if samples_failed > 0:
            failure_rate = (
                samples_failed / samples_attempted if samples_attempted > 0 else 0.0
            )
            logger.info(
                f"Sample processing: {len(samples)}/{samples_attempted} succeeded ({failure_rate:.1%} failed)"
            )

    def _process_message_to_sample(
        self,
        msg: confluent_kafka.Message,
        samples: List[Dict[str, Any]],
        topic: str,
        schema_metadata: Optional[SchemaMetadataClass],
    ) -> None:
        try:
            key = msg.key() if callable(msg.key) else msg.key
            value = msg.value() if callable(msg.value) else msg.value

            # Use pre-cached schema metadata to avoid repeated lookups
            processed_key = self._decode_message_part(
                key, topic, schema_metadata, is_key=True
            )
            processed_value = self._decode_message_part(
                value, topic, schema_metadata, is_key=False
            )
            if processed_value is _UNDECODABLE or (
                processed_key is _UNDECODABLE and processed_value is None
            ):
                # Already counted as skipped. A sample holding only
                # offset/timestamp would inflate the row count without
                # contributing any field data.
                return
            if processed_key is _UNDECODABLE:
                processed_key = None

            # Start with metadata
            sample = {
                "offset": msg.offset(),
                "timestamp": datetime.fromtimestamp(
                    msg.timestamp()[1] / 1000.0
                    if msg.timestamp()[1] > 1e10
                    else msg.timestamp()[1]
                ).isoformat(),
            }

            # Add key with proper field path
            if processed_key is not None:
                if isinstance(processed_key, dict):
                    # For complex keys, prefix fields with "key."
                    for k, v in processed_key.items():
                        sample[f"key.{k}"] = v
                else:
                    # For simple keys, use "key" field
                    sample["key"] = processed_key

            # Add value fields
            if processed_value is not None:
                if isinstance(processed_value, dict):
                    sample.update(processed_value)
                else:
                    sample["value"] = processed_value

            samples.append(sample)

        except (
            ValueError,
            TypeError,
            UnicodeDecodeError,
            KeyError,
            AttributeError,
        ):
            self._locked_warning("Failed to process message", "profiling")

    def _decode_message_part(
        self,
        data: Any,
        topic: str,
        schema_metadata: Optional[SchemaMetadataClass],
        is_key: bool = False,
    ) -> Any:
        """Decode one message part (key or value) using pre-fetched schema
        metadata. Returns None for a null value and _UNDECODABLE for a payload
        that was skipped because it could not be decoded."""
        if data is None:
            return None

        if isinstance(data, bytes):
            try:
                if schema_metadata and isinstance(
                    schema_metadata.platformSchema, KafkaSchemaClass
                ):
                    schema_type = (
                        schema_metadata.platformSchema.keySchemaType
                        if is_key
                        else schema_metadata.platformSchema.documentSchemaType
                    )

                    schema_str = (
                        schema_metadata.platformSchema.keySchema
                        if is_key
                        else schema_metadata.platformSchema.documentSchema
                    )

                    if schema_str and schema_type == SCHEMA_TYPE_AVRO:
                        try:
                            if (
                                len(data) > CONFLUENT_WIRE_HEADER_LENGTH
                                and data[0] == CONFLUENT_MAGIC_BYTE
                            ):
                                schema = avro.schema.parse(schema_str)
                                decoder = avro.io.BinaryDecoder(
                                    io.BytesIO(data[CONFLUENT_WIRE_HEADER_LENGTH:])
                                )
                                reader = avro.io.DatumReader(schema)
                                decoded_value = reader.read(decoder)

                                if isinstance(decoded_value, (dict, list)):
                                    # Flatten complex structures with recursion protection
                                    if isinstance(decoded_value, list):
                                        decoded_value = {"item": decoded_value}
                                    # Type cast for flatten_json compatibility
                                    flattened_data = cast(Dict[str, Any], decoded_value)
                                    return flatten_json(
                                        flattened_data,
                                        max_depth=self.source_config.profiling.nested_field_max_depth,
                                    )
                                return decoded_value
                        except (avro.errors.AvroException, EOFError, ValueError) as e:
                            # Skip undecodable messages; never emit a synthetic field,
                            # which would pollute the profile as a fake topic column.
                            with self._report_lock:
                                self.report.profiling_avro_decode_failures += 1
                                self.report.warning(
                                    message="Skipped a message that failed Avro decoding",
                                    context=topic,
                                    exc=e,
                                    log=False,
                                )
                            return _UNDECODABLE

                # No usable Avro schema (none registered, inferred fields only, or
                # a non-Avro type): decode as JSON/text so the profiler never sees
                # raw bytes.
                decoded = decode_kafka_message_value(
                    data,
                    topic,
                    flatten_json_func=flatten_json,
                    max_depth=self.source_config.profiling.nested_field_max_depth,
                )
                if decoded is None:
                    if data.strip() == b"null":
                        # A JSON null is a valid (empty) value, not a decode failure.
                        return None
                    # Binary/undecodable payload; skip rather than pollute the
                    # profile with a synthetic field.
                    with self._report_lock:
                        self.report.profiling_samples_skipped += 1
                    return _UNDECODABLE
                return decoded

            except Exception as e:
                # Skip the message rather than emitting a base64 blob, which would
                # pollute the profile as a synthetic field value.
                with self._report_lock:
                    self.report.profiling_samples_skipped += 1
                    self.report.warning(
                        message="Skipped a message that failed to decode",
                        context=topic,
                        exc=e,
                        log=False,
                    )
                return _UNDECODABLE

        return data

    def _collect_and_profile_topic(
        self,
        entity_urn: str,
        topic: str,
        schema_metadata: Optional[SchemaMetadataClass],
    ) -> Optional[Tuple[str, DatasetProfileClass]]:
        """Thread-safe: creates its own consumer, collects samples, runs profiling."""
        consumer = get_kafka_consumer(self.source_config.connection)
        try:
            samples = self.get_sample_messages(
                topic, consumer=consumer, schema_metadata=schema_metadata
            )
        finally:
            try:
                consumer.close()
            except Exception as e:
                logger.debug(f"Failed to close consumer for topic {topic}: {e}")

        if not samples:
            logger.debug(f"No samples collected for topic {topic}, skipping profiling")
            with self._report_lock:
                self.report.profiling_topics_dropped += 1
                if self.source_config.profiling.report_dropped_profiles:
                    self.report.warning(
                        message="No samples collected for topic; profile dropped",
                        context=topic,
                        log=False,
                    )
            return None

        profile = KafkaProfiler.profile_topic(
            topic,
            samples,
            schema_metadata,
            self.source_config.profiling,
            report=self.report,
            report_lock=self._report_lock,
        )
        with self._report_lock:
            if profile:
                self.report.profiling_topics_profiled += 1
            else:
                self.report.profiling_topics_dropped += 1
        return (entity_urn, profile) if profile else None

    def generate_profiles_in_parallel(
        self,
        collection_tasks: List[Tuple[str, str, Optional[SchemaMetadataClass]]],
    ) -> Iterable[MetadataWorkUnit]:
        if not collection_tasks:
            return

        max_workers = min(
            self.source_config.profiling.max_workers or 1, len(collection_tasks)
        )

        logger.info(
            f"Collecting and profiling {len(collection_tasks)} topics with {max_workers} workers"
        )

        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            future_to_task: Dict[Future, Tuple[str, str]] = {}

            for entity_urn, topic_name, schema_metadata in collection_tasks:
                future = executor.submit(
                    self._collect_and_profile_topic,
                    entity_urn,
                    topic_name,
                    schema_metadata,
                )
                future_to_task[future] = (entity_urn, topic_name)

            for future in concurrent.futures.as_completed(future_to_task):
                entity_urn, topic_name = future_to_task[future]
                try:
                    result = future.result()
                    if result:
                        urn, dataset_profile = result
                        yield MetadataChangeProposalWrapper(
                            entityUrn=urn,
                            aspect=dataset_profile,
                        ).as_workunit()
                        logger.debug(f"Successfully profiled topic: {topic_name}")
                    else:
                        logger.warning(f"No profile generated for topic: {topic_name}")

                except Exception as e:
                    # A thrown topic is a dropped profile; tally it under the lock since
                    # other workers may still be mutating the same counters.
                    with self._report_lock:
                        self.report.profiling_topics_dropped += 1
                        self.report.warning(
                            message="Failed to profile topic",
                            context=topic_name,
                            exc=e,
                            log=False,
                        )

    def _resolve_missing_schemas(
        self,
        topic_names: List[str],
        topic_value_schemas: Dict[str, SchemaAndFields],
        topic_key_schemas: Dict[str, SchemaAndFields],
    ) -> None:
        # Fills topic_value_schemas / topic_key_schemas in place for topics the
        # registry returned nothing for, using the fallback resolver.
        topics_needing_resolution = [
            topic
            for topic in topic_names
            if _needs_schema_resolution(topic_value_schemas.get(topic))
        ]
        if not topics_needing_resolution:
            return

        logger.info(
            f"Processing {len(topics_needing_resolution)} topics with comprehensive schema resolution"
        )

        if self._schema_resolver is None:
            self._schema_resolver = KafkaSchemaResolver(
                source_config=self.source_config,
                schema_registry_client=self.schema_registry_client.get_schema_registry_client(),
                known_subjects=self.schema_registry_client.get_subjects(),
                max_workers=self.source_config.profiling.max_workers,
                report=self.report,
            )

        value_resolution_results = self._schema_resolver.resolve_schemas_batch(
            topics_needing_resolution, is_key_schema=False
        )
        key_resolution_results = self._schema_resolver.resolve_schemas_batch(
            topics_needing_resolution, is_key_schema=True
        )

        value_schemas_resolved = 0
        key_schemas_resolved = 0

        for topic in topics_needing_resolution:
            value_result = value_resolution_results.get(topic)
            key_result = key_resolution_results.get(topic)

            if value_result and value_result.is_resolved:
                topic_value_schemas[topic] = SchemaAndFields(
                    schema=value_result.schema,
                    fields=value_result.fields,
                )
                logger.debug(
                    f"Resolved value schema for topic {topic} using {value_result.resolution_method}"
                )
                value_schemas_resolved += 1
            elif topic not in topic_value_schemas:
                topic_value_schemas[topic] = SchemaAndFields()

            if key_result and key_result.is_resolved:
                topic_key_schemas[topic] = SchemaAndFields(
                    schema=key_result.schema,
                    fields=key_result.fields,
                )
                logger.debug(
                    f"Resolved key schema for topic {topic} using {key_result.resolution_method}"
                )
                key_schemas_resolved += 1
            elif topic not in topic_key_schemas:
                topic_key_schemas[topic] = SchemaAndFields()

        logger.info(
            f"Schema resolution complete: {value_schemas_resolved} value schemas and {key_schemas_resolved} key schemas resolved for {len(topics_needing_resolution)} topics"
        )

    def _extract_record_with_schemas(
        self,
        topic: str,
        is_subject: bool,
        topic_detail: Optional[TopicMetadata],
        extra_topic_config: Optional[Dict[str, ConfigEntry]],
        value_schema: Optional["Schema"],
        value_fields: List["SchemaField"],
        key_schema: Optional["Schema"],
        key_fields: List["SchemaField"],
    ) -> Iterable[Union[MetadataWorkUnit, Entity]]:
        # Build schema metadata from pre-fetched data to avoid sequential lookups.
        platform_urn = make_data_platform_urn(self.platform)
        schema_metadata = None
        if (
            value_schema is not None
            or key_schema is not None
            or value_fields
            or key_fields
        ):
            schema_metadata = (
                self.schema_registry_client.build_schema_metadata_with_key(
                    topic,
                    platform_urn,
                    value_schema,
                    value_fields,
                    key_schema,
                    key_fields,
                )
            )
        yield from self._emit_dataset(
            topic, is_subject, topic_detail, extra_topic_config, schema_metadata
        )

    def _extract_record(
        self,
        topic: str,
        is_subject: bool,
        topic_detail: Optional[TopicMetadata],
        extra_topic_config: Optional[Dict[str, ConfigEntry]],
    ) -> Iterable[Union[MetadataWorkUnit, Entity]]:
        platform_urn = make_data_platform_urn(self.platform)
        schema_metadata = self.schema_registry_client.get_schema_metadata(
            topic, platform_urn, is_subject
        )
        yield from self._emit_dataset(
            topic, is_subject, topic_detail, extra_topic_config, schema_metadata
        )

    def _emit_dataset(
        self,
        topic: str,
        is_subject: bool,
        topic_detail: Optional[TopicMetadata],
        extra_topic_config: Optional[Dict[str, ConfigEntry]],
        schema_metadata: Optional[SchemaMetadataClass],
    ) -> Iterable[Union[MetadataWorkUnit, Entity]]:
        kafka_entity = "subject" if is_subject else "topic"
        logger.debug(f"extracting schema metadata from kafka entity = {kafka_entity}")

        # topic can have no associated subject, but still it can be ingested without schema
        # for schema ingestion, ingest only if it has valid schema
        if is_subject:
            if schema_metadata is None:
                return
            dataset_name = schema_metadata.schemaName
        else:
            dataset_name = topic

        extra_aspects: List = [StatusClass(removed=False)]

        if schema_metadata is not None:
            extra_aspects.append(schema_metadata)

        # Source emits [env, platform]. The auto_browse_path_v2 processor prepends
        # the platform instance URN when configured, resulting in final path:
        # [platform_instance_urn, env, platform]
        browse_path_entries = [
            BrowsePathEntryClass(id=self.source_config.env.lower()),
            BrowsePathEntryClass(id=self.platform),
        ]
        extra_aspects.append(BrowsePathsV2Class(path=browse_path_entries))

        custom_props: Dict[str, str] = {}
        if not is_subject:
            custom_props = self.build_custom_properties(
                topic, topic_detail, extra_topic_config
            )
            schema_name: Optional[str] = (
                self.schema_registry_client._get_subject_for_topic(
                    topic, is_key_schema=False
                )
            )
            if schema_name is not None:
                custom_props["Schema Name"] = schema_name

        description: Optional[str] = None
        external_url: Optional[str] = None
        all_tags: List[str] = []
        meta_owners_aspect: Optional[OwnershipClass] = None

        dataset_urn = make_dataset_urn_with_platform_instance(
            platform=self.platform,
            name=dataset_name,
            platform_instance=self.source_config.platform_instance,
            env=self.source_config.env,
        )
        patch_with_graph = self._patch_with_graph()
        structured_properties: Optional[StructuredPropertiesClass] = None

        # In Kafka both documentSchema and keySchema carry annotations; the dataset's
        # description, tags, owners and terms come from the value (document) schema.
        document_meta = self._get_document_schema_meta(schema_metadata, dataset_name)
        if document_meta is not None:
            description = document_meta.description
            # Avro topics never had this property, and an Avro record name is the
            # schema's top-level name; keep Avro output unchanged. For Protobuf it says
            # which of the file's messages was read as the value record.
            if (
                document_meta.name
                and not is_subject
                and schema_metadata is not None
                and isinstance(schema_metadata.platformSchema, KafkaSchemaClass)
                and schema_metadata.platformSchema.documentSchemaType
                != SCHEMA_TYPE_AVRO
            ):
                custom_props[SCHEMA_RECORD_NAME_PROPERTY] = document_meta.name
            all_tags += self._schema_tags(document_meta.props, dataset_name)

            if self.source_config.enable_meta_mapping:
                meta_owners_aspect, structured_properties = self._apply_meta_mapping(
                    document_meta.props,
                    dataset_urn,
                    patch_with_graph,
                    extra_aspects,
                    all_tags,
                )

        catalog = _CatalogTopicMetadata()
        if not is_subject:
            catalog = self._apply_catalog_metadata(topic, all_tags, custom_props)
            # The schema's own doc is the more specific description, so only fall back
            # to the catalog's when the schema did not supply one.
            if catalog.description and not description:
                description = catalog.description
                self.report.catalog_topics_with_descriptions += 1
            mirror_lineage = self._build_catalog_lineage(topic)
            if mirror_lineage is not None:
                extra_aspects.append(mirror_lineage)

        # Schema subjects are not topics, so they have no page under external_url_base.
        if not is_subject and self.source_config.external_url_base:
            base_url = self.source_config.external_url_base.rstrip("/")
            external_url = f"{base_url}/{dataset_name}"

        domain_urn: Optional[str] = None
        for domain, pattern in self.source_config.domain.items():
            if pattern.allowed(dataset_name):
                domain_urn = make_domain_urn(
                    self.domain_registry.get_domain_urn(domain)
                )

        owners = self._resolve_owners(
            catalog.owners,
            meta_owners_aspect,
            dataset_urn,
            patch_with_graph,
            extra_aspects,
        )

        subtype = DatasetSubTypes.SCHEMA if is_subject else DatasetSubTypes.TOPIC
        tag_urns = (
            [make_tag_urn(tag) for tag in dict.fromkeys(all_tags)] if all_tags else None
        )
        if patch_with_graph and (tag_urns or self.source_config.tag_prefix):
            graph = patch_with_graph
            new_tag_urns = tag_urns
            tag_prefix = self.source_config.tag_prefix
            tag_urns = self._merge_existing(
                "tags",
                dataset_urn,
                # With no tags from the schema, tags an earlier run wrote (those
                # carrying tag_prefix) must still be removed.
                lambda: (
                    merge_tags(graph, dataset_urn, new_tag_urns, tag_prefix)
                    if new_tag_urns
                    else drop_prefixed_tags(graph, dataset_urn, tag_prefix)
                ),
            )
        yield from self._structured_property_workunits(
            dataset_urn, structured_properties, patch_with_graph is not None
        )
        if schema_metadata is not None and self.source_config.enable_meta_mapping:
            yield from self._field_structured_property_workunits(
                dataset_urn, schema_metadata, patch_with_graph is not None
            )
        yield Dataset(
            platform=self.platform,
            name=dataset_name,
            display_name=dataset_name,
            platform_instance=self.source_config.platform_instance,
            env=self.source_config.env,
            subtype=subtype,
            description=description,
            external_url=external_url,
            custom_properties=custom_props if custom_props else None,
            tags=tag_urns,
            owners=owners,
            created=catalog.created,
            last_modified=catalog.last_modified,
            domain=domain_urn,
            extra_aspects=extra_aspects,
        )

    def _apply_meta_mapping(
        self,
        props: Dict[str, Any],
        dataset_urn: str,
        patch_with_graph: Optional[DataHubGraph],
        extra_aspects: List,
        all_tags: List[str],
    ) -> Tuple[Optional[OwnershipClass], Optional[StructuredPropertiesClass]]:
        """Apply meta_mapping to the document schema's annotations.

        Appends the terms aspect to `extra_aspects` and the mapped tags to `all_tags`,
        and returns the owners aspect (so catalog owners can join it before it is
        added) and the structured properties.
        """
        meta_aspects = self.meta_processor.process(props)

        # Owners are merged (under PATCH) and added once the catalog's owners
        # have joined them.
        meta_owners_aspect = meta_aspects.get(Constants.ADD_OWNER_OPERATION)

        meta_terms_aspect = meta_aspects.get(Constants.ADD_TERM_OPERATION)
        if meta_terms_aspect and patch_with_graph:
            graph = patch_with_graph
            terms = meta_terms_aspect
            meta_terms_aspect = self._merge_existing(
                "glossary terms",
                dataset_urn,
                lambda: merge_terms(graph, dataset_urn, terms),
            )
        if meta_terms_aspect:
            extra_aspects.append(meta_terms_aspect)

        meta_tags_aspect = meta_aspects.get(Constants.ADD_TAG_OPERATION)
        if meta_tags_aspect:
            all_tags += [
                tag_association.tag[len("urn:li:tag:") :]
                for tag_association in meta_tags_aspect.tags
            ]

        return meta_owners_aspect, meta_aspects.get(
            Constants.ADD_STRUCTURED_PROPERTY_OPERATION
        )

    def _resolve_owners(
        self,
        catalog_owners: List[str],
        meta_owners_aspect: Optional[OwnershipClass],
        dataset_urn: str,
        patch_with_graph: Optional[DataHubGraph],
        extra_aspects: List,
    ) -> Optional[List[OwnerClass]]:
        """Combine the schema's and the catalog's owners.

        An ownership aspect (merged with DataHub's under PATCH) goes into
        `extra_aspects`; catalog owners that still need `Dataset(owners=...)` are
        returned.
        """
        owners: Optional[List[OwnerClass]] = [
            OwnerClass(
                owner=urn,
                type=OwnershipTypeClass.TECHNICAL_OWNER,
                # Under PATCH, marks them as this source's, so an owner removed from
                # the catalog is removed from DataHub too.
                source=OwnershipSourceClass(type=OwnershipSourceTypeClass.SERVICE)
                if patch_with_graph
                else None,
            )
            for urn in catalog_owners
        ] or None
        if owners and (meta_owners_aspect or patch_with_graph):
            # Dataset(owners=...) would replace the ownership aspect in extra_aspects
            # (and, under PATCH, owners added in the UI), so the catalog owners join
            # the aspect that goes through extra_aspects instead.
            if meta_owners_aspect is None:
                meta_owners_aspect = OwnershipClass(owners=[])
            known = {owner.owner for owner in meta_owners_aspect.owners}
            meta_owners_aspect.owners.extend(
                owner for owner in owners if owner.owner not in known
            )
            owners = None
        if patch_with_graph:
            graph = patch_with_graph
            new_owners = meta_owners_aspect
            meta_owners_aspect = self._merge_existing(
                "owners",
                dataset_urn,
                # With no owner from the schema or catalog, owners an earlier run
                # wrote must still be removed.
                lambda: (
                    merge_owners(
                        graph, dataset_urn, new_owners, OwnershipSourceTypeClass.SERVICE
                    )
                    if new_owners
                    else drop_source_owners(
                        graph, dataset_urn, OwnershipSourceTypeClass.SERVICE
                    )
                ),
            )
        if meta_owners_aspect:
            extra_aspects.append(meta_owners_aspect)
        return owners

    def _patch_with_graph(self) -> Optional[DataHubGraph]:
        """The graph to merge against under PATCH write semantics, else None (OVERRIDE).

        get_workunits_internal requires a graph under PATCH, so None means OVERRIDE.
        """
        if self.source_config.write_semantics != WriteSemantics.PATCH:
            return None
        return self.ctx.graph

    def _merge_existing(
        self, what: str, entity_urn: str, merge: Callable[[], _T]
    ) -> Optional[_T]:
        """Run a PATCH merge; None if DataHub couldn't be read.

        Emitting the schema's values alone would replace UI edits, and failing the
        topic would let stateful ingestion soft-delete it, so on a read error that
        aspect is left out for this run.
        """
        try:
            return merge()
        except (GraphError, requests.RequestException) as e:
            # Only DataHub read errors; a bug in the merge itself should surface.
            self.report.warning(
                title="Unable to read existing metadata for PATCH",
                message="Could not read the current value from DataHub, so this "
                "aspect is left unchanged for this run.",
                context=f"{entity_urn} ({what})",
                exc=e,
            )
            return None

    def _get_document_schema_meta(
        self, schema_metadata: Optional[SchemaMetadataClass], dataset_name: str
    ) -> Optional[DocumentSchemaMeta]:
        if schema_metadata is None:
            return None
        try:
            return self.schema_registry_client.get_document_schema_meta(schema_metadata)
        except Exception as e:
            self.report.warning(
                title="Unable to read schema-level metadata",
                message="The topic is ingested without its schema description, tags, owners "
                "and terms.",
                context=dataset_name,
                exc=e,
            )
            return None

    def _schema_tags(self, props: Dict[str, Any], dataset_name: str) -> List[str]:
        raw_tags = get_schema_prop(props, self.source_config.schema_tags_field)
        if raw_tags is None:
            return []
        if isinstance(raw_tags, str):
            raw_tags = [raw_tags]
        if not isinstance(raw_tags, list) or not all(
            isinstance(tag, str) for tag in raw_tags
        ):
            self.report.warning(
                message="Unable to extract tags from schema field. Expected an array of strings.",
                context=f"{dataset_name} (field: {self.source_config.schema_tags_field})",
                title="Unable to extract tags from schema field",
            )
            return []
        return [self.source_config.tag_prefix + tag for tag in raw_tags]

    def _structured_property_workunits(
        self,
        entity_urn: str,
        structured_properties: Optional[StructuredPropertiesClass],
        patch: bool,
        is_primary_source: bool = True,
    ) -> Iterable[MetadataWorkUnit]:
        if structured_properties is None or not structured_properties.properties:
            return
        for wu in add_structured_properties_to_entity_wu(
            entity_urn,
            {
                StructuredPropertyUrn.from_string(assignment.propertyUrn): list(
                    assignment.values
                )
                for assignment in structured_properties.properties
            },
            StructuredPropertyWriteMode.PATCH
            if patch
            else StructuredPropertyWriteMode.UPSERT,
        ):
            wu.is_primary_source = is_primary_source
            yield wu

    def _field_structured_property_workunits(
        self, dataset_urn: str, schema_metadata: SchemaMetadataClass, patch: bool
    ) -> Iterable[MetadataWorkUnit]:
        # Structured properties live on schemaField entities, not inside schemaMetadata,
        # so they are emitted separately (as the dbt source does for columns).
        for schema_field in schema_metadata.fields:
            if not schema_field.jsonProps:
                continue
            try:
                props = json.loads(schema_field.jsonProps)
            except ValueError:
                continue
            if not isinstance(props, dict):
                continue
            field_aspects = self.field_meta_processor.process(props)
            yield from self._structured_property_workunits(
                make_schema_field_urn(dataset_urn, schema_field.fieldPath),
                field_aspects.get(Constants.ADD_STRUCTURED_PROPERTY_OPERATION),
                patch,
                # Not primary, so the schemaField stays out of the stateful
                # checkpoint: removing an annotation or renaming a field must not
                # soft-delete the field.
                is_primary_source=False,
            )

    def _apply_catalog_metadata(
        self, topic: str, all_tags: List[str], custom_props: Dict[str, str]
    ) -> _CatalogTopicMetadata:
        result = _CatalogTopicMetadata()
        if self.topic_catalog is None:
            return result

        config = self.source_config.confluent_catalog
        # Only a partial read that actually applies replacement metadata can drop a
        # topic's catalog metadata; stay quiet when none of it is enabled. Owners count
        # too: a topic that dropped out still emits any meta_mapping ownership aspect,
        # now without the catalog owner merged into it.
        if (
            (
                config.include_tags
                or config.include_business_metadata
                or config.include_owners
                or config.include_descriptions
                or config.include_timestamps
            )
            and not self.topic_catalog.is_complete()
            and not self._warned_partial_catalog
        ):
            self._warned_partial_catalog = True
            self.report.warning(
                message="The Confluent Stream Catalog was only partially read, so a topic that "
                "dropped out of the partial result may have its catalog tags, business metadata, "
                "owners, description and timestamps removed. Re-run once the catalog is fully "
                "readable to restore them.",
                context="confluent_catalog",
            )

        catalog_topic = self.topic_catalog.get_topic(topic)
        if catalog_topic is None:
            return result

        if config.include_tags and catalog_topic.tags:
            all_tags.extend(
                self.source_config.tag_prefix + tag for tag in catalog_topic.tags
            )
            self.report.catalog_tagged_topics += 1

        if config.include_business_metadata:
            properties = non_colliding_business_metadata(
                catalog_topic,
                custom_props,
                self.report,
                collision_message=BM_COLLISION_WITH_BROKER_TOPIC_PROPERTIES,
                context=f"topic={topic}",
            )
            if properties:
                custom_props.update(properties)
                self.report.catalog_topics_with_business_metadata += 1

        if config.include_owners:
            owner_email = (catalog_topic.owner_email or "").strip()
            if owner_email:
                owner_id = owner_email
                if self.source_config.strip_user_ids_from_email:
                    owner_id = owner_id.split("@", 1)[0]
                result.owners.append(make_user_urn(owner_id))
                self.report.catalog_topics_with_owners += 1
            elif catalog_topic.owner:
                # A display name cannot be resolved to a user, so the owner is dropped
                # rather than guessed at. Counted so the gap is visible in the report.
                self.report.catalog_owners_without_email += 1

        if config.include_descriptions:
            result.description = catalog_topic.description

        if config.include_timestamps:
            result.created = catalog_topic.create_time
            result.last_modified = catalog_topic.update_time
            if result.created or result.last_modified:
                self.report.catalog_topics_with_timestamps += 1

        return result

    def _build_catalog_lineage(self, topic: str) -> Optional[UpstreamLineageClass]:
        catalog_config = self.source_config.confluent_catalog
        if self.topic_catalog is None or not catalog_config.include_lineage:
            return None

        catalog_topic = self.topic_catalog.get_topic(topic)
        if catalog_topic is None or catalog_topic.source_topic is None:
            return None
        source = catalog_topic.source_topic
        if not source.name:
            return None
        if not catalog_config.cluster_id and not self.topic_catalog.is_complete():
            # Without cluster_id, a partial read can miss the same topic name in another
            # cluster of the environment, so this match may be the wrong cluster's topic.
            self._skip_mirror_lineage(
                topic,
                "Skipping mirror-topic lineage because the Stream Catalog was only "
                "partially read and confluent_catalog.cluster_id is not set.",
                f"topic={topic}",
            )
            return None

        if source.cluster_id and source.cluster_id == catalog_config.cluster_id:
            upstream_instance = self.source_config.platform_instance
        elif source.cluster_id in catalog_config.cluster_id_to_platform_instance:
            upstream_instance = catalog_config.cluster_id_to_platform_instance[
                source.cluster_id
            ]
        else:
            self._skip_mirror_lineage(
                topic,
                "Skipping mirror-topic lineage because the source topic's cluster is not "
                "mapped. Add it to `confluent_catalog.cluster_id_to_platform_instance`.",
                f"topic={topic}, source_topic={source.name}, "
                f"source_cluster_id={source.cluster_id}",
            )
            return None

        upstream_urn = make_dataset_urn_with_platform_instance(
            platform=self.platform,
            name=source.name,
            platform_instance=upstream_instance,
            env=self.source_config.env,
        )
        own_urn = make_dataset_urn_with_platform_instance(
            platform=self.platform,
            name=topic,
            platform_instance=self.source_config.platform_instance,
            env=self.source_config.env,
        )
        if upstream_urn == own_urn:
            # Mirror topics keep the source name unless the link sets a prefix, so two
            # clusters ingested without distinct platform instances collide here.
            self._skip_mirror_lineage(
                topic,
                "Skipping mirror-topic lineage that would point a topic at itself. Give "
                "each cluster its own platform_instance.",
                f"topic={topic}, source_cluster_id={source.cluster_id}",
            )
            return None

        self.report.catalog_mirror_lineage_edges += 1
        return UpstreamLineageClass(
            upstreams=[
                UpstreamClass(
                    dataset=upstream_urn,
                    type=DatasetLineageTypeClass.COPY,
                )
            ]
        )

    def _skip_mirror_lineage(
        self, topic: str, message: LiteralString, context: str
    ) -> None:
        self.report.catalog_mirror_lineage_skipped.append(topic)
        self.report.warning(
            title="Mirror-topic lineage skipped", message=message, context=context
        )

    def build_custom_properties(
        self,
        topic: str,
        topic_detail: Optional[TopicMetadata],
        extra_topic_config: Optional[Dict[str, ConfigEntry]],
    ) -> Dict[str, str]:
        custom_props: Dict[str, str] = {}
        self.update_custom_props_with_topic_details(topic, topic_detail, custom_props)
        self.update_custom_props_with_topic_config(
            topic, extra_topic_config, custom_props
        )
        return custom_props

    def update_custom_props_with_topic_details(
        self,
        topic: str,
        topic_detail: Optional[TopicMetadata],
        custom_props: Dict[str, str],
    ) -> None:
        if topic_detail is None or topic_detail.partitions is None:
            logger.info(
                f"Partitions and Replication Factor not available for topic {topic}"
            )
            return

        custom_props["Partitions"] = str(len(topic_detail.partitions))
        replication_factor: Optional[int] = None
        for _, p_meta in topic_detail.partitions.items():
            if replication_factor is None or len(p_meta.replicas) > replication_factor:
                replication_factor = len(p_meta.replicas)

        if replication_factor is not None:
            custom_props["Replication Factor"] = str(replication_factor)

    def update_custom_props_with_topic_config(
        self,
        topic: str,
        topic_config: Optional[Dict[str, ConfigEntry]],
        custom_props: Dict[str, str],
    ) -> None:
        if topic_config is None:
            return

        for config_key in KafkaTopicConfigKeys:
            try:
                if config_key in topic_config and topic_config[config_key] is not None:
                    config_value = topic_config[config_key].value
                    custom_props[config_key] = (
                        config_value
                        if isinstance(config_value, str)
                        else json.dumps(config_value)
                    )
            except Exception as e:
                logger.info(f"{config_key} is not available for topic due to error {e}")

    def get_report(self) -> KafkaSourceReport:
        return self.report

    def close(self) -> None:
        if self.consumer:
            try:
                self.consumer.close()
            except Exception:
                logger.warning("Failed to close Kafka consumer", exc_info=True)
        if self.topic_catalog:
            try:
                self.topic_catalog.close()
            except Exception:
                logger.warning("Failed to close Stream Catalog client", exc_info=True)
        super().close()

    def fetch_extra_topic_details(self, topics: List[str]) -> Dict[str, dict]:
        extra_topic_details = {}

        if not hasattr(self, "admin_client"):
            logger.debug(
                "Kafka Admin Client missing. Not fetching config details for topics."
            )
        else:
            try:
                extra_topic_details = self.fetch_topic_configurations(topics)
            except Exception as e:
                logger.debug(e, exc_info=e)
                self.report.warning(
                    message="Failed to fetch topic configuration details (partitions, retention, cleanup policy, etc.)",
                    context="topic-config",
                    exc=e,
                    log=False,
                )
        return extra_topic_details

    def fetch_topic_configurations(self, topics: List[str]) -> Dict[str, dict]:
        logger.info("Fetching config details for all topics")
        configs: Dict[ConfigResource, concurrent.futures.Future] = (
            self.admin_client.describe_configs(
                resources=[
                    ConfigResource(ConfigResource.Type.TOPIC, t) for t in topics
                ],
                request_timeout=self.source_config.connection.client_timeout_seconds,
            )
        )
        logger.debug("Waiting for config details futures to complete")
        concurrent.futures.wait(configs.values())
        logger.debug("Config details futures completed")

        topic_configurations: Dict[str, dict] = {}
        for config_resource, config_result_future in configs.items():
            self.process_topic_config_result(
                config_resource, config_result_future, topic_configurations
            )
        return topic_configurations

    def process_topic_config_result(
        self,
        config_resource: ConfigResource,
        config_result_future: concurrent.futures.Future,
        topic_configurations: dict,
    ) -> None:
        try:
            topic_configurations[config_resource.name] = config_result_future.result()
        except Exception as e:
            logger.warning(
                f"Config details for topic {config_resource.name} not fetched due to error {e}"
            )
        else:
            logger.info(
                f"Config details for topic {config_resource.name} fetched successfully"
            )
