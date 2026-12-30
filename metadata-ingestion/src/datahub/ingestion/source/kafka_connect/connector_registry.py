"""
Connector registry to resolve connector types without circular imports.

This module provides a clean separation between common utilities and connector implementations.
"""

import logging
from typing import TYPE_CHECKING, List, Optional

from datahub.ingestion.source.kafka_connect.common import (
    CLOUD_JDBC_SOURCE_CLASSES,
    KAFKA,
    MYSQL_SINK_CLOUD,
    POSTGRES_SINK_CLOUD,
    POSTGRES_SOURCE_CLOUD,
    S3_SINK_CLOUD,
    S3_SOURCE_CLOUD,
    SINK,
    SNOWFLAKE_SINK_CLOUD,
    SNOWFLAKE_SOURCE_CLOUD,
    SOURCE,
    BaseConnector,
    ConnectorManifest,
    GenericConnectorConfig,
    KafkaConnectLineage,
    KafkaConnectSourceConfig,
    KafkaConnectSourceReport,
    get_platform_instance,
    parse_comma_separated_list,
)
from datahub.ingestion.source.kafka_connect.config_constants import (
    ConnectorConfigKeys,
    topics_from_regex_list,
)
from datahub.sql_parsing.schema_resolver_provider import SchemaResolverProvider

if TYPE_CHECKING:
    from datahub.sql_parsing.schema_resolver import SchemaResolver

logger = logging.getLogger(__name__)


class ConnectorRegistry:
    """
    Simple registry for connector types that avoids circular import issues.

    This registry handles the mapping between connector class names and their
    corresponding lineage extraction implementations.
    """

    @staticmethod
    def create_schema_resolver(
        config: KafkaConnectSourceConfig,
        connector: BaseConnector,
        schema_resolver_provider: Optional[SchemaResolverProvider] = None,
    ) -> Optional["SchemaResolver"]:
        """
        Create SchemaResolver for enhanced lineage extraction if enabled.

        Args:
            config: Kafka Connect source configuration
            connector: Connector instance to get platform from
            schema_resolver_provider: Pre-configured provider for bulk-fetching schemas

        Returns:
            SchemaResolver instance if feature is enabled and provider is available, None otherwise
        """
        if not config.use_schema_resolver:
            return None

        if not schema_resolver_provider:
            logger.warning(
                f"SchemaResolver not available for connector {connector.connector_manifest.name}: "
                "No SchemaResolverProvider configured. Make sure the ingestion is running with "
                "a valid DataHub connection (datahub_api or sink configuration)."
            )
            return None

        try:
            # Get platform from connector instance (single source of truth)
            platform = connector.get_platform()

            # Get platform instance if configured
            platform_instance = get_platform_instance(
                config, connector.connector_manifest.name, platform
            )

            logger.info(
                f"Initializing SchemaResolver for connector {connector.connector_manifest.name} "
                f"with platform={platform}, platform_instance={platform_instance}, env={config.env}"
            )

            return schema_resolver_provider.get(
                platform=platform,
                platform_instance=platform_instance,
                env=config.env,
            )
        except Exception as e:
            logger.warning(
                f"Failed to create SchemaResolver for connector {connector.connector_manifest.name}: {e}. "
                "Falling back to standard lineage extraction.",
                exc_info=True,
            )
            return None

    @staticmethod
    def get_connector_for_manifest(
        manifest: ConnectorManifest,
        config: KafkaConnectSourceConfig,
        report: KafkaConnectSourceReport,
        schema_resolver_provider: Optional[SchemaResolverProvider] = None,
    ) -> Optional[BaseConnector]:
        """
        Get the appropriate connector instance for a manifest.

        Args:
            manifest: The connector manifest
            config: DataHub configuration
            report: Ingestion report
            schema_resolver_provider: Pre-configured provider for bulk-fetching schemas

        Returns:
            Connector instance or None if no handler found
        """
        connector_class_value = manifest.config.get("connector.class", "")

        logger.info(
            f"Processing connector '{manifest.name}' - type={manifest.type}, class={connector_class_value}"
        )

        # Create connector instance first
        if manifest.type == SOURCE:
            connector = ConnectorRegistry._get_source_connector(
                connector_class_value, manifest, config, report
            )
        elif manifest.type == SINK:
            connector = ConnectorRegistry._get_sink_connector(
                connector_class_value, manifest, config, report
            )
        else:
            logger.warning(
                f"Unknown connector type '{manifest.type}' for connector '{manifest.name}'"
            )
            return None

        if connector:
            # Log which handler was selected
            handler_name = connector.__class__.__name__
            platform = connector.get_platform()
            logger.info(
                f"Connector '{manifest.name}' will be handled by {handler_name} (platform={platform})"
            )

            # Create and attach schema resolver using connector's platform
            schema_resolver = ConnectorRegistry.create_schema_resolver(
                config, connector, schema_resolver_provider
            )
            if schema_resolver:
                connector.schema_resolver = schema_resolver
                # Provider-built resolvers carry no graph so that table resolution
                # stays within the bulk cache. Hand the connector the graph directly
                # for what that cache cannot serve: Kafka topic schemas for sink
                # column lineage, and topic/table discovery queries against DataHub.
                if schema_resolver_provider is not None:
                    connector.graph = schema_resolver_provider.graph
        else:
            logger.debug(
                f"No handler found for connector '{manifest.name}' with class '{connector_class_value}'"
            )

        return connector

    @staticmethod
    def _get_source_connector(
        connector_class_value: str,
        manifest: ConnectorManifest,
        config: KafkaConnectSourceConfig,
        report: KafkaConnectSourceReport,
    ) -> Optional[BaseConnector]:
        """Get appropriate source connector implementation."""
        from datahub.ingestion.source.kafka_connect.source_connectors import (
            DEBEZIUM_SOURCE_CONNECTOR_PREFIX,
            JDBC_SOURCE_CONNECTOR_CLASS,
            MONGO_SOURCE_CONNECTOR_CLASS,
            S3_SOURCE_CONNECTOR_CLASS,
            ConfluentJDBCSourceConnector,
            ConfluentS3SourceConnector,
            DebeziumSourceConnector,
            MongoSourceConnector,
            SnowflakeSourceConnector,
        )

        # Explicit generic_connectors mappings win over class-name auto-detection,
        # as on the sink path, so operators can override a built-in source.
        generic = ConnectorRegistry._generic_source_connector(manifest, config, report)
        if generic is not None:
            return generic

        # Traditional JDBC source connector, plus Confluent Cloud managed
        # PostgresSource (non-CDC). Managed JDBC topics are {topic.prefix}{table};
        # the Debezium path would emit {server}.{schema}.{table} instead.
        if connector_class_value in (
            JDBC_SOURCE_CONNECTOR_CLASS,
            POSTGRES_SOURCE_CLOUD,
        ):
            return ConfluentJDBCSourceConnector(manifest, config, report)
        # Snowflake Source connector (Confluent Cloud managed)
        elif connector_class_value == SNOWFLAKE_SOURCE_CLOUD:
            return SnowflakeSourceConnector(manifest, config, report)
        # S3 source connectors (self-hosted and Confluent Cloud managed)
        elif connector_class_value in (S3_SOURCE_CONNECTOR_CLASS, S3_SOURCE_CLOUD):
            return ConfluentS3SourceConnector(manifest, config, report)
        # Cloud CDC source connectors (use Debezium-style naming)
        elif (
            connector_class_value in CLOUD_JDBC_SOURCE_CLASSES
            or connector_class_value.startswith(DEBEZIUM_SOURCE_CONNECTOR_PREFIX)
        ):
            return DebeziumSourceConnector(manifest, config, report)
        elif connector_class_value == MONGO_SOURCE_CONNECTOR_CLASS:
            return MongoSourceConnector(manifest, config, report)
        return None

    @staticmethod
    def _generic_source_connector(
        manifest: ConnectorManifest,
        config: KafkaConnectSourceConfig,
        report: KafkaConnectSourceReport,
    ) -> Optional["_GenericConnector"]:
        """The `generic_connectors` entry for a source connector, if it is usable."""
        generic = ConnectorRegistry._generic_connector_for_name(
            manifest, config, report
        )
        if generic is None:
            return None
        if (
            generic.generic_config.target_dataset
            or generic.generic_config.target_platform
        ):
            report.warning(
                message=(
                    "generic_connectors entry includes target_dataset/"
                    "target_platform, which is sink-direction; ignoring it "
                    "for this source so lineage is not inverted"
                ),
                context=manifest.name,
            )
            return None
        return generic

    @staticmethod
    def _get_sink_connector(
        connector_class_value: str,
        manifest: ConnectorManifest,
        config: KafkaConnectSourceConfig,
        report: KafkaConnectSourceReport,
    ) -> Optional[BaseConnector]:
        """Get appropriate sink connector implementation."""
        from datahub.ingestion.source.kafka_connect.sink_connectors import (
            BIGQUERY_SINK_CONNECTOR_CLASS,
            CLICKHOUSE_SINK_CONNECTOR_CLASS,
            CONFLUENT_JDBC_SINK_CONNECTOR_CLASS,
            DEBEZIUM_JDBC_SINK_CONNECTOR_CLASS,
            ICEBERG_SINK_CONNECTOR_CLASS,
            S3_SINK_CONNECTOR_CLASS,
            SNOWFLAKE_SINK_CONNECTOR_CLASS,
            SNOWFLAKE_STREAMING_SINK_CONNECTOR_CLASS,
            BigQuerySinkConnector,
            ClickHouseSinkConnector,
            ConfluentS3SinkConnector,
            IcebergSinkConnector,
            JdbcSinkConnector,
            SnowflakeSinkConnector,
        )

        # Explicit sink mappings win over class-name auto-detection so operators
        # can force lineage when the JDBC parser produces the wrong URN. Source-only
        # generic_connectors entries are ignored here so they cannot invert a sink.
        generic = ConnectorRegistry._generic_connector_for_name(
            manifest, config, report
        )
        if (
            generic
            and generic.generic_config.target_dataset
            and generic.generic_config.target_platform
        ):
            return generic

        # BigQuery sink connectors
        if (
            connector_class_value == BIGQUERY_SINK_CONNECTOR_CLASS
            or connector_class_value
            == "io.confluent.connect.bigquery.BigQuerySinkConnector"
        ):
            return BigQuerySinkConnector(manifest, config, report)
        # S3 sink connectors (self-managed and Confluent Cloud)
        elif connector_class_value in (S3_SINK_CONNECTOR_CLASS, S3_SINK_CLOUD):
            return ConfluentS3SinkConnector(manifest, config, report)
        # Snowflake sink connectors (classic self-hosted, high-performance v4, and Cloud)
        elif connector_class_value in (
            SNOWFLAKE_SINK_CONNECTOR_CLASS,
            SNOWFLAKE_STREAMING_SINK_CONNECTOR_CLASS,
            SNOWFLAKE_SINK_CLOUD,
        ):
            return SnowflakeSinkConnector(manifest, config, report)
        # Confluent Cloud JDBC sink connectors (Postgres, MySQL) — platform known from class name
        elif connector_class_value == POSTGRES_SINK_CLOUD:
            return JdbcSinkConnector(manifest, config, report, platform="postgres")
        elif connector_class_value == MYSQL_SINK_CLOUD:
            return JdbcSinkConnector(manifest, config, report, platform="mysql")
        # ClickHouse sink connector
        elif connector_class_value == CLICKHOUSE_SINK_CONNECTOR_CLASS:
            return ClickHouseSinkConnector(manifest, config, report)
        # Iceberg sink connector
        elif connector_class_value == ICEBERG_SINK_CONNECTOR_CLASS:
            return IcebergSinkConnector(manifest, config, report)
        # Self-hosted JDBC sink connectors — platform auto-detected from connection.url
        elif connector_class_value in (
            DEBEZIUM_JDBC_SINK_CONNECTOR_CLASS,
            CONFLUENT_JDBC_SINK_CONNECTOR_CLASS,
        ):
            return JdbcSinkConnector(manifest, config, report)

        return None

    @staticmethod
    def _generic_connector_for_name(
        manifest: ConnectorManifest,
        config: KafkaConnectSourceConfig,
        report: KafkaConnectSourceReport,
    ) -> Optional["_GenericConnector"]:
        for generic_config in config.generic_connectors:
            if generic_config.connector_name == manifest.name:
                return _GenericConnector(manifest, config, report, generic_config)
        return None

    @staticmethod
    def get_topics_from_config(
        manifest: ConnectorManifest,
        config: KafkaConnectSourceConfig,
        report: KafkaConnectSourceReport,
        schema_resolver_provider: Optional[SchemaResolverProvider] = None,
    ) -> List[str]:
        """Extract topics from config using the appropriate connector."""
        logger.debug(
            f"get_topics_from_config called for connector '{manifest.name}' "
            f"(type={manifest.type}, class={manifest.config.get('connector.class', 'unknown')})"
        )

        connector = ConnectorRegistry.get_connector_for_manifest(
            manifest, config, report, schema_resolver_provider
        )
        if connector:
            logger.debug(
                f"Calling get_topics_from_config on {connector.__class__.__name__} for '{manifest.name}'"
            )
            topics = connector.get_topics_from_config()
            logger.info(
                f"get_topics_from_config returned {len(topics)} topics for connector '{manifest.name}': "
                f"{topics[:10] if topics else '[]'}"
            )
            return topics
        else:
            logger.warning(
                f"No connector handler found for '{manifest.name}' - cannot derive topics from config"
            )
        return []


class _GenericConnector(BaseConnector):
    """Simple connector for handling generic configurations."""

    def __init__(
        self,
        manifest: ConnectorManifest,
        config: KafkaConnectSourceConfig,
        report: KafkaConnectSourceReport,
        generic_config: GenericConnectorConfig,
    ):
        super().__init__(manifest, config, report)
        self.generic_config = generic_config

    def extract_lineages(self) -> List[KafkaConnectLineage]:
        """Create basic lineage from generic configuration."""
        lineages: List[KafkaConnectLineage] = []

        if self.generic_config.target_dataset and self.generic_config.target_platform:
            # Explicit sink mapping: kafka topic → target dataset
            for topic in self.available_topics() or [
                self.generic_config.source_dataset
            ]:
                lineages.append(
                    KafkaConnectLineage(
                        source_platform=KAFKA,
                        source_dataset=topic,
                        target_dataset=self.generic_config.target_dataset,
                        target_platform=self.generic_config.target_platform,
                    )
                )
        else:
            # Source mapping: source dataset -> kafka topic. Confluent Cloud reports no
            # topics per connector, so fall back to topics the config names explicitly.
            topics = self.available_topics() or self.get_topics_from_config()
            if not topics:
                self.report.warning(
                    message="generic_connectors source mapping emitted no lineage: the "
                    "connector reports no topics and its config names none ('topics', "
                    "'kafka.topic', 'topic' or 'topic.regex.list')",
                    context=f"connector={self.connector_manifest.name}",
                )
            for topic in topics:
                lineages.append(
                    KafkaConnectLineage(
                        source_platform=self.generic_config.source_platform,
                        source_dataset=self.generic_config.source_dataset,
                        target_dataset=topic,
                        target_platform="kafka",
                    )
                )
        return lineages

    def get_topics_from_config(self) -> List[str]:
        """Extract topics from manifest configuration."""
        config = self.connector_manifest.config

        # Try common topic configuration fields
        topics = config.get("topics", "")
        if topics:
            return parse_comma_separated_list(topics)

        # Single topic field
        topic = config.get("kafka.topic", "") or config.get("topic", "")
        if topic:
            return [topic.strip()]

        # S3 source: `<topic>:<regex>` pairs name the produced topics.
        return topics_from_regex_list(
            config.get(ConnectorConfigKeys.TOPIC_REGEX_LIST, "")
        )

    @staticmethod
    def supports_connector_class(connector_class: str) -> bool:
        """Generic connector supports any unknown class."""
        return True

    def get_platform(self) -> str:
        """Generic connectors have configurable platforms."""
        return "unknown"
