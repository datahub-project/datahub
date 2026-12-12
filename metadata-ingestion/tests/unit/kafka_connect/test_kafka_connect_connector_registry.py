"""Tests for connector_registry module."""

from typing import Dict
from unittest.mock import Mock

import pytest
from pydantic import ValidationError

from datahub.ingestion.source.kafka_connect.common import (
    MYSQL_SINK_CLOUD,
    POSTGRES_CDC_SOURCE_CLOUD,
    POSTGRES_SINK_CLOUD,
    POSTGRES_SOURCE_CLOUD,
    S3_SINK_CLOUD,
    S3_SOURCE_CLOUD,
    SINK,
    SNOWFLAKE_SINK_CLOUD,
    SNOWFLAKE_SOURCE_CLOUD,
    SOURCE,
    ConnectorManifest,
    GenericConnectorConfig,
    KafkaConnectSourceConfig,
    KafkaConnectSourceReport,
)
from datahub.ingestion.source.kafka_connect.connector_registry import (
    ConnectorRegistry,
    _GenericConnector,
)
from datahub.ingestion.source.kafka_connect.sink_connectors import (
    BIGQUERY_SINK_CONNECTOR_CLASS,
    CONFLUENT_JDBC_SINK_CONNECTOR_CLASS,
    DEBEZIUM_JDBC_SINK_CONNECTOR_CLASS,
    S3_SINK_CONNECTOR_CLASS,
    SNOWFLAKE_SINK_CONNECTOR_CLASS,
    SNOWFLAKE_STREAMING_SINK_CONNECTOR_CLASS,
    BigQuerySinkConnector,
    ConfluentS3SinkConnector,
    JdbcSinkConnector,
    SnowflakeSinkConnector,
)
from datahub.ingestion.source.kafka_connect.source_connectors import (
    JDBC_SOURCE_CONNECTOR_CLASS,
    MONGO_SOURCE_CONNECTOR_CLASS,
    S3_SOURCE_CONNECTOR_CLASS,
    ConfluentJDBCSourceConnector,
    ConfluentS3SourceConnector,
    DebeziumSourceConnector,
    MongoSourceConnector,
    SnowflakeSourceConnector,
)
from datahub.sql_parsing.schema_resolver_provider import SchemaResolverProvider


def create_mock_config() -> KafkaConnectSourceConfig:
    """Create a mock KafkaConnectSourceConfig."""
    config = Mock(spec=KafkaConnectSourceConfig)
    config.use_schema_resolver = False
    config.env = "PROD"
    config.platform_instance_map = {}
    config.generic_connectors = []
    config.connect_to_platform_map = {}
    return config


def create_mock_report() -> KafkaConnectSourceReport:
    """Create a mock KafkaConnectSourceReport."""
    return Mock(spec=KafkaConnectSourceReport)


def create_manifest(
    connector_type: str, connector_class: str, name: str = "test-connector"
) -> ConnectorManifest:
    """Create a ConnectorManifest for testing."""
    return ConnectorManifest(
        name=name,
        type=connector_type,
        config={"connector.class": connector_class},
        tasks=[],
        topic_names=[],
    )


class TestConnectorRegistrySourceConnectors:
    """Test source connector routing logic."""

    def test_jdbc_source_connector(self) -> None:
        """Test routing for JDBC source connector."""
        manifest = create_manifest(SOURCE, JDBC_SOURCE_CONNECTOR_CLASS)
        config = create_mock_config()
        report = create_mock_report()

        connector = ConnectorRegistry.get_connector_for_manifest(
            manifest, config, report
        )

        assert connector is not None
        assert isinstance(connector, ConfluentJDBCSourceConnector)
        assert connector.get_platform() == "unknown"

    def test_snowflake_source_connector(self) -> None:
        """Test routing for Snowflake source connector."""
        manifest = create_manifest(SOURCE, SNOWFLAKE_SOURCE_CLOUD)
        config = create_mock_config()
        report = create_mock_report()

        connector = ConnectorRegistry.get_connector_for_manifest(
            manifest, config, report
        )

        assert connector is not None
        assert isinstance(connector, SnowflakeSourceConnector)
        assert connector.get_platform() == "snowflake"

    def test_debezium_postgres_connector(self) -> None:
        """Test routing for Debezium Postgres CDC connector."""
        manifest = create_manifest(SOURCE, POSTGRES_CDC_SOURCE_CLOUD)
        config = create_mock_config()
        report = create_mock_report()

        connector = ConnectorRegistry.get_connector_for_manifest(
            manifest, config, report
        )

        assert connector is not None
        assert isinstance(connector, DebeziumSourceConnector)
        assert connector.get_platform() == "postgres"

    @pytest.mark.parametrize(
        "connector_class,extra_config,expected_type,expected_platform",
        [
            # Managed JDBC source: topics are {topic.prefix}{table}, not Debezium's
            # {server}.{schema}.{table}.
            (
                POSTGRES_SOURCE_CLOUD,
                {
                    "connection.host": "db.example",
                    "connection.port": "5432",
                    "db.name": "shop",
                },
                ConfluentJDBCSourceConnector,
                "postgres",
            ),
            (S3_SOURCE_CLOUD, {}, ConfluentS3SourceConnector, "s3"),
            (S3_SOURCE_CONNECTOR_CLASS, {}, ConfluentS3SourceConnector, "s3"),
        ],
    )
    def test_new_source_connector_routing(
        self,
        connector_class: str,
        extra_config: Dict[str, str],
        expected_type: type,
        expected_platform: str,
    ) -> None:
        manifest = create_manifest(SOURCE, connector_class)
        manifest.config.update(extra_config)

        connector = ConnectorRegistry.get_connector_for_manifest(
            manifest, create_mock_config(), create_mock_report()
        )

        assert isinstance(connector, expected_type)
        assert connector is not None and connector.get_platform() == expected_platform

    def test_generic_source_mapping_overrides_a_built_in_source(self) -> None:
        manifest = create_manifest(
            SOURCE, JDBC_SOURCE_CONNECTOR_CLASS, name="my-jdbc-source"
        )
        generic_config = GenericConnectorConfig(
            connector_name="my-jdbc-source",
            source_platform="postgres",
            source_dataset="shop.public.orders",
        )
        config = create_mock_config()
        config.generic_connectors = [generic_config]

        connector = ConnectorRegistry.get_connector_for_manifest(
            manifest, config, create_mock_report()
        )

        assert isinstance(connector, _GenericConnector)
        assert connector.generic_config == generic_config

    def test_sink_direction_generic_entry_does_not_replace_the_s3_source(
        self,
    ) -> None:
        manifest = create_manifest(SOURCE, S3_SOURCE_CLOUD, name="my-s3-source")
        config = create_mock_config()
        config.generic_connectors = [
            GenericConnectorConfig(
                connector_name="my-s3-source",
                source_platform="kafka",
                source_dataset="orders",
                target_platform="s3",
                target_dataset="my-bucket/orders",
            )
        ]
        report = create_mock_report()

        connector = ConnectorRegistry.get_connector_for_manifest(
            manifest, config, report
        )

        # Lineage stays S3 -> topic instead of being inverted by the sink-shaped entry.
        assert isinstance(connector, ConfluentS3SourceConnector)
        report.warning.assert_called_once()  # type: ignore[attr-defined]

    def test_generic_source_overrides_s3_class(self) -> None:
        manifest = create_manifest(SOURCE, S3_SOURCE_CLOUD, name="my-s3-source")
        generic_config = GenericConnectorConfig(
            connector_name="my-s3-source",
            source_platform="s3",
            source_dataset="my-bucket/custom-prefix",
        )
        config = create_mock_config()
        config.generic_connectors = [generic_config]
        report = create_mock_report()

        connector = ConnectorRegistry.get_connector_for_manifest(
            manifest, config, report
        )

        assert connector is not None
        assert isinstance(connector, _GenericConnector)
        assert connector.generic_config == generic_config

    def test_generic_s3_source_on_cloud_uses_topics_named_in_config(self) -> None:
        # Confluent Cloud reports no topics per connector; topic.regex.list names them.
        manifest = create_manifest(SOURCE, S3_SOURCE_CLOUD, name="my-s3-source")
        manifest.config["topic.regex.list"] = "orders:.*,payments:.*"
        config = create_mock_config()
        config.generic_connectors = [
            GenericConnectorConfig(
                connector_name="my-s3-source",
                source_platform="s3",
                source_dataset="my-bucket/custom-prefix",
            )
        ]
        report = create_mock_report()

        connector = ConnectorRegistry.get_connector_for_manifest(
            manifest, config, report
        )
        assert connector is not None

        assert [lineage.target_dataset for lineage in connector.extract_lineages()] == [
            "orders",
            "payments",
        ]

    def test_generic_source_with_no_known_topics_reports_it(self) -> None:
        manifest = create_manifest(SOURCE, S3_SOURCE_CLOUD, name="my-s3-source")
        config = create_mock_config()
        config.generic_connectors = [
            GenericConnectorConfig(
                connector_name="my-s3-source",
                source_platform="s3",
                source_dataset="my-bucket/custom-prefix",
            )
        ]
        report = create_mock_report()

        connector = ConnectorRegistry.get_connector_for_manifest(
            manifest, config, report
        )
        assert connector is not None

        assert connector.extract_lineages() == []
        report.warning.assert_called_once()  # type: ignore[attr-defined]

    def test_debezium_connector_with_prefix(self) -> None:
        """Test routing for Debezium connector with standard prefix."""
        manifest = create_manifest(SOURCE, "io.debezium.connector.mysql.MySqlConnector")
        config = create_mock_config()
        report = create_mock_report()

        connector = ConnectorRegistry.get_connector_for_manifest(
            manifest, config, report
        )

        assert connector is not None
        assert isinstance(connector, DebeziumSourceConnector)

    def test_mongo_source_connector(self) -> None:
        """Test routing for MongoDB source connector."""
        manifest = create_manifest(SOURCE, MONGO_SOURCE_CONNECTOR_CLASS)
        config = create_mock_config()
        report = create_mock_report()

        connector = ConnectorRegistry.get_connector_for_manifest(
            manifest, config, report
        )

        assert connector is not None
        assert isinstance(connector, MongoSourceConnector)
        assert connector.get_platform() == "mongodb"

    def test_unknown_source_connector(self) -> None:
        """Test routing for unknown source connector class."""
        manifest = create_manifest(SOURCE, "com.example.UnknownSourceConnector")
        config = create_mock_config()
        report = create_mock_report()

        connector = ConnectorRegistry.get_connector_for_manifest(
            manifest, config, report
        )

        assert connector is None


class TestConnectorRegistrySinkConnectors:
    """Test sink connector routing logic."""

    def test_bigquery_sink_connector(self) -> None:
        """Test routing for BigQuery sink connector."""
        manifest = create_manifest(SINK, BIGQUERY_SINK_CONNECTOR_CLASS)
        config = create_mock_config()
        report = create_mock_report()

        connector = ConnectorRegistry.get_connector_for_manifest(
            manifest, config, report
        )

        assert connector is not None
        assert isinstance(connector, BigQuerySinkConnector)
        assert connector.get_platform() == "bigquery"

    def test_bigquery_sink_connector_alternate_class(self) -> None:
        """Test routing for BigQuery sink with alternate connector class."""
        manifest = create_manifest(
            SINK, "io.confluent.connect.bigquery.BigQuerySinkConnector"
        )
        config = create_mock_config()
        report = create_mock_report()

        connector = ConnectorRegistry.get_connector_for_manifest(
            manifest, config, report
        )

        assert connector is not None
        assert isinstance(connector, BigQuerySinkConnector)

    def test_s3_sink_connector(self) -> None:
        """Test routing for S3 sink connector."""
        manifest = create_manifest(SINK, S3_SINK_CONNECTOR_CLASS)
        config = create_mock_config()
        report = create_mock_report()

        connector = ConnectorRegistry.get_connector_for_manifest(
            manifest, config, report
        )

        assert connector is not None
        assert isinstance(connector, ConfluentS3SinkConnector)
        assert connector.get_platform() == "s3"

    def test_s3_sink_connector_cloud(self) -> None:
        """Test routing for the Confluent Cloud managed S3 sink connector."""
        assert S3_SINK_CLOUD == "S3_SINK"  # the literal Confluent Cloud reports
        manifest = create_manifest(SINK, S3_SINK_CLOUD)
        config = create_mock_config()
        report = create_mock_report()

        connector = ConnectorRegistry.get_connector_for_manifest(
            manifest, config, report
        )

        assert connector is not None
        assert isinstance(connector, ConfluentS3SinkConnector)
        assert connector.get_platform() == "s3"

    def test_snowflake_sink_connector_self_hosted(self) -> None:
        """Test routing for self-hosted Snowflake sink connector."""
        manifest = create_manifest(SINK, SNOWFLAKE_SINK_CONNECTOR_CLASS)
        config = create_mock_config()
        report = create_mock_report()

        connector = ConnectorRegistry.get_connector_for_manifest(
            manifest, config, report
        )

        assert connector is not None
        assert isinstance(connector, SnowflakeSinkConnector)
        assert connector.get_platform() == "snowflake"

    def test_snowflake_sink_connector_cloud(self) -> None:
        """Test routing for Confluent Cloud Snowflake sink connector."""
        manifest = create_manifest(SINK, SNOWFLAKE_SINK_CLOUD)
        config = create_mock_config()
        report = create_mock_report()

        connector = ConnectorRegistry.get_connector_for_manifest(
            manifest, config, report
        )

        assert connector is not None
        assert isinstance(connector, SnowflakeSinkConnector)

    def test_snowflake_streaming_sink_connector(self) -> None:
        """Test routing for the high-performance (v4) Snowflake streaming sink connector.

        The Snowpipe Streaming connector is config-compatible with the classic
        sink connector and only differs by class name, so it must route to the
        same SnowflakeSinkConnector implementation.
        """
        manifest = create_manifest(SINK, SNOWFLAKE_STREAMING_SINK_CONNECTOR_CLASS)
        config = create_mock_config()
        report = create_mock_report()

        connector = ConnectorRegistry.get_connector_for_manifest(
            manifest, config, report
        )

        assert connector is not None
        assert isinstance(connector, SnowflakeSinkConnector)
        assert connector.get_platform() == "snowflake"

    def test_postgres_sink_cloud(self) -> None:
        """Test routing for Confluent Cloud Postgres sink connector."""
        manifest = create_manifest(SINK, POSTGRES_SINK_CLOUD)
        config = create_mock_config()
        report = create_mock_report()

        connector = ConnectorRegistry.get_connector_for_manifest(
            manifest, config, report
        )

        assert connector is not None
        assert isinstance(connector, JdbcSinkConnector)
        assert connector.get_platform() == "postgres"

    def test_mysql_sink_cloud(self) -> None:
        """Test routing for Confluent Cloud MySQL sink connector."""
        manifest = create_manifest(SINK, MYSQL_SINK_CLOUD)
        config = create_mock_config()
        report = create_mock_report()

        connector = ConnectorRegistry.get_connector_for_manifest(
            manifest, config, report
        )

        assert connector is not None
        assert isinstance(connector, JdbcSinkConnector)
        assert connector.get_platform() == "mysql"

    def test_debezium_jdbc_sink_postgres(self) -> None:
        """Test routing for Debezium JDBC sink with Postgres connection URL."""
        manifest = ConnectorManifest(
            name="test-connector",
            type=SINK,
            config={
                "connector.class": DEBEZIUM_JDBC_SINK_CONNECTOR_CLASS,
                "connection.url": "jdbc:postgresql://localhost:5432/mydb",
            },
            tasks=[],
            topic_names=[],
        )
        config = create_mock_config()
        report = create_mock_report()

        connector = ConnectorRegistry.get_connector_for_manifest(
            manifest, config, report
        )

        assert connector is not None
        assert isinstance(connector, JdbcSinkConnector)
        assert connector.get_platform() == "postgres"

    def test_debezium_jdbc_sink_oracle(self) -> None:
        """Test routing for Debezium JDBC sink with Oracle connection URL."""
        manifest = ConnectorManifest(
            name="test-connector",
            type=SINK,
            config={
                "connector.class": DEBEZIUM_JDBC_SINK_CONNECTOR_CLASS,
                "connection.url": "jdbc:oracle:thin:@localhost:1521/orcl",
            },
            tasks=[],
            topic_names=[],
        )
        config = create_mock_config()
        report = create_mock_report()

        connector = ConnectorRegistry.get_connector_for_manifest(
            manifest, config, report
        )

        assert connector is not None
        assert isinstance(connector, JdbcSinkConnector)
        assert connector.get_platform() == "oracle"

    def test_confluent_jdbc_sink_mysql(self) -> None:
        """Test routing for Confluent JDBC sink with MySQL connection URL."""
        manifest = ConnectorManifest(
            name="test-connector",
            type=SINK,
            config={
                "connector.class": CONFLUENT_JDBC_SINK_CONNECTOR_CLASS,
                "connection.url": "jdbc:mysql://localhost:3306/mydb",
            },
            tasks=[],
            topic_names=[],
        )
        config = create_mock_config()
        report = create_mock_report()

        connector = ConnectorRegistry.get_connector_for_manifest(
            manifest, config, report
        )

        assert connector is not None
        assert isinstance(connector, JdbcSinkConnector)
        assert connector.get_platform() == "mysql"

    def test_unknown_sink_connector(self) -> None:
        """Test routing for unknown sink connector class."""
        manifest = create_manifest(SINK, "com.example.UnknownSinkConnector")
        config = create_mock_config()
        report = create_mock_report()

        connector = ConnectorRegistry.get_connector_for_manifest(
            manifest, config, report
        )

        assert connector is None


class TestConnectorRegistryGenericConnectors:
    """Test generic connector fallback logic."""

    def test_generic_connector_by_name(self) -> None:
        """Test routing to generic connector by name match."""
        manifest = create_manifest(
            SOURCE, "com.custom.CustomConnector", name="my-custom-connector"
        )

        generic_config = GenericConnectorConfig(
            connector_name="my-custom-connector",
            source_platform="custom",
            source_dataset="custom_dataset",
        )

        config = create_mock_config()
        config.generic_connectors = [generic_config]
        report = create_mock_report()

        connector = ConnectorRegistry.get_connector_for_manifest(
            manifest, config, report
        )

        assert connector is not None
        assert isinstance(connector, _GenericConnector)
        assert connector.generic_config == generic_config

    def test_generic_connector_no_match(self) -> None:
        """Test generic connector with no name match returns None."""
        manifest = create_manifest(
            SOURCE, "com.custom.CustomConnector", name="different-name"
        )

        generic_config = GenericConnectorConfig(
            connector_name="my-custom-connector",
            source_platform="custom",
            source_dataset="custom_dataset",
        )

        config = create_mock_config()
        config.generic_connectors = [generic_config]
        report = create_mock_report()

        connector = ConnectorRegistry.get_connector_for_manifest(
            manifest, config, report
        )

        assert connector is None

    def test_generic_sink_overrides_jdbc_class(self) -> None:
        manifest = create_manifest(
            SINK, CONFLUENT_JDBC_SINK_CONNECTOR_CLASS, name="my-oracle-sink"
        )
        generic_config = GenericConnectorConfig(
            connector_name="my-oracle-sink",
            source_platform="kafka",
            source_dataset="my-topic",
            target_dataset="mps.my_table",
            target_platform="oracle",
        )
        config = create_mock_config()
        config.generic_connectors = [generic_config]
        report = create_mock_report()

        connector = ConnectorRegistry.get_connector_for_manifest(
            manifest, config, report
        )

        assert connector is not None
        assert isinstance(connector, _GenericConnector)
        assert connector.generic_config == generic_config

    def test_source_only_generic_does_not_override_jdbc_sink(self) -> None:
        manifest = create_manifest(
            SINK, CONFLUENT_JDBC_SINK_CONNECTOR_CLASS, name="my-oracle-sink"
        )
        generic_config = GenericConnectorConfig(
            connector_name="my-oracle-sink",
            source_platform="oracle",
            source_dataset="mps.my_table",
        )
        config = create_mock_config()
        config.generic_connectors = [generic_config]
        report = create_mock_report()

        connector = ConnectorRegistry.get_connector_for_manifest(
            manifest, config, report
        )

        assert connector is not None
        assert isinstance(connector, JdbcSinkConnector)

    def test_target_fields_must_be_together(self) -> None:
        with pytest.raises(ValidationError, match="target_dataset and target_platform"):
            GenericConnectorConfig(
                connector_name="my-oracle-sink",
                source_platform="kafka",
                source_dataset="my-topic",
                target_dataset="mps.my_table",
            )

    def test_empty_target_dataset_is_rejected(self) -> None:
        with pytest.raises(ValidationError, match="target_dataset and target_platform"):
            GenericConnectorConfig(
                connector_name="my-oracle-sink",
                source_platform="kafka",
                source_dataset="my-topic",
                target_dataset="",
                target_platform="oracle",
            )

    def test_sink_generic_does_not_override_source_connector(self) -> None:
        manifest = create_manifest(
            SOURCE, "com.custom.CustomSource", name="my-custom-source"
        )
        generic_config = GenericConnectorConfig(
            connector_name="my-custom-source",
            source_platform="kafka",
            source_dataset="my-topic",
            target_dataset="mps.my_table",
            target_platform="oracle",
        )
        config = create_mock_config()
        config.generic_connectors = [generic_config]
        report = Mock(spec=KafkaConnectSourceReport)

        connector = ConnectorRegistry.get_connector_for_manifest(
            manifest, config, report
        )

        assert connector is None
        report.warning.assert_called_once()

    def test_generic_sink_emits_topic_to_target_dataset(self) -> None:
        manifest = create_manifest(
            SINK, CONFLUENT_JDBC_SINK_CONNECTOR_CLASS, name="my-oracle-sink"
        )
        manifest.topic_names = ["orders"]
        generic_config = GenericConnectorConfig(
            connector_name="my-oracle-sink",
            source_platform="kafka",
            source_dataset="orders",
            target_dataset="mps.orders",
            target_platform="oracle",
        )
        config = create_mock_config()
        config.generic_connectors = [generic_config]
        report = create_mock_report()

        connector = ConnectorRegistry.get_connector_for_manifest(
            manifest, config, report
        )

        assert isinstance(connector, _GenericConnector)
        lineages = connector.extract_lineages()
        assert len(lineages) == 1
        assert lineages[0].source_platform == "kafka"
        assert lineages[0].source_dataset == "orders"
        assert lineages[0].target_dataset == "mps.orders"
        assert lineages[0].target_platform == "oracle"


class TestConnectorRegistryUnknownTypes:
    """Test handling of unknown connector types."""

    def test_unknown_connector_type(self) -> None:
        """Test handling of unknown connector type (not source or sink)."""
        manifest = ConnectorManifest(
            name="test-connector",
            type="unknown",
            config={"connector.class": "some.class"},
            tasks=[],
            topic_names=[],
        )
        config = create_mock_config()
        report = create_mock_report()

        connector = ConnectorRegistry.get_connector_for_manifest(
            manifest, config, report
        )

        assert connector is None


class TestConnectorRegistrySchemaResolver:
    """Test schema resolver creation and attachment."""

    def test_schema_resolver_disabled(self) -> None:
        """Test schema resolver not created when feature is disabled."""
        manifest = create_manifest(SOURCE, JDBC_SOURCE_CONNECTOR_CLASS)
        config = create_mock_config()
        config.use_schema_resolver = False
        report = create_mock_report()

        connector = ConnectorRegistry.get_connector_for_manifest(
            manifest, config, report
        )

        assert connector is not None
        assert connector.schema_resolver is None

    def test_schema_resolver_no_provider(self) -> None:
        """Test schema resolver not created when no provider is available."""
        manifest = create_manifest(SOURCE, JDBC_SOURCE_CONNECTOR_CLASS)
        config = create_mock_config()
        config.use_schema_resolver = True
        report = create_mock_report()

        connector = ConnectorRegistry.get_connector_for_manifest(
            manifest, config, report
        )

        assert connector is not None
        assert connector.schema_resolver is None

    def test_schema_resolver_created_successfully(self) -> None:
        """Test schema resolver created when all conditions are met."""
        manifest = create_manifest(SOURCE, POSTGRES_CDC_SOURCE_CLOUD)
        config = create_mock_config()
        config.use_schema_resolver = True
        report = create_mock_report()

        mock_schema_resolver = Mock()
        mock_provider = Mock(spec=SchemaResolverProvider)
        mock_provider.get.return_value = mock_schema_resolver

        connector = ConnectorRegistry.get_connector_for_manifest(
            manifest, config, report, schema_resolver_provider=mock_provider
        )

        assert connector is not None
        assert connector.schema_resolver == mock_schema_resolver

        mock_provider.get.assert_called_once_with(
            platform="postgres",
            platform_instance=None,
            env="PROD",
        )

    def test_schema_resolver_with_platform_instance(self) -> None:
        """Test schema resolver created with platform instance."""
        manifest = create_manifest(
            SOURCE, POSTGRES_CDC_SOURCE_CLOUD, name="my-connector"
        )
        config = create_mock_config()
        config.use_schema_resolver = True
        # Type annotation to satisfy mypy - nested dict structure
        config.connect_to_platform_map = {
            "my-connector": {"postgres": "my-instance"}  # type: ignore[dict-item]
        }
        report = create_mock_report()

        mock_schema_resolver = Mock()
        mock_provider = Mock(spec=SchemaResolverProvider)
        mock_provider.get.return_value = mock_schema_resolver

        connector = ConnectorRegistry.get_connector_for_manifest(
            manifest, config, report, schema_resolver_provider=mock_provider
        )

        assert connector is not None

        mock_provider.get.assert_called_once_with(
            platform="postgres",
            platform_instance="my-instance",
            env="PROD",
        )

    def test_schema_resolver_creation_fails_gracefully(self) -> None:
        """Test that schema resolver creation failure doesn't break connector creation."""
        manifest = create_manifest(SOURCE, POSTGRES_CDC_SOURCE_CLOUD)
        config = create_mock_config()
        config.use_schema_resolver = True
        report = create_mock_report()

        mock_provider = Mock(spec=SchemaResolverProvider)
        mock_provider.get.side_effect = Exception("Schema resolver creation failed")

        connector = ConnectorRegistry.get_connector_for_manifest(
            manifest, config, report, schema_resolver_provider=mock_provider
        )

        # Connector should still be created
        assert connector is not None
        # But schema resolver should be None
        assert connector.schema_resolver is None

    def test_schema_resolver_uses_mssql_for_sqlserver_connector(self) -> None:
        """Test that Debezium SQL Server connector creates SchemaResolver with platform='mssql'.

        Debezium's connector class uses 'sqlserver' in its name, but DataHub's
        canonical platform for SQL Server is 'mssql'. The SchemaResolver must use
        'mssql' to match tables ingested via the mssql-odbc source.
        """
        manifest = create_manifest(
            SOURCE, "io.debezium.connector.sqlserver.SqlServerConnector"
        )
        manifest.config["database.dbname"] = "mydb"
        config = create_mock_config()
        config.use_schema_resolver = True
        report = create_mock_report()

        mock_schema_resolver = Mock()
        mock_provider = Mock(spec=SchemaResolverProvider)
        mock_provider.get.return_value = mock_schema_resolver

        connector = ConnectorRegistry.get_connector_for_manifest(
            manifest, config, report, schema_resolver_provider=mock_provider
        )

        assert connector is not None
        assert isinstance(connector, DebeziumSourceConnector)
        assert connector.schema_resolver == mock_schema_resolver

        # The key assertion: SchemaResolver must be initialized with "mssql", not "sqlserver"
        mock_provider.get.assert_called_once_with(
            platform="mssql",
            platform_instance=None,
            env="PROD",
        )

    def test_provider_graph_attached_to_connector(self) -> None:
        """The provider's graph is handed to the connector alongside the resolver.

        Provider-built resolvers carry no graph, and sink column lineage needs one
        to fetch Kafka topic schemas.
        """
        manifest = create_manifest(SOURCE, POSTGRES_CDC_SOURCE_CLOUD)
        config = create_mock_config()
        config.use_schema_resolver = True
        report = create_mock_report()

        mock_graph = Mock()
        mock_provider = Mock(spec=SchemaResolverProvider)
        mock_provider.get.return_value = Mock()
        mock_provider.graph = mock_graph

        connector = ConnectorRegistry.get_connector_for_manifest(
            manifest, config, report, schema_resolver_provider=mock_provider
        )

        assert connector is not None
        assert connector.graph is mock_graph

    def test_no_graph_without_provider(self) -> None:
        """Without a provider there is neither a resolver nor a graph."""
        manifest = create_manifest(SOURCE, POSTGRES_CDC_SOURCE_CLOUD)
        config = create_mock_config()
        config.use_schema_resolver = True
        report = create_mock_report()

        connector = ConnectorRegistry.get_connector_for_manifest(
            manifest, config, report
        )

        assert connector is not None
        assert connector.schema_resolver is None
        assert connector.graph is None


class TestConnectorRegistryTopicExtraction:
    """Test get_topics_from_config() method."""

    def test_get_topics_from_jdbc_source(self) -> None:
        """Test topic extraction from JDBC source connector."""
        manifest = create_manifest(SOURCE, JDBC_SOURCE_CONNECTOR_CLASS)
        manifest.config["topics"] = "topic1,topic2,topic3"
        config = create_mock_config()
        report = create_mock_report()

        topics = ConnectorRegistry.get_topics_from_config(manifest, config, report)

        # JDBC source doesn't have simple topic extraction from config
        # It needs database connection or inference
        assert isinstance(topics, list)

    def test_get_topics_no_handler(self) -> None:
        """Test topic extraction when no handler is found."""
        manifest = create_manifest(SOURCE, "com.example.UnknownConnector")
        config = create_mock_config()
        report = create_mock_report()

        topics = ConnectorRegistry.get_topics_from_config(manifest, config, report)

        assert topics == []


class TestGenericConnector:
    """Test _GenericConnector implementation."""

    def test_extract_lineages(self) -> None:
        """Test generic connector lineage extraction uses topic_names."""
        manifest = create_manifest(SOURCE, "com.custom.CustomConnector")
        manifest.topic_names = ["topic-a", "topic-b"]
        config = create_mock_config()
        report = create_mock_report()

        generic_config = GenericConnectorConfig(
            connector_name="test-connector",
            source_platform="custom",
            source_dataset="my_dataset",
        )

        connector = _GenericConnector(manifest, config, report, generic_config)
        lineages = connector.extract_lineages()

        assert len(lineages) == 2
        assert lineages[0].source_platform == "custom"
        assert lineages[0].source_dataset == "my_dataset"
        assert lineages[0].target_dataset == "topic-a"
        assert lineages[0].target_platform == "kafka"
        assert lineages[1].target_dataset == "topic-b"

    def test_extract_lineages_sink_direction(self) -> None:
        manifest = create_manifest(SINK, "io.confluent.connect.jdbc.JdbcSinkConnector")
        manifest.topic_names = ["my-topic"]
        config = create_mock_config()
        report = create_mock_report()

        generic_config = GenericConnectorConfig(
            connector_name="test-connector",
            source_platform="kafka",
            source_dataset="my-topic",
            target_dataset="mps.my_table",
            target_platform="oracle",
        )

        connector = _GenericConnector(manifest, config, report, generic_config)
        lineages = connector.extract_lineages()

        assert len(lineages) == 1
        assert lineages[0].source_platform == "kafka"
        assert lineages[0].source_dataset == "my-topic"
        assert lineages[0].target_dataset == "mps.my_table"
        assert lineages[0].target_platform == "oracle"

    def test_extract_lineages_sink_direction_uses_kafka_source_platform(self) -> None:
        manifest = create_manifest(SINK, "io.confluent.connect.jdbc.JdbcSinkConnector")
        manifest.topic_names = ["my-topic"]
        config = create_mock_config()
        report = create_mock_report()

        generic_config = GenericConnectorConfig(
            connector_name="test-connector",
            source_platform="oracle",
            source_dataset="my-topic",
            target_dataset="mps.my_table",
            target_platform="oracle",
        )

        connector = _GenericConnector(manifest, config, report, generic_config)
        lineages = connector.extract_lineages()

        assert len(lineages) == 1
        assert lineages[0].source_platform == "kafka"
        assert lineages[0].source_dataset == "my-topic"
        assert lineages[0].target_dataset == "mps.my_table"
        assert lineages[0].target_platform == "oracle"

    def test_extract_lineages_no_topics(self) -> None:
        """Test generic connector returns empty lineages when no topics available."""
        manifest = create_manifest(SOURCE, "com.custom.CustomConnector")
        config = create_mock_config()
        report = create_mock_report()

        generic_config = GenericConnectorConfig(
            connector_name="test-connector",
            source_platform="custom",
            source_dataset="my_dataset",
        )

        connector = _GenericConnector(manifest, config, report, generic_config)
        lineages = connector.extract_lineages()

        assert len(lineages) == 0

    def test_get_topics_from_config_topics_field(self) -> None:
        """Test topic extraction from 'topics' config field."""
        manifest = create_manifest(SOURCE, "com.custom.CustomConnector")
        manifest.config["topics"] = "topic1,topic2,topic3"
        config = create_mock_config()
        report = create_mock_report()

        generic_config = GenericConnectorConfig(
            connector_name="test-connector",
            source_platform="custom",
            source_dataset="my_dataset",
        )

        connector = _GenericConnector(manifest, config, report, generic_config)
        topics = connector.get_topics_from_config()

        assert topics == ["topic1", "topic2", "topic3"]

    def test_get_topics_from_config_kafka_topic_field(self) -> None:
        """Test topic extraction from 'kafka.topic' config field."""
        manifest = create_manifest(SOURCE, "com.custom.CustomConnector")
        manifest.config["kafka.topic"] = "single-topic"
        config = create_mock_config()
        report = create_mock_report()

        generic_config = GenericConnectorConfig(
            connector_name="test-connector",
            source_platform="custom",
            source_dataset="my_dataset",
        )

        connector = _GenericConnector(manifest, config, report, generic_config)
        topics = connector.get_topics_from_config()

        assert topics == ["single-topic"]

    def test_get_topics_from_config_topic_field(self) -> None:
        """Test topic extraction from 'topic' config field."""
        manifest = create_manifest(SOURCE, "com.custom.CustomConnector")
        manifest.config["topic"] = "another-topic"
        config = create_mock_config()
        report = create_mock_report()

        generic_config = GenericConnectorConfig(
            connector_name="test-connector",
            source_platform="custom",
            source_dataset="my_dataset",
        )

        connector = _GenericConnector(manifest, config, report, generic_config)
        topics = connector.get_topics_from_config()

        assert topics == ["another-topic"]

    def test_get_topics_from_config_no_topics(self) -> None:
        """Test topic extraction when no topic config exists."""
        manifest = create_manifest(SOURCE, "com.custom.CustomConnector")
        config = create_mock_config()
        report = create_mock_report()

        generic_config = GenericConnectorConfig(
            connector_name="test-connector",
            source_platform="custom",
            source_dataset="my_dataset",
        )

        connector = _GenericConnector(manifest, config, report, generic_config)
        topics = connector.get_topics_from_config()

        assert topics == []

    def test_supports_connector_class(self) -> None:
        """Test that generic connector supports any class."""
        assert _GenericConnector.supports_connector_class("any.connector.Class")
        assert _GenericConnector.supports_connector_class("")

    def test_get_platform(self) -> None:
        """Test get_platform returns 'unknown'."""
        manifest = create_manifest(SOURCE, "com.custom.CustomConnector")
        config = create_mock_config()
        report = create_mock_report()

        generic_config = GenericConnectorConfig(
            connector_name="test-connector",
            source_platform="custom",
            source_dataset="my_dataset",
        )

        connector = _GenericConnector(manifest, config, report, generic_config)

        assert connector.get_platform() == "unknown"
