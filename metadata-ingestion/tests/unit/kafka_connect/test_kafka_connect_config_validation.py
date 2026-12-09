"""
Tests for Kafka Connect configuration validation.

This module tests the pydantic validators that ensure proper configuration
interdependencies and provide clear error messages for invalid combinations.
"""

import base64
from typing import Any

import pytest
import requests

from datahub.ingestion.source.kafka_connect.common import KafkaConnectSourceConfig


class TestConfigurationValidation:
    """Tests for KafkaConnectSourceConfig validators."""

    def test_schema_resolver_defaults_when_enabled(self):
        """Test that schema resolver features default to True when use_schema_resolver=True."""
        config = KafkaConnectSourceConfig(
            connect_uri="http://test:8083",
            cluster_name="test",
            use_schema_resolver=True,
        )

        # Should auto-set both features to True
        assert config.use_schema_resolver is True
        assert config.schema_resolver_expand_patterns is True
        assert config.schema_resolver_finegrained_lineage is True

    def test_schema_resolver_defaults_when_disabled(self):
        """Test that schema resolver features default to False when use_schema_resolver=False."""
        config = KafkaConnectSourceConfig(
            connect_uri="http://test:8083",
            cluster_name="test",
            use_schema_resolver=False,
        )

        # Should auto-set both features to False
        assert config.use_schema_resolver is False
        assert config.schema_resolver_expand_patterns is False
        assert config.schema_resolver_finegrained_lineage is False

    def test_schema_resolver_explicit_override_when_enabled(self):
        """Test that explicit values override defaults when use_schema_resolver=True."""
        config = KafkaConnectSourceConfig(
            connect_uri="http://test:8083",
            cluster_name="test",
            use_schema_resolver=True,
            schema_resolver_expand_patterns=False,
            schema_resolver_finegrained_lineage=True,
        )

        assert config.use_schema_resolver is True
        assert config.schema_resolver_expand_patterns is False
        assert config.schema_resolver_finegrained_lineage is True

    def test_schema_resolver_explicit_override_when_disabled(self):
        """Test that explicit True values are preserved even when use_schema_resolver=False."""
        # This allows users to pre-configure features before enabling schema resolver
        config = KafkaConnectSourceConfig(
            connect_uri="http://test:8083",
            cluster_name="test",
            use_schema_resolver=False,
            schema_resolver_expand_patterns=True,
            schema_resolver_finegrained_lineage=False,
        )

        assert config.use_schema_resolver is False
        # Explicit values are preserved (though they won't take effect until use_schema_resolver=True)
        assert config.schema_resolver_expand_patterns is True
        assert config.schema_resolver_finegrained_lineage is False

    def test_kafka_api_key_without_secret_raises_error(self):
        """Test that kafka_api_key without kafka_api_secret raises error."""
        with pytest.raises(ValueError) as exc_info:
            KafkaConnectSourceConfig(
                connect_uri="http://test:8083",
                cluster_name="test",
                kafka_api_key="test-key",
                kafka_api_secret=None,
            )

        assert "kafka_api_key" in str(exc_info.value)
        assert "kafka_api_secret" in str(exc_info.value)
        assert "must be provided together" in str(exc_info.value)

    def test_kafka_api_secret_without_key_raises_error(self):
        """Test that kafka_api_secret without kafka_api_key raises error."""
        with pytest.raises(ValueError) as exc_info:
            KafkaConnectSourceConfig(
                connect_uri="http://test:8083",
                cluster_name="test",
                kafka_api_key=None,
                kafka_api_secret="test-secret",
            )

        assert "kafka_api_key" in str(exc_info.value)
        assert "kafka_api_secret" in str(exc_info.value)
        assert "must be provided together" in str(exc_info.value)

    def test_kafka_api_credentials_valid_when_both_provided(self):
        """Test that kafka API credentials work when both key and secret provided."""
        config = KafkaConnectSourceConfig(
            connect_uri="http://test:8083",
            cluster_name="test",
            kafka_api_key="test-key",
            kafka_api_secret="test-secret",
        )

        assert config.kafka_api_key is not None
        assert config.kafka_api_key.get_secret_value() == "test-key"
        assert config.kafka_api_secret is not None
        assert config.kafka_api_secret.get_secret_value() == "test-secret"

    def test_environment_id_without_cluster_id_raises_error(self):
        """Test that confluent_cloud_environment_id without cluster_id raises error."""
        with pytest.raises(ValueError) as exc_info:
            KafkaConnectSourceConfig(
                connect_uri="http://test:8083",
                cluster_name="test",
                confluent_cloud_environment_id="env-123",
                confluent_cloud_cluster_id=None,
            )

        assert "confluent_cloud_environment_id" in str(exc_info.value)
        assert "confluent_cloud_cluster_id" in str(exc_info.value)
        assert "must be provided together" in str(exc_info.value)

    def test_cluster_id_without_environment_id_raises_error(self):
        """Test that confluent_cloud_cluster_id without environment_id raises error."""
        with pytest.raises(ValueError) as exc_info:
            KafkaConnectSourceConfig(
                connect_uri="http://test:8083",
                cluster_name="test",
                confluent_cloud_environment_id=None,
                confluent_cloud_cluster_id="lkc-123",
            )

        assert "confluent_cloud_environment_id" in str(exc_info.value)
        assert "confluent_cloud_cluster_id" in str(exc_info.value)
        assert "must be provided together" in str(exc_info.value)

    def test_cloud_ids_valid_when_both_provided(self):
        """Test that Confluent Cloud IDs work when both provided."""
        config = KafkaConnectSourceConfig(
            cluster_name="test",
            confluent_cloud_environment_id="env-123",
            confluent_cloud_cluster_id="lkc-456",
        )

        assert config.confluent_cloud_environment_id == "env-123"
        assert config.confluent_cloud_cluster_id == "lkc-456"
        # URI should be auto-constructed
        assert "env-123" in config.connect_uri
        assert "lkc-456" in config.connect_uri

    def test_invalid_kafka_rest_endpoint_raises_error(self):
        """Test that invalid kafka_rest_endpoint format raises error."""
        with pytest.raises(ValueError) as exc_info:
            KafkaConnectSourceConfig(
                connect_uri="http://test:8083",
                cluster_name="test",
                kafka_rest_endpoint="invalid-endpoint",
            )

        assert "kafka_rest_endpoint" in str(exc_info.value)
        assert "HTTP" in str(exc_info.value)

    def test_valid_kafka_rest_endpoint_https(self):
        """Test that valid HTTPS kafka_rest_endpoint is accepted."""
        config = KafkaConnectSourceConfig(
            connect_uri="http://test:8083",
            cluster_name="test",
            kafka_rest_endpoint="https://pkc-12345.us-west-2.aws.confluent.cloud",
        )

        assert (
            config.kafka_rest_endpoint
            == "https://pkc-12345.us-west-2.aws.confluent.cloud"
        )

    def test_valid_kafka_rest_endpoint_http(self):
        """Test that valid HTTP kafka_rest_endpoint is accepted."""
        config = KafkaConnectSourceConfig(
            connect_uri="http://test:8083",
            cluster_name="test",
            kafka_rest_endpoint="http://localhost:8082",
        )

        assert config.kafka_rest_endpoint == "http://localhost:8082"

    def test_auto_construct_uri_from_cloud_ids(self):
        """Test automatic URI construction from Confluent Cloud IDs."""
        config = KafkaConnectSourceConfig(
            cluster_name="test",
            confluent_cloud_environment_id="env-xyz123",
            confluent_cloud_cluster_id="lkc-abc456",
        )

        expected_uri = (
            "https://api.confluent.cloud/connect/v1/"
            "environments/env-xyz123/"
            "clusters/lkc-abc456"
        )
        assert config.connect_uri == expected_uri

    def test_explicit_uri_not_overwritten_by_cloud_ids(self):
        """Test that explicit connect_uri is preserved even with Cloud IDs."""
        explicit_uri = "http://my-custom-connect:8083"
        config = KafkaConnectSourceConfig(
            connect_uri=explicit_uri,
            cluster_name="test",
            confluent_cloud_environment_id="env-123",
            confluent_cloud_cluster_id="lkc-456",
        )

        # Should keep explicit URI (but validator warns)
        assert config.connect_uri == explicit_uri

    def test_default_config_is_valid(self):
        """Test that default configuration is valid."""
        config = KafkaConnectSourceConfig(
            cluster_name="test",
        )

        # Should not raise any validation errors
        assert config.use_schema_resolver is False
        # When use_schema_resolver=False, features should default to False
        assert config.schema_resolver_expand_patterns is False
        assert config.schema_resolver_finegrained_lineage is False
        assert config.kafka_api_key is None
        assert config.kafka_api_secret is None

    def test_schema_resolver_enabled_with_all_features_disabled_warns(
        self, caplog: Any
    ) -> None:
        """Test warning when schema resolver enabled but all features disabled."""
        import logging

        with caplog.at_level(logging.WARNING):
            KafkaConnectSourceConfig(
                connect_uri="http://test:8083",
                cluster_name="test",
                use_schema_resolver=True,
                schema_resolver_expand_patterns=False,
                schema_resolver_finegrained_lineage=False,
            )

        # Should log a warning about no features enabled
        assert any(
            "Schema resolver is enabled but all features are disabled" in record.message
            for record in caplog.records
        )

    def test_multiple_validation_errors_caught_independently(self):
        """Test that each validation error is caught independently."""
        # Test kafka_api_key without secret
        with pytest.raises(ValueError, match="kafka_api_key.*kafka_api_secret"):
            KafkaConnectSourceConfig(
                connect_uri="http://test:8083",
                cluster_name="test",
                kafka_api_key="key",
            )

        # Test environment_id without cluster_id
        with pytest.raises(
            ValueError,
            match="confluent_cloud_environment_id.*confluent_cloud_cluster_id",
        ):
            KafkaConnectSourceConfig(
                connect_uri="http://test:8083",
                cluster_name="test",
                confluent_cloud_environment_id="env-123",
            )

        # Test invalid kafka_rest_endpoint format
        with pytest.raises(ValueError, match="kafka_rest_endpoint.*HTTP"):
            KafkaConnectSourceConfig(
                connect_uri="http://test:8083",
                cluster_name="test",
                kafka_rest_endpoint="not-a-url",
            )

    def test_complex_valid_configuration(self):
        """Test a complex but valid configuration with multiple features."""
        config = KafkaConnectSourceConfig(
            cluster_name="test",
            confluent_cloud_environment_id="env-123",
            confluent_cloud_cluster_id="lkc-456",
            kafka_api_key="api-key",
            kafka_api_secret="api-secret",
            kafka_rest_endpoint="https://pkc-12345.us-west-2.aws.confluent.cloud",
            use_schema_resolver=True,
            schema_resolver_expand_patterns=True,
            schema_resolver_finegrained_lineage=True,
            use_connect_topics_api=True,
        )

        # All fields should be properly set
        assert config.confluent_cloud_environment_id == "env-123"
        assert config.confluent_cloud_cluster_id == "lkc-456"
        assert config.kafka_api_key is not None
        assert config.kafka_api_key.get_secret_value() == "api-key"
        assert config.kafka_api_secret is not None
        assert config.kafka_api_secret.get_secret_value() == "api-secret"
        assert config.use_schema_resolver is True
        assert config.schema_resolver_expand_patterns is True
        assert config.schema_resolver_finegrained_lineage is True


class TestConfluentCloudIdReconciliation:
    """The environment/cluster ids are the single source of Confluent Cloud identity."""

    CLOUD_URI = (
        "https://api.confluent.cloud/connect/v1/environments/env-123/clusters/lkc-456"
    )

    def test_cloud_uri_backfills_ids(self) -> None:
        config = KafkaConnectSourceConfig(connect_uri=self.CLOUD_URI)

        assert config.confluent_cloud_environment_id == "env-123"
        assert config.confluent_cloud_cluster_id == "lkc-456"
        assert config.is_confluent_cloud() is True

    def test_ids_with_default_uri_are_kept(self) -> None:
        config = KafkaConnectSourceConfig(
            confluent_cloud_environment_id="env-123",
            confluent_cloud_cluster_id="lkc-456",
        )

        assert config.confluent_cloud_environment_id == "env-123"
        assert config.confluent_cloud_cluster_id == "lkc-456"
        assert config.connect_uri == self.CLOUD_URI

    def test_ids_matching_uri_path_on_another_host_are_accepted(self) -> None:
        """Only the ids in the path are compared, never the host.

        A proxy or mock can serve the Confluent Cloud API path from another host;
        the Confluent Cloud integration recipes run against exactly such a mock on
        localhost. Tightening this to full-URI equality would reject them.
        """
        config = KafkaConnectSourceConfig(
            connect_uri="http://localhost:8888/connect/v1/environments/env-123/clusters/lkc-456",
            confluent_cloud_environment_id="env-123",
            confluent_cloud_cluster_id="lkc-456",
        )

        assert config.is_confluent_cloud() is True

    @pytest.mark.parametrize(
        "env_id, cluster_id",
        [("env-other", "lkc-456"), ("env-123", "lkc-other")],
        ids=["environment-differs", "cluster-differs"],
    )
    def test_ids_diverging_from_uri_raise(self, env_id: str, cluster_id: str) -> None:
        with pytest.raises(ValueError, match="connect_uri"):
            KafkaConnectSourceConfig(
                connect_uri=self.CLOUD_URI,
                confluent_cloud_environment_id=env_id,
                confluent_cloud_cluster_id=cluster_id,
            )

    def test_ids_with_uri_naming_no_cluster_are_accepted(self) -> None:
        """A proxy at a custom path names no environment or cluster to contradict
        the ids, so the ids are used as given."""
        config = KafkaConnectSourceConfig(
            connect_uri="https://connect-proxy.example/v1",
            confluent_cloud_environment_id="env-123",
            confluent_cloud_cluster_id="lkc-456",
        )

        assert config.confluent_cloud_cluster_id == "lkc-456"
        assert config.is_confluent_cloud() is True

    def test_cloud_shaped_path_on_non_cloud_host_is_not_backfilled(self) -> None:
        """Without ids, only a Confluent Cloud host makes a deployment Cloud."""
        config = KafkaConnectSourceConfig(
            connect_uri="http://localhost:8888/connect/v1/environments/env-123/clusters/lkc-456",
        )

        assert config.confluent_cloud_environment_id is None
        assert config.is_confluent_cloud() is False

    @pytest.mark.parametrize(
        "host", ["api.confluent.cloud.company.example", "notapi.confluent.cloud"]
    )
    def test_lookalike_cloud_host_is_not_backfilled(self, host: str) -> None:
        """A host that only contains the Cloud API hostname is not Confluent Cloud."""
        config = KafkaConnectSourceConfig(
            connect_uri=f"https://{host}/connect/v1/environments/env-123/clusters/lkc-456",
        )

        assert config.confluent_cloud_environment_id is None
        assert not config.is_confluent_cloud()

    def test_uri_credentials_never_reach_the_ids(self) -> None:
        config = KafkaConnectSourceConfig(
            connect_uri="https://user:hunter2@api.confluent.cloud/connect/v1/environments/env-123/clusters/lkc-456",
        )

        assert config.confluent_cloud_environment_id == "env-123"
        assert config.confluent_cloud_cluster_id == "lkc-456"


class TestSchemaResolverAutoEnable:
    """Tests for automatic schema_resolver enabling for Confluent Cloud."""

    def test_oss_keeps_default_false(self):
        """Test that OSS Kafka Connect keeps use_schema_resolver=False by default."""
        config = KafkaConnectSourceConfig(
            cluster_name="test",
            connect_uri="http://localhost:8083",
        )

        assert config.use_schema_resolver is False
        assert config.schema_resolver_expand_patterns is False
        assert config.schema_resolver_finegrained_lineage is False

    def test_confluent_cloud_auto_enables_via_uri(self):
        """Test that Confluent Cloud auto-enables use_schema_resolver via URI detection."""
        config = KafkaConnectSourceConfig(
            cluster_name="test",
            connect_uri="https://api.confluent.cloud/connect/v1/environments/env-123/clusters/lkc-456",
        )

        # Should auto-enable schema resolver for Confluent Cloud
        assert config.use_schema_resolver is True
        assert config.schema_resolver_expand_patterns is True
        assert config.schema_resolver_finegrained_lineage is True

    def test_confluent_cloud_auto_enables_via_ids(self):
        """Test that Confluent Cloud auto-enables use_schema_resolver via environment/cluster IDs."""
        config = KafkaConnectSourceConfig(
            cluster_name="test",
            confluent_cloud_environment_id="env-123",
            confluent_cloud_cluster_id="lkc-456",
        )

        # Should auto-enable schema resolver for Confluent Cloud
        assert config.use_schema_resolver is True
        assert config.schema_resolver_expand_patterns is True
        assert config.schema_resolver_finegrained_lineage is True

    def test_confluent_cloud_respects_explicit_false(self):
        """Test that explicit use_schema_resolver=false is respected for Confluent Cloud."""
        config = KafkaConnectSourceConfig(
            cluster_name="test",
            connect_uri="https://api.confluent.cloud/connect/v1/environments/env-123/clusters/lkc-456",
            use_schema_resolver=False,
        )

        # Should respect explicit False
        assert config.use_schema_resolver is False
        assert config.schema_resolver_expand_patterns is False
        assert config.schema_resolver_finegrained_lineage is False

    def test_confluent_cloud_respects_explicit_true(self):
        """Test that explicit use_schema_resolver=true is respected for Confluent Cloud."""
        config = KafkaConnectSourceConfig(
            cluster_name="test",
            confluent_cloud_environment_id="env-123",
            confluent_cloud_cluster_id="lkc-456",
            use_schema_resolver=True,
        )

        # Should respect explicit True
        assert config.use_schema_resolver is True
        assert config.schema_resolver_expand_patterns is True
        assert config.schema_resolver_finegrained_lineage is True

    def test_confluent_cloud_auto_enable_with_sub_features_override(self):
        """Test auto-enable with explicit sub-feature overrides."""
        config = KafkaConnectSourceConfig(
            cluster_name="test",
            confluent_cloud_environment_id="env-123",
            confluent_cloud_cluster_id="lkc-456",
            # Don't set use_schema_resolver - let it auto-enable
            schema_resolver_expand_patterns=False,  # Explicit override
            schema_resolver_finegrained_lineage=True,  # Explicit override
        )

        # Should auto-enable use_schema_resolver
        assert config.use_schema_resolver is True
        # But respect explicit sub-feature overrides
        assert config.schema_resolver_expand_patterns is False
        assert config.schema_resolver_finegrained_lineage is True

    def test_oss_with_explicit_true_not_affected(self):
        """Test that OSS with explicit use_schema_resolver=true works correctly."""
        config = KafkaConnectSourceConfig(
            cluster_name="test",
            connect_uri="http://localhost:8083",
            use_schema_resolver=True,
        )

        # Explicit True should work for OSS
        assert config.use_schema_resolver is True
        assert config.schema_resolver_expand_patterns is True
        assert config.schema_resolver_finegrained_lineage is True

    def test_is_confluent_cloud_detection(self):
        """Test is_confluent_cloud() detection method."""
        # OSS by URI
        config_oss = KafkaConnectSourceConfig(
            cluster_name="test",
            connect_uri="http://localhost:8083",
        )
        assert config_oss.is_confluent_cloud() is False

        # Cloud by URI
        config_cloud_uri = KafkaConnectSourceConfig(
            cluster_name="test",
            connect_uri="https://api.confluent.cloud/connect/v1/environments/env-123/clusters/lkc-456",
        )
        assert config_cloud_uri.is_confluent_cloud() is True

        # Cloud by IDs
        config_cloud_ids = KafkaConnectSourceConfig(
            cluster_name="test",
            confluent_cloud_environment_id="env-123",
            confluent_cloud_cluster_id="lkc-456",
        )
        assert config_cloud_ids.is_confluent_cloud() is True

        # Cloud by IDs takes precedence even with non-cloud URI
        config_mixed = KafkaConnectSourceConfig(
            cluster_name="test",
            connect_uri="http://localhost:8083",
            confluent_cloud_environment_id="env-123",
            confluent_cloud_cluster_id="lkc-456",
        )
        assert config_mixed.is_confluent_cloud() is True


class TestSessionAuthSeparation:
    """Verify that Kafka REST API calls are not polluted by Connect session auth.

    Regression test for https://github.com/datahub-project/datahub/issues/16550:
    When separate Connect and Kafka credentials are configured, the session.auth
    set for Connect must not override explicit Kafka Authorization headers.
    """

    def test_session_auth_overrides_explicit_header(self):
        """Demonstrate the underlying requests behavior that causes the bug."""
        session = requests.Session()
        session.auth = ("connect-user", "connect-pass")

        req = requests.Request(
            "GET",
            "https://example.com/kafka/v3/clusters/lkc-1/topics",
            headers={
                "Authorization": "Basic "
                + base64.b64encode(b"kafka-key:kafka-secret").decode()
            },
        )
        prepared = session.prepare_request(req)

        # session.auth overwrites the explicit Authorization header
        expected_kafka_header = (
            "Basic " + base64.b64encode(b"kafka-key:kafka-secret").decode()
        )
        assert prepared.headers["Authorization"] != expected_kafka_header, (
            "If this assertion fails, requests changed behavior and "
            "session.auth no longer overwrites explicit headers — "
            "the original bug may no longer apply."
        )

    def test_separate_session_preserves_explicit_header(self):
        """A session without .auth preserves explicit Authorization headers."""
        kafka_session = requests.Session()
        # No .auth set — this is the fix

        expected_header = (
            "Basic " + base64.b64encode(b"kafka-key:kafka-secret").decode()
        )
        req = requests.Request(
            "GET",
            "https://example.com/kafka/v3/clusters/lkc-1/topics",
            headers={"Authorization": expected_header},
        )
        prepared = kafka_session.prepare_request(req)

        assert prepared.headers["Authorization"] == expected_header

    def test_get_kafka_credentials_returns_dedicated_when_set(self):
        """get_kafka_credentials() prefers kafka_api_key over Connect credentials."""
        config = KafkaConnectSourceConfig(
            cluster_name="test",
            connect_uri="http://localhost:8083",
            username="connect-user",
            password="connect-pass",
            kafka_api_key="kafka-key",
            kafka_api_secret="kafka-secret",
        )

        kafka_user, kafka_pass = config.get_kafka_credentials()
        assert kafka_user == "kafka-key"
        assert kafka_pass == "kafka-secret"

    def test_get_kafka_credentials_falls_back_to_connect(self):
        """get_kafka_credentials() falls back to Connect creds when no Kafka creds."""
        config = KafkaConnectSourceConfig(
            cluster_name="test",
            connect_uri="http://localhost:8083",
            username="connect-user",
            password="connect-pass",
        )

        kafka_user, kafka_pass = config.get_kafka_credentials()
        assert kafka_user == "connect-user"
        assert kafka_pass == "connect-pass"
