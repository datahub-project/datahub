"""Comprehensive tests for transform_plugins module."""

import subprocess
import sys
from typing import Dict, List
from unittest.mock import Mock, patch

import jpype
import pytest

from datahub.ingestion.source.kafka_connect.transform_plugins import (
    ByLogicalTableRouterPlugin,
    ComplexTransformPlugin,
    RegexRouterPlugin,
    ReplaceFieldPlugin,
    TransformConfig,
    TransformPipeline,
    TransformPluginRegistry,
    get_transform_pipeline,
)


class TestTransformConfig:
    """Test TransformConfig dataclass."""

    def test_transform_config_creation(self) -> None:
        """Test creating a TransformConfig."""
        config = TransformConfig(
            name="MyTransform",
            type="org.apache.kafka.connect.transforms.RegexRouter",
            config={"regex": ".*", "replacement": "new-topic"},
        )

        assert config.name == "MyTransform"
        assert config.type == "org.apache.kafka.connect.transforms.RegexRouter"
        assert config.config["regex"] == ".*"


class TestRegexRouterPlugin:
    """Test RegexRouterPlugin implementation."""

    def test_supports_transform_type_apache(self) -> None:
        """Test Apache Kafka RegexRouter is supported."""
        plugin = RegexRouterPlugin()
        assert plugin.supports_transform_type(
            "org.apache.kafka.connect.transforms.RegexRouter"
        )

    def test_supports_transform_type_confluent(self) -> None:
        """Test Confluent Cloud RegexRouter is supported."""
        plugin = RegexRouterPlugin()
        assert plugin.supports_transform_type(
            "io.confluent.connect.cloud.transforms.TopicRegexRouter"
        )

    def test_supports_transform_type_other(self) -> None:
        """Test other transform types are not supported."""
        plugin = RegexRouterPlugin()
        assert not plugin.supports_transform_type(
            "org.apache.kafka.connect.transforms.InsertField"
        )

    def test_should_apply_automatically(self) -> None:
        """Test RegexRouter should be applied automatically."""
        assert RegexRouterPlugin.should_apply_automatically()

    def test_apply_forward_simple_pattern(self) -> None:
        """Test applying a simple regex pattern."""
        plugin = RegexRouterPlugin()
        config = TransformConfig(
            name="Router",
            type="org.apache.kafka.connect.transforms.RegexRouter",
            config={"regex": "user-(.*)", "replacement": "customer_$1"},
        )

        result = plugin.apply_forward(["user-events", "user-data"], config)

        assert result == ["customer_events", "customer_data"]

    def test_apply_forward_wildcard_pattern(self) -> None:
        """Test applying a wildcard regex pattern."""
        plugin = RegexRouterPlugin()
        config = TransformConfig(
            name="Router",
            type="org.apache.kafka.connect.transforms.RegexRouter",
            config={"regex": ".*", "replacement": "fixed_name"},
        )

        result = plugin.apply_forward(["any-topic"], config)

        assert result == ["fixed_name"]

    def test_apply_forward_empty_replacement(self) -> None:
        """Test applying regex with empty replacement."""
        plugin = RegexRouterPlugin()
        config = TransformConfig(
            name="Router",
            type="org.apache.kafka.connect.transforms.RegexRouter",
            config={"regex": "prefix-(.*)", "replacement": ""},
        )

        result = plugin.apply_forward(["prefix-suffix"], config)

        assert result == [""]

    def test_apply_forward_missing_regex(self) -> None:
        """Test handling missing regex pattern."""
        plugin = RegexRouterPlugin()
        config = TransformConfig(
            name="Router",
            type="org.apache.kafka.connect.transforms.RegexRouter",
            config={"replacement": "new-topic"},
        )

        result = plugin.apply_forward(["test-topic"], config)

        # Should return unchanged
        assert result == ["test-topic"]

    def test_apply_forward_missing_replacement(self) -> None:
        """Test handling missing replacement pattern."""
        plugin = RegexRouterPlugin()
        config = TransformConfig(
            name="Router",
            type="org.apache.kafka.connect.transforms.RegexRouter",
            config={"regex": ".*"},
        )

        result = plugin.apply_forward(["test-topic"], config)

        # With missing replacement, Java's replaceFirst uses empty string
        assert result == [""]

    def test_apply_forward_invalid_regex(self) -> None:
        """Test handling invalid regex pattern."""
        plugin = RegexRouterPlugin()
        config = TransformConfig(
            name="Router",
            type="org.apache.kafka.connect.transforms.RegexRouter",
            config={"regex": "[invalid(", "replacement": "new-topic"},
        )

        # Should raise a Java PatternSyntaxException (wrapped by JPype)
        with pytest.raises(jpype.JException):
            plugin.apply_forward(["test-topic"], config)

    def test_apply_forward_no_match(self) -> None:
        """Test pattern that doesn't match."""
        plugin = RegexRouterPlugin()
        config = TransformConfig(
            name="Router",
            type="org.apache.kafka.connect.transforms.RegexRouter",
            config={"regex": "user-(.*)", "replacement": "customer_$1"},
        )

        # Topic doesn't match pattern
        result = plugin.apply_forward(["order-events"], config)

        # Should return unchanged (replaceFirst doesn't modify if no match)
        assert result == ["order-events"]

    def test_apply_forward_partial_match(self) -> None:
        """Test that a regex matching only part of the topic leaves it unchanged."""
        plugin = RegexRouterPlugin()
        config = TransformConfig(
            name="Router",
            type="org.apache.kafka.connect.transforms.RegexRouter",
            config={"regex": "orders", "replacement": "sales_orders"},
        )

        result = plugin.apply_forward(["orders", "orders_archive"], config)

        assert result == ["sales_orders", "orders_archive"]

    def test_apply_reverse(self) -> None:
        """Test reverse transformation (limited support)."""
        plugin = RegexRouterPlugin()
        config = TransformConfig(
            name="Router",
            type="org.apache.kafka.connect.transforms.RegexRouter",
            config={"regex": "user-(.*)", "replacement": "customer_$1"},
        )

        # Reverse is not fully implemented, should return topics unchanged
        result = plugin.apply_reverse(["customer_events"], config)

        assert result == ["customer_events"]

    @patch(
        "datahub.ingestion.source.kafka_connect.transform_plugins.load_java_pattern_class",
        lambda: None,
    )
    def test_apply_forward_jpype_not_available(self) -> None:
        """Test error when JPype is not available."""
        plugin = RegexRouterPlugin()
        config = TransformConfig(
            name="Router",
            type="org.apache.kafka.connect.transforms.RegexRouter",
            config={"regex": ".*", "replacement": "new-topic"},
        )

        with pytest.raises(ValueError, match="RegexRouter transform requires JPype"):
            plugin.apply_forward(["test-topic"], config)


class TestByLogicalTableRouterPlugin:
    TYPE = "io.debezium.transforms.ByLogicalTableRouter"

    def _route(self, topics: List[str], regex: str, replacement: str) -> List[str]:
        config = TransformConfig(
            name="Reroute",
            type=self.TYPE,
            config={"topic.regex": regex, "topic.replacement": replacement},
        )
        return ByLogicalTableRouterPlugin().apply_forward(topics, config)

    def test_registered_and_applied_automatically(self) -> None:
        registry = TransformPluginRegistry()
        assert isinstance(registry.get_plugin(self.TYPE), ByLogicalTableRouterPlugin)
        assert registry.should_apply_automatically(self.TYPE)

    def test_merges_shard_tables_into_logical_topic(self) -> None:
        result = self._route(
            ["shard1.inventory.orders", "shard2.inventory.orders"],
            "(shard\\d)\\.(.*)\\.(.*)",
            "cdc-$3",
        )
        assert result == ["cdc-orders", "cdc-orders"]

    def test_requires_full_match(self) -> None:
        # A partial match leaves the topic as is, unlike a substring replace.
        assert self._route(["shard1.inventory.orders"], "inventory", "x") == [
            "shard1.inventory.orders"
        ]

    def test_empty_result_keeps_original_topic(self) -> None:
        assert self._route(["shard1.inventory.orders"], ".*", "") == [
            "shard1.inventory.orders"
        ]

    def test_noop_reroute_then_regex_router(self) -> None:
        # Used to keep per-table schema names while RegexRouter renames the topic.
        config = {
            "transforms": "Reroute,Rename",
            "transforms.Reroute.type": self.TYPE,
            "transforms.Reroute.topic.regex": "shard1\\.inventory\\.(.*)",
            "transforms.Reroute.topic.replacement": "shard1.inventory.$1",
            "transforms.Rename.type": "org.apache.kafka.connect.transforms.RegexRouter",
            "transforms.Rename.regex": "shard1\\.inventory\\.(.*)",
            "transforms.Rename.replacement": "shard1.changes",
        }

        result = TransformPipeline().apply_forward(["shard1.inventory.orders"], config)

        assert result.topics == ["shard1.changes"]
        assert result.warnings == []


class TestComplexTransformPlugin:
    """Test ComplexTransformPlugin implementation."""

    def test_supports_event_router(self) -> None:
        """Test Debezium EventRouter is supported."""
        plugin = ComplexTransformPlugin()
        assert plugin.supports_transform_type(
            "io.debezium.transforms.outbox.EventRouter"
        )

    def test_supports_extract_field(self) -> None:
        """Test ExtractField is supported."""
        plugin = ComplexTransformPlugin()
        assert plugin.supports_transform_type(
            "io.confluent.connect.transforms.ExtractField"
        )

    def test_supports_timestamp_converter(self) -> None:
        """Test TimestampConverter is supported."""
        plugin = ComplexTransformPlugin()
        assert plugin.supports_transform_type(
            "org.apache.kafka.connect.transforms.TimestampConverter"
        )

    def test_supports_transform_type_other(self) -> None:
        """Test other transform types are not supported."""
        plugin = ComplexTransformPlugin()
        assert not plugin.supports_transform_type(
            "org.apache.kafka.connect.transforms.RegexRouter"
        )

    def test_should_apply_automatically(self) -> None:
        """Test complex transforms should NOT be applied automatically."""
        assert not ComplexTransformPlugin.should_apply_automatically()

    def test_apply_forward_returns_unchanged(self) -> None:
        """Test complex transforms return topics unchanged."""
        plugin = ComplexTransformPlugin()
        config = TransformConfig(
            name="Outbox",
            type="io.debezium.transforms.outbox.EventRouter",
            config={},
        )

        result = plugin.apply_forward(["test-topic"], config)

        # Should return unchanged with warning
        assert result == ["test-topic"]


class TestReplaceFieldPlugin:
    """Test ReplaceFieldPlugin implementation."""

    def test_supports_replace_field_value(self) -> None:
        """Test ReplaceField$Value is supported."""
        plugin = ReplaceFieldPlugin()
        assert plugin.supports_transform_type(
            "org.apache.kafka.connect.transforms.ReplaceField$Value"
        )

    def test_supports_replace_field_key(self) -> None:
        """Test ReplaceField$Key is supported."""
        plugin = ReplaceFieldPlugin()
        assert plugin.supports_transform_type(
            "org.apache.kafka.connect.transforms.ReplaceField$Key"
        )

    def test_supports_transform_type_other(self) -> None:
        """Test other transform types are not supported."""
        plugin = ReplaceFieldPlugin()
        assert not plugin.supports_transform_type(
            "org.apache.kafka.connect.transforms.RegexRouter"
        )

    def test_should_apply_automatically(self) -> None:
        """Test ReplaceField should be applied automatically (no-op for topics)."""
        assert ReplaceFieldPlugin.should_apply_automatically()

    def test_apply_forward_returns_unchanged(self) -> None:
        """Test ReplaceField doesn't affect topic names."""
        plugin = ReplaceFieldPlugin()
        config = TransformConfig(
            name="ReplaceField",
            type="org.apache.kafka.connect.transforms.ReplaceField$Value",
            config={"include": "field1,field2"},
        )

        result = plugin.apply_forward(["test-topic"], config)

        # Topic names unchanged - ReplaceField only affects field names
        assert result == ["test-topic"]

    def test_apply_reverse_returns_unchanged(self) -> None:
        """Test ReplaceField reverse doesn't affect topic names."""
        plugin = ReplaceFieldPlugin()
        config = TransformConfig(
            name="ReplaceField",
            type="org.apache.kafka.connect.transforms.ReplaceField$Value",
            config={},
        )

        result = plugin.apply_reverse(["test-topic"], config)

        assert result == ["test-topic"]


class TestTransformPluginRegistry:
    """Test TransformPluginRegistry implementation."""

    def test_default_plugins_registered(self) -> None:
        """Test default plugins are registered."""
        registry = TransformPluginRegistry()

        # Check RegexRouter plugin
        plugin = registry.get_plugin("org.apache.kafka.connect.transforms.RegexRouter")
        assert plugin is not None
        assert isinstance(plugin, RegexRouterPlugin)

        # Check ComplexTransform plugin
        plugin = registry.get_plugin("io.debezium.transforms.outbox.EventRouter")
        assert plugin is not None
        assert isinstance(plugin, ComplexTransformPlugin)

        # Check ReplaceField plugin
        plugin = registry.get_plugin(
            "org.apache.kafka.connect.transforms.ReplaceField$Value"
        )
        assert plugin is not None
        assert isinstance(plugin, ReplaceFieldPlugin)

    def test_get_plugin_unknown_type(self) -> None:
        """Test getting plugin for unknown transform type."""
        registry = TransformPluginRegistry()

        plugin = registry.get_plugin("com.example.UnknownTransform")

        assert plugin is None

    def test_should_apply_automatically_regex_router(self) -> None:
        """Test should_apply_automatically for RegexRouter."""
        registry = TransformPluginRegistry()

        should_apply = registry.should_apply_automatically(
            "org.apache.kafka.connect.transforms.RegexRouter"
        )

        assert should_apply is True

    def test_should_apply_automatically_complex_transform(self) -> None:
        """Test should_apply_automatically for complex transforms."""
        registry = TransformPluginRegistry()

        should_apply = registry.should_apply_automatically(
            "io.debezium.transforms.outbox.EventRouter"
        )

        assert should_apply is False

    def test_should_apply_automatically_unknown_type(self) -> None:
        """Test should_apply_automatically for unknown types."""
        registry = TransformPluginRegistry()

        should_apply = registry.should_apply_automatically(
            "com.example.UnknownTransform"
        )

        # Unknown transforms should not be applied automatically
        assert should_apply is False

    def test_register_custom_plugin(self) -> None:
        """Test registering a custom plugin."""
        registry = TransformPluginRegistry()

        # Create a mock plugin
        custom_plugin = Mock()
        custom_plugin.supports_transform_type.return_value = True

        registry.register(custom_plugin)

        # Custom plugin should be found
        plugin = registry.get_plugin("custom.type")
        assert plugin == custom_plugin


class TestTransformPipeline:
    """Test TransformPipeline implementation."""

    def test_parse_transforms_no_transforms(self) -> None:
        """Test parsing when no transforms are configured."""
        pipeline = TransformPipeline()
        config: Dict[str, str] = {}

        transforms = pipeline.parse_transforms(config)

        assert transforms == []

    def test_parse_transforms_empty_string(self) -> None:
        """Test parsing with empty transforms parameter."""
        pipeline = TransformPipeline()
        config = {"transforms": ""}

        transforms = pipeline.parse_transforms(config)

        assert transforms == []

    def test_parse_transforms_single_transform(self) -> None:
        """Test parsing a single transform."""
        pipeline = TransformPipeline()
        config = {
            "transforms": "Router",
            "transforms.Router.type": "org.apache.kafka.connect.transforms.RegexRouter",
            "transforms.Router.regex": ".*",
            "transforms.Router.replacement": "new-topic",
        }

        transforms = pipeline.parse_transforms(config)

        assert len(transforms) == 1
        assert transforms[0].name == "Router"
        assert transforms[0].type == "org.apache.kafka.connect.transforms.RegexRouter"
        assert transforms[0].config["regex"] == ".*"
        assert transforms[0].config["replacement"] == "new-topic"

    def test_parse_transforms_multiple_transforms(self) -> None:
        """Test parsing multiple transforms."""
        pipeline = TransformPipeline()
        config = {
            "transforms": "First,Second",
            "transforms.First.type": "org.apache.kafka.connect.transforms.RegexRouter",
            "transforms.First.regex": "pattern1",
            "transforms.Second.type": "org.apache.kafka.connect.transforms.InsertField",
            "transforms.Second.field": "timestamp",
        }

        transforms = pipeline.parse_transforms(config)

        assert len(transforms) == 2
        assert transforms[0].name == "First"
        assert transforms[1].name == "Second"

    def test_parse_transforms_whitespace_handling(self) -> None:
        """Test parsing with whitespace in transform list."""
        pipeline = TransformPipeline()
        config = {
            "transforms": " First , Second ",
            "transforms.First.type": "org.apache.kafka.connect.transforms.RegexRouter",
            "transforms.Second.type": "org.apache.kafka.connect.transforms.InsertField",
        }

        transforms = pipeline.parse_transforms(config)

        assert len(transforms) == 2

    def test_parse_transforms_without_type(self) -> None:
        """Test parsing transform without type field."""
        pipeline = TransformPipeline()
        config = {
            "transforms": "NoType",
            "transforms.NoType.field": "value",
        }

        transforms = pipeline.parse_transforms(config)

        # Transform without type should be skipped
        assert transforms == []

    def test_apply_forward_no_transforms(self) -> None:
        """Test applying transforms when none are configured."""
        pipeline = TransformPipeline()
        config: Dict[str, str] = {}

        result = pipeline.apply_forward(["test-topic"], config)

        assert result.topics == ["test-topic"]
        assert result.successful is True
        assert result.fallback_used is False
        assert result.warnings == []

    def test_apply_forward_single_regex_router(self) -> None:
        """Test applying a single RegexRouter transform."""
        pipeline = TransformPipeline()
        config = {
            "transforms": "Router",
            "transforms.Router.type": "org.apache.kafka.connect.transforms.RegexRouter",
            "transforms.Router.regex": "user-(.*)",
            "transforms.Router.replacement": "customer_$1",
        }

        result = pipeline.apply_forward(["user-events"], config)

        assert result.topics == ["customer_events"]
        assert result.successful is True
        assert result.fallback_used is False

    def test_apply_forward_multiple_transforms(self) -> None:
        """Test applying multiple transforms in sequence."""
        pipeline = TransformPipeline()
        config = {
            "transforms": "First,Second",
            "transforms.First.type": "org.apache.kafka.connect.transforms.RegexRouter",
            "transforms.First.regex": "user-(.*)",
            "transforms.First.replacement": "customer_$1",
            "transforms.Second.type": "org.apache.kafka.connect.transforms.RegexRouter",
            "transforms.Second.regex": "customer_(.*)",
            "transforms.Second.replacement": "final_$1",
        }

        result = pipeline.apply_forward(["user-events"], config)

        assert result.topics == ["final_events"]
        assert result.successful is True

    def test_apply_forward_unknown_transform(self) -> None:
        """Test applying unknown transform type."""
        pipeline = TransformPipeline()
        config = {
            "transforms": "Unknown",
            "transforms.Unknown.type": "com.example.UnknownTransform",
        }

        result = pipeline.apply_forward(["test-topic"], config)

        assert result.topics == ["test-topic"]
        assert len(result.warnings) > 0
        assert "Unknown transform type" in result.warnings[0]

    def test_apply_forward_complex_transform(self) -> None:
        """Test applying complex transform that requires explicit config."""
        pipeline = TransformPipeline()
        config = {
            "transforms": "Outbox",
            "transforms.Outbox.type": "io.debezium.transforms.outbox.EventRouter",
        }

        result = pipeline.apply_forward(["test-topic"], config)

        assert result.topics == ["test-topic"]
        assert result.fallback_used is True
        assert len(result.warnings) > 0
        assert "Complex transforms detected" in result.warnings[0]

    def test_apply_forward_mixed_transforms(self) -> None:
        """Test applying mix of predictable and complex transforms."""
        pipeline = TransformPipeline()
        config = {
            "transforms": "Router,Outbox",
            "transforms.Router.type": "org.apache.kafka.connect.transforms.RegexRouter",
            "transforms.Router.regex": "user-(.*)",
            "transforms.Router.replacement": "customer_$1",
            "transforms.Outbox.type": "io.debezium.transforms.outbox.EventRouter",
        }

        result = pipeline.apply_forward(["user-events"], config)

        # RegexRouter should be applied, Outbox skipped
        assert result.topics == ["customer_events"]
        assert result.fallback_used is True
        assert len(result.warnings) > 0

    def test_apply_forward_replace_field_transform(self) -> None:
        """Test applying ReplaceField transform (no-op for topics)."""
        pipeline = TransformPipeline()
        config = {
            "transforms": "ReplaceField",
            "transforms.ReplaceField.type": "org.apache.kafka.connect.transforms.ReplaceField$Value",
            "transforms.ReplaceField.include": "field1,field2",
        }

        result = pipeline.apply_forward(["test-topic"], config)

        # Topic unchanged - ReplaceField only affects fields
        assert result.topics == ["test-topic"]
        assert result.successful is True
        assert result.fallback_used is False

    def test_apply_forward_transform_failure(self) -> None:
        """Test handling transform execution failure."""
        pipeline = TransformPipeline()
        config = {
            "transforms": "BadRouter",
            "transforms.BadRouter.type": "org.apache.kafka.connect.transforms.RegexRouter",
            "transforms.BadRouter.regex": "[invalid(",
            "transforms.BadRouter.replacement": "new-topic",
        }

        result = pipeline.apply_forward(["test-topic"], config)

        # Should capture the error in warnings
        assert result.topics == ["test-topic"]
        assert len(result.warnings) > 0
        assert "failed" in result.warnings[0]

    def test_has_complex_transforms_none(self) -> None:
        """Test has_complex_transforms with no transforms."""
        pipeline = TransformPipeline()
        config: Dict[str, str] = {}

        assert pipeline.has_complex_transforms(config) is False

    def test_has_complex_transforms_only_simple(self) -> None:
        """Test has_complex_transforms with only simple transforms."""
        pipeline = TransformPipeline()
        config = {
            "transforms": "Router",
            "transforms.Router.type": "org.apache.kafka.connect.transforms.RegexRouter",
        }

        assert pipeline.has_complex_transforms(config) is False

    def test_has_complex_transforms_with_complex(self) -> None:
        """Test has_complex_transforms with complex transforms."""
        pipeline = TransformPipeline()
        config = {
            "transforms": "Outbox",
            "transforms.Outbox.type": "io.debezium.transforms.outbox.EventRouter",
        }

        assert pipeline.has_complex_transforms(config) is True

    def test_has_complex_transforms_mixed(self) -> None:
        """Test has_complex_transforms with mixed transforms."""
        pipeline = TransformPipeline()
        config = {
            "transforms": "Router,Outbox",
            "transforms.Router.type": "org.apache.kafka.connect.transforms.RegexRouter",
            "transforms.Outbox.type": "io.debezium.transforms.outbox.EventRouter",
        }

        assert pipeline.has_complex_transforms(config) is True


class TestGetTransformPipeline:
    """Test get_transform_pipeline() caching."""

    def test_returns_transform_pipeline(self) -> None:
        """Test function returns TransformPipeline instance."""
        pipeline = get_transform_pipeline()

        assert isinstance(pipeline, TransformPipeline)

    def test_returns_cached_instance(self) -> None:
        """Test function returns same cached instance."""
        pipeline1 = get_transform_pipeline()
        pipeline2 = get_transform_pipeline()

        # Should be the same instance (cached)
        assert pipeline1 is pipeline2


def test_import_does_not_start_jvm() -> None:
    # A JVM left running by a bare import outlives the interpreter and can abort
    # the process at exit from a JPype GC callback, so the JVM must only start
    # when a Java regex is first needed. A fresh interpreter is required: the
    # session fixture in conftest.py has already started a JVM in this one.
    probe = (
        "import jpype\n"
        "import datahub.ingestion.source.kafka_connect.transform_plugins\n"
        "print(jpype.isJVMStarted())\n"
    )
    result = subprocess.run(
        [sys.executable, "-c", probe], capture_output=True, text=True, check=True
    )
    assert result.stdout.strip().splitlines()[-1] == "False"


def test_import_leaves_protobuf_packages_importable() -> None:
    # jpype.imports claims top-level packages such as `com` and `org` for Java.
    # Without a running JVM it fails every such import, so registering it at
    # import time broke protobuf schemas whose package starts with `com.`: the
    # generated `com/..._pb2` modules could not be imported and their fields were
    # dropped. A fresh interpreter is required: the session fixture in
    # conftest.py has already started a JVM in this one.
    probe = (
        "import datahub.ingestion.source.kafka_connect.kafka_connect\n"
        "from datahub.ingestion.extractor.protobuf_util import (\n"
        "    ProtobufSchema, protobuf_schema_to_mce_fields)\n"
        "main = ProtobufSchema('main.proto', 'syntax = \"proto3\";\\n'\n"
        "    'import \"com/acme/dep.proto\";\\n'\n"
        "    'message Main { com.acme.Dep dep = 1; }\\n')\n"
        "dep = ProtobufSchema('com/acme/dep.proto', 'syntax = \"proto3\";\\n'\n"
        "    'package com.acme;\\n'\n"
        "    'message Dep { string id = 1; }\\n')\n"
        "print(len(protobuf_schema_to_mce_fields(main, [dep])))\n"
    )
    result = subprocess.run(
        [sys.executable, "-c", probe], capture_output=True, text=True, check=True
    )
    assert result.stdout.strip().splitlines()[-1] == "2"


def test_protobuf_packages_stay_importable_once_the_jvm_runs() -> None:
    # The counterpart of the test above, and the state a running source leaves the
    # process in: the JVM is up and Java regexes work, while protobuf modules under
    # `com/` still import normally.
    probe = (
        "from datahub.ingestion.source.kafka_connect.kafka_connect import (\n"
        "    start_jvm_for_java_regex)\n"
        "from datahub.ingestion.source.kafka_connect.pattern_matchers import (\n"
        "    JavaRegexMatcher)\n"
        "from datahub.ingestion.extractor.protobuf_util import (\n"
        "    ProtobufSchema, protobuf_schema_to_mce_fields)\n"
        "start_jvm_for_java_regex()\n"
        "print(JavaRegexMatcher().matches('user-(.*)', 'user-1'))\n"
        "main = ProtobufSchema('main.proto', 'syntax = \"proto3\";\\n'\n"
        "    'import \"com/acme/dep.proto\";\\n'\n"
        "    'message Main { com.acme.Dep dep = 1; }\\n')\n"
        "dep = ProtobufSchema('com/acme/dep.proto', 'syntax = \"proto3\";\\n'\n"
        "    'package com.acme;\\n'\n"
        "    'message Dep { string id = 1; }\\n')\n"
        "print(len(protobuf_schema_to_mce_fields(main, [dep])))\n"
    )
    result = subprocess.run(
        [sys.executable, "-c", probe], capture_output=True, text=True, check=True
    )
    assert result.stdout.strip().splitlines()[-2:] == ["True", "2"]


def test_java_regex_paths_install_no_global_import_hook() -> None:
    # jpype.imports claims top-level packages such as `com` and `org` for the whole
    # process, which once broke protobuf schemas. The source only needs
    # java.util.regex.Pattern, so none of its Java-regex paths may install it.
    probe = (
        "import sys\n"
        "from datahub.ingestion.source.kafka_connect.kafka_connect import (\n"
        "    start_jvm_for_java_regex)\n"
        "from datahub.ingestion.source.kafka_connect.pattern_matchers import (\n"
        "    JavaRegexMatcher)\n"
        "from datahub.ingestion.source.kafka_connect.transform_plugins import (\n"
        "    RegexRouterPlugin, TransformConfig)\n"
        "start_jvm_for_java_regex()\n"
        "matcher = JavaRegexMatcher()\n"
        "print(matcher.matches('db\\\\.orders_.*', 'db.orders_2024'))\n"
        "print(matcher.filter_matches(['a.*'], ['abc', 'xyz']))\n"
        "config = TransformConfig(name='Router',\n"
        "    type='org.apache.kafka.connect.transforms.RegexRouter',\n"
        "    config={'regex': 'user-(.*)', 'replacement': 'customer_$1'})\n"
        "print(RegexRouterPlugin().apply_forward(['user-events'], config))\n"
        "print('jpype.imports' in sys.modules)\n"
    )
    result = subprocess.run(
        [sys.executable, "-c", probe], capture_output=True, text=True, check=True
    )
    assert result.stdout.strip().splitlines()[-4:] == [
        "True",
        "['abc']",
        "['customer_events']",
        "False",
    ]


def test_first_regex_transform_starts_the_jvm() -> None:
    # The counterpart of the test above: in a fresh interpreter, with no JVM yet,
    # the first RegexRouter evaluation must start one and route correctly.
    probe = (
        "import jpype\n"
        "from datahub.ingestion.source.kafka_connect.transform_plugins import (\n"
        "    RegexRouterPlugin, TransformConfig)\n"
        "assert not jpype.isJVMStarted()\n"
        "config = TransformConfig(name='Router',\n"
        "    type='org.apache.kafka.connect.transforms.RegexRouter',\n"
        "    config={'regex': 'user-(.*)', 'replacement': 'customer_$1'})\n"
        "print(RegexRouterPlugin().apply_forward(['user-events'], config))\n"
        "print(jpype.isJVMStarted())\n"
    )
    result = subprocess.run(
        [sys.executable, "-c", probe], capture_output=True, text=True, check=True
    )
    assert result.stdout.strip().splitlines()[-2:] == ["['customer_events']", "True"]
