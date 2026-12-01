"""
Transform plugin architecture for Kafka Connect.

This module provides a clean, extensible plugin system for handling transform pipelines
without the complexity and duplication of the previous approach.

Key principles:
1. Explicit configuration over prediction
2. Fail-fast for complex scenarios
3. Single implementation with clear interfaces
4. Plugin registration for extensibility
"""

import logging
from abc import ABC, abstractmethod
from dataclasses import dataclass
from functools import lru_cache
from typing import Any, Dict, List, Optional

from datahub.ingestion.source.kafka_connect.config_constants import (
    ConnectorConfigKeys,
    parse_comma_separated_list,
)
from datahub.utilities.java_runtime import prepare_jvm_settings

logger = logging.getLogger(__name__)


@lru_cache(maxsize=1)
def _java_pattern_class() -> Optional[Any]:
    """Return java.util.regex.Pattern (a dynamic JPype proxy, hence Any), starting
    the JVM on first use, or None when no JVM can be started."""
    try:
        import jpype

        if not jpype.isJVMStarted():
            try:
                jpype.startJVM(*prepare_jvm_settings())
            except OSError:
                # Another thread started the JVM after the check above ("JVM is
                # already started"): carry on. Re-raise anything else.
                if not jpype.isJVMStarted():
                    raise
        # Enables `from java... import`. Imported only after the JVM starts: without
        # one, jpype.imports fails every import under `com`, `org` and other Java
        # top-level packages, including protobuf-generated modules.
        import jpype.imports
        from java.util.regex import Pattern

        return Pattern
    except (
        ImportError,
        # A JVM that was shut down cannot be restarted.
        OSError,
        RuntimeError,
        # startJVM raises jpype's JVMNotFoundException/JVMNotSupportedException when
        # no usable JVM exists; both subclass ValueError. They cannot be named here:
        # when the `import jpype` above is what failed, evaluating this tuple would
        # raise NameError on `jpype` instead of degrading gracefully.
        ValueError,
    ) as e:
        logger.warning(
            f"Java regex not available: {e}. RegexRouter transforms will be skipped."
        )
        return None


@dataclass
class TransformConfig:
    """Configuration for a single transform."""

    name: str
    type: str
    config: Dict[str, str]


@dataclass
class TransformResult:
    """Result of applying transforms."""

    topics: List[str]
    successful: bool
    fallback_used: bool
    warnings: List[str]


class TransformPlugin(ABC):
    """Base class for transform plugins."""

    @classmethod
    @abstractmethod
    def supports_transform_type(cls, transform_type: str) -> bool:
        """Check if this plugin supports the given transform type."""
        pass

    @abstractmethod
    def apply_forward(self, topics: List[str], config: TransformConfig) -> List[str]:
        """Apply transform in forward direction (source -> target)."""
        pass

    def apply_reverse(self, topics: List[str], config: TransformConfig) -> List[str]:
        """
        Apply transform in reverse direction (target -> source).
        Default implementation returns original topics (no reverse mapping).
        """
        return topics

    @classmethod
    @abstractmethod
    def should_apply_automatically(cls) -> bool:
        """Return True if this transform can be safely applied automatically."""
        pass


class RegexRouterPlugin(TransformPlugin):
    """Plugin for RegexRouter transforms."""

    SUPPORTED_TYPES = {
        "org.apache.kafka.connect.transforms.RegexRouter",
        "io.confluent.connect.cloud.transforms.TopicRegexRouter",
    }

    @classmethod
    def supports_transform_type(cls, transform_type: str) -> bool:
        return transform_type in cls.SUPPORTED_TYPES

    def apply_forward(self, topics: List[str], config: TransformConfig) -> List[str]:
        """Apply RegexRouter transform forward."""
        java_pattern = _java_pattern_class()
        if java_pattern is None:
            raise ValueError(
                "RegexRouter transform requires JPype and JVM. "
                "Install with: pip install 'acryl-datahub[kafka-connect]'"
            )

        regex_pattern = config.config.get("regex", "")
        replacement = config.config.get("replacement", "")

        if not regex_pattern or replacement is None:
            logger.warning(
                f"RegexRouter {config.name} missing regex or replacement pattern"
            )
            return topics

        logger.info(
            f"Applying RegexRouter transform '{config.name}': "
            f"regex='{regex_pattern}', replacement='{replacement}', topics={topics}"
        )

        transformed_topics = []
        for topic in topics:
            try:
                pattern = java_pattern.compile(regex_pattern)
                matcher = pattern.matcher(topic)
                transformed_topic = str(matcher.replaceFirst(replacement))

                if transformed_topic != topic:
                    logger.info(
                        f"RegexRouter {config.name} transformed: '{topic}' -> '{transformed_topic}'"
                    )
                else:
                    logger.info(
                        f"RegexRouter {config.name} no change: '{topic}' (pattern did not match or replacement resulted in same value)"
                    )
                transformed_topics.append(transformed_topic)
            except Exception as e:
                logger.warning(
                    f"RegexRouter {config.name} pattern error for topic '{topic}': {e}"
                )
                raise

        return transformed_topics

    def apply_reverse(self, topics: List[str], config: TransformConfig) -> List[str]:
        """Apply RegexRouter in reverse (limited support)."""
        # Simple reverse for basic pattern replacements
        regex_pattern = config.config.get("regex", "")
        replacement = config.config.get("replacement", "")

        if not regex_pattern or not replacement:
            return topics

        # Try simple reverse mapping for common patterns
        try:
            # Very basic reverse - only works for simple substitutions
            reverse_topics = []
            for topic in topics:
                # This is a simplified reverse - real reverse regex is complex
                # For production use, explicit configuration should be preferred
                reverse_topics.append(topic)
            return reverse_topics
        except Exception as e:
            logger.debug(f"RegexRouter reverse failed: {e}")
            return topics

    @classmethod
    def should_apply_automatically(cls) -> bool:
        return True  # RegexRouter transforms are predictable and safe to apply


class ByLogicalTableRouterPlugin(TransformPlugin):
    """
    Plugin for Debezium's ByLogicalTableRouter, which routes topics using
    topic.regex/topic.replacement. Its key.field.* options only rewrite the
    record key, so they don't affect topic lineage.
    """

    SUPPORTED_TYPES = {"io.debezium.transforms.ByLogicalTableRouter"}

    @classmethod
    def supports_transform_type(cls, transform_type: str) -> bool:
        return transform_type in cls.SUPPORTED_TYPES

    def apply_forward(self, topics: List[str], config: TransformConfig) -> List[str]:
        java_pattern = _java_pattern_class()
        if java_pattern is None:
            raise ValueError(
                "ByLogicalTableRouter transform requires JPype and JVM. "
                "Install with: pip install 'acryl-datahub[kafka-connect]'"
            )

        regex_pattern = config.config.get("topic.regex", "")
        replacement = config.config.get("topic.replacement")

        if not regex_pattern or replacement is None:
            logger.warning(
                f"ByLogicalTableRouter {config.name} missing topic.regex or topic.replacement"
            )
            return topics

        pattern = java_pattern.compile(regex_pattern)
        transformed_topics = []
        for topic in topics:
            # Mirrors Debezium: the regex must match the whole topic, and an empty
            # result keeps the original topic.
            matcher = pattern.matcher(topic)
            new_topic = (
                str(matcher.replaceFirst(replacement)) if matcher.matches() else ""
            )
            transformed_topics.append(new_topic or topic)

        return transformed_topics

    @classmethod
    def should_apply_automatically(cls) -> bool:
        return True


class ComplexTransformPlugin(TransformPlugin):
    """Plugin for complex transforms that require explicit configuration."""

    COMPLEX_TYPES = {
        "io.debezium.transforms.outbox.EventRouter",
        "io.confluent.connect.transforms.ExtractField",
        "org.apache.kafka.connect.transforms.TimestampConverter",
    }

    @classmethod
    def supports_transform_type(cls, transform_type: str) -> bool:
        return transform_type in cls.COMPLEX_TYPES

    def apply_forward(self, topics: List[str], config: TransformConfig) -> List[str]:
        """Complex transforms always require explicit configuration."""
        logger.warning(
            f"Transform '{config.name}' of type '{config.type}' is complex and requires "
            f"explicit configuration. Use 'generic_connectors' config for accurate mappings."
        )
        return topics  # Return unchanged - requires explicit configuration

    @classmethod
    def should_apply_automatically(cls) -> bool:
        return False  # Complex transforms require explicit user configuration


class ReplaceFieldPlugin(TransformPlugin):
    """
    Plugin for ReplaceField transforms.

    ReplaceField transforms only affect message field names (include/exclude/rename),
    not topic names, so they're a no-op for topic transformation but need to be
    registered as known transforms to avoid warnings.
    """

    SUPPORTED_TYPES = {
        "org.apache.kafka.connect.transforms.ReplaceField$Value",
        "org.apache.kafka.connect.transforms.ReplaceField$Key",
    }

    @classmethod
    def supports_transform_type(cls, transform_type: str) -> bool:
        return transform_type in cls.SUPPORTED_TYPES

    def apply_forward(self, topics: List[str], config: TransformConfig) -> List[str]:
        """ReplaceField doesn't affect topic names, only field names within messages."""
        return topics

    def apply_reverse(self, topics: List[str], config: TransformConfig) -> List[str]:
        """ReplaceField doesn't affect topic names, only field names within messages."""
        return topics

    @classmethod
    def should_apply_automatically(cls) -> bool:
        return True  # Safe to apply automatically - it's a no-op for topic names


class TransformPluginRegistry:
    """Registry for transform plugins."""

    def __init__(self):
        self._plugins: List[TransformPlugin] = []
        self._register_default_plugins()

    def _register_default_plugins(self):
        """Register default transform plugins."""
        self.register(RegexRouterPlugin())
        self.register(ByLogicalTableRouterPlugin())
        self.register(ComplexTransformPlugin())
        self.register(ReplaceFieldPlugin())

    def register(self, plugin: TransformPlugin) -> None:
        """Register a transform plugin."""
        self._plugins.append(plugin)

    def get_plugin(self, transform_type: str) -> Optional[TransformPlugin]:
        """Get plugin that supports the given transform type."""
        for plugin in self._plugins:
            if plugin.supports_transform_type(transform_type):
                return plugin
        return None

    def should_apply_automatically(self, transform_type: str) -> bool:
        """Check if a transform type should be applied automatically."""
        plugin = self.get_plugin(transform_type)
        if plugin:
            return plugin.should_apply_automatically()
        return False  # Unknown transforms should not be applied automatically


class TransformPipeline:
    """
    Unified transform pipeline that replaces the duplicated implementations.

    This provides a single, clean interface for applying transforms with proper
    error handling and fallback to explicit configuration when needed.
    """

    def __init__(self):
        self.registry = TransformPluginRegistry()

    def parse_transforms(
        self, connector_config: Dict[str, str]
    ) -> List[TransformConfig]:
        """Parse transform configuration from connector config."""
        transforms_param = connector_config.get(ConnectorConfigKeys.TRANSFORMS, "")
        if not transforms_param:
            return []

        transform_names = parse_comma_separated_list(transforms_param)
        transforms = []

        for name in transform_names:
            if not name:
                continue

            # Extract transform configuration
            transform_config = {"name": name}
            transform_prefix = f"transforms.{name}."

            for key, value in connector_config.items():
                if key.startswith(transform_prefix):
                    config_key = key[len(transform_prefix) :]
                    transform_config[config_key] = value

            transform_type = transform_config.get("type", "")
            if transform_type:
                transforms.append(
                    TransformConfig(
                        name=name, type=transform_type, config=transform_config
                    )
                )

        return transforms

    def apply_forward(
        self, topics: List[str], connector_config: Dict[str, str]
    ) -> TransformResult:
        """Apply transforms in forward direction (source -> target)."""
        transforms = self.parse_transforms(connector_config)
        if not transforms:
            return TransformResult(
                topics=topics, successful=True, fallback_used=False, warnings=[]
            )

        result_topics = topics[:]
        warnings = []
        complex_transforms = []

        for transform in transforms:
            plugin = self.registry.get_plugin(transform.type)
            if not plugin:
                warnings.append(f"Unknown transform type: {transform.type}")
                continue

            if not plugin.should_apply_automatically():
                complex_transforms.append(transform.name)
                continue  # Skip complex transforms, use explicit config instead

            try:
                result_topics = plugin.apply_forward(result_topics, transform)
            except Exception as e:
                warnings.append(f"Transform {transform.name} failed: {e}")

        # Check for complex transforms that require explicit configuration
        fallback_used = len(complex_transforms) > 0
        if fallback_used:
            warnings.append(
                f"Complex transforms detected: {complex_transforms}. "
                f"Consider using 'generic_connectors' config for explicit mappings."
            )

        return TransformResult(
            topics=result_topics,
            successful=len(warnings) == 0 or fallback_used,
            fallback_used=fallback_used,
            warnings=warnings,
        )

    def has_complex_transforms(self, connector_config: Dict[str, str]) -> bool:
        """Check if connector has complex transforms that need explicit configuration."""
        transforms = self.parse_transforms(connector_config)
        for transform in transforms:
            if not self.registry.should_apply_automatically(transform.type):
                return True
        return False


@lru_cache(maxsize=1)
def get_transform_pipeline() -> TransformPipeline:
    """
    Get the transform pipeline instance (cached).

    Uses lru_cache to ensure a single instance is reused across calls,
    avoiding repeated plugin registration while maintaining testability.
    """
    return TransformPipeline()
