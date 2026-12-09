import json
from itertools import chain
from typing import Dict, List, Optional, Tuple, Union
from unittest.mock import MagicMock, patch

import pytest
import time_machine
from confluent_kafka.schema_registry.error import SchemaRegistryError
from confluent_kafka.schema_registry.schema_registry_client import (
    RegisteredSchema,
    Schema,
    SchemaReference,
)

from datahub.configuration.common import ConfigurationError
from datahub.emitter.mce_builder import (
    OwnerType,
    make_data_platform_urn,
    make_dataplatform_instance_urn,
    make_dataset_urn,
    make_dataset_urn_with_platform_instance,
    make_global_tag_aspect_with_tag_list,
    make_glossary_terms_aspect_from_urn_list,
    make_owner_urn,
    make_ownership_aspect_from_urn_list,
)
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.kafka.kafka import KafkaSource, KafkaSourceConfig
from datahub.metadata.schema_classes import (
    BrowsePathsV2Class,
    DataPlatformInstanceClass,
    DatasetPropertiesClass,
    KafkaSchemaClass,
    SchemaMetadataClass,
)
from datahub.sdk._attribution import KnownAttribution, change_default_attribution
from tests.unit.kafka.conftest import KafkaClientMocks, SourceFactory, emitted_aspects


def _registered_schema(
    subject: str,
    schema: str,
    schema_type: str,
    version: int = 1,
    references: Optional[List[SchemaReference]] = None,
) -> RegisteredSchema:
    return RegisteredSchema(
        subject=subject,
        version=version,
        schema_id=version,
        guid=None,
        schema=Schema(
            schema_str=schema, schema_type=schema_type, references=references
        ),
    )


@pytest.mark.parametrize(
    ("failure", "error_detail"),
    [
        ("missing_version", "Schema reference has no version"),
        ("cycle", "Circular schema reference"),
        ("registry_error", "Referenced schema not found"),
        ("parse_error", "Could not make an Avro Schema object"),
        ("conflicting_avro_versions", 'The name "example.Detail" is already in use'),
        ("conflicting_imports", "Conflicting Protobuf imports"),
    ],
)
def test_invalid_schema_references_emit_schemaless_topic(
    kafka_clients: KafkaClientMocks,
    make_kafka_source: SourceFactory,
    failure: str,
    error_detail: str,
) -> None:
    topic = "example"
    kafka_clients.set_topics([topic])
    registry = kafka_clients.registry.return_value
    registry.get_subjects.return_value = [f"{topic}-value"]
    schema_type = "AVRO"
    ref = SchemaReference(
        name="example.Detail",
        subject="detail",
        version=None if failure == "missing_version" else 1,
    )
    references = [ref]
    schema = '"example.Detail"'
    registry.get_version.return_value = _registered_schema(
        "detail",
        '{"type": "record", "name": "example.Detail", "fields": []}',
        schema_type,
        references=[ref] if failure == "cycle" else None,
    )
    if failure == "registry_error":
        registry.get_version.side_effect = SchemaRegistryError(
            404, 40403, "Referenced schema not found"
        )
    elif failure == "parse_error":
        schema = '"example.Unknown"'
    elif failure == "conflicting_avro_versions":
        references = [
            SchemaReference(name="example.Detail", subject="detail", version=version)
            for version in (1, 2)
        ]
        versions = {
            version: _registered_schema(
                "detail",
                json.dumps(
                    {
                        "type": "record",
                        "name": "example.Detail",
                        "fields": [{"name": field_name, "type": "string"}],
                    }
                ),
                schema_type,
                version=version,
            )
            for version, field_name in ((1, "first"), (2, "second"))
        }
        registry.get_version.side_effect = lambda subject_name, version: versions[
            version
        ]
    elif failure == "conflicting_imports":
        schema_type = "PROTOBUF"
        schema = 'syntax = "proto3"; import "detail.proto";'
        references = [
            SchemaReference(name="detail.proto", subject=subject, version=1)
            for subject in ("detail", "other")
        ]
        imports = {
            subject: _registered_schema(subject, f"message {name} {{}}", schema_type)
            for subject, name in (("detail", "Detail"), ("other", "Other"))
        }
        registry.get_version.side_effect = lambda subject_name, version: imports[
            subject_name
        ]
    registry.get_latest_version.return_value = _registered_schema(
        f"{topic}-value", schema, schema_type, references=references
    )

    source = make_kafka_source()
    aspects = [
        wu.metadata.aspect
        for wu in source.get_workunits()
        if isinstance(wu.metadata, MetadataChangeProposalWrapper)
        and wu.metadata.entityUrn == make_dataset_urn("kafka", topic)
    ]
    assert any(isinstance(aspect, DatasetPropertiesClass) for aspect in aspects)
    assert not any(isinstance(aspect, SchemaMetadataClass) for aspect in aspects)
    assert any(
        warning.title == "Failed to resolve Kafka schema"
        and any(topic in ctx and error_detail in ctx for ctx in warning.context)
        for warning in source.report.warnings
    )

    direct_source = make_kafka_source()
    assert (
        direct_source.schema_registry_client.get_schema_metadata(
            topic, make_data_platform_urn("kafka"), is_subject=False
        )
        is None
    )
    assert any(
        warning.title == "Failed to resolve Kafka schema"
        and any(topic in ctx and error_detail in ctx for ctx in warning.context)
        for warning in direct_source.report.warnings
    )


@pytest.mark.parametrize("converter_raises", [False, True])
def test_protobuf_parse_failure_keeps_schema_without_fields(
    kafka_clients: KafkaClientMocks,
    make_kafka_source: SourceFactory,
    monkeypatch: pytest.MonkeyPatch,
    converter_raises: bool,
) -> None:
    topic = "malformed_protobuf_example"
    schema = 'syntax = "proto3"; message Broken {'
    kafka_clients.set_topics([topic])
    registry = kafka_clients.registry.return_value
    registry.get_subjects.return_value = [f"{topic}-value"]
    registry.get_latest_version.return_value = _registered_schema(
        f"{topic}-value", schema, "PROTOBUF"
    )
    warning_title = "Protobuf schema produced no fields"
    if converter_raises:
        monkeypatch.setattr(
            "datahub.ingestion.extractor.protobuf_util.protobuf_schema_to_mce_fields",
            MagicMock(side_effect=RuntimeError("Failed to compile schema")),
        )
        warning_title = "Failed to parse protobuf schema"

    source = make_kafka_source()
    [metadata] = emitted_aspects(source, SchemaMetadataClass)
    assert metadata.fields == []
    assert isinstance(metadata.platformSchema, KafkaSchemaClass)
    assert metadata.platformSchema.documentSchema == schema
    assert any(warning.title == warning_title for warning in source.report.warnings)


def test_batch_emits_topic_when_schema_conversion_raises_unexpected_error(
    kafka_clients: KafkaClientMocks,
    make_kafka_source: SourceFactory,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    topic = "example"
    kafka_clients.set_topics([topic])
    registry = kafka_clients.registry.return_value
    registry.get_subjects.return_value = [f"{topic}-value"]
    registry.get_latest_version.return_value = _registered_schema(
        f"{topic}-value", '"string"', "AVRO"
    )
    monkeypatch.setattr(
        "datahub.ingestion.extractor.schema_util.avro_schema_to_mce_fields",
        MagicMock(side_effect=RuntimeError("Unexpected conversion failure")),
    )

    source = make_kafka_source()
    aspects = [
        wu.metadata.aspect
        for wu in source.get_workunits()
        if isinstance(wu.metadata, MetadataChangeProposalWrapper)
        and wu.metadata.entityUrn == make_dataset_urn("kafka", topic)
    ]
    assert any(isinstance(aspect, DatasetPropertiesClass) for aspect in aspects)
    assert not any(isinstance(aspect, SchemaMetadataClass) for aspect in aspects)
    assert any(
        warning.title == "Failed to retrieve schema for topic"
        for warning in source.report.warnings
    )


@pytest.mark.parametrize(
    "field_type",
    [
        "example.Detail",
        ["null", "example.Detail"],
        {"type": "array", "items": "example.Detail"},
        {"type": "map", "values": "example.Detail"},
    ],
    ids=["direct", "union", "array", "map"],
)
def test_avro_references_emit_topic_fields_and_description(
    kafka_clients: KafkaClientMocks,
    make_kafka_source: SourceFactory,
    field_type: Union[str, List[str], Dict[str, str]],
) -> None:
    kafka_clients.set_topics(["example"])
    registry = kafka_clients.registry.return_value
    registry.get_subjects.return_value = ["example-value", "detail", "leaf"]
    root = _registered_schema(
        "example-value",
        json.dumps(
            {
                "type": "record",
                "name": "example.Value",
                "doc": "Example event",
                "fields": [
                    {"name": "first", "type": field_type},
                    {"name": "second", "type": "example.Detail"},
                    {"name": "direct_leaf", "type": "example.Leaf"},
                ],
            }
        ),
        "AVRO",
        references=[
            SchemaReference(name="example.Detail", subject="detail", version=1),
            SchemaReference(name="example.Leaf", subject="leaf", version=1),
        ],
    )
    detail = _registered_schema(
        "detail",
        json.dumps(
            {
                "type": "record",
                "name": "example.Detail",
                "fields": [{"name": "nested", "type": "example.Leaf"}],
            }
        ),
        "AVRO",
        references=[SchemaReference(name="example.Leaf", subject="leaf", version=1)],
    )
    leaf_fields = [{"name": "count", "type": "int"}]
    leaf = {
        "type": "record",
        "name": "example.Leaf",
        "fields": leaf_fields,
    }
    pinned = _registered_schema("leaf", json.dumps(leaf), "AVRO")
    latest = _registered_schema(
        "leaf",
        json.dumps(
            {**leaf, "fields": [*leaf_fields, {"name": "added_later", "type": "int"}]}
        ),
        "AVRO",
        version=2,
    )
    latest_versions = {
        "example-value": root,
        "detail": detail,
        "leaf": latest,
    }
    registry.get_latest_version.side_effect = lambda subject_name: latest_versions[
        subject_name
    ]
    versions = {("detail", 1): detail, ("leaf", 1): pinned, ("leaf", 2): latest}
    registry.get_version.side_effect = lambda subject_name, version: versions[
        subject_name, version
    ]

    with change_default_attribution(KnownAttribution.INGESTION):
        aspects = [
            wu.metadata.aspect
            for wu in make_kafka_source().get_workunits()
            if isinstance(wu.metadata, MetadataChangeProposalWrapper)
        ]
    [metadata] = [a for a in aspects if isinstance(a, SchemaMetadataClass)]
    paths = [f.fieldPath for f in metadata.fields]
    for field in ("first", "second", "direct_leaf"):
        assert any(field in path and path.endswith(".count") for path in paths)
    assert not any("added_later" in path for path in paths)
    [properties] = [a for a in aspects if isinstance(a, DatasetPropertiesClass)]
    assert properties.description == "Example event"


def test_avro_top_level_union_emits_fields_from_each_reference(
    kafka_clients: KafkaClientMocks, make_kafka_source: SourceFactory
) -> None:
    kafka_clients.set_topics(["example"])
    registry = kafka_clients.registry.return_value
    refs = [
        SchemaReference(name="example.First", subject="first", version=1),
        SchemaReference(name="example.Second", subject="second", version=1),
    ]
    registry.get_subjects.return_value = ["example-value", "first", "second"]
    registry.get_latest_version.return_value = _registered_schema(
        "example-value", json.dumps([ref.name for ref in refs]), "AVRO", references=refs
    )
    registry.get_version.side_effect = lambda subject_name, version: _registered_schema(
        subject_name,
        json.dumps(
            {
                "type": "record",
                "name": f"example.{subject_name.title()}",
                "fields": [{"name": f"{subject_name}_value", "type": "string"}],
            }
        ),
        "AVRO",
        version,
    )

    [metadata] = emitted_aspects(make_kafka_source(), SchemaMetadataClass)
    assert {f.fieldPath.split(".")[-1] for f in metadata.fields} >= {
        "first_value",
        "second_value",
    }


def test_protobuf_transitive_imports_emit_pinned_fields(
    kafka_clients: KafkaClientMocks, make_kafka_source: SourceFactory
) -> None:
    kafka_clients.set_topics(["example"])
    registry = kafka_clients.registry.return_value
    registry.get_subjects.return_value = ["example-value", "detail", "leaf"]
    root = _registered_schema(
        "example-value",
        'syntax = "proto3"; import "detail.proto"; message Value { Detail detail = 1; }',
        "PROTOBUF",
        references=[SchemaReference(name="detail.proto", subject="detail", version=1)],
    )
    detail = _registered_schema(
        "detail",
        'syntax = "proto3"; import "leaf.proto"; message Detail { Leaf leaf = 1; }',
        "PROTOBUF",
        references=[SchemaReference(name="leaf.proto", subject="leaf", version=1)],
    )
    pinned = _registered_schema(
        "leaf", 'syntax = "proto3"; message Leaf { int32 count = 1; }', "PROTOBUF"
    )
    latest = _registered_schema(
        "leaf",
        'syntax = "proto3"; message Leaf { int32 count = 1; string added_later = 2; }',
        "PROTOBUF",
        version=2,
    )
    latest_versions = {
        "example-value": root,
        "detail": detail,
        "leaf": latest,
    }
    registry.get_latest_version.side_effect = lambda subject_name: latest_versions[
        subject_name
    ]
    versions = {("detail", 1): detail, ("leaf", 1): pinned, ("leaf", 2): latest}
    registry.get_version.side_effect = lambda subject_name, version: versions[
        subject_name, version
    ]

    [metadata] = emitted_aspects(make_kafka_source(), SchemaMetadataClass)
    leaves = {f.fieldPath.split(".")[-1] for f in metadata.fields}
    assert "count" in leaves
    assert "added_later" not in leaves


@pytest.fixture
def mock_admin_client():
    with patch(
        "datahub.ingestion.source.kafka.kafka.AdminClient", autospec=True
    ) as mock:
        yield mock


@patch("datahub.ingestion.source.kafka.kafka.confluent_kafka.Consumer", autospec=True)
def test_kafka_source_configuration(mock_kafka):
    ctx = PipelineContext(run_id="test")
    kafka_source = KafkaSource(
        KafkaSourceConfig.model_validate({"connection": {"bootstrap": "foobar:9092"}}),
        ctx,
    )
    kafka_source.close()
    assert mock_kafka.call_count == 1


@patch("datahub.ingestion.source.kafka.kafka.confluent_kafka.Consumer", autospec=True)
def test_kafka_source_profiling_enabled_check(mock_kafka):
    ctx = PipelineContext(run_id="test")

    # Test with profiling disabled
    config = KafkaSourceConfig.parse_obj(
        {"connection": {"bootstrap": "localhost:9092"}, "profiling": {"enabled": False}}
    )
    kafka_source = KafkaSource(config, ctx)
    assert not kafka_source.source_config.is_profiling_enabled()
    kafka_source.close()

    # Test with profiling enabled
    config = KafkaSourceConfig.parse_obj(
        {"connection": {"bootstrap": "localhost:9092"}, "profiling": {"enabled": True}}
    )
    kafka_source = KafkaSource(config, ctx)
    assert kafka_source.source_config.is_profiling_enabled()
    kafka_source.close()


@patch("datahub.ingestion.source.kafka.kafka.confluent_kafka.Consumer", autospec=True)
def test_kafka_source_workunits_wildcard_topic(mock_kafka, mock_admin_client):
    mock_kafka_instance = mock_kafka.return_value
    mock_cluster_metadata = MagicMock()
    mock_cluster_metadata.topics = {"foobar": None, "bazbaz": None}
    mock_kafka_instance.list_topics.return_value = mock_cluster_metadata

    ctx = PipelineContext(run_id="test")
    kafka_source = KafkaSource(
        KafkaSourceConfig.model_validate(
            {"connection": {"bootstrap": "localhost:9092"}}
        ),
        ctx,
    )
    workunits = list(kafka_source.get_workunits())

    mock_kafka.assert_called_once()
    mock_kafka_instance.list_topics.assert_called_once()
    assert len(workunits) == 10


@patch("datahub.ingestion.source.kafka.kafka.confluent_kafka.Consumer", autospec=True)
def test_kafka_source_workunits_topic_pattern(mock_kafka, mock_admin_client):
    mock_kafka_instance = mock_kafka.return_value
    mock_cluster_metadata = MagicMock()
    mock_cluster_metadata.topics = {"test": None, "foobar": None, "bazbaz": None}
    mock_kafka_instance.list_topics.return_value = mock_cluster_metadata

    ctx = PipelineContext(run_id="test1")
    kafka_source = KafkaSource.create(
        {
            "topic_patterns": {"allow": ["test"]},
            "connection": {"bootstrap": "localhost:9092"},
        },
        ctx,
    )
    workunits = [w for w in kafka_source.get_workunits()]

    mock_kafka.assert_called_once()
    mock_kafka_instance.list_topics.assert_called_once()
    assert len(workunits) == 5

    mock_cluster_metadata.topics = {"test": None, "test2": None, "bazbaz": None}
    ctx = PipelineContext(run_id="test2")
    kafka_source = KafkaSource.create(
        {
            "topic_patterns": {"allow": ["test.*"]},
            "connection": {"bootstrap": "localhost:9092"},
        },
        ctx,
    )
    workunits = [w for w in kafka_source.get_workunits()]
    assert len(workunits) == 10


@patch("datahub.ingestion.source.kafka.kafka.confluent_kafka.Consumer", autospec=True)
def test_kafka_source_workunits_with_platform_instance(mock_kafka, mock_admin_client):
    PLATFORM_INSTANCE = "kafka_cluster"
    PLATFORM = "kafka"
    TOPIC_NAME = "test"

    mock_kafka_instance = mock_kafka.return_value
    mock_cluster_metadata = MagicMock()
    mock_cluster_metadata.topics = {TOPIC_NAME: None}
    mock_kafka_instance.list_topics.return_value = mock_cluster_metadata

    ctx = PipelineContext(run_id="test1")
    kafka_source = KafkaSource.create(
        {
            "connection": {"bootstrap": "localhost:9092"},
            "platform_instance": PLATFORM_INSTANCE,
        },
        ctx,
    )
    workunits = [w for w in kafka_source.get_workunits()]

    assert len(workunits) == 5

    expected_urn = make_dataset_urn_with_platform_instance(
        platform=PLATFORM,
        name=TOPIC_NAME,
        platform_instance=PLATFORM_INSTANCE,
        env="PROD",
    )

    for wu in workunits:
        assert isinstance(wu, MetadataWorkUnit)
        assert isinstance(wu.metadata, MetadataChangeProposalWrapper)
        assert wu.metadata.entityUrn == expected_urn

    data_platform_mcps = [
        wu.metadata
        for wu in workunits
        if isinstance(wu.metadata, MetadataChangeProposalWrapper)
        and wu.metadata.aspectName == "dataPlatformInstance"
    ]
    assert len(data_platform_mcps) == 1
    data_platform_aspect = data_platform_mcps[0].aspect
    assert isinstance(data_platform_aspect, DataPlatformInstanceClass)
    assert data_platform_aspect.instance == make_dataplatform_instance_urn(
        PLATFORM, PLATFORM_INSTANCE
    )

    browse_path_mcps = [
        wu.metadata
        for wu in workunits
        if isinstance(wu.metadata, MetadataChangeProposalWrapper)
        and wu.metadata.aspectName == "browsePathsV2"
    ]
    assert len(browse_path_mcps) == 1
    browse_paths_aspect = browse_path_mcps[0].aspect
    assert isinstance(browse_paths_aspect, BrowsePathsV2Class)
    path_ids = [entry.id for entry in browse_paths_aspect.path]
    platform_instance_urn = make_dataplatform_instance_urn(PLATFORM, PLATFORM_INSTANCE)
    assert path_ids == [platform_instance_urn, "prod", PLATFORM]


@patch("datahub.ingestion.source.kafka.kafka.confluent_kafka.Consumer", autospec=True)
def test_kafka_source_workunits_no_platform_instance(mock_kafka, mock_admin_client):
    PLATFORM = "kafka"
    TOPIC_NAME = "test"

    mock_kafka_instance = mock_kafka.return_value
    mock_cluster_metadata = MagicMock()
    mock_cluster_metadata.topics = {TOPIC_NAME: None}
    mock_kafka_instance.list_topics.return_value = mock_cluster_metadata

    ctx = PipelineContext(run_id="test1")
    kafka_source = KafkaSource.create(
        {"connection": {"bootstrap": "localhost:9092"}},
        ctx,
    )
    workunits = [w for w in kafka_source.get_workunits()]

    assert len(workunits) == 5

    expected_urn = make_dataset_urn(
        platform=PLATFORM,
        name=TOPIC_NAME,
        env="PROD",
    )

    for wu in workunits:
        assert isinstance(wu, MetadataWorkUnit)
        assert isinstance(wu.metadata, MetadataChangeProposalWrapper)
        assert wu.metadata.entityUrn == expected_urn

    data_platform_mcps = [
        wu.metadata
        for wu in workunits
        if isinstance(wu.metadata, MetadataChangeProposalWrapper)
        and wu.metadata.aspectName == "dataPlatformInstance"
    ]
    assert len(data_platform_mcps) == 1
    data_platform_aspect = data_platform_mcps[0].aspect
    assert isinstance(data_platform_aspect, DataPlatformInstanceClass)
    assert data_platform_aspect.platform == make_data_platform_urn(PLATFORM)
    assert data_platform_aspect.instance is None

    browse_path_mcps = [
        wu.metadata
        for wu in workunits
        if isinstance(wu.metadata, MetadataChangeProposalWrapper)
        and wu.metadata.aspectName == "browsePathsV2"
    ]
    assert len(browse_path_mcps) == 1
    browse_paths_aspect = browse_path_mcps[0].aspect
    assert isinstance(browse_paths_aspect, BrowsePathsV2Class)
    path_ids = [entry.id for entry in browse_paths_aspect.path]
    assert path_ids == ["prod", PLATFORM]


@patch("datahub.ingestion.source.kafka.kafka.confluent_kafka.Consumer", autospec=True)
def test_close(mock_kafka, mock_admin_client):
    mock_kafka_instance = mock_kafka.return_value
    ctx = PipelineContext(run_id="test")
    kafka_source = KafkaSource.create(
        {
            "topic_patterns": {"allow": ["test.*"]},
            "connection": {"bootstrap": "localhost:9092"},
        },
        ctx,
    )
    kafka_source.close()
    assert mock_kafka_instance.close.call_count == 1


@patch(
    "datahub.ingestion.source.confluent_schema_registry.SchemaRegistryClient",
    autospec=True,
)
@patch("datahub.ingestion.source.kafka.kafka.confluent_kafka.Consumer", autospec=True)
def test_kafka_source_workunits_schema_registry_subject_name_strategies(
    mock_kafka_consumer, mock_schema_registry_client, mock_admin_client
):
    # Setup the topic to key/value schema mappings for all types of schema registry subject name strategies.
    # <key=topic_name, value=(<key_schema>,<value_schema>)
    topic_subject_schema_map: Dict[str, Tuple[RegisteredSchema, RegisteredSchema]] = {
        # TopicNameStrategy is used for subject
        "topic1": (
            RegisteredSchema(
                schema_id=2,
                guid=None,
                schema=Schema(
                    schema_str='{"type":"record", "name":"Topic1Key", "namespace": "test.acryl", "fields": [{"name":"t1key", "type": "string"}]}',
                    schema_type="AVRO",
                ),
                subject="topic1-key",
                version=1,
            ),
            RegisteredSchema(
                schema_id=1,
                guid=None,
                schema=Schema(
                    schema_str='{"type":"record", "name":"Topic1Value", "namespace": "test.acryl", "fields": [{"name":"t1value", "type": "string"}]}',
                    schema_type="AVRO",
                ),
                subject="topic1-value",
                version=1,
            ),
        ),
        # RecordNameStrategy is used for subject
        "topic2": (
            RegisteredSchema(
                schema_id=3,
                guid=None,
                schema=Schema(
                    schema_str='{"type":"record", "name":"Topic2Key", "namespace": "test.acryl", "fields": [{"name":"t2key", "type": "string"}]}',
                    schema_type="AVRO",
                ),
                subject="test.acryl.Topic2Key",
                version=1,
            ),
            RegisteredSchema(
                schema_id=4,
                guid=None,
                schema=Schema(
                    schema_str='{"type":"record", "name":"Topic2Value", "namespace": "test.acryl", "fields": [{"name":"t2value", "type": "string"}]}',
                    schema_type="AVRO",
                ),
                subject="test.acryl.Topic2Value",
                version=1,
            ),
        ),
        # TopicRecordNameStrategy is used for subject
        "topic3": (
            RegisteredSchema(
                schema_id=4,
                guid=None,
                schema=Schema(
                    schema_str='{"type":"record", "name":"Topic3Key", "namespace": "test.acryl", "fields": [{"name":"t3key", "type": "string"}]}',
                    schema_type="AVRO",
                ),
                subject="topic3-test.acryl.Topic3Key-key",
                version=1,
            ),
            RegisteredSchema(
                schema_id=5,
                guid=None,
                schema=Schema(
                    schema_str='{"type":"record", "name":"Topic3Value", "namespace": "test.acryl", "fields": [{"name":"t3value", "type": "string"}]}',
                    schema_type="AVRO",
                ),
                subject="topic3-test.acryl.Topic3Value-value",
                version=1,
            ),
        ),
    }

    # Mock the kafka consumer
    mock_kafka_instance = mock_kafka_consumer.return_value
    mock_cluster_metadata = MagicMock()
    mock_cluster_metadata.topics = {k: None for k in topic_subject_schema_map}
    mock_cluster_metadata.topics["schema_less_topic"] = None
    mock_kafka_instance.list_topics.return_value = mock_cluster_metadata

    # Mock the schema registry client
    # - mock get_subjects: all subjects in topic_subject_schema_map
    mock_schema_registry_client.return_value.get_subjects.return_value = [
        v.subject for v in chain(*topic_subject_schema_map.values())
    ]

    # - mock get_latest_version
    def mock_get_latest_version(subject_name: str) -> Optional[RegisteredSchema]:
        for registered_schema in chain(*topic_subject_schema_map.values()):
            if registered_schema.subject == subject_name:
                return registered_schema
        return None

    mock_schema_registry_client.return_value.get_latest_version = (
        mock_get_latest_version
    )

    # Test the kafka source
    source_config = {
        "connection": {"bootstrap": "localhost:9092"},
        # Setup the topic_subject_map for topic2 which uses RecordNameStrategy
        "topic_subject_map": {
            "topic2-key": "test.acryl.Topic2Key",
            "topic2-value": "test.acryl.Topic2Value",
        },
        "ingest_schemas_as_entities": True,
    }
    ctx = PipelineContext(run_id="test")
    kafka_source = KafkaSource.create(source_config, ctx)
    workunits = list(kafka_source.get_workunits())

    mock_kafka_consumer.assert_called_once()
    mock_kafka_instance.list_topics.assert_called_once()

    schema_metadata_mcps = [
        wu.metadata
        for wu in workunits
        if isinstance(wu.metadata, MetadataChangeProposalWrapper)
        and wu.metadata.aspectName == "schemaMetadata"
    ]

    assert len(schema_metadata_mcps) == 9

    for mcp in schema_metadata_mcps:
        schema_metadata = mcp.aspect
        assert isinstance(schema_metadata, SchemaMetadataClass)
        assert isinstance(schema_metadata.platformSchema, KafkaSchemaClass)
        if schema_metadata.schemaName in topic_subject_schema_map:
            # Make sure the schema_str matches for the key schema
            assert (
                schema_metadata.platformSchema.keySchema
                == topic_subject_schema_map[schema_metadata.schemaName][
                    0
                ].schema.schema_str
            )
            # Make sure the schema_type matches for the key schema
            assert (
                schema_metadata.platformSchema.keySchemaType
                == topic_subject_schema_map[schema_metadata.schemaName][
                    0
                ].schema.schema_type
            )
            # Make sure the schema_str matches for the value schema
            assert (
                schema_metadata.platformSchema.documentSchema
                == topic_subject_schema_map[schema_metadata.schemaName][
                    1
                ].schema.schema_str
            )
            # Make sure the schema_type matches for the value schema
            assert (
                schema_metadata.platformSchema.documentSchemaType
                == topic_subject_schema_map[schema_metadata.schemaName][
                    1
                ].schema.schema_type
            )
            # Make sure we have 2 fields, one from the key schema & one from the value schema
            assert len(schema_metadata.fields) == 2


@pytest.mark.parametrize(
    "ignore_warnings_on_schema_type",
    [
        pytest.param(
            False,
            id="ignore_warnings_on_schema_type-FALSE",
        ),
        pytest.param(
            True,
            id="ignore_warnings_on_schema_type-TRUE",
        ),
    ],
)
@patch(
    "datahub.ingestion.source.confluent_schema_registry.SchemaRegistryClient",
    autospec=True,
)
@patch("datahub.ingestion.source.kafka.kafka.confluent_kafka.Consumer", autospec=True)
def test_kafka_ignore_warnings_on_schema_type(
    mock_kafka_consumer,
    mock_schema_registry_client,
    mock_admin_client,
    ignore_warnings_on_schema_type,
):
    # define the key and value schemas for topic1
    topic1_key_schema = RegisteredSchema(
        schema_id=2,
        guid=None,
        schema=Schema(
            schema_str="{}",
            schema_type="UNKNOWN_TYPE",
        ),
        subject="topic1-key",
        version=1,
    )
    topic1_value_schema = RegisteredSchema(
        schema_id=1,
        guid=None,
        schema=Schema(
            schema_str="{}",
            schema_type="UNKNOWN_TYPE",
        ),
        subject="topic1-value",
        version=1,
    )

    # Mock the kafka consumer
    mock_kafka_instance = mock_kafka_consumer.return_value
    mock_cluster_metadata = MagicMock()
    mock_cluster_metadata.topics = {"topic1": None}
    mock_kafka_instance.list_topics.return_value = mock_cluster_metadata

    # Mock the schema registry client
    mock_schema_registry_client.return_value.get_subjects.return_value = [
        "topic1-key",
        "topic1-value",
    ]

    # - mock get_latest_version
    def mock_get_latest_version(subject_name: str) -> Optional[RegisteredSchema]:
        if subject_name == "topic1-key":
            return topic1_key_schema
        elif subject_name == "topic1-value":
            return topic1_value_schema
        return None

    mock_schema_registry_client.return_value.get_latest_version = (
        mock_get_latest_version
    )

    # Test the kafka source
    source_config = {
        "connection": {"bootstrap": "localhost:9092"},
        "ignore_warnings_on_schema_type": f"{ignore_warnings_on_schema_type}",
    }
    ctx = PipelineContext(run_id="test")
    kafka_source = KafkaSource.create(source_config, ctx)

    workunits = list(kafka_source.get_workunits())
    assert len(workunits) == 6
    if ignore_warnings_on_schema_type:
        assert not kafka_source.report.warnings
    else:
        assert kafka_source.report.warnings


@patch("datahub.ingestion.source.kafka.kafka.AdminClient", autospec=True)
@patch("datahub.ingestion.source.kafka.kafka.confluent_kafka.Consumer", autospec=True)
def test_kafka_source_succeeds_with_admin_client_init_error(
    mock_kafka, mock_kafka_admin_client
):
    mock_kafka_instance = mock_kafka.return_value
    mock_cluster_metadata = MagicMock()
    mock_cluster_metadata.topics = {"test": None, "foobar": None, "bazbaz": None}
    mock_kafka_instance.list_topics.return_value = mock_cluster_metadata

    mock_kafka_admin_client.side_effect = Exception()

    ctx = PipelineContext(run_id="test1")
    kafka_source = KafkaSource.create(
        {
            "topic_patterns": {"allow": ["test"]},
            "connection": {"bootstrap": "localhost:9092"},
        },
        ctx,
    )
    workunits = [w for w in kafka_source.get_workunits()]

    mock_kafka.assert_called_once()
    mock_kafka_instance.list_topics.assert_called_once()

    mock_kafka_admin_client.assert_called_once()

    assert len(workunits) == 5


@patch("datahub.ingestion.source.kafka.kafka.AdminClient", autospec=True)
@patch("datahub.ingestion.source.kafka.kafka.confluent_kafka.Consumer", autospec=True)
def test_kafka_source_succeeds_with_describe_configs_error(
    mock_kafka, mock_kafka_admin_client
):
    mock_kafka_instance = mock_kafka.return_value
    mock_cluster_metadata = MagicMock()
    mock_cluster_metadata.topics = {"test": None, "foobar": None, "bazbaz": None}
    mock_kafka_instance.list_topics.return_value = mock_cluster_metadata

    mock_admin_client_instance = mock_kafka_admin_client.return_value
    mock_admin_client_instance.describe_configs.side_effect = Exception()

    ctx = PipelineContext(run_id="test1")
    kafka_source = KafkaSource.create(
        {
            "topic_patterns": {"allow": ["test"]},
            "connection": {"bootstrap": "localhost:9092"},
        },
        ctx,
    )
    workunits = [w for w in kafka_source.get_workunits()]

    mock_kafka.assert_called_once()
    mock_kafka_instance.list_topics.assert_called_once()

    mock_kafka_admin_client.assert_called_once()
    mock_admin_client_instance.describe_configs.assert_called_once()

    assert len(workunits) == 5


@time_machine.travel("2023-09-20 10:00:00", tick=False)
@patch(
    "datahub.ingestion.source.confluent_schema_registry.SchemaRegistryClient",
    autospec=True,
)
@patch("datahub.ingestion.source.kafka.kafka.confluent_kafka.Consumer", autospec=True)
def test_kafka_source_topic_meta_mappings(
    mock_kafka_consumer, mock_schema_registry_client, mock_admin_client
):
    # Setup the topic to key/value schema mappings for all types of schema registry subject name strategies.
    # <key=topic_name, value=(<key_schema>,<value_schema>)
    topic_subject_schema_map: Dict[str, Tuple[RegisteredSchema, RegisteredSchema]] = {
        "topic1": (
            RegisteredSchema(
                schema_id=2,
                guid=None,
                schema=Schema(
                    schema_str='{"type":"record", "name":"Topic1Key", "namespace": "test.acryl", "fields": [{"name":"t1key", "type": "string"}]}',
                    schema_type="AVRO",
                ),
                subject="topic1-key",
                version=1,
            ),
            RegisteredSchema(
                schema_id=1,
                guid=None,
                schema=Schema(
                    schema_str=json.dumps(
                        {
                            "type": "record",
                            "name": "Topic1Value",
                            "namespace": "test.acryl",
                            "fields": [{"name": "t1value", "type": "string"}],
                            "owner": "@charles",
                            "business_owner": "jdoe.last@gmail.com",
                            "data_governance.team_owner": "Finance",
                            "has_pii": True,
                            "int_property": 1,
                            "double_property": 2.5,
                        }
                    ),
                    schema_type="AVRO",
                ),
                subject="topic1-value",
                version=1,
            ),
        )
    }

    # Mock the kafka consumer
    mock_kafka_instance = mock_kafka_consumer.return_value
    mock_cluster_metadata = MagicMock()
    mock_cluster_metadata.topics = {k: None for k in topic_subject_schema_map}
    mock_kafka_instance.list_topics.return_value = mock_cluster_metadata

    # Mock the schema registry client
    # - mock get_subjects: all subjects in topic_subject_schema_map
    mock_schema_registry_client.return_value.get_subjects.return_value = [
        v.subject for v in chain(*topic_subject_schema_map.values())
    ]

    # - mock get_latest_version
    def mock_get_latest_version(subject_name: str) -> Optional[RegisteredSchema]:
        for registered_schema in chain(*topic_subject_schema_map.values()):
            if registered_schema.subject == subject_name:
                return registered_schema
        return None

    mock_schema_registry_client.return_value.get_latest_version = (
        mock_get_latest_version
    )

    ctx = PipelineContext(run_id="test1")
    kafka_source = KafkaSource.create(
        {
            "connection": {"bootstrap": "localhost:9092"},
            "ingest_schemas_as_entities": True,
            "meta_mapping": {
                "owner": {
                    "match": "^@(.*)",
                    "operation": "add_owner",
                    "config": {"owner_type": "user"},
                },
                "business_owner": {
                    "match": ".*",
                    "operation": "add_owner",
                    "config": {"owner_type": "user"},
                },
                "has_pii": {
                    "match": True,
                    "operation": "add_tag",
                    "config": {"tag": "has_pii_test"},
                },
                "int_property": {
                    "match": 1,
                    "operation": "add_tag",
                    "config": {"tag": "int_meta_property"},
                },
                "double_property": {
                    "match": 2.5,
                    "operation": "add_term",
                    "config": {"term": "double_meta_property"},
                },
                "data_governance.team_owner": {
                    "match": "Finance",
                    "operation": "add_term",
                    "config": {"term": "Finance_test"},
                },
            },
        },
        ctx,
    )
    workunits = [w for w in kafka_source.get_workunits()]

    for wu in workunits:
        assert isinstance(wu.metadata, MetadataChangeProposalWrapper)

    # Check ownership aspects
    ownership_mcps = [
        wu.metadata
        for wu in workunits
        if isinstance(wu.metadata, MetadataChangeProposalWrapper)
        and wu.metadata.aspectName == "ownership"
    ]
    # Should have 2 ownership aspects (1 topic + 1 value schema)
    # Key schema doesn't have meta mappings since the key schema doesn't have owner/tags fields
    assert len(ownership_mcps) == 2
    for ownership_mcp in ownership_mcps:
        assert ownership_mcp.aspect == make_ownership_aspect_from_urn_list(
            [
                make_owner_urn("charles", OwnerType.USER),
                make_owner_urn("jdoe.last@gmail.com", OwnerType.USER),
            ],
            "SERVICE",
        )

    # Check globalTags aspects
    tags_mcps = [
        wu.metadata
        for wu in workunits
        if isinstance(wu.metadata, MetadataChangeProposalWrapper)
        and wu.metadata.aspectName == "globalTags"
    ]
    # Should have 2 globalTags aspects (1 topic + 1 value schema)
    assert len(tags_mcps) == 2
    for tags_mcp in tags_mcps:
        assert tags_mcp.aspect == make_global_tag_aspect_with_tag_list(
            ["has_pii_test", "int_meta_property"]
        )

    # Check glossaryTerms aspects
    terms_mcps = [
        wu.metadata
        for wu in workunits
        if isinstance(wu.metadata, MetadataChangeProposalWrapper)
        and wu.metadata.aspectName == "glossaryTerms"
    ]
    # Should have 2 glossaryTerms aspects (1 topic + 1 value schema)
    assert len(terms_mcps) == 2
    for terms_mcp in terms_mcps:
        assert terms_mcp.aspect == make_glossary_terms_aspect_from_urn_list(
            [
                "urn:li:glossaryTerm:Finance_test",
                "urn:li:glossaryTerm:double_meta_property",
            ]
        )

    # Check subTypes aspects
    subtypes_mcps = [
        wu.metadata
        for wu in workunits
        if isinstance(wu.metadata, MetadataChangeProposalWrapper)
        and wu.metadata.aspectName == "subTypes"
    ]
    assert len(subtypes_mcps) == 3  # 1 topic + 2 schemas

    # Check browsePathsV2 aspects
    browse_paths_v2_mcps = [
        wu.metadata
        for wu in workunits
        if isinstance(wu.metadata, MetadataChangeProposalWrapper)
        and wu.metadata.aspectName == "browsePathsV2"
    ]
    assert len(browse_paths_v2_mcps) == 3  # 1 topic + 2 schemas

    # Check glossaryTermKey aspects (created for glossary terms referenced)
    glossary_term_key_mcps = [
        wu.metadata
        for wu in workunits
        if isinstance(wu.metadata, MetadataChangeProposalWrapper)
        and wu.metadata.aspectName == "glossaryTermKey"
    ]
    assert len(glossary_term_key_mcps) == 2  # 2 glossary terms

    # Check tagKey aspects (created for tags referenced)
    tag_key_mcps = [
        wu.metadata
        for wu in workunits
        if isinstance(wu.metadata, MetadataChangeProposalWrapper)
        and wu.metadata.aspectName == "tagKey"
    ]
    assert len(tag_key_mcps) == 2  # 2 tags


@patch(
    "datahub.ingestion.source.confluent_schema_registry.SchemaRegistryClient",
    autospec=True,
)
@patch("datahub.ingestion.source.kafka.kafka.confluent_kafka.Consumer", autospec=True)
def test_kafka_source_with_hyphenated_namespace_schema(
    mock_kafka_consumer, mock_schema_registry_client, mock_admin_client
):
    """Test that schemas with hyphens in namespace (e.g., from Debezium CDC)
    are ingested successfully by default, matching Java Schema Registry client behavior."""
    # Debezium-style schemas where the topic name (with hyphens) is used as namespace
    topic_subject_schema_map: Dict[str, Tuple[RegisteredSchema, RegisteredSchema]] = {
        "my-debezium-topic": (
            RegisteredSchema(
                guid=None,
                schema_id=10,
                schema=Schema(
                    schema_str=json.dumps(
                        {
                            "type": "record",
                            "name": "Key",
                            "namespace": "my-debezium-topic.public.users",
                            "fields": [{"name": "id", "type": "int"}],
                        }
                    ),
                    schema_type="AVRO",
                ),
                subject="my-debezium-topic-key",
                version=1,
            ),
            RegisteredSchema(
                guid=None,
                schema_id=11,
                schema=Schema(
                    schema_str=json.dumps(
                        {
                            "type": "record",
                            "name": "Value",
                            "namespace": "my-debezium-topic.public.users",
                            "fields": [
                                {"name": "id", "type": "int"},
                                {"name": "name", "type": "string"},
                            ],
                            "doc": "Debezium CDC event for users table",
                        }
                    ),
                    schema_type="AVRO",
                ),
                subject="my-debezium-topic-value",
                version=1,
            ),
        ),
    }

    # Mock the kafka consumer
    mock_kafka_instance = mock_kafka_consumer.return_value
    mock_cluster_metadata = MagicMock()
    mock_cluster_metadata.topics = {k: None for k in topic_subject_schema_map}
    mock_kafka_instance.list_topics.return_value = mock_cluster_metadata

    # Mock the schema registry client
    mock_schema_registry_client.return_value.get_subjects.return_value = [
        v.subject for v in chain(*topic_subject_schema_map.values())
    ]

    def mock_get_latest_version(subject_name: str) -> Optional[RegisteredSchema]:
        for registered_schema in chain(*topic_subject_schema_map.values()):
            if registered_schema.subject == subject_name:
                return registered_schema
        return None

    mock_schema_registry_client.return_value.get_latest_version = (
        mock_get_latest_version
    )

    ctx = PipelineContext(run_id="test_hyphen")
    kafka_source = KafkaSource.create(
        {
            "connection": {"bootstrap": "localhost:9092"},
        },
        ctx,
    )
    workunits = list(kafka_source.get_workunits())

    # Verify schema was parsed and fields were extracted successfully
    schema_metadata_mcps = [
        wu.metadata
        for wu in workunits
        if isinstance(wu.metadata, MetadataChangeProposalWrapper)
        and wu.metadata.aspectName == "schemaMetadata"
    ]
    assert len(schema_metadata_mcps) == 1
    schema_metadata = schema_metadata_mcps[0].aspect
    assert isinstance(schema_metadata, SchemaMetadataClass)
    # Key schema has 1 field, value schema has 2 fields
    assert len(schema_metadata.fields) == 3
    # Verify the schema name contains the topic name
    assert schema_metadata.schemaName == "my-debezium-topic"


def test_kafka_source_oauth_cb_configuration():
    with pytest.raises(
        ConfigurationError,
        match=(
            "oauth_cb must be a string representing python function reference "
            "in the format <python-module>:<function-name>."
        ),
    ):
        KafkaSourceConfig.model_validate(
            {
                "connection": {
                    "bootstrap": "foobar:9092",
                    "consumer_config": {
                        "oauth_cb": test_kafka_ignore_warnings_on_schema_type
                    },
                }
            }
        )


@patch("datahub.ingestion.source.kafka.kafka.get_kafka_consumer")
def test_validate_kafka_connectivity_success(mock_get_kafka_consumer):
    """Test that validate_kafka_connectivity succeeds when Kafka is reachable."""
    from datahub.configuration.kafka import KafkaConsumerConnectionConfig
    from datahub.ingestion.source.kafka.kafka import validate_kafka_connectivity

    # Setup mock consumer with brokers in metadata
    mock_consumer = MagicMock()
    mock_cluster_metadata = MagicMock()
    mock_broker = MagicMock()
    mock_broker.id = 1
    mock_cluster_metadata.brokers = {1: mock_broker}
    mock_consumer.list_topics.return_value = mock_cluster_metadata
    mock_get_kafka_consumer.return_value = mock_consumer

    # Create connection config
    connection = KafkaConsumerConnectionConfig(
        bootstrap="localhost:9092", client_timeout_seconds=30
    )

    # Should not raise any exception
    validate_kafka_connectivity(connection)

    # Verify the consumer was used correctly
    # The function uses max(10, client_timeout_seconds) so should use 30 here
    mock_get_kafka_consumer.assert_called_once_with(connection)
    mock_consumer.list_topics.assert_called_once_with(topic="", timeout=30)
    mock_consumer.close.assert_called_once()


@patch("datahub.ingestion.source.kafka.kafka.get_kafka_consumer")
def test_validate_kafka_connectivity_failure(mock_get_kafka_consumer):
    """Test that validate_kafka_connectivity raises KafkaConnectivityError when Kafka is unreachable."""
    from datahub.configuration.kafka import KafkaConsumerConnectionConfig
    from datahub.ingestion.source.kafka.kafka import (
        KafkaConnectivityError,
        validate_kafka_connectivity,
    )

    # Setup mock consumer to raise an exception
    mock_consumer = MagicMock()
    mock_consumer.list_topics.side_effect = Exception(
        "Failed to connect to broker at localhost:9092"
    )
    mock_get_kafka_consumer.return_value = mock_consumer

    # Create connection config with 60 second timeout
    connection = KafkaConsumerConnectionConfig(
        bootstrap="localhost:9092", client_timeout_seconds=60
    )

    # Should raise KafkaConnectivityError
    with pytest.raises(KafkaConnectivityError) as exc_info:
        validate_kafka_connectivity(connection)

    # Verify the error message contains expected information
    error_message = str(exc_info.value)
    assert "[FATAL] Failed to connect to Kafka" in error_message
    assert "localhost:9092" in error_message
    assert "Failed to connect to broker" in error_message

    # Verify the consumer was used correctly
    # The function uses max(10, client_timeout_seconds) so should use 60 here
    mock_get_kafka_consumer.assert_called_once_with(connection)
    mock_consumer.list_topics.assert_called_once_with(topic="", timeout=60)


@patch("datahub.ingestion.source.kafka.kafka.get_kafka_consumer")
def test_validate_kafka_connectivity_no_brokers(mock_get_kafka_consumer):
    """Test that validate_kafka_connectivity raises KafkaConnectivityError when no brokers are found."""
    from datahub.configuration.kafka import KafkaConsumerConnectionConfig
    from datahub.ingestion.source.kafka.kafka import (
        KafkaConnectivityError,
        validate_kafka_connectivity,
    )

    # Setup mock consumer with empty brokers
    mock_consumer = MagicMock()
    mock_cluster_metadata = MagicMock()
    mock_cluster_metadata.brokers = {}  # No brokers
    mock_consumer.list_topics.return_value = mock_cluster_metadata
    mock_get_kafka_consumer.return_value = mock_consumer

    # Create connection config
    connection = KafkaConsumerConnectionConfig(
        bootstrap="localhost:9092", client_timeout_seconds=30
    )

    # Should raise KafkaConnectivityError
    with pytest.raises(KafkaConnectivityError) as exc_info:
        validate_kafka_connectivity(connection)

    # Verify the error message
    assert "No brokers found in cluster metadata" in str(exc_info.value)

    # Verify the consumer was used correctly
    # The function uses max(10, client_timeout_seconds) so should use 30 here
    mock_get_kafka_consumer.assert_called_once_with(connection)
    mock_consumer.list_topics.assert_called_once_with(topic="", timeout=30)


@patch(
    "datahub.ingestion.source.confluent_schema_registry.SchemaRegistryClient",
    autospec=True,
)
@patch("datahub.ingestion.source.kafka.kafka.confluent_kafka.Consumer", autospec=True)
def test_kafka_source_handles_non_iterable_schema_tags(
    mock_kafka_consumer, mock_schema_registry_client, mock_admin_client
):
    """Test that a TypeError from non-iterable schema_tags_field is handled gracefully.

    When the schema's tags field contains a non-iterable value (e.g., an integer),
    the source should log a warning and continue processing without crashing.
    """
    # Schema with non-iterable value in the tags field (integer instead of array)
    topic_subject_schema_map: Dict[str, Tuple[RegisteredSchema, RegisteredSchema]] = {
        "topic_with_bad_tags": (
            RegisteredSchema(
                guid=None,
                schema_id=10,
                schema=Schema(
                    schema_str='{"type":"record", "name":"TopicKey", "namespace": "test.acryl", "fields": [{"name":"key", "type": "string"}]}',
                    schema_type="AVRO",
                ),
                subject="topic_with_bad_tags-key",
                version=1,
            ),
            RegisteredSchema(
                guid=None,
                schema_id=11,
                schema=Schema(
                    # tags field is an integer (non-iterable) instead of an array
                    schema_str=json.dumps(
                        {
                            "type": "record",
                            "name": "TopicValue",
                            "namespace": "test.acryl",
                            "fields": [{"name": "value", "type": "string"}],
                            "tags": 12345,  # Invalid: should be an array of strings
                        }
                    ),
                    schema_type="AVRO",
                ),
                subject="topic_with_bad_tags-value",
                version=1,
            ),
        )
    }

    # Mock the kafka consumer
    mock_kafka_instance = mock_kafka_consumer.return_value
    mock_cluster_metadata = MagicMock()
    mock_cluster_metadata.topics = {k: None for k in topic_subject_schema_map}
    mock_kafka_instance.list_topics.return_value = mock_cluster_metadata

    # Mock the schema registry client
    mock_schema_registry_client.return_value.get_subjects.return_value = [
        v.subject for v in chain(*topic_subject_schema_map.values())
    ]

    def mock_get_latest_version(subject_name: str) -> Optional[RegisteredSchema]:
        for registered_schema in chain(*topic_subject_schema_map.values()):
            if registered_schema.subject == subject_name:
                return registered_schema
        return None

    mock_schema_registry_client.return_value.get_latest_version = (
        mock_get_latest_version
    )

    ctx = PipelineContext(run_id="test_bad_tags")
    kafka_source = KafkaSource.create(
        {
            "connection": {"bootstrap": "localhost:9092"},
        },
        ctx,
    )

    # Should not raise an exception - the source should handle the TypeError gracefully
    workunits = list(kafka_source.get_workunits())

    assert len(workunits) >= 6

    for wu in workunits:
        assert isinstance(wu.metadata, MetadataChangeProposalWrapper)

    aspect_names = [
        wu.metadata.aspectName
        for wu in workunits
        if isinstance(wu.metadata, MetadataChangeProposalWrapper)
    ]
    expected_aspects = [
        "status",
        "schemaMetadata",
        "browsePathsV2",
        "datasetProperties",
        "subTypes",
        "dataPlatformInstance",
    ]
    for expected_aspect in expected_aspects:
        assert expected_aspect in aspect_names, (
            f"Expected aspect '{expected_aspect}' to be yielded, got: {aspect_names}"
        )

    report = kafka_source.get_report()
    warnings_list = list(report.warnings)
    assert len(warnings_list) > 0
    warning_found = any(
        "Unable to extract tags from schema field" in w.message
        and any("topic_with_bad_tags" in ctx for ctx in w.context)
        for w in warnings_list
    )
    assert warning_found, (
        f"Expected warning about tags extraction, got: {[(w.message, list(w.context)) for w in warnings_list]}"
    )

    tags_mcps = [
        wu.metadata
        for wu in workunits
        if isinstance(wu.metadata, MetadataChangeProposalWrapper)
        and wu.metadata.aspectName == "globalTags"
    ]
    assert len(tags_mcps) == 0


@patch(
    "datahub.ingestion.source.confluent_schema_registry.SchemaRegistryClient",
    autospec=True,
)
@patch("datahub.ingestion.source.kafka.kafka.confluent_kafka.Consumer", autospec=True)
def test_kafka_source_handles_valid_schema_tags(
    mock_kafka_consumer, mock_schema_registry_client, mock_admin_client
):
    """Test that valid schema tags are extracted correctly.

    This is a positive test to ensure the tag extraction works when
    the schema_tags_field contains a valid array of strings.
    """
    # Schema with valid tags field (array of strings)
    topic_subject_schema_map: Dict[str, Tuple[RegisteredSchema, RegisteredSchema]] = {
        "topic_with_good_tags": (
            RegisteredSchema(
                guid=None,
                schema_id=10,
                schema=Schema(
                    schema_str='{"type":"record", "name":"TopicKey", "namespace": "test.acryl", "fields": [{"name":"key", "type": "string"}]}',
                    schema_type="AVRO",
                ),
                subject="topic_with_good_tags-key",
                version=1,
            ),
            RegisteredSchema(
                guid=None,
                schema_id=11,
                schema=Schema(
                    schema_str=json.dumps(
                        {
                            "type": "record",
                            "name": "TopicValue",
                            "namespace": "test.acryl",
                            "fields": [{"name": "value", "type": "string"}],
                            "tags": ["pii", "sensitive", "internal"],
                        }
                    ),
                    schema_type="AVRO",
                ),
                subject="topic_with_good_tags-value",
                version=1,
            ),
        )
    }

    # Mock the kafka consumer
    mock_kafka_instance = mock_kafka_consumer.return_value
    mock_cluster_metadata = MagicMock()
    mock_cluster_metadata.topics = {k: None for k in topic_subject_schema_map}
    mock_kafka_instance.list_topics.return_value = mock_cluster_metadata

    # Mock the schema registry client
    mock_schema_registry_client.return_value.get_subjects.return_value = [
        v.subject for v in chain(*topic_subject_schema_map.values())
    ]

    def mock_get_latest_version(subject_name: str) -> Optional[RegisteredSchema]:
        for registered_schema in chain(*topic_subject_schema_map.values()):
            if registered_schema.subject == subject_name:
                return registered_schema
        return None

    mock_schema_registry_client.return_value.get_latest_version = (
        mock_get_latest_version
    )

    ctx = PipelineContext(run_id="test_good_tags")
    kafka_source = KafkaSource.create(
        {
            "connection": {"bootstrap": "localhost:9092"},
        },
        ctx,
    )

    workunits = list(kafka_source.get_workunits())

    assert len(workunits) >= 8

    tags_mcps = [
        wu.metadata
        for wu in workunits
        if isinstance(wu.metadata, MetadataChangeProposalWrapper)
        and wu.metadata.aspectName == "globalTags"
    ]
    assert len(tags_mcps) == 1

    expected_tags = make_global_tag_aspect_with_tag_list(
        ["pii", "sensitive", "internal"]
    )
    assert tags_mcps[0].aspect == expected_tags

    report = kafka_source.get_report()
    warnings_list = list(report.warnings)
    tag_extraction_warnings = [
        w
        for w in warnings_list
        if any("Unable to extract tags from schema field" in ctx for ctx in w.context)
    ]
    assert len(tag_extraction_warnings) == 0


@patch(
    "datahub.ingestion.source.confluent_schema_registry.SchemaRegistryClient",
    autospec=True,
)
@patch("datahub.ingestion.source.kafka.kafka.confluent_kafka.Consumer", autospec=True)
def test_kafka_source_extract_record_with_domain(
    mock_kafka_consumer, mock_schema_registry_client, mock_admin_client
):
    """Test _extract_record_with_schemas with domain configuration."""

    topic_schema = RegisteredSchema(
        schema_id=1,
        guid=None,
        schema=Schema(
            schema_str='{"type":"record", "name":"TestRecord", "fields": [{"name":"id", "type": "long"}]}',
            schema_type="AVRO",
        ),
        subject="test_topic-value",
        version=1,
    )

    # Mock the kafka consumer
    mock_kafka_instance = mock_kafka_consumer.return_value
    mock_cluster_metadata = MagicMock()
    mock_cluster_metadata.topics = {"test_topic": None}
    mock_kafka_instance.list_topics.return_value = mock_cluster_metadata

    # Mock schema registry
    mock_schema_registry_client.return_value.get_subjects.return_value = [
        "test_topic-value"
    ]
    mock_schema_registry_client.return_value.get_latest_version.return_value = (
        topic_schema
    )

    ctx = PipelineContext(run_id="test_domain")
    config = {
        "connection": {"bootstrap": "localhost:9092"},
        "domain": {"urn:li:domain:test_domain": {"allow": ["test_topic"]}},
    }

    kafka_source = KafkaSource.create(config, ctx)
    workunits = list(kafka_source.get_workunits())

    # Should have domain in work units
    assert len(workunits) > 0
