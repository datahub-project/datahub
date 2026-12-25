import io
import json
from typing import Any, Dict, List, Optional, Set, Union, cast
from unittest.mock import patch

import avro.io
import avro.schema
import pytest
from confluent_kafka.schema_registry import Schema

from datahub.emitter.mce_builder import make_data_platform_urn
from datahub.ingestion.extractor.schema_util import avro_schema_to_mce_fields
from datahub.ingestion.source.confluent_schema_registry import ConfluentSchemaRegistry
from datahub.ingestion.source.kafka.kafka_config import (
    KafkaSourceConfig,
    ProfilerConfig,
)
from datahub.ingestion.source.kafka.kafka_profiler import (
    KafkaProfiler,
    _array_sample_key,
    clean_field_path,
    is_overflow_value,
)
from datahub.ingestion.source.kafka.kafka_profiler_utils import (
    calculate_standard_deviation,
    filter_numeric_values,
)
from datahub.ingestion.source.kafka.kafka_report import KafkaSourceReport
from datahub.ingestion.source.kafka.kafka_utils import MessageValue
from datahub.metadata.schema_classes import (
    ArrayTypeClass,
    BooleanTypeClass,
    DatasetProfileClass,
    KafkaSchemaClass,
    NumberTypeClass,
    SchemaFieldClass,
    SchemaFieldDataTypeClass,
    SchemaMetadataClass,
    StringTypeClass,
    UnionTypeClass,
)
from tests.unit.kafka.conftest import FakeConsumer, FakeMessage, SourceFactory


@pytest.fixture
def basic_config():
    return ProfilerConfig()


@pytest.fixture
def profiler(basic_config):
    return KafkaProfiler(basic_config)


@pytest.fixture
def sample_data():
    return [
        {
            "id": 1,
            "name": "John",
            "active": True,
            "score": 85.5,
            "tags": ["user", "premium"],
        },
        {"id": 2, "name": "Jane", "active": True, "score": 92.0, "tags": ["user"]},
        {
            "id": 3,
            "name": "Bob",
            "active": False,
            "score": 78.3,
            "tags": ["user", "trial"],
        },
        {
            "id": 4,
            "name": "Alice",
            "active": True,
            "score": 88.7,
            "tags": ["user", "premium"],
        },
        {"id": 5, "name": None, "active": False, "score": 0, "tags": []},
    ]


@pytest.fixture
def schema_metadata():
    kafka_schema = KafkaSchemaClass(
        documentSchema='{"type":"record","name":"SampleRecord","fields":[]}'
    )

    return SchemaMetadataClass(
        schemaName="sample_topic",
        platform="urn:li:dataPlatform:kafka",
        version=0,
        hash="",
        platformSchema=kafka_schema,
        fields=[
            SchemaFieldClass(
                fieldPath="id",
                type=SchemaFieldDataTypeClass(type=NumberTypeClass()),
                nativeDataType="int",
            ),
            SchemaFieldClass(
                fieldPath="name",
                type=SchemaFieldDataTypeClass(type=StringTypeClass()),
                nativeDataType="string",
            ),
            SchemaFieldClass(
                fieldPath="active",
                type=SchemaFieldDataTypeClass(type=BooleanTypeClass()),
                nativeDataType="boolean",
            ),
            SchemaFieldClass(
                fieldPath="score",
                type=SchemaFieldDataTypeClass(type=NumberTypeClass()),
                nativeDataType="float",
            ),
            SchemaFieldClass(
                fieldPath="tags",
                type=SchemaFieldDataTypeClass(type=ArrayTypeClass()),
                nativeDataType="array",
            ),
        ],
    )


def test_clean_field_path():
    path = "[version=2.0].[type=User].user.profile.[type=string].name"
    cleaned = clean_field_path(path)
    assert path != cleaned
    assert cleaned == "user.profile.name"

    assert clean_field_path("id[key=True]") == "id"
    assert clean_field_path("[version=2.0].[type=Order].[type=long].id") == "id"
    # Nothing but path tokens: fall back to the raw path instead of an empty name.
    # "[version=2.0]" contains a dot, so its tail must not be taken as the name.
    assert clean_field_path("[type=record]") == "[type=record]"
    assert (
        clean_field_path("[version=2.0].[type=Order]") == "[version=2.0].[type=Order]"
    )


def test_is_overflow_value():
    assert not is_overflow_value(42)
    assert not is_overflow_value("test")
    assert not is_overflow_value(True)

    # Legitimate sentinel-looking values must NOT be treated as special anymore.
    assert not is_overflow_value(-1)
    assert not is_overflow_value(2147483647)

    # Only values that would overflow float64 aggregation are excluded.
    assert is_overflow_value(9.223372036854776e18)


def test_process_field_statistics(profiler, sample_data):
    score_values = [sample["score"] for sample in sample_data if "score" in sample]
    stats = profiler._process_field_statistics("score", score_values)

    assert stats.field_path == "score"
    assert (stats.data_type or "").upper() in ["NUMERIC", "NUMBER", "FLOAT"]
    assert stats.null_count == 0
    assert stats.min_value == 0
    assert stats.max_value == 92.0
    assert stats.mean_value is not None
    assert stats.median_value is not None

    name_values = [sample.get("name") for sample in sample_data if "name" in sample]
    stats = profiler._process_field_statistics("name", name_values)

    assert stats.field_path == "name"
    assert (stats.data_type or "").upper() in ["STRING", "TEXT", "VARCHAR"]
    assert stats.null_count == 1
    assert stats.null_proportion == 0.2

    active_values = [sample["active"] for sample in sample_data if "active" in sample]
    stats = profiler._process_field_statistics("active", active_values)
    assert stats.field_path == "active"
    assert stats.null_count == 0


def test_histogram_generation(profiler):
    # 10 evenly spaced values over [0, 9] into 5 buckets.
    histogram = profiler._create_histogram([float(i) for i in range(10)], max_buckets=5)

    assert histogram is not None
    # N buckets => N+1 boundaries and N heights.
    assert len(histogram.boundaries) == 6
    assert len(histogram.heights) == 5
    # Boundaries span the value range and increase monotonically.
    assert [float(b) for b in histogram.boundaries] == [0.0, 1.8, 3.6, 5.4, 7.2, 9.0]
    # Heights are normalized frequencies that sum to 1.0.
    assert sum(histogram.heights) == pytest.approx(1.0)


def test_histogram_generation_degenerate_inputs(profiler):
    # Too few values or a zero-width range yields no histogram.
    assert profiler._create_histogram([5.0]) is None
    assert profiler._create_histogram([5.0, 5.0, 5.0]) is None


def test_histogram_independent_of_distinct_count(sample_data, schema_metadata):
    # Histograms must render even with distinct-count disabled.
    config = ProfilerConfig(
        include_field_histogram=True,
        include_field_distinct_count=False,
    )
    profiler = KafkaProfiler(config)

    result = profiler.generate_dataset_profile(
        cast(List[Dict[str, Any]], sample_data), schema_metadata
    )

    assert result.fieldProfiles is not None
    score = next(p for p in result.fieldProfiles if "score" in (p.fieldPath or ""))
    assert score.histogram is not None
    assert score.uniqueCount is None


def test_profile_samples(profiler, sample_data, schema_metadata):
    result = profiler.generate_dataset_profile(
        cast(List[Dict[str, Any]], sample_data), schema_metadata
    )
    assert isinstance(result, DatasetProfileClass)
    assert result.fieldProfiles is not None


def test_value_frequencies(profiler, sample_data):
    active_values = [sample["active"] for sample in sample_data if "active" in sample]
    stats = profiler._process_field_statistics("active", active_values)

    assert stats.distinct_value_frequencies is not None
    assert len(stats.distinct_value_frequencies) == 2
    assert stats.distinct_value_frequencies.get("True") == 3
    assert stats.distinct_value_frequencies.get("False") == 2


@patch("random.sample")
def test_sample_values(mock_random_sample, profiler):
    mock_random_sample.return_value = [0, 2, 4]
    values: List[Union[str, int, float, bool, None]] = [
        "value1",
        "value2",
        "value3",
        "value4",
        "value5",
    ]
    samples = profiler._get_sample_values(values, max_samples=3)

    assert len(samples) == 3
    assert samples[0] == "value1"
    assert samples[1] == "value3"
    assert samples[2] == "value5"
    assert profiler._get_sample_values([], max_samples=3) == []


def test_profile_topic_static_method(sample_data, schema_metadata):
    config = ProfilerConfig(enabled=True)

    result = KafkaProfiler.profile_topic(
        "test_topic", sample_data, schema_metadata, config
    )

    assert result is not None
    assert isinstance(result, DatasetProfileClass)
    assert result.partitionSpec is not None
    assert "SAMPLE" in result.partitionSpec.partition
    assert str(len(sample_data)) in result.partitionSpec.partition

    assert (
        KafkaProfiler.profile_topic("empty_topic", [], schema_metadata, config) is None
    )


def test_profile_topic_recursion_error_handling():
    config = ProfilerConfig(enabled=True, nested_field_max_depth=1)
    deeply_nested_sample: Dict[str, Any] = {
        "level1": {"level2": {"level3": {"level4": "value"}}}
    }
    # max_depth=1 must truncate the nesting into a profile rather than recursing
    # forever or crashing.
    result = KafkaProfiler.profile_topic(
        "nested_topic", [deeply_nested_sample], None, config
    )
    assert isinstance(result, DatasetProfileClass)
    assert result.fieldProfiles


def test_profiling_config_inheritance():
    config = ProfilerConfig(
        enabled=True,
        turn_off_expensive_profiling_metrics=True,
        field_sample_values_limit=10,
        max_number_of_fields_to_profile=5,
        profile_nested_fields=True,
    )
    profiler = KafkaProfiler(config)

    assert profiler._expensive_profiling_disabled
    assert profiler.profiler_config.field_sample_values_limit == 10
    assert profiler.profiler_config.max_number_of_fields_to_profile == 5
    assert profiler.profiler_config.profile_nested_fields


def test_flatten_json_max_depth():
    from datahub.ingestion.source.kafka.kafka_utils import flatten_json

    nested_data: Dict[str, Any] = {
        "level1": {"level2": {"level3": {"level4": "deep_value"}}}
    }
    flattened = flatten_json(nested_data, max_depth=2)

    assert "level1.level2" in flattened
    for key in flattened:
        assert key.count(".") <= 1


def test_expensive_profiling_limits():
    config = ProfilerConfig(
        enabled=True,
        turn_off_expensive_profiling_metrics=True,
        max_number_of_fields_to_profile=2,
    )
    profiler = KafkaProfiler(config)

    field_values: dict[str, List[Any]] = {
        "field1": [1, 2, 3],
        "field2": ["a", "b", "c"],
        "field3": [True, False, True],
        "field4": [1.1, 2.2, 3.3],
    }
    processed_fields = [
        profiler._process_field_statistics(name, vals)
        for name, vals in field_values.items()
    ]

    assert len(processed_fields) > 0
    assert len(processed_fields[-1].sample_values) == 0


KEY_SCHEMA = json.dumps(
    {"type": "record", "name": "OrderKey", "fields": [{"name": "id", "type": "long"}]}
)
# Field paths exactly as the registry emits them: key fields carry [key=True].
KEY_ID = "[version=2.0].[key=True].[type=OrderKey].[type=long].id"
VALUE_ID = "[version=2.0].[type=Order].[type=long].id"
VALUE_NAME = "[version=2.0].[type=Order].[type=string].name"


def _registry_schema(key_schema: Optional[str] = KEY_SCHEMA) -> SchemaMetadataClass:
    return SchemaMetadataClass(
        schemaName="orders",
        platform="urn:li:dataPlatform:kafka",
        version=0,
        hash="",
        platformSchema=KafkaSchemaClass(documentSchema="{}", keySchema=key_schema),
        fields=[
            SchemaFieldClass(
                fieldPath=KEY_ID,
                type=SchemaFieldDataTypeClass(type=NumberTypeClass()),
                nativeDataType="long",
            ),
            SchemaFieldClass(
                fieldPath=VALUE_ID,
                type=SchemaFieldDataTypeClass(type=NumberTypeClass()),
                nativeDataType="long",
            ),
            SchemaFieldClass(
                fieldPath=VALUE_NAME,
                type=SchemaFieldDataTypeClass(type=StringTypeClass()),
                nativeDataType="string",
            ),
        ],
    )


def _paths(profile: DatasetProfileClass) -> Set[str]:
    return {f.fieldPath for f in profile.fieldProfiles or []}


def _profile_nested_messages(
    make_kafka_source: SourceFactory, nested_name: str
) -> DatasetProfileClass:
    schema_json = json.dumps(
        {
            "type": "record",
            "name": "MyRecord",
            "fields": [
                {"name": "col_a", "type": "long"},
                {
                    "name": "nested",
                    "type": {
                        "type": "record",
                        "name": "MyNested",
                        "fields": [{"name": nested_name, "type": "long"}],
                    },
                },
            ],
        }
    )
    samples, metadata, config = _sample_profile_messages(
        make_kafka_source,
        Schema(schema_str=schema_json, schema_type="AVRO"),
        [{"col_a": i, "nested": {nested_name: 1000 + i}} for i in range(1, 4)],
    )
    assert len(metadata.fields) == 3
    assert {
        (sample["col_a"], sample[f"nested.{nested_name}"]) for sample in samples
    } == {("1", "1001"), ("2", "1002"), ("3", "1003")}
    profile = KafkaProfiler.profile_topic(
        metadata.schemaName, samples, metadata, config
    )
    assert profile is not None
    return profile


def _sample_profile_messages(
    make_kafka_source: SourceFactory, schema: Schema, messages: List[Dict[str, Any]]
) -> tuple[List[Dict[str, MessageValue]], SchemaMetadataClass, ProfilerConfig]:
    topic = "my_topic"
    source = make_kafka_source(
        {"profiling": {"enabled": True, "sample_size": 10, "batch_size": 10}}
    )
    registry = source.schema_registry_client
    assert isinstance(registry, ConfluentSchemaRegistry)
    fields = registry._get_schema_fields(topic, schema, is_key_schema=False)
    metadata = registry.build_schema_metadata_with_key(
        topic, make_data_platform_urn("kafka"), schema, fields, None, []
    )
    assert metadata is not None
    writer = None
    if schema.schema_type == "AVRO":
        assert schema.schema_str is not None
        writer = avro.io.DatumWriter(avro.schema.parse(schema.schema_str))
    wire_messages = []
    for i, message in enumerate(messages):
        if writer is not None:
            buffer = io.BytesIO()
            writer.write(message, avro.io.BinaryEncoder(buffer))
            payload = b"\x00\x00\x00\x00\x01" + buffer.getvalue()
        else:
            payload = json.dumps(message).encode()
        wire_messages.append(FakeMessage(payload, offset=i))

    consumer = FakeConsumer([wire_messages], partitions={0: (0, len(messages))})
    samples = source.get_sample_messages(
        topic,
        consumer=consumer,  # type: ignore[arg-type]
        schema_metadata=metadata,
    )
    assert samples is not None and len(samples) == len(messages)
    return samples, metadata, source.source_config.profiling


@pytest.mark.parametrize("nested_name", ["col_a", "col_b"])
def test_nested_fields_have_separate_profiles(
    make_kafka_source: SourceFactory, nested_name: str
) -> None:
    profile = _profile_nested_messages(make_kafka_source, nested_name)
    prefix = "[version=2.0].[type=MyRecord]"
    top_path = f"{prefix}.[type=long].col_a"
    nested_path = f"{prefix}.[type=MyNested].nested.[type=long].{nested_name}"
    assert _paths(profile) == {top_path, nested_path}
    assert profile.columnCount == 2
    by_path = {f.fieldPath: f for f in profile.fieldProfiles or []}
    assert (by_path[nested_path].min, by_path[nested_path].max) == ("1001.0", "1003.0")


def test_nested_values_do_not_change_top_level_statistics(
    make_kafka_source: SourceFactory,
) -> None:
    profile = _profile_nested_messages(make_kafka_source, "col_a")
    by_path = {f.fieldPath: f for f in profile.fieldProfiles or []}
    top_field = by_path["[version=2.0].[type=MyRecord].[type=long].col_a"]
    assert (top_field.min, top_field.max) == ("1.0", "3.0")
    assert top_field.uniqueCount == 3
    assert sorted(top_field.sampleValues or []) == ["1", "2", "3"]


@pytest.mark.parametrize("schema_type", ["AVRO", "JSON"])
def test_array_records_profile_their_schema_fields(
    make_kafka_source: SourceFactory, schema_type: str
) -> None:
    schema: Dict[str, object]
    if schema_type == "AVRO":
        schema = {
            "name": "Order",
            "type": "record",
            "fields": [
                {
                    "name": "items",
                    "type": {
                        "type": "array",
                        "items": {
                            "name": "Item",
                            "type": "record",
                            "fields": [
                                {"name": "qty", "type": "long"},
                                {"name": "item", "type": "long"},
                            ],
                        },
                    },
                },
            ],
        }
        prefix = "[version=2.0].[type=Order].[type=array].[type=Item].items.[type=long]"
    else:
        schema = {
            "title": "Order",
            "type": "object",
            "properties": {
                "items": {
                    "type": "array",
                    "items": {
                        "title": "Entry",
                        "type": "object",
                        "properties": {
                            "qty": {"type": "integer"},
                            "item": {"type": "integer"},
                        },
                    },
                },
            },
        }
        prefix = "[version=2.0].[type=Order].[type=array].items.[type=Entry].Entry.[type=integer]"
    samples, metadata, config = _sample_profile_messages(
        make_kafka_source,
        Schema(schema_str=json.dumps(schema), schema_type=schema_type),
        [
            {"items": [{"qty": 10, "item": 100}, {"qty": 20, "item": 200}]},
            {"items": [{"qty": 12, "item": 120}, {"qty": 22, "item": 220}]},
        ],
    )
    assert samples[0]["items[0].item.item"] == "100"
    profile = KafkaProfiler.profile_topic(
        metadata.schemaName, samples, metadata, config
    )
    assert profile is not None
    assert {f.fieldPath: (f.min, f.max) for f in profile.fieldProfiles or []} == {
        f"{prefix}.qty": ("10.0", "22.0"),
        f"{prefix}.item": ("100.0", "220.0"),
    }


@pytest.mark.parametrize("schema_type", ["AVRO", "JSON"])
def test_primitive_and_nested_arrays_profile_their_schema_fields(
    make_kafka_source: SourceFactory, schema_type: str
) -> None:
    schema: Dict[str, object]
    counts: Dict[str, object]
    if schema_type == "AVRO":
        counts = {"type": "array", "items": "long"}
        schema = {
            "name": "Order",
            "type": "record",
            "fields": [
                {"name": "counts", "type": counts},
                {"name": "matrix", "type": {"type": "array", "items": counts}},
            ],
        }
        counts_path = "[type=array].[type=long].counts"
        matrix_path = "[type=array].[type=array].[type=long].matrix"
    else:
        counts = {"type": "array", "items": {"type": "integer"}}
        schema = {
            "title": "Order",
            "type": "object",
            "properties": {
                "counts": counts,
                "matrix": {"type": "array", "items": counts},
            },
        }
        counts_path = "[type=array].counts.[type=integer].integer"
        matrix_path = "[type=array].matrix.[type=array].array.[type=integer].integer"
    samples, metadata, config = _sample_profile_messages(
        make_kafka_source,
        Schema(schema_str=json.dumps(schema), schema_type=schema_type),
        [{"counts": [1, 3], "matrix": [[10, 20], [30]]}],
    )
    assert samples[0]["counts[0]"] == "1"
    assert samples[0]["matrix[0].item[0]"] == "10"
    profile = KafkaProfiler.profile_topic(
        metadata.schemaName, samples, metadata, config
    )
    assert profile is not None
    prefix = "[version=2.0].[type=Order]"
    by_path = {f.fieldPath: f for f in profile.fieldProfiles or []}
    assert by_path.keys() == {f"{prefix}.{counts_path}", f"{prefix}.{matrix_path}"}
    assert {
        path: sorted(field.sampleValues or []) for path, field in by_path.items()
    } == {
        f"{prefix}.{counts_path}": ["1", "3"],
        f"{prefix}.{matrix_path}": ["10", "20", "30"],
    }


def test_nullable_json_array_profiles_its_schema_fields(
    make_kafka_source: SourceFactory,
) -> None:
    schema = {
        "title": "Order",
        "type": "object",
        "properties": {
            "lines": {
                "anyOf": [
                    {"type": "array", "items": {"$ref": "#/$defs/Line"}},
                    {"type": "null"},
                ]
            }
        },
        "$defs": {
            "Line": {
                "title": "Line",
                "type": "object",
                "properties": {"qty": {"type": "integer"}},
            }
        },
    }
    samples, metadata, config = _sample_profile_messages(
        make_kafka_source,
        Schema(schema_str=json.dumps(schema), schema_type="JSON"),
        [
            {"lines": [{"qty": 10}, {"qty": 20}]},
            {"lines": [{"qty": 5}]},
            {"lines": []},
            {"lines": None},
        ],
    )
    prefix = "[version=2.0].[type=Order].[type=union]"
    lines_path = f"{prefix}.[type=array].lines"
    assert isinstance(
        next(f.type.type for f in metadata.fields if f.fieldPath == lines_path),
        UnionTypeClass,
    )
    assert samples[0]["lines[0].item.qty"] == "10"
    profile = KafkaProfiler.profile_topic(
        metadata.schemaName, samples, metadata, config
    )
    assert profile is not None
    assert {f.fieldPath: (f.min, f.max) for f in profile.fieldProfiles or []} == {
        f"{prefix}.lines": (None, None),
        f"{lines_path}.[type=Line].Line.[type=integer].qty": ("5.0", "20.0"),
    }


def test_avro_map_records_profile_their_schema_fields(
    make_kafka_source: SourceFactory,
) -> None:
    schema = {
        "name": "Order",
        "type": "record",
        "fields": [
            {
                "name": "by_id",
                "type": {
                    "type": "map",
                    "values": {
                        "name": "V",
                        "type": "record",
                        "fields": [{"name": "z", "type": "long"}],
                    },
                },
            },
        ],
    }
    samples, metadata, config = _sample_profile_messages(
        make_kafka_source,
        Schema(schema_str=json.dumps(schema), schema_type="AVRO"),
        [
            {"by_id": {"k0": {"z": 10}, "k1": {"z": 20}}},
            {"by_id": {"k2": {"z": 5}}},
            {"by_id": {}},
        ],
    )
    assert samples[0]["by_id.k0.z"] == "10"
    profile = KafkaProfiler.profile_topic(
        metadata.schemaName, samples, metadata, config
    )
    assert profile is not None
    assert {f.fieldPath: (f.min, f.max) for f in profile.fieldProfiles or []} == {
        "[version=2.0].[type=Order].[type=map].[type=V].by_id.[type=long].z": (
            "5.0",
            "20.0",
        ),
    }


@pytest.mark.parametrize(
    ("path", "expected"),
    [("", ""), ("[version=2.0].[key=True]", ""), ("col_a", "col_a")],
)
def test_array_sample_key_without_array(path: str, expected: str) -> None:
    assert _array_sample_key(path, json_schema=False, array_paths=set()) == expected


def test_missing_sample_path_keeps_ambiguous_or_unknown_leaf() -> None:
    metadata = _registry_schema()
    paths = [
        f"[version=2.0].[type=Order].{parent}.[type=long].qty" for parent in ("a", "b")
    ]
    key_only = "[version=2.0].[key=True].[type=OrderKey].[type=long].key_only"
    for path in [*paths, key_only]:
        metadata.fields.append(
            SchemaFieldClass(
                fieldPath=path,
                type=SchemaFieldDataTypeClass(type=NumberTypeClass()),
                nativeDataType="long",
            )
        )
    profile = KafkaProfiler(ProfilerConfig()).generate_dataset_profile(
        [
            {
                "a.qty": 1,
                "b.qty": 2,
                "other.qty": 3,
                "other.unlisted": 4,
                "key.name": "x",
                "other.key_only": 5,
            }
        ],
        metadata,
    )
    assert _paths(profile) == {
        *paths,
        "other.qty",
        "other.unlisted",
        "key.name",
        "other.key_only",
    }


@pytest.mark.parametrize("num_fields", [10, 150])
def test_normalizes_schema_paths_once_per_topic(
    num_fields: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    schema = json.dumps(
        {
            "type": "record",
            "name": "MyRecord",
            "fields": [
                {"name": f"col_{i}", "type": ["null", "string"]}
                for i in range(num_fields)
            ],
        }
    )
    metadata = SchemaMetadataClass(
        schemaName="my_topic",
        platform=make_data_platform_urn("kafka"),
        version=0,
        hash="",
        platformSchema=KafkaSchemaClass(documentSchema=schema),
        fields=avro_schema_to_mce_fields(schema),
    )
    config = KafkaSourceConfig.model_validate(
        {"connection": {"bootstrap": "localhost:9092"}, "profiling": {"enabled": True}}
    ).profiling
    samples: List[Dict[str, MessageValue]] = [
        {"offset": row, **{f"col_{i}": f"value_{row}" for i in range(num_fields)}}
        for row in range(config.sample_size)
    ]
    clean_calls = 0

    def counting_clean_field_path(path: str) -> str:
        nonlocal clean_calls
        clean_calls += 1
        return clean_field_path(path)

    monkeypatch.setattr(
        "datahub.ingestion.source.kafka.kafka_profiler.clean_field_path",
        counting_clean_field_path,
    )
    profile = KafkaProfiler.profile_topic("my_topic", samples, metadata, config)

    assert profile is not None
    assert _paths(profile) == {field.fieldPath for field in metadata.fields}
    assert profile.columnCount == num_fields
    assert all(
        field.uniqueCount == config.sample_size for field in profile.fieldProfiles or []
    )
    assert clean_calls <= num_fields


def test_sampled_fields_map_onto_registry_field_paths():
    """Samples look like what the source's sampler produces: Kafka metadata plus
    "key."-prefixed key fields. Key and value both have an "id" field, which
    must land on their own schema paths rather than being merged."""
    samples: List[Dict[str, Any]] = [
        {
            "offset": i,
            "timestamp": "2024-01-01T00:00:00",
            "key.id": i,
            "id": 100 + i,
            "name": f"n{i}",
        }
        for i in range(3)
    ]

    profile = KafkaProfiler(ProfilerConfig()).generate_dataset_profile(
        samples, _registry_schema()
    )

    assert _paths(profile) == {KEY_ID, VALUE_ID, VALUE_NAME}
    by_path = {f.fieldPath: f for f in profile.fieldProfiles or []}
    assert by_path[KEY_ID].max == "2.0"
    assert by_path[VALUE_ID].min == "100.0"


def test_scalar_key_maps_onto_the_single_key_field():
    samples: List[Dict[str, Any]] = [
        {"offset": 0, "timestamp": "2024-01-01T00:00:00", "key": 7, "name": "x"}
    ]

    profile = KafkaProfiler(ProfilerConfig()).generate_dataset_profile(
        samples, _registry_schema()
    )

    assert _paths(profile) == {KEY_ID, VALUE_NAME}


def test_nested_key_fields_have_separate_profiles() -> None:
    metadata = _registry_schema()
    nested_key_id = "[version=2.0].[key=True].[type=OrderKey].nested.[type=long].id"
    metadata.fields.append(
        SchemaFieldClass(
            fieldPath=nested_key_id,
            type=SchemaFieldDataTypeClass(type=NumberTypeClass()),
            nativeDataType="long",
        )
    )
    profile = KafkaProfiler(ProfilerConfig()).generate_dataset_profile(
        [{"key.id": 1, "key.nested.id": 2, "id": 3, "unlisted.id": 4}], metadata
    )

    by_path = {f.fieldPath: f for f in profile.fieldProfiles or []}
    assert {path: stats.max for path, stats in by_path.items()} == {
        KEY_ID: "1.0",
        nested_key_id: "2.0",
        VALUE_ID: "3.0",
        "unlisted.id": "4.0",
    }


def test_key_fields_without_schema_keep_their_prefix():
    """Kafka metadata is never profiled as a field; keys keep a visible prefix."""
    samples: List[Dict[str, Any]] = [
        {"offset": 0, "timestamp": "t", "key.id": 1, "name": "x"},
        {"offset": 1, "timestamp": "t", "key": "k", "name": "y"},
    ]

    profile = KafkaProfiler(ProfilerConfig()).generate_dataset_profile(samples, None)

    assert _paths(profile) == {"key.id", "key", "name"}


def test_unparseable_key_schema_does_not_abort_profiling():
    profile = KafkaProfiler(ProfilerConfig()).generate_dataset_profile(
        [{"id": 1, "name": "a"}], _registry_schema(key_schema="{not avro")
    )

    assert _paths(profile) == {VALUE_ID, VALUE_NAME}


def test_profile_topic_reports_samples_it_could_not_process():
    """A non-dict sample is counted as skipped and warned about, not fatal."""
    report = KafkaSourceReport()
    samples = cast(List[Dict[str, Any]], [{"a": 1}, "not a dict"])

    profile = KafkaProfiler.profile_topic(
        "orders", samples, None, ProfilerConfig(), report=report
    )

    assert profile is not None
    assert _paths(profile) == {"a"}
    assert report.profiling_samples_skipped == 1
    assert report.warnings


def test_profile_topic_turns_recursion_error_into_runtime_error():
    with (
        patch.object(
            KafkaProfiler, "_calculate_field_stats", side_effect=RecursionError("deep")
        ),
        pytest.raises(RuntimeError),
    ):
        KafkaProfiler.profile_topic("orders", [{"a": 1}], None, ProfilerConfig())


def test_numeric_schema_field_tolerates_string_encoded_values():
    """JSON producers often quote numbers; a numeric schema field must still get
    stats from the parseable values and ignore the junk. Nothing numeric at
    all means no stats rather than a crash or bogus zeros."""
    schema = SchemaMetadataClass(
        schemaName="orders",
        platform="urn:li:dataPlatform:kafka",
        version=0,
        hash="",
        platformSchema=KafkaSchemaClass(documentSchema="{}"),
        fields=[
            SchemaFieldClass(
                fieldPath="amount",
                type=SchemaFieldDataTypeClass(type=NumberTypeClass()),
                nativeDataType="double",
            ),
            SchemaFieldClass(
                fieldPath="count",
                type=SchemaFieldDataTypeClass(type=NumberTypeClass()),
                nativeDataType="long",
            ),
        ],
    )
    samples: List[Dict[str, Any]] = [
        {"amount": "1.5", "count": "x"},
        {"amount": "abc", "count": "y"},
        {"amount": "NaN", "count": "z"},
        {"amount": "4.5", "count": "w"},
    ]

    profile = KafkaProfiler(
        ProfilerConfig(include_field_histogram=True)
    ).generate_dataset_profile(samples, schema)

    by_path = {f.fieldPath: f for f in profile.fieldProfiles or []}
    assert by_path["amount"].min == "1.5"
    assert by_path["amount"].max == "4.5"
    assert by_path["amount"].histogram is not None
    assert by_path["count"].min is None
    assert by_path["count"].histogram is None


def test_quantiles_are_reported_when_enabled():
    samples: List[Dict[str, Any]] = [{"n": i} for i in range(1, 9)]

    profile = KafkaProfiler(
        ProfilerConfig(include_field_quantiles=True)
    ).generate_dataset_profile(samples)

    [n] = profile.fieldProfiles or []
    assert [(q.quantile, q.value) for q in n.quantiles or []] == [
        ("0.25", "3.0"),
        ("0.5", "5.0"),
        ("0.75", "7.0"),
    ]


def test_numeric_helpers_ignore_non_numeric_inputs():
    assert filter_numeric_values([None, "x", "2", 3]) == [2.0, 3.0]
    assert calculate_standard_deviation([1.0]) is None
