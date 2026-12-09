import json
import logging
import os
import re
import subprocess
import sys
import time
from pathlib import Path
from typing import Callable, Dict

import pytest
import requests_mock
import time_machine
import yaml
from confluent_kafka import Consumer
from confluent_kafka.avro import AvroProducer
from confluent_kafka.schema_registry import (
    Schema,
    SchemaReference,
    SchemaRegistryClient,
)

from datahub.configuration.common import ConfigurationError
from datahub.ingestion.api.source import SourceCapability
from datahub.ingestion.run.pipeline import Pipeline
from datahub.ingestion.source.kafka.kafka import KafkaSource, KafkaSourceConfig
from datahub.testing import mce_helpers
from tests.integration.kafka import oauth  # type: ignore
from tests.test_helpers import test_connection_helpers
from tests.test_helpers.click_helpers import run_datahub_cmd
from tests.test_helpers.docker_helpers import wait_for_port

pytestmark = pytest.mark.integration_batch_4

FROZEN_TIME = "2020-04-14 07:00:00"

CATALOG_STUB_URL = "https://psrc-stub.us-east-1.aws.confluent.cloud"

CATALOG_TOPICS = [
    {
        "name": "key_value_topic",
        "qualifiedName": "lkc-stub:key_value_topic",
        "logical_cluster_id": "lkc-stub",
        "owner": "Ada Lovelace",
        "ownerEmail": "ada@example.com",
        "description": "Curated in the Stream Catalog",
        "createTime": "2024-12-05T12:28:00Z",
        "updateTime": "2025-08-21T16:22:00Z",
        "tags": ["PII", "Tier1"],
        "business_metadata": [
            {"name": "owning_team", "value": "payments"},
            {"name": "retention_days", "value": 30},
        ],
    },
    {
        # No schema doc of its own, so the catalog description is the one that
        # lands. key_value_topic is the converse: its Avro doc keeps precedence.
        "name": "numeric_topic",
        "qualifiedName": "lkc-stub:numeric_topic",
        "logical_cluster_id": "lkc-stub",
        "owner": None,
        "ownerEmail": None,
        "description": "Curated in the Stream Catalog",
        "tags": None,
        "business_metadata": None,
    },
    {
        # Owned by name only: no email means no resolvable user, so no owner is
        # emitted and the topic is counted in catalog_owners_without_email.
        "name": "value_topic",
        "qualifiedName": "lkc-stub:value_topic",
        "logical_cluster_id": "lkc-stub",
        "owner": "Grace Hopper",
        "ownerEmail": None,
        "description": None,
        "tags": None,
        "business_metadata": [{"name": "owning_team", "value": "analytics"}],
    },
    {
        "name": "topic_not_on_this_broker",
        "qualifiedName": "lkc-stub:topic_not_on_this_broker",
        "logical_cluster_id": "lkc-stub",
        "owner": None,
        "ownerEmail": None,
        "description": None,
        "tags": ["Deprecated"],
        "business_metadata": None,
    },
]


INLINED_PAGINATION_RE = re.compile(r"kafka_topic\(limit: \d+, offset: \d+\)")
IDENTIFIER_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
# The live catalog rejects the whole query on a single unknown field, so the stub
# must too: `logical_cluster_id` is the real name and `clusterId` 400s in production.
TOPIC_QUERY_KNOWN_FIELDS = frozenset(
    {
        "kafka_topic",
        "limit",
        "offset",
        "name",
        "qualifiedName",
        "logical_cluster_id",
        "source_topic",
        "owner",
        "ownerEmail",
        "description",
        "createTime",
        "updateTime",
        "tags",
        "business_metadata",
        "value",
    }
)


def _pagination_is_inlined(request: requests_mock.request._RequestObjectProxy) -> bool:
    body = request.json()
    query = body.get("query", "")
    unknown = sorted(set(IDENTIFIER_RE.findall(query)) - TOPIC_QUERY_KNOWN_FIELDS)
    assert not unknown, f"unknown field(s) in TOPIC_CATALOG_QUERY: {unknown}"
    return "variables" not in body and bool(INLINED_PAGINATION_RE.search(query))


def _is_non_inlined_pagination(
    request: requests_mock.request._RequestObjectProxy,
) -> bool:
    return not _pagination_is_inlined(request)


@pytest.fixture(scope="module")
def test_resources_dir(pytestconfig):
    return pytestconfig.rootpath / "tests/integration/kafka"


@pytest.fixture(scope="module")
def mock_kafka_service(docker_compose_runner, test_resources_dir):
    print("\nStarting Kafka test services...")

    with docker_compose_runner(
        test_resources_dir / "docker-compose.yml", "kafka"
    ) as docker_services:
        print("Waiting for Kafka broker and Schema Registry...")
        try:
            wait_for_port(docker_services, "test_zookeeper", 52181, timeout=180)
            wait_for_port(docker_services, "test_broker", 29092, timeout=180)
            wait_for_port(docker_services, "test_schema_registry", 8081, timeout=180)

            print("Setting up test data...")
            command = f"{test_resources_dir}/send_records.sh {test_resources_dir}"

            # Pass the current Python executable to the script
            env = os.environ.copy()
            env["DATAHUB_TEST_PYTHON"] = sys.executable

            try:
                result = subprocess.run(
                    command,
                    shell=True,
                    check=True,
                    timeout=60,
                    capture_output=True,
                    text=True,
                    env=env,
                )
                print(f"Data generation stdout:\n{result.stdout}")
                if result.stderr:
                    print(f"Data generation stderr:\n{result.stderr}")

            except subprocess.TimeoutExpired:
                pytest.fail("Data generation timed out after 60 seconds")
            except subprocess.CalledProcessError as e:
                pytest.fail(
                    f"Data generation failed: {str(e)}\nStdout: {e.stdout}\nStderr: {e.stderr}"
                )
            except Exception as e:
                pytest.fail(f"Data generation failed unexpectedly: {str(e)}")

            print("Waiting for data to be available...")
            time.sleep(15)
            print("Kafka setup complete")
            yield docker_services

        except Exception as e:
            pytest.fail(f"Kafka setup failed: {str(e)}")


@pytest.mark.parametrize("approach", ["kafka_without_schemas", "kafka"])
@time_machine.travel(FROZEN_TIME, tick=False)
def test_kafka_ingest(
    mock_kafka_service, test_resources_dir, pytestconfig, tmp_path, mock_time, approach
):
    # Run the metadata ingestion pipeline.
    config_file = (test_resources_dir / f"{approach}_to_file.yml").resolve()
    run_datahub_cmd(["ingest", "-c", f"{config_file}"], tmp_path=tmp_path)

    # Verify the output.
    mce_helpers.check_golden_file(
        pytestconfig,
        output_path=tmp_path / f"{approach}_mces.json",
        golden_path=test_resources_dir / f"{approach}_mces_golden.json",
        ignore_paths=[],
    )


@time_machine.travel(FROZEN_TIME, tick=False)
@pytest.mark.usefixtures("mock_kafka_service", "mock_time")
def test_kafka_ingest_with_schema_references(
    test_resources_dir: Path, pytestconfig: pytest.Config, tmp_path: Path
) -> None:
    registry_url = "http://localhost:28081"
    registry = SchemaRegistryClient({"url": registry_url})
    output = tmp_path / "kafka_with_references_mces.json"
    registered_subjects: list[str] = []

    def register(subject: str, schema: Schema) -> None:
        registry.register_schema(subject, schema)
        if subject not in registered_subjects:
            registered_subjects.append(subject)

    try:
        leaf_fields = [{"name": "count", "type": "int"}]
        leaf = {
            "type": "record",
            "name": "example.Detail",
            "fields": leaf_fields,
        }
        register("example-avro-detail", Schema(json.dumps(leaf), "AVRO"))
        register(
            "example-avro-value",
            Schema(
                json.dumps(
                    {
                        "type": "record",
                        "name": "example.Value",
                        "doc": "Example event",
                        "fields": [
                            {"name": "union_value", "type": ["null", "example.Detail"]},
                            {
                                "name": "array_value",
                                "type": {"type": "array", "items": "example.Detail"},
                            },
                            {
                                "name": "map_value",
                                "type": {"type": "map", "values": "example.Detail"},
                            },
                        ],
                    }
                ),
                "AVRO",
                [
                    SchemaReference(
                        name="example.Detail", subject="example-avro-detail", version=1
                    )
                ],
            ),
        )
        register(
            "example-avro-detail",
            Schema(
                json.dumps(
                    {
                        **leaf,
                        "fields": [
                            *leaf_fields,
                            {"name": "added_later", "type": "int", "default": 0},
                        ],
                    }
                ),
                "AVRO",
            ),
        )

        register(
            "example-protobuf-leaf",
            Schema('syntax = "proto3"; message Leaf { int32 count = 1; }', "PROTOBUF"),
        )
        register(
            "example-protobuf-detail",
            Schema(
                'syntax = "proto3"; import "leaf.proto"; message Detail { Leaf leaf = 1; }',
                "PROTOBUF",
                [
                    SchemaReference(
                        name="leaf.proto", subject="example-protobuf-leaf", version=1
                    )
                ],
            ),
        )
        register(
            "example-protobuf-key",
            Schema(
                'syntax = "proto3"; import "detail.proto"; message Key { Detail detail = 1; }',
                "PROTOBUF",
                [
                    SchemaReference(
                        name="detail.proto",
                        subject="example-protobuf-detail",
                        version=1,
                    )
                ],
            ),
        )
        register(
            "example-protobuf-leaf",
            Schema(
                'syntax = "proto3"; message Leaf { int32 count = 1; string added_later = 2; }',
                "PROTOBUF",
            ),
        )

        pipeline = Pipeline.create(
            {
                "run_id": "kafka-references-test",
                "source": {
                    "type": "kafka",
                    "config": {
                        "connection": {
                            "bootstrap": "localhost:29092",
                            "schema_registry_url": registry_url,
                        },
                        "topic_patterns": {"allow": ["^value_topic$"]},
                        "topic_subject_map": {
                            "value_topic-value": "example-avro-value",
                            "value_topic-key": "example-protobuf-key",
                        },
                    },
                },
                "sink": {"type": "file", "config": {"filename": str(output)}},
            }
        )
        pipeline.run()
        pipeline.raise_from_status()
        mce_helpers.check_golden_file(
            pytestconfig,
            output_path=output,
            golden_path=test_resources_dir / "kafka_with_references_mces_golden.json",
        )
    finally:
        for subject in reversed(registered_subjects):
            registry.delete_subject(subject)


@time_machine.travel(FROZEN_TIME, tick=False)
def test_kafka_confluent_catalog_ingest(
    mock_kafka_service, test_resources_dir, pytestconfig, tmp_path, mock_time
):
    config_file = (test_resources_dir / "kafka_catalog_to_file.yml").resolve()

    with requests_mock.Mocker(real_http=True) as catalog_api:
        catalog_api.post(
            f"{CATALOG_STUB_URL}/catalog/graphql",
            additional_matcher=_pagination_is_inlined,
            json={"data": {"kafka_topic": CATALOG_TOPICS}},
        )
        catalog_api.post(
            f"{CATALOG_STUB_URL}/catalog/graphql",
            additional_matcher=_is_non_inlined_pagination,
            exc=AssertionError(
                "Catalog GraphQL must inline limit/offset; variables maps are rejected"
            ),
        )
        run_datahub_cmd(["ingest", "-c", f"{config_file}"], tmp_path=tmp_path)

    mce_helpers.check_golden_file(
        pytestconfig,
        output_path=tmp_path / "kafka_catalog_mces.json",
        golden_path=test_resources_dir / "kafka_catalog_mces_golden.json",
        ignore_paths=[],
    )


@pytest.mark.parametrize(
    "config_dict, is_success",
    [
        (
            {
                "connection": {
                    "bootstrap": "localhost:29092",
                    "schema_registry_url": "http://localhost:28081",
                },
            },
            True,
        ),
        (
            {
                "connection": {
                    "bootstrap": "localhost:2909",
                    "schema_registry_url": "http://localhost:2808",
                },
            },
            False,
        ),
    ],
)
@time_machine.travel(FROZEN_TIME, tick=False)
def test_kafka_test_connection(mock_kafka_service, config_dict, is_success):
    report = test_connection_helpers.run_test_connection(KafkaSource, config_dict)
    if is_success:
        test_connection_helpers.assert_basic_connectivity_success(report)
        test_connection_helpers.assert_capability_report(
            capability_report=report.capability_report,
            success_capabilities=[SourceCapability.SCHEMA_METADATA],
        )
    else:
        test_connection_helpers.assert_basic_connectivity_failure(
            report, "Failed to get metadata"
        )
        # Add type checking for capability_report
        if (
            report.capability_report is not None
            and SourceCapability.SCHEMA_METADATA in report.capability_report
        ):
            error_msg = report.capability_report[
                SourceCapability.SCHEMA_METADATA
            ].failure_reason
            if error_msg is not None:  # Add null check for failure_reason
                assert any(
                    msg in error_msg
                    for msg in [
                        "[Errno 111] Connection refused",
                        "[Errno 61] Connection refused",
                    ]
                ), (
                    f"Error message '{error_msg}' does not contain expected connection refused error"
                )


def test_kafka_oauth_callback(mock_kafka_service, test_resources_dir, tmp_path):
    config_file = (test_resources_dir / "kafka_to_file_oauth.yml").resolve()
    log_file = tmp_path / "kafka_oauth_message.log"

    file_handler = logging.FileHandler(str(log_file))
    file_handler.setLevel(logging.DEBUG)
    root_logger = logging.getLogger()
    previous_level = root_logger.level
    root_logger.setLevel(logging.DEBUG)
    root_logger.addHandler(file_handler)

    try:
        with open(config_file) as fp:
            recipe = yaml.safe_load(fp)

        recipe["sink"]["config"]["filename"] = str(tmp_path / "kafka_mces.json")

        # confluent-kafka 2.13+ invokes oauth_cb in Consumer/AdminClient
        # constructors, before the post-construct poll() logs. The test
        # broker does not advertise OAUTHBEARER, so skip pipeline.run().
        Pipeline.create(recipe)

        log = log_file.read_text()
        assert "Initiating polling for kafka consumer" in log, (
            "Consumer polling was not initiated"
        )
        assert "Initiating polling for kafka admin client" in log, (
            "Admin polling was not initiated"
        )
        callback_count = log.count(oauth.MESSAGE)
        assert callback_count >= 2, (
            f"Expected oauth_cb for consumer and admin clients, found {callback_count}"
        )
    finally:
        root_logger.removeHandler(file_handler)
        root_logger.setLevel(previous_level)
        file_handler.close()


def test_kafka_source_oauth_cb_signature():
    with pytest.raises(
        ConfigurationError,
        match=("oauth_cb function must accept single positional argument."),
    ):
        KafkaSourceConfig.model_validate(
            {
                "connection": {
                    "bootstrap": "foobar:9092",
                    "consumer_config": {"oauth_cb": "oauth:create_token_no_args"},
                }
            }
        )

    with pytest.raises(
        ConfigurationError,
        match=("oauth_cb function must accept single positional argument."),
    ):
        KafkaSourceConfig.model_validate(
            {
                "connection": {
                    "bootstrap": "foobar:9092",
                    "consumer_config": {"oauth_cb": "oauth:create_token_only_kwargs"},
                }
            }
        )


def generate_test_messages(
    topic: str, count: int, data_generator: Callable[[int], Dict]
) -> None:
    """Helper to generate test messages with specific patterns"""
    producer = AvroProducer(
        {
            "bootstrap.servers": "localhost:29092",
            "schema.registry.url": "http://localhost:28081",
        }
    )

    for i in range(count):
        value = data_generator(i)
        producer.produce(topic=topic, value=value)
    producer.flush()


def numeric_data_generator(i: int) -> Dict:
    """Generates numeric test data with known statistical properties"""
    return {"integer_field": i, "float_field": float(i) / 2}


def null_data_generator(i: int) -> Dict:
    """Generates test data with null values in specific patterns"""
    return {
        "email": None if i % 2 == 0 else f"user{i}@example.com",
        "firstName": f"First{i}",
        "lastName": None if i % 3 == 0 else f"Last{i}",
    }


@pytest.mark.integration
def test_kafka_infrastructure_debug(mock_kafka_service, test_resources_dir):
    """Debug test to verify Kafka infrastructure is working before running profiling tests."""

    print("\nDEBUGGING KAFKA INFRASTRUCTURE")
    print("=" * 60)

    # Test 1: Verify Kafka broker connectivity
    print("1. Testing Kafka broker connectivity...")
    try:
        consumer = Consumer(
            {
                "bootstrap.servers": "localhost:29092",
                "group.id": "debug-test",
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
            }
        )

        # List topics
        topics_metadata = consumer.list_topics(timeout=10)
        topic_names = list(topics_metadata.topics.keys())
        print(f"   Connected to Kafka. Found {len(topic_names)} topics: {topic_names}")

        # Check for our expected topics
        expected_topics = ["numeric_topic", "value_topic", "key_value_topic"]
        found_topics = [t for t in expected_topics if t in topic_names]
        missing_topics = [t for t in expected_topics if t not in topic_names]

        print(f"   Expected topics found: {found_topics}")
        if missing_topics:
            print(f"   Missing topics: {missing_topics}")

        consumer.close()

    except Exception as e:
        print(f"   Kafka broker connection failed: {e}")

    # Test 2: Verify Schema Registry connectivity
    print("\n2. Testing Schema Registry connectivity...")
    try:
        schema_registry = SchemaRegistryClient({"url": "http://localhost:28081"})
        subjects = schema_registry.get_subjects()
        print(
            f"   Connected to Schema Registry. Found {len(subjects)} subjects: {subjects}"
        )

        # Check for expected schemas
        expected_subjects = [
            "numeric_topic-value",
            "value_topic-value",
            "key_value_topic-value",
            "key_value_topic-key",
        ]
        found_subjects = [s for s in expected_subjects if s in subjects]
        missing_subjects = [s for s in expected_subjects if s not in subjects]

        print(f"   Expected subjects found: {found_subjects}")
        if missing_subjects:
            print(f"   Missing subjects: {missing_subjects}")

    except Exception as e:
        print(f"   Schema Registry connection failed: {e}")

    # Test 3: Try to read messages from numeric_topic
    print("\n3. Testing message reading from numeric_topic...")
    try:
        consumer = Consumer(
            {
                "bootstrap.servers": "localhost:29092",
                "group.id": "debug-test-2",
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
            }
        )

        # Subscribe to numeric_topic
        consumer.subscribe(["numeric_topic"])

        messages_found = 0
        timeout_seconds = 10
        print(f"   Polling for messages (timeout: {timeout_seconds}s)...")

        import time

        start_time = time.time()
        while time.time() - start_time < timeout_seconds and messages_found < 5:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"   Consumer error: {msg.error()}")
                continue

            messages_found += 1
            key = msg.key()
            key_repr = (
                key.decode("utf-8", errors="replace")
                if isinstance(key, (bytes, bytearray))
                else key
            )
            value = msg.value()
            value_size = len(value) if value is not None else 0
            print(
                f"   Message {messages_found}: offset={msg.offset()}, key={key_repr}, value_size={value_size}"
            )

        consumer.close()

        if messages_found > 0:
            print(f"   Successfully read {messages_found} messages from numeric_topic")
        else:
            print("   No messages found in numeric_topic!")

    except Exception as e:
        print(f"   Message reading failed: {e}")

    print("\nInfrastructure debug complete")


def _run_kafka_profiling_pipeline(config_file, tmp_path):
    """Run the Kafka profiling pipeline and return MCEs."""
    run_datahub_cmd(["ingest", "-c", f"{config_file}"], tmp_path=tmp_path)

    output_file = tmp_path / "kafka_profiling_mces.json"
    if not output_file.exists():
        raise FileNotFoundError(f"Expected output file {output_file} was not created")

    with open(output_file, "r") as f:
        return json.load(f)


def _analyze_mce_summary(mces):
    """Analyze and print MCE summary for debugging."""
    from typing import Dict, List

    mce_summary: Dict[str, List[str]] = {}
    for mce in mces:
        if isinstance(mce, dict):
            entity_type = mce.get("entityType", "unknown")
            aspect_name = mce.get("aspectName", "unknown")
            entity_urn = mce.get("entityUrn", "unknown")

            key = f"{entity_type}:{aspect_name}"
            if key not in mce_summary:
                mce_summary[key] = []
            mce_summary[key].append(entity_urn)

    print("MCE Summary:")
    for key, urns in mce_summary.items():
        print(f"   {key}: {len(urns)} entities")
        for urn in urns[:3]:  # Show first 3 URNs
            print(f"      - {urn}")
        if len(urns) > 3:
            print(f"      ... and {len(urns) - 3} more")

    return mce_summary


def _extract_profile_aspects(mces):
    """Extract profile aspects from MCEs."""
    profile_aspects = []
    for mce in mces:
        if (
            isinstance(mce, dict)
            and mce.get("entityType") == "dataset"
            and mce.get("aspectName") == "datasetProfile"
            and mce.get("aspect", {}).get("json")
        ):
            profile_aspects.append(mce["aspect"]["json"])
    return profile_aspects


def _debug_profile_summaries(profile_aspects, mces):
    """Print debug summaries of profiles."""
    for i, profile in enumerate(profile_aspects):
        entity_urn = _find_entity_urn_for_profile(profile, mces)
        print(f"   Profile {i + 1}: {entity_urn}")
        print(f"      Column count: {profile.get('columnCount', 0)}")
        print(f"      Field profiles: {len(profile.get('fieldProfiles', []))}")

        # Show field profile summary
        _show_field_profile_summary(profile)


def _find_entity_urn_for_profile(profile, mces):
    """Find the entity URN for a given profile."""
    for mce in mces:
        if (
            mce.get("aspectName") == "datasetProfile"
            and mce.get("aspect", {}).get("json") == profile
        ):
            return mce.get("entityUrn", "unknown")
    return "unknown"


def _show_field_profile_summary(profile):
    """Show summary of field profiles."""
    for field_profile in profile.get("fieldProfiles", [])[:3]:  # First 3 fields
        field_path = field_profile.get("fieldPath", "unknown")
        has_stats = any(
            [
                field_profile.get("min") is not None,
                field_profile.get("max") is not None,
                field_profile.get("mean") is not None,
                field_profile.get("median") is not None,
            ]
        )
        print(f"         - {field_path}: {'has stats' if has_stats else 'no stats'}")


def _validate_basic_profile_structure(profile):
    """Validate basic profile structure."""
    assert "timestampMillis" in profile, "Profile missing timestampMillis"
    assert "columnCount" in profile, "Profile missing columnCount"
    assert profile["columnCount"] > 0, "Profile has no columns"
    assert "fieldProfiles" in profile, "Profile missing fieldProfiles"
    assert "partitionSpec" in profile, "Profile missing partitionSpec"
    assert profile["partitionSpec"]["partition"].startswith("SAMPLE ("), (
        "Incorrect partition spec format"
    )


def _validate_numeric_field_statistics(field_profile, field_path, config=None):
    """Validate numeric field statistics based on configuration."""
    # Define which stats are configurable
    configurable_stats = {
        "min": getattr(config, "include_field_min_value", True) if config else True,
        "max": getattr(config, "include_field_max_value", True) if config else True,
        "mean": getattr(config, "include_field_mean_value", True) if config else True,
        "median": getattr(config, "include_field_median_value", True)
        if config
        else True,
    }

    # Only require stats that are enabled in config
    required_stats = [stat for stat, enabled in configurable_stats.items() if enabled]
    available_stats = [
        stat
        for stat in required_stats
        if stat in field_profile and field_profile[stat] is not None
    ]
    missing_stats = [
        stat
        for stat in required_stats
        if stat not in field_profile or field_profile[stat] is None
    ]

    print(f"         Required stats (per config): {required_stats}")
    print(f"         Available stats: {available_stats}")
    print(f"         Missing stats: {missing_stats}")

    # Show actual values for debugging
    for stat in ["min", "max", "mean", "median"]:  # Show all for debugging
        value = field_profile.get(stat)
        enabled = configurable_stats.get(stat, False)
        print(
            f"         {stat}: {value} (type: {type(value).__name__}, enabled: {enabled})"
        )

    # Only assert if we have required stats enabled
    if required_stats:
        has_any_required_stat = any(
            key in field_profile and field_profile[key] is not None
            for key in required_stats
        )

        if not has_any_required_stat:
            print("         FAILURE DETAILS:")
            print(f"            Field path: {field_path}")
            print(f"            All field properties: {dict(field_profile)}")

        assert has_any_required_stat, (
            f"Numeric field {field_path} missing required statistical properties. "
            f"Required: {required_stats}, Available: {available_stats}, Missing: {missing_stats}, "
            f"All properties: {list(field_profile.keys())}"
        )

    # Validate standard deviation
    _validate_standard_deviation(field_profile, field_path, config)

    # Validate quantiles
    _validate_quantiles(field_profile, field_path, config)


def _validate_standard_deviation(field_profile, field_path, config=None):
    """Validate standard deviation field based on configuration."""
    # Default profiling config has include_field_stddev_value=True
    should_have_stdev = (
        getattr(config, "include_field_stddev_value", True) if config else True
    )

    if should_have_stdev:
        if "stdev" not in field_profile or field_profile["stdev"] is None:
            print(f"         Missing stdev for {field_path} (required by config)")
            available_props = [k for k, v in field_profile.items() if v is not None]
            raise AssertionError(
                f"Field {field_path} missing standard deviation. Available props: {available_props}"
            )
        else:
            print(f"         Has stdev: {field_profile['stdev']}")
    else:
        if "stdev" in field_profile and field_profile["stdev"] is not None:
            print(
                f"         Has stdev: {field_profile['stdev']} (not required by config)"
            )
        else:
            print("         No stdev (disabled in config)")


def _validate_quantiles(field_profile, field_path, config=None):
    """Validate quantiles field based on configuration."""
    # Default profiling config has include_field_quantiles=False
    should_have_quantiles = (
        getattr(config, "include_field_quantiles", False) if config else False
    )

    if should_have_quantiles:
        if "quantiles" not in field_profile or not field_profile["quantiles"]:
            print(f"         Missing quantiles for {field_path} (required by config)")
        else:
            assert isinstance(field_profile["quantiles"], list), (
                f"Field {field_path} has invalid quantiles format"
            )
            print(f"         Has quantiles: {len(field_profile['quantiles'])} items")
    else:
        if "quantiles" in field_profile and field_profile["quantiles"]:
            assert isinstance(field_profile["quantiles"], list), (
                f"Field {field_path} has invalid quantiles format"
            )
            print(
                f"         Has quantiles: {len(field_profile['quantiles'])} items (not required by config)"
            )
        else:
            print("         No quantiles (disabled in config)")


def _get_test_profiling_config():
    """Get the profiling configuration used in the test."""

    # Based on kafka_profiling_to_file.yml
    class TestConfig:
        include_field_sample_values = True
        include_field_null_count = True
        include_field_min_value = True
        include_field_max_value = True
        include_field_mean_value = True
        include_field_median_value = True
        include_field_stddev_value = True
        include_field_quantiles = True
        include_field_distinct_count = True  # Default from ProfilingConfig
        include_field_distinct_value_frequencies = True
        include_field_histogram = True

    return TestConfig()


def _validate_field_profile(field_profile):
    """Validate individual field profile."""
    assert "fieldPath" in field_profile, "Field profile missing fieldPath"

    field_path = field_profile["fieldPath"]
    print(f"      Field: {field_path}")

    # Show all available properties for debugging
    available_props = [k for k, v in field_profile.items() if v is not None]
    print(f"         Available properties: {available_props}")

    # Get the test configuration
    config = _get_test_profiling_config()

    # Check if this is a numeric field
    is_numeric_field = field_path.endswith((".id", ".value", ".count"))
    print(f"         Is numeric field: {is_numeric_field}")

    if is_numeric_field:
        _validate_numeric_field_statistics(field_profile, field_path, config)
    else:
        print("         Non-numeric field, skipping stat checks")

    # Validate common field properties
    _validate_common_field_properties(field_profile, config)


def _validate_common_field_properties(field_profile, config=None):
    """Validate common field properties based on configuration."""
    field_path = field_profile["fieldPath"]

    # Only validate sample values if they're enabled in config
    # Default profiling config has include_field_sample_values=True
    if config is None or getattr(config, "include_field_sample_values", True):
        assert "sampleValues" in field_profile, (
            f"Field {field_path} missing sample values"
        )

    # Only validate frequencies if they're enabled in config
    # Default profiling config has include_field_distinct_value_frequencies=False
    if config is None or getattr(
        config, "include_field_distinct_value_frequencies", False
    ):
        assert "distinctValueFrequencies" in field_profile, (
            f"Field {field_path} missing frequencies"
        )

    # Only validate distinct counts if they're enabled in config
    # Default profiling config has include_field_distinct_count=True
    if config is None or getattr(config, "include_field_distinct_count", True):
        if "uniqueCount" in field_profile:
            assert "uniqueProportion" in field_profile, (
                f"Field {field_path} missing uniqueProportion"
            )

    # Only validate histogram if it's enabled in config
    # Default profiling config has include_field_histogram=False
    if (
        config is None or getattr(config, "include_field_histogram", False)
    ) and field_profile.get("histogram"):
        assert all(
            key in field_profile["histogram"] for key in ["boundaries", "heights"]
        ), f"Field {field_path} has incomplete histogram"


def _validate_event_granularity(profile):
    """Validate event granularity settings."""
    assert profile["eventGranularity"]["unit"] == "SECOND", "Incorrect granularity unit"
    assert profile["eventGranularity"]["multiple"] == 30, (
        "Incorrect granularity multiple"
    )


def _assert_deterministic_count_statistics(profile_aspects):
    """numeric_topic's `count` field is seeded as i * 10 for i in 0..19, so with a
    sample_size that covers the whole topic the stats are fully determined: this
    pins exact values rather than merely checking the stats exist."""
    count_profiles = [
        field_profile
        for profile in profile_aspects
        for field_profile in profile.get("fieldProfiles", [])
        if field_profile.get("fieldPath", "").split(".")[-1] == "count"
    ]
    assert count_profiles, "Expected a profiled 'count' field for numeric_topic"

    for field_profile in count_profiles:
        assert float(field_profile["min"]) == 0.0
        assert float(field_profile["max"]) == 190.0
        assert float(field_profile["mean"]) == pytest.approx(95.0)
        assert float(field_profile["median"]) == pytest.approx(95.0)


@pytest.mark.parametrize(
    "test_case",
    [
        "numeric_profiling",  # Test numeric_topic FIRST (most likely to fail)
        "basic_profiling",  # Use value_topic
        "schema_profiling",  # Use key_value_topic
    ],
)
@time_machine.travel(FROZEN_TIME, tick=False)
@pytest.mark.integration
def test_kafka_profiling(
    mock_kafka_service, test_resources_dir, pytestconfig, tmp_path, mock_time, test_case
):
    print(f"\nTESTING KAFKA PROFILING - {test_case.upper()}")
    print("=" * 60)

    # Run the metadata ingestion pipeline with profiling enabled
    config_file = (test_resources_dir / "kafka_profiling_to_file.yml").resolve()
    print(f"Using config: {config_file}")

    mces = _run_kafka_profiling_pipeline(config_file, tmp_path)
    print(f"Total MCEs found: {len(mces)}")

    # Analyze and debug MCE summary
    mce_summary = _analyze_mce_summary(mces)

    # Extract and debug profile aspects
    profile_aspects = _extract_profile_aspects(mces)
    print(f"Profile aspects found: {len(profile_aspects)}")
    _debug_profile_summaries(profile_aspects, mces)

    # Assert we found profile data
    assert len(profile_aspects) > 0, (
        f"No profile aspects found in output! Found {len(mces)} total MCEs. MCE types: {list(mce_summary.keys())}"
    )

    # Validate each profile
    for profile in profile_aspects:
        _validate_basic_profile_structure(profile)

        # Check field profiles based on config
        print(f"   Analyzing {len(profile['fieldProfiles'])} field profiles...")
        for field_profile in profile["fieldProfiles"]:
            _validate_field_profile(field_profile)

        # Validate event granularity
        _validate_event_granularity(profile)

    # Pin the exact stats of the deterministically-seeded numeric count field.
    _assert_deterministic_count_statistics(profile_aspects)
