import json
import unittest
from hashlib import md5
from typing import Any, Callable, Dict, List, Optional
from unittest.mock import patch

import avro.schema
import pytest
from confluent_kafka.schema_registry.error import SchemaRegistryError
from confluent_kafka.schema_registry.schema_registry_client import (
    RegisteredSchema,
    Schema,
    SchemaReference,
)

from datahub.ingestion.source.confluent_schema_registry import (
    _MAX_AVRO_REFERENCE_DEPTH,
    ConfluentSchemaRegistry,
)
from datahub.ingestion.source.kafka.kafka import KafkaSourceConfig, KafkaSourceReport
from datahub.metadata.schema_classes import KafkaSchemaClass
from tests.unit.kafka.conftest import KafkaClientMocks


class ConfluentSchemaRegistryTest(unittest.TestCase):
    def test_get_schema_str_replace_confluent_ref_avro(self):
        schema_str_orig = """
        {
          "fields": [
            {
              "name": "my_field1",
              "type": "TestTopic1"
            }
          ],
          "name": "TestTopic1Val",
          "namespace": "io.acryl",
          "type": "record"
        }
        """
        schema_str_ref = """
        {
          "doc": "Sample schema to help you get started.",
          "fields": [
            {
              "doc": "The int type is a 32-bit signed integer.",
              "name": "my_field1",
              "type": "int"
            }
          ],
          "name": "TestTopic1",
          "namespace": "io.acryl",
          "type": "record"
        }
    """

        schema_str_final = (
            """
    {
      "fields": [
        {
          "name": "my_field1",
          "type": """
            + schema_str_ref
            + """
            }
          ],
          "name": "TestTopic1Val",
          "namespace": "io.acryl",
          "type": "record"
        }
        """
        )

        kafka_source_config = KafkaSourceConfig.model_validate(
            {
                "connection": {
                    "bootstrap": "localhost:9092",
                    "schema_registry_url": "http://localhost:8081",
                },
            }
        )
        confluent_schema_registry = ConfluentSchemaRegistry.create(
            kafka_source_config, KafkaSourceReport()
        )

        def new_get_latest_version(subject_name: str) -> RegisteredSchema:
            return RegisteredSchema(
                schema_id=1,
                guid=None,
                schema=Schema(schema_str=schema_str_ref, schema_type="AVRO"),
                subject="test",
                version=1,
            )

        with patch.object(
            confluent_schema_registry.schema_registry_client,
            "get_latest_version",
            new_get_latest_version,
        ):
            schema_str = (
                confluent_schema_registry.get_schema_str_replace_confluent_ref_avro(
                    # The external reference would match by name.
                    schema=Schema(
                        schema_str=schema_str_orig,
                        schema_type="AVRO",
                        references=[
                            SchemaReference(
                                name="TestTopic1", subject="schema_subject_1", version=1
                            )
                        ],
                    )
                )
            )
            assert schema_str == ConfluentSchemaRegistry._compact_schema(
                schema_str_final
            )

        with patch.object(
            confluent_schema_registry.schema_registry_client,
            "get_latest_version",
            new_get_latest_version,
        ):
            schema_str = (
                confluent_schema_registry.get_schema_str_replace_confluent_ref_avro(
                    # The external reference would match by subject.
                    schema=Schema(
                        schema_str=schema_str_orig,
                        schema_type="AVRO",
                        references=[
                            SchemaReference(
                                name="schema_subject_1", subject="TestTopic1", version=1
                            )
                        ],
                    )
                )
            )
            assert schema_str == ConfluentSchemaRegistry._compact_schema(
                schema_str_final
            )

    def test_get_schema_fields_with_hyphenated_namespace(self):
        """Test that schemas with hyphens in namespace (e.g., from Debezium CDC)
        are parsed successfully by default, matching Java Schema Registry client behavior."""
        debezium_schema_str = json.dumps(
            {
                "type": "record",
                "name": "Value",
                "namespace": "my-debezium-topic.public.users",
                "fields": [
                    {"name": "id", "type": "int"},
                    {"name": "name", "type": "string"},
                ],
            }
        )

        kafka_source_config = KafkaSourceConfig.model_validate(
            {
                "connection": {
                    "bootstrap": "localhost:9092",
                    "schema_registry_url": "http://localhost:8081",
                },
            }
        )
        confluent_schema_registry = ConfluentSchemaRegistry.create(
            kafka_source_config, KafkaSourceReport()
        )

        schema = Schema(schema_str=debezium_schema_str, schema_type="AVRO")
        fields = confluent_schema_registry._get_schema_fields(
            topic="my-debezium-topic.public.users",
            schema=schema,
            is_key_schema=False,
        )

        assert len(fields) == 2
        field_names = [f.fieldPath for f in fields]
        assert any("id" in name for name in field_names)
        assert any("name" in name for name in field_names)

    def test_init_subjects_connectivity_failure_is_reported(self):
        kafka_source_config = KafkaSourceConfig.model_validate(
            {
                "connection": {
                    "bootstrap": "localhost:9092",
                    "schema_registry_url": "http://localhost:8081",
                },
            }
        )
        report = KafkaSourceReport()

        with patch(
            "datahub.ingestion.source.confluent_schema_registry.SchemaRegistryClient"
        ) as mock_client_cls:
            mock_client_cls.return_value.get_subjects.side_effect = OSError(
                "registry unreachable"
            )
            registry = ConfluentSchemaRegistry.create(kafka_source_config, report)

        # A registry we can't reach at startup must be tallied, not swallowed.
        assert report.schema_registry_connectivity_failures == 1
        assert registry.get_subjects() == []

    def test_batch_connectivity_failure_is_reported(self):
        kafka_source_config = KafkaSourceConfig.model_validate(
            {
                "connection": {
                    "bootstrap": "localhost:9092",
                    "schema_registry_url": "http://localhost:8081",
                },
            }
        )
        report = KafkaSourceReport()
        registry = ConfluentSchemaRegistry.create(kafka_source_config, report)

        with patch.object(
            registry,
            "_get_schema_and_fields",
            side_effect=OSError("registry unreachable"),
        ):
            result = registry.get_schema_and_fields_batch(["topic-a"])

        # Connectivity failures must be tallied and the topic left schemaless.
        assert report.schema_registry_connectivity_failures == 1
        assert result["topic-a"].schema is None
        assert result["topic-a"].fields == []


class SubjectForTopicTest(unittest.TestCase):
    """Which registry subject a topic resolves to.

    Companion topics (`.RETRY`, `.DLT`, environment suffixes) produce subjects that
    all begin with the parent topic's name, so resolving on prefix alone is
    order-dependent and can hand a topic another topic's schema.
    """

    @staticmethod
    def _registry(subjects: List[str], **config: object) -> ConfluentSchemaRegistry:
        kafka_source_config = KafkaSourceConfig.model_validate(
            {
                "connection": {
                    "bootstrap": "localhost:9092",
                    "schema_registry_url": "http://localhost:8081",
                },
                **config,
            }
        )
        with patch(
            "datahub.ingestion.source.confluent_schema_registry.SchemaRegistryClient"
        ) as mock_client_cls:
            mock_client_cls.return_value.get_subjects.return_value = subjects
            return ConfluentSchemaRegistry.create(
                kafka_source_config, KafkaSourceReport()
            )

    def test_exact_subject_wins_over_companion_topic_listed_first(self):
        # The registry lists the .RETRY companion before the topic's own subject.
        registry = self._registry(
            [
                "orders.RETRY-value",
                "orders.DLT-value",
                "orders-value",
            ]
        )
        assert registry._get_subject_for_topic("orders", False) == "orders-value"

    def test_companion_topics_keep_their_own_subjects(self):
        registry = self._registry(
            ["orders-value", "orders.RETRY-value", "orders.DLT-value"]
        )
        assert (
            registry._get_subject_for_topic("orders.RETRY", False)
            == "orders.RETRY-value"
        )
        assert (
            registry._get_subject_for_topic("orders.DLT", False) == "orders.DLT-value"
        )

    def test_companion_subject_is_not_served_to_a_schemaless_topic(self):
        # "orders" has no subject of its own. Handing it the .RETRY schema would be
        # worse than reporting it schemaless, which is what the caller warns about.
        registry = self._registry(["orders.RETRY-value"])
        assert registry._get_subject_for_topic("orders", False) is None

    def test_environment_suffixed_topics_do_not_collide(self):
        # Case (c) from the naming-strategy comment.
        registry = self._registry(["a.b.c.d.qa-value", "a.b.c.d-value"])
        assert registry._get_subject_for_topic("a.b.c.d", False) == "a.b.c.d-value"
        assert (
            registry._get_subject_for_topic("a.b.c.d.qa", False) == "a.b.c.d.qa-value"
        )

    def test_topic_record_name_strategy_still_resolves(self):
        # TopicRecordNameStrategy joins the record name with "-", so it is still
        # reachable when the topic has no TopicNameStrategy subject.
        registry = self._registry(["orders-io.acryl.Order-value"])
        assert (
            registry._get_subject_for_topic("orders", False)
            == "orders-io.acryl.Order-value"
        )

    def test_record_name_fallback_is_reported(self):
        registry = self._registry(["orders-io.acryl.Order-value"])
        registry._get_subject_for_topic("orders", False)
        assert [i.title for i in registry.report.infos] == [
            "Schema subject matched by TopicRecordNameStrategy"
        ]

    def test_hyphenated_sibling_topic_still_matches_known_limitation(self):
        # Without knowing record names, "orders-eu-value" (sibling topic "orders-eu")
        # is indistinguishable from a TopicRecordNameStrategy subject of "orders".
        # Only reached when "orders" has no subject of its own; it is reported so
        # the user can pin the right one with topic_subject_map.
        registry = self._registry(["orders-eu-value", "orders-eu-key"])
        assert registry._get_subject_for_topic("orders", False) == "orders-eu-value"
        assert registry._get_subject_for_topic("orders", True) == "orders-eu-key"

    def test_key_schemas_resolve_independently(self):
        registry = self._registry(["orders.RETRY-key", "orders-key", "orders-value"])
        assert registry._get_subject_for_topic("orders", True) == "orders-key"
        assert registry._get_subject_for_topic("orders", False) == "orders-value"

    def test_topic_subject_map_still_overrides(self):
        registry = self._registry(
            ["orders-value"],
            topic_subject_map={"orders-value": "explicitly.mapped-value"},
        )
        assert (
            registry._get_subject_for_topic("orders", False)
            == "explicitly.mapped-value"
        )

    def test_disable_topic_record_naming_strategy_is_exact_only(self):
        registry = self._registry(
            ["orders-io.acryl.Order-value"],
            disable_topic_record_naming_strategy=True,
        )
        assert registry._get_subject_for_topic("orders", False) is None

    def test_disable_topic_record_naming_strategy_still_resolves_exact(self):
        registry = self._registry(
            ["orders-io.acryl.Order-value", "orders-value"],
            disable_topic_record_naming_strategy=True,
        )
        assert registry._get_subject_for_topic("orders", False) == "orders-value"


# A named type registered in its own subject, and a record that uses it by name.
AMOUNT_SUBJECT = "common.amount"
AMOUNT_TYPE = {
    "type": "fixed",
    "name": "Amount",
    "namespace": "io.acryl.common",
    "size": 10,
    "logicalType": "decimal",
    "precision": 22,
    "scale": 10,
}
AMOUNT_RECORD = {
    "type": "record",
    "name": "Amount",
    "namespace": "io.acryl.common",
    "fields": [{"name": "units", "type": "long"}],
}
AMOUNT_REF = SchemaReference(
    name="io.acryl.common.Amount", subject=AMOUNT_SUBJECT, version=1
)


def _payment_schema(
    fields: List[Dict[str, Any]], references: Optional[List[SchemaReference]] = None
) -> Schema:
    return Schema(
        schema_str=json.dumps(
            {
                "type": "record",
                "name": "Payment",
                "namespace": "io.acryl.payments",
                "doc": "A completed payment.",
                "fields": fields,
            }
        ),
        schema_type="AVRO",
        references=[AMOUNT_REF] if references is None else references,
    )


RegistryFactory = Callable[[Dict[str, Schema]], ConfluentSchemaRegistry]


@pytest.fixture
def make_registry(kafka_clients: KafkaClientMocks) -> RegistryFactory:
    """A registry whose client serves the given subjects, latest version only."""

    def _make(subjects: Dict[str, Schema]) -> ConfluentSchemaRegistry:
        client = kafka_clients.registry.return_value
        client.get_subjects.return_value = list(subjects)

        def get_latest_version(subject_name: str) -> RegisteredSchema:
            if subject_name not in subjects:
                raise SchemaRegistryError(404, 40401, "Subject not found")
            return RegisteredSchema(
                schema_id=1,
                guid=None,
                schema=subjects[subject_name],
                subject=subject_name,
                version=1,
            )

        client.get_latest_version.side_effect = get_latest_version
        return ConfluentSchemaRegistry.create(
            KafkaSourceConfig.model_validate(
                {
                    "connection": {
                        "bootstrap": "localhost:9092",
                        "schema_registry_url": "http://localhost:8081",
                    },
                }
            ),
            KafkaSourceReport(),
        )

    return _make


def _amount_registry(
    make_registry: RegistryFactory, payment: Schema
) -> ConfluentSchemaRegistry:
    return make_registry(
        {
            "payments-value": payment,
            AMOUNT_SUBJECT: Schema(
                schema_str=json.dumps(AMOUNT_TYPE), schema_type="AVRO"
            ),
        }
    )


def _parsed_record(schema_str: str) -> avro.schema.RecordSchema:
    parsed = avro.schema.parse(schema_str)
    assert isinstance(parsed, avro.schema.RecordSchema)
    return parsed


def test_avro_reference_used_by_several_fields_is_defined_once(
    make_registry: RegistryFactory,
) -> None:
    # Avro rejects a named type defined twice, so only the first use may carry the
    # definition.
    payment = _payment_schema(
        [
            {"name": "total", "type": "io.acryl.common.Amount"},
            {"name": "requested", "type": "io.acryl.common.Amount"},
            {"name": "tax", "type": ["null", "io.acryl.common.Amount"]},
        ]
    )
    registry = _amount_registry(make_registry, payment)

    schema_str = registry.get_schema_str_replace_confluent_ref_avro(payment)

    assert schema_str.count('"fixed"') == 1
    assert len(_parsed_record(schema_str).fields) == 3


def test_avro_reference_first_used_in_a_union_is_inlined(
    make_registry: RegistryFactory,
) -> None:
    # The definition must land on the first use even when that use is a union
    # member, otherwise the later plain uses reference an undefined name.
    payment = _payment_schema(
        [
            {"name": "tax", "type": ["null", "io.acryl.common.Amount"]},
            {"name": "total", "type": "io.acryl.common.Amount"},
            {
                "name": "all",
                "type": {"type": "array", "items": "io.acryl.common.Amount"},
            },
        ]
    )
    registry = _amount_registry(make_registry, payment)

    schema_str = registry.get_schema_str_replace_confluent_ref_avro(payment)

    assert schema_str.count('"fixed"') == 1
    assert len(_parsed_record(schema_str).fields) == 3


# A referenced record that itself references Amount, so Amount reaches the
# Payment both directly and through Line.
LINE_SUBJECT = "common.line"
LINE_REF = SchemaReference(name="io.acryl.common.Line", subject=LINE_SUBJECT, version=1)
TOTAL_FIELD = {"name": "total", "type": "io.acryl.common.Amount"}
LINE_FIELD = {"name": "line", "type": "io.acryl.common.Line"}


def _line_schema(amount_ref: SchemaReference) -> Schema:
    return Schema(
        schema_str=json.dumps(
            {
                "type": "record",
                "name": "Line",
                "namespace": "io.acryl.common",
                "fields": [{"name": "price", "type": "io.acryl.common.Amount"}],
            }
        ),
        schema_type="AVRO",
        references=[amount_ref],
    )


def _amount_schema() -> Schema:
    return Schema(schema_str=json.dumps(AMOUNT_TYPE), schema_type="AVRO")


@pytest.mark.parametrize(
    "references,fields",
    [
        pytest.param([AMOUNT_REF, LINE_REF], [TOTAL_FIELD, LINE_FIELD], id="in-order"),
        pytest.param(
            [LINE_REF, AMOUNT_REF], [TOTAL_FIELD, LINE_FIELD], id="refs-reversed"
        ),
        pytest.param(
            [AMOUNT_REF, LINE_REF], [LINE_FIELD, TOTAL_FIELD], id="fields-reversed"
        ),
        pytest.param([LINE_REF, AMOUNT_REF], [LINE_FIELD, TOTAL_FIELD], id="both"),
    ],
)
def test_avro_type_shared_through_a_reference_chain_is_defined_before_use(
    make_registry: RegistryFactory,
    references: List[SchemaReference],
    fields: List[Dict[str, Any]],
) -> None:
    # Avro defines a type at its first use in parse order, whichever schema in the
    # chain that use sits in, so neither the reference order nor the field order may
    # move the definition after a plain use.
    payment = _payment_schema(fields, references=references)
    registry = make_registry(
        {
            "payments-value": payment,
            AMOUNT_SUBJECT: _amount_schema(),
            LINE_SUBJECT: _line_schema(AMOUNT_REF),
        }
    )

    schema_str = registry.get_schema_str_replace_confluent_ref_avro(payment)

    assert schema_str.count('"fixed"') == 1
    assert len(_parsed_record(schema_str).fields) == 2


def test_avro_type_referenced_under_two_subjects_is_defined_once(
    make_registry: RegistryFactory,
) -> None:
    # Line reaches Amount through a different subject than the Payment does; it is
    # still one type, so it may only be defined once.
    other_amount_subject = "common.amount.copy"
    payment = _payment_schema(
        [TOTAL_FIELD, LINE_FIELD], references=[AMOUNT_REF, LINE_REF]
    )
    registry = make_registry(
        {
            "payments-value": payment,
            AMOUNT_SUBJECT: _amount_schema(),
            other_amount_subject: _amount_schema(),
            LINE_SUBJECT: _line_schema(
                SchemaReference(
                    name="io.acryl.common.Amount",
                    subject=other_amount_subject,
                    version=1,
                )
            ),
        }
    )

    schema_str = registry.get_schema_str_replace_confluent_ref_avro(payment)

    assert schema_str.count('"fixed"') == 1
    assert len(_parsed_record(schema_str).fields) == 2


def test_referenced_avro_schema_is_stored_self_contained(
    make_registry: RegistryFactory,
) -> None:
    # The Kafka source re-parses documentSchema for the description and tags, so it
    # must not name a type that only exists in another registry subject.
    payment = _payment_schema(
        [
            {"name": "total", "type": "io.acryl.common.Amount"},
            {"name": "tax", "type": ["null", "io.acryl.common.Amount"]},
        ]
    )
    registry = _amount_registry(make_registry, payment)

    metadata = registry.get_schema_metadata(
        "payments", "urn:li:dataPlatform:kafka", is_subject=False
    )

    assert metadata is not None
    assert isinstance(metadata.platformSchema, KafkaSchemaClass)
    assert _parsed_record(metadata.platformSchema.documentSchema).doc == (
        "A completed payment."
    )
    assert {f.fieldPath.rsplit(".", 1)[-1] for f in metadata.fields} == {
        "total",
        "tax",
    }
    # The hash stays on the registry's own text, so resolving references does not
    # change it for schemas already ingested.
    assert payment.schema_str is not None
    assert metadata.hash == md5(payment.schema_str.encode()).hexdigest()


def test_named_type_inside_an_unnamed_reference_used_twice_is_defined_once(
    make_registry: RegistryFactory,
) -> None:
    # The referenced subject is an array, so it has no name to stand in for it and
    # is inlined at each use. The record it holds may be defined only once.
    amounts = {"type": "array", "items": AMOUNT_RECORD}
    payment = _payment_schema(
        [{"name": "debits", "type": "Amounts"}, {"name": "credits", "type": "Amounts"}],
        references=[
            SchemaReference(name="Amounts", subject="common.amounts", version=1)
        ],
    )
    registry = make_registry(
        {
            "payments-value": payment,
            "common.amounts": Schema(
                schema_str=json.dumps(amounts), schema_type="AVRO"
            ),
        }
    )

    parsed = _parsed_record(registry._stored_schema_str(payment, "payments"))

    debits = parsed.fields_dict["debits"].type
    credits = parsed.fields_dict["credits"].type
    assert isinstance(debits, avro.schema.ArraySchema)
    assert isinstance(credits, avro.schema.ArraySchema)
    assert debits.items.fullname == credits.items.fullname == "io.acryl.common.Amount"
    assert not registry.report.warnings


def test_batch_keeps_registry_schema_and_stores_it_self_contained(
    make_registry: RegistryFactory, kafka_clients: KafkaClientMocks
) -> None:
    payment = _payment_schema([{"name": "total", "type": "io.acryl.common.Amount"}])
    registry = _amount_registry(make_registry, payment)

    with patch.object(
        registry,
        "get_schema_str_replace_confluent_ref_avro",
        wraps=registry.get_schema_str_replace_confluent_ref_avro,
    ) as resolve:
        value = registry.get_schema_and_fields_batch(["payments"])["payments"]
        metadata = registry.build_schema_metadata_with_key(
            topic="payments",
            platform_urn="urn:li:dataPlatform:kafka",
            value_schema=value.schema,
            value_fields=value.fields,
            key_schema=None,
            key_fields=[],
        )

    # The registry's Schema comes back as is, references and all.
    assert value.schema is payment
    assert metadata is not None
    assert isinstance(metadata.platformSchema, KafkaSchemaClass)
    _parsed_record(metadata.platformSchema.documentSchema)
    # The schema is resolved once, for its fields, and that text is stored; the
    # registry is asked for the referenced subject once, whatever the client caches.
    assert resolve.call_count == 1
    assert not registry._resolved_avro_for_storage
    get_latest_version = kafka_clients.registry.return_value.get_latest_version
    assert [c.kwargs for c in get_latest_version.call_args_list].count(
        {"subject_name": AMOUNT_SUBJECT}
    ) == 1


def test_stored_schema_falls_back_to_registry_text_when_resolution_fails(
    make_registry: RegistryFactory,
) -> None:
    # The referenced subject is missing from the registry, so resolving fails. The
    # topic keeps its schema metadata, stored as the registry returned it.
    payment = _payment_schema([{"name": "total", "type": "io.acryl.common.Amount"}])
    registry = make_registry({"payments-value": payment})

    metadata = registry.build_schema_metadata_with_key(
        topic="payments",
        platform_urn="urn:li:dataPlatform:kafka",
        value_schema=payment,
        value_fields=[],
        key_schema=None,
        key_fields=[],
    )

    assert metadata is not None
    assert isinstance(metadata.platformSchema, KafkaSchemaClass)
    assert metadata.platformSchema.documentSchema == payment.schema_str
    assert [w.title for w in registry.report.warnings] == [
        "Unable to store the Avro schema with its references resolved"
    ]


def test_namespace_less_reference_takes_the_namespace_where_it_is_first_used(
    make_registry: RegistryFactory,
) -> None:
    # Avro gives an inlined definition with no namespace the enclosing one, so the
    # type becomes io.acryl.payments.Amount. A later use inside a record in another
    # namespace must name it in full, or it would resolve to io.acryl.lines.Amount.
    amount = {
        "type": "record",
        "name": "Amount",
        "fields": [{"name": "units", "type": "long"}],
    }
    line = {
        "type": "record",
        "name": "Line",
        "namespace": "io.acryl.lines",
        "fields": [{"name": "amount", "type": "Amount"}],
    }
    payment = _payment_schema(
        [{"name": "total", "type": "Amount"}, {"name": "line", "type": line}],
        references=[SchemaReference(name="Amount", subject=AMOUNT_SUBJECT, version=1)],
    )
    registry = make_registry(
        {
            "payments-value": payment,
            AMOUNT_SUBJECT: Schema(schema_str=json.dumps(amount), schema_type="AVRO"),
        }
    )

    parsed = _parsed_record(registry._stored_schema_str(payment, "payments"))

    total = parsed.fields_dict["total"].type
    line_record = parsed.fields_dict["line"].type
    assert isinstance(total, avro.schema.RecordSchema)
    assert isinstance(line_record, avro.schema.RecordSchema)
    assert total.fullname == "io.acryl.payments.Amount"
    assert line_record.fields_dict["amount"].type.fullname == "io.acryl.payments.Amount"
    assert not registry.report.warnings


def _reference_chain(depth: int) -> Dict[str, Schema]:
    """Subjects level-0 .. level-(depth-1), each a record that uses the next one."""
    subjects: Dict[str, Schema] = {}
    for i in range(depth):
        fields: List[Dict[str, Any]] = [{"name": "units", "type": "long"}]
        references: List[SchemaReference] = []
        if i + 1 < depth:
            fields.append({"name": "next", "type": f"io.acryl.chain.Level{i + 1}"})
            references.append(
                SchemaReference(
                    name=f"io.acryl.chain.Level{i + 1}",
                    subject=f"level-{i + 1}",
                    version=1,
                )
            )
        subjects[f"level-{i}"] = Schema(
            schema_str=json.dumps(
                {
                    "type": "record",
                    "name": f"Level{i}",
                    "namespace": "io.acryl.chain",
                    "fields": fields,
                }
            ),
            schema_type="AVRO",
            references=references,
        )
    return subjects


@pytest.mark.parametrize(
    "depth, resolved",
    [(_MAX_AVRO_REFERENCE_DEPTH, True), (_MAX_AVRO_REFERENCE_DEPTH + 1, False)],
    ids=["at-limit", "over-limit"],
)
def test_reference_chain_deeper_than_the_limit_falls_back(
    make_registry: RegistryFactory, depth: int, resolved: bool
) -> None:
    payment = _payment_schema(
        [{"name": "first", "type": "io.acryl.chain.Level0"}],
        references=[
            SchemaReference(name="io.acryl.chain.Level0", subject="level-0", version=1)
        ],
    )
    registry = make_registry({"payments-value": payment, **_reference_chain(depth)})

    stored = registry._stored_schema_str(payment, "payments")

    if resolved:
        _parsed_record(stored)
        assert not registry.report.warnings
    else:
        assert stored == payment.schema_str
        assert [w.title for w in registry.report.warnings] == [
            "Unable to store the Avro schema with its references resolved"
        ]


def test_unexpected_resolver_error_still_keeps_the_topic(
    make_registry: RegistryFactory,
) -> None:
    # A bug in the resolver must not turn a topic that used to ingest into one that
    # fails; it is reported under its own title instead.
    payment = _payment_schema([{"name": "total", "type": "io.acryl.common.Amount"}])
    registry = _amount_registry(make_registry, payment)

    with patch(
        "datahub.ingestion.source.confluent_schema_registry._avro_definition_fullname",
        side_effect=KeyError("name"),
    ):
        stored = registry._stored_schema_str(payment, "payments")

    assert stored == payment.schema_str
    assert [w.title for w in registry.report.warnings] == [
        "Unexpected error storing the Avro schema with its references resolved"
    ]


def test_stored_schema_keeps_non_ascii_text_unescaped(
    make_registry: RegistryFactory,
) -> None:
    doc = "Montant total – €"
    payment = _payment_schema(
        [{"name": "total", "type": "io.acryl.common.Amount", "doc": doc}]
    )
    registry = _amount_registry(make_registry, payment)

    metadata = registry.get_schema_metadata(
        "payments", "urn:li:dataPlatform:kafka", is_subject=False
    )

    assert metadata is not None
    assert isinstance(metadata.platformSchema, KafkaSchemaClass)
    assert doc in metadata.platformSchema.documentSchema


def test_unmatched_avro_reference_leaves_topic_schemaless(
    make_registry: RegistryFactory,
) -> None:
    # The reference names a type the schema never uses under that name or subject,
    # so the field keeps naming a type defined nowhere.
    payment = _payment_schema(
        [{"name": "total", "type": "io.acryl.common.Money"}],
    )
    registry = _amount_registry(make_registry, payment)

    result = registry.get_schema_and_fields_batch(["payments"])

    assert result["payments"].schema is None
    assert result["payments"].fields == []
    assert [w.title for w in registry.report.warnings] == [
        "Failed to retrieve schema for topic"
    ]


if __name__ == "__main__":
    unittest.main()
