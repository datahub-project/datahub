import json
from typing import Any, Dict, List, Optional, Tuple
from unittest.mock import MagicMock, patch

import pytest
from confluent_kafka.schema_registry.schema_registry_client import (
    RegisteredSchema,
    Schema,
    SchemaReference,
)

from datahub.configuration.common import ConfigurationError, OperationalError
from datahub.emitter.mce_builder import make_schema_field_urn
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.extractor.json_schema_util import JsonSchemaTranslator
from datahub.ingestion.extractor.protobuf_util import (
    ProtobufAnnotations,
    ProtobufSchema,
    get_protobuf_annotations,
    protobuf_schema_to_mce_fields,
)
from datahub.ingestion.source.kafka.kafka import KafkaSource, _CatalogTopicMetadata
from datahub.ingestion.source.kafka.kafka_write_semantics import merge_owners
from datahub.metadata.schema_classes import (
    DatasetPropertiesClass,
    GlobalTagsClass,
    GlossaryTermAssociationClass,
    GlossaryTermsClass,
    MetadataChangeProposalClass,
    OwnerClass,
    OwnershipClass,
    OwnershipSourceClass,
    OwnershipTypeClass,
    SchemaFieldClass,
    SchemaMetadataClass,
    StructuredPropertiesClass,
    TagAssociationClass,
)
from datahub.sdk._attribution import KnownAttribution, change_default_attribution

TOPIC_URN = "urn:li:dataset:(urn:li:dataPlatform:kafka,{},PROD)"
PII = "urn:li:structuredProperty:io.example.classification"

ANNOTATIONS_PROTO = """
syntax = "proto3";
package acme;
import "google/protobuf/descriptor.proto";
message EventAnnotations {
  string owner = 1;
  repeated string tags = 2;
  string classification = 3;
}
message FieldAnnotations {
  repeated string glossary_terms = 1;
  string classification = 2;
}
extend google.protobuf.MessageOptions { EventAnnotations event = 50001; }
extend google.protobuf.FieldOptions { FieldAnnotations field = 50002; }
"""

EVENT_PROTO = """
syntax = "proto3";
package acme.events;
import "acme/annotations.proto";

// A customer placed an order.
message OrderPlaced {
  option (acme.event) = {owner: "orders-team" tags: ["alpha", "beta"] classification: "PII"};

  // Identifier of the customer.
  string customer_id = 1 [(acme.field) = {glossary_terms: ["Customer ID"], classification: "PII"}];

  message Detail {
    // Seconds the checkout took.
    int64 seconds = 1;
  }
  Detail detail = 2;
}
"""

EVENT_JSON = {
    "title": "AccountCreated",
    "description": "A customer created an account.",
    "type": "object",
    "acme": {
        "event": {
            "owner": "accounts-team",
            "tags": ["alpha"],
            "classification": "PII",
        }
    },
    "properties": {
        "email": {
            "type": "string",
            "description": "Account email.",
            "acme": {"field": {"glossary_terms": ["Email"], "classification": "PII"}},
        },
        "sku": {"type": "string", "description": "Product SKU."},
    },
}

RECIPE: Dict[str, Any] = {
    "connection": {"bootstrap": "localhost:9092"},
    "schema_tags_field": "acme.event.tags",
    "meta_mapping": {
        "acme.event.owner": {
            "match": ".+",
            "operation": "add_owner",
            "config": {"owner_type": "group", "owner_category": "TECHNICAL_OWNER"},
        },
        "acme.event.classification": {
            "match": ".+",
            "operation": "add_structured_property",
            "config": {"structured_property_urn": PII},
        },
    },
    "field_meta_mapping": {
        "acme.field.glossary_terms": {
            "match": ".+",
            "operation": "add_terms",
            "config": {"separator": ","},
        },
        "acme.field.classification": {
            "match": ".+",
            "operation": "add_structured_property",
            "config": {"structured_property_urn": PII},
        },
    },
}


def _registered(
    subject: str,
    schema_str: str,
    schema_type: str,
    references: Optional[List[SchemaReference]] = None,
) -> RegisteredSchema:
    return RegisteredSchema(
        schema_id=1,
        guid=None,
        schema=Schema(
            schema_str=schema_str, schema_type=schema_type, references=references or []
        ),
        subject=subject,
        version=1,
    )


SUBJECTS: Dict[str, RegisteredSchema] = {
    "acme.annotations": _registered("acme.annotations", ANNOTATIONS_PROTO, "PROTOBUF"),
    "orders-value": _registered(
        "orders-value",
        EVENT_PROTO,
        "PROTOBUF",
        references=[
            SchemaReference(
                name="acme/annotations.proto", subject="acme.annotations", version=1
            )
        ],
    ),
    "accounts-value": _registered("accounts-value", json.dumps(EVENT_JSON), "JSON"),
}


def _workunits(
    recipe: Dict,
    graph: Optional[MagicMock] = None,
    subjects: Optional[Dict[str, RegisteredSchema]] = None,
) -> List:
    return _run(recipe, graph, subjects)[0]


def _run(
    recipe: Dict,
    graph: Optional[MagicMock] = None,
    subjects: Optional[Dict[str, RegisteredSchema]] = None,
) -> Tuple[List, KafkaSource]:
    subjects = SUBJECTS if subjects is None else subjects
    with (
        patch(
            "datahub.ingestion.source.confluent_schema_registry.SchemaRegistryClient",
            autospec=True,
        ) as registry,
        patch(
            "datahub.ingestion.source.kafka.kafka.confluent_kafka.Consumer",
            autospec=True,
        ) as consumer,
        patch("datahub.ingestion.source.kafka.kafka.AdminClient", autospec=True),
    ):
        metadata = MagicMock()
        metadata.topics = {
            subject[: -len("-value")]: None
            for subject in subjects
            if subject.endswith("-value")
        }
        consumer.return_value.list_topics.return_value = metadata
        registry.return_value.get_subjects.return_value = list(subjects)
        registry.return_value.get_latest_version = lambda subject_name: subjects.get(
            subject_name
        )
        registry.return_value.get_version = lambda subject_name, version: subjects[
            subject_name
        ]
        ctx = PipelineContext(run_id="test", graph=graph)
        # As inside a pipeline run: ingestion writes the non-editable aspects.
        with change_default_attribution(KnownAttribution.INGESTION):
            source = KafkaSource.create(recipe, ctx)
            return list(source.get_workunits()), source


def _aspects(workunits: List, entity_urn: str) -> Dict[str, object]:
    found: Dict[str, object] = {}
    for wu in workunits:
        mcp = wu.metadata
        if (
            isinstance(mcp, MetadataChangeProposalWrapper)
            and mcp.entityUrn == entity_urn
        ):
            assert mcp.aspectName is not None
            found[mcp.aspectName] = mcp.aspect
    return found


def _fields(aspects: Dict[str, object]) -> Dict[str, SchemaFieldClass]:
    schema = aspects["schemaMetadata"]
    assert isinstance(schema, SchemaMetadataClass)
    return {f.fieldPath.rsplit(".", 1)[-1]: f for f in schema.fields}


@pytest.mark.parametrize(
    "topic, description, owner, record_name, field, field_description, term",
    [
        (
            "orders",
            "A customer placed an order.",
            "urn:li:corpGroup:orders-team",
            "acme.events.OrderPlaced",
            "customer_id",
            "Identifier of the customer.",
            "urn:li:glossaryTerm:Customer ID",
        ),
        (
            "accounts",
            "A customer created an account.",
            "urn:li:corpGroup:accounts-team",
            "AccountCreated",
            "email",
            "Account email.",
            "urn:li:glossaryTerm:Email",
        ),
    ],
)
def test_json_and_protobuf_annotations_map_like_avro(
    topic: str,
    description: str,
    owner: str,
    record_name: str,
    field: str,
    field_description: str,
    term: str,
) -> None:
    workunits = _workunits({**RECIPE, "write_semantics": "OVERRIDE"})
    urn = TOPIC_URN.format(topic)
    aspects = _aspects(workunits, urn)

    properties = aspects["datasetProperties"]
    assert isinstance(properties, DatasetPropertiesClass)
    assert properties.description == description
    assert properties.customProperties["Schema Record Name"] == record_name

    ownership = aspects["ownership"]
    assert isinstance(ownership, OwnershipClass)
    assert [(o.owner, o.type) for o in ownership.owners] == [
        (owner, OwnershipTypeClass.TECHNICAL_OWNER)
    ]
    tags = aspects["globalTags"]
    assert isinstance(tags, GlobalTagsClass)
    assert "urn:li:tag:alpha" in [t.tag for t in tags.tags]
    structured = aspects["structuredProperties"]
    assert isinstance(structured, StructuredPropertiesClass)
    assert [(p.propertyUrn, p.values) for p in structured.properties] == [
        (PII, ["PII"])
    ]

    annotated = _fields(aspects)[field]
    assert annotated.description == field_description
    assert annotated.glossaryTerms is not None
    assert [t.urn for t in annotated.glossaryTerms.terms] == [term]
    field_aspects = _aspects(workunits, make_schema_field_urn(urn, annotated.fieldPath))
    field_structured = field_aspects["structuredProperties"]
    assert isinstance(field_structured, StructuredPropertiesClass)
    assert field_structured.properties[0].values == ["PII"]


def test_protobuf_nested_message_comments_become_field_descriptions() -> None:
    aspects = _aspects(
        _workunits({**RECIPE, "write_semantics": "OVERRIDE"}),
        TOPIC_URN.format("orders"),
    )
    assert _fields(aspects)["seconds"].description == "Seconds the checkout took."


def test_patch_keeps_edits_made_outside_the_source() -> None:
    graph = MagicMock()
    graph.get_tags.return_value = GlobalTagsClass(
        tags=[TagAssociationClass(tag="urn:li:tag:steward-reviewed")]
    )
    graph.get_ownership.return_value = OwnershipClass(
        owners=[
            # Added in the UI: no source, kept.
            OwnerClass(
                owner="urn:li:corpuser:steward", type=OwnershipTypeClass.BUSINESS_OWNER
            ),
            # Added by an earlier run of this source: replaced by the schema's owner.
            OwnerClass(
                owner="urn:li:corpGroup:old-team",
                type=OwnershipTypeClass.TECHNICAL_OWNER,
                source=OwnershipSourceClass(type="SERVICE"),
            ),
        ]
    )
    graph.get_glossary_terms.return_value = GlossaryTermsClass(
        terms=[GlossaryTermAssociationClass(urn="urn:li:glossaryTerm:Reviewed")],
        auditStamp=MagicMock(),
    )

    recipe = {
        **RECIPE,
        "write_semantics": "PATCH",
        "meta_mapping": {
            **RECIPE["meta_mapping"],
            "acme.event.tags": {
                "match": ".+",
                "operation": "add_terms",
                "config": {"separator": ","},
            },
        },
    }
    workunits = _workunits(recipe, graph=graph)
    aspects = _aspects(workunits, TOPIC_URN.format("orders"))

    tags = aspects["globalTags"]
    assert isinstance(tags, GlobalTagsClass)
    assert {t.tag for t in tags.tags} == {
        "urn:li:tag:alpha",
        "urn:li:tag:beta",
        "urn:li:tag:steward-reviewed",
    }
    ownership = aspects["ownership"]
    assert isinstance(ownership, OwnershipClass)
    assert {o.owner for o in ownership.owners} == {
        "urn:li:corpGroup:orders-team",
        "urn:li:corpuser:steward",
    }
    terms = aspects["glossaryTerms"]
    assert isinstance(terms, GlossaryTermsClass)
    assert {t.urn for t in terms.terms} == {
        "urn:li:glossaryTerm:alpha",
        "urn:li:glossaryTerm:beta",
        "urn:li:glossaryTerm:Reviewed",
    }
    # Structured properties go out as a patch that sets only the schema's property,
    # so other properties on the topic survive.
    patches = [
        wu.metadata
        for wu in workunits
        if isinstance(wu.metadata, MetadataChangeProposalClass)
        and wu.metadata.entityUrn == TOPIC_URN.format("orders")
        and wu.metadata.aspectName == "structuredProperties"
    ]
    assert len(patches) == 1 and patches[0].changeType == "PATCH"
    assert patches[0].aspect is not None
    operations = json.loads(patches[0].aspect.value)["patch"]
    assert [(op["op"], op["value"]["propertyUrn"]) for op in operations] == [
        ("add", PII)
    ]
    assert operations[0]["value"]["values"] == [{"string": "PII"}]


def test_default_write_semantics_override_replaces_existing_values() -> None:
    # Unset write_semantics must keep the behaviour of earlier releases: the schema's
    # values replace what is in DataHub, and nothing is read from the graph.
    graph = MagicMock()
    workunits = _workunits(RECIPE, graph=graph)
    aspects = _aspects(workunits, TOPIC_URN.format("orders"))

    tags = aspects["globalTags"]
    assert isinstance(tags, GlobalTagsClass)
    assert {t.tag for t in tags.tags} == {"urn:li:tag:alpha", "urn:li:tag:beta"}
    graph.get_tags.assert_not_called()
    graph.get_ownership.assert_not_called()
    graph.get_glossary_terms.assert_not_called()


def test_patch_without_graph_fails_instead_of_overriding() -> None:
    # Falling back to OVERRIDE would replace UI edits without saying so.
    with pytest.raises(ConfigurationError, match="write_semantics=PATCH"):
        _workunits({**RECIPE, "write_semantics": "PATCH"})


def test_patch_merges_catalog_owners_without_an_owner_annotation() -> None:
    # No meta_mapping owner, so before the fix the catalog owners went into
    # Dataset(owners=...) and replaced owners added in the UI.
    graph = MagicMock()
    graph.get_tags.return_value = None
    graph.get_glossary_terms.return_value = None
    graph.get_ownership.return_value = OwnershipClass(
        owners=[
            OwnerClass(
                owner="urn:li:corpuser:steward", type=OwnershipTypeClass.BUSINESS_OWNER
            )
        ]
    )
    recipe = {
        **RECIPE,
        "write_semantics": "PATCH",
        "meta_mapping": {
            k: v
            for k, v in RECIPE["meta_mapping"].items()
            if v["operation"] != "add_owner"
        },
    }
    with patch.object(
        KafkaSource,
        "_apply_catalog_metadata",
        return_value=_CatalogTopicMetadata(owners=["urn:li:corpGroup:platform"]),
    ):
        workunits = _workunits(recipe, graph=graph)

    ownership = _aspects(workunits, TOPIC_URN.format("orders"))["ownership"]
    assert isinstance(ownership, OwnershipClass)
    owners = {o.owner: o for o in ownership.owners}
    assert set(owners) == {"urn:li:corpGroup:platform", "urn:li:corpuser:steward"}
    # Marked as this source's, so the next run can remove it if the catalog does.
    catalog_owner = owners["urn:li:corpGroup:platform"]
    assert catalog_owner.source is not None
    assert catalog_owner.source.type == "SERVICE"


def test_patch_read_error_leaves_that_aspect_out_and_keeps_the_topic() -> None:
    graph = MagicMock()
    graph.get_tags.return_value = None
    graph.get_glossary_terms.return_value = None
    graph.get_ownership.side_effect = OperationalError("GMS unavailable")

    workunits, source = _run({**RECIPE, "write_semantics": "PATCH"}, graph=graph)

    aspects = _aspects(workunits, TOPIC_URN.format("orders"))
    # The topic is still emitted (so stateful ingestion keeps it) without owners,
    # rather than with the schema's owners alone, which would drop UI edits.
    assert "datasetProperties" in aspects
    assert "ownership" not in aspects
    assert "globalTags" in aspects
    assert any(
        w.title == "Unable to read existing metadata for PATCH"
        for w in source.report.warnings
    )


def test_patch_removes_owners_and_tags_an_earlier_run_wrote() -> None:
    # Neither the schema nor the catalog names an owner or a tag any more, so the
    # ones this source wrote before must go; the UI's stay.
    graph = MagicMock()
    graph.get_glossary_terms.return_value = None
    graph.get_ownership.return_value = OwnershipClass(
        owners=[
            OwnerClass(
                owner="urn:li:corpuser:steward", type=OwnershipTypeClass.BUSINESS_OWNER
            ),
            OwnerClass(
                owner="urn:li:corpGroup:old-team",
                type=OwnershipTypeClass.TECHNICAL_OWNER,
                source=OwnershipSourceClass(type="SERVICE"),
            ),
        ]
    )
    graph.get_tags.return_value = GlobalTagsClass(
        tags=[
            TagAssociationClass(tag="urn:li:tag:schema.old"),
            TagAssociationClass(tag="urn:li:tag:steward-reviewed"),
        ]
    )
    recipe = {
        **RECIPE,
        "write_semantics": "PATCH",
        "tag_prefix": "schema.",
        "schema_tags_field": "acme.event.missing",
        "meta_mapping": {},
    }

    aspects = _aspects(_workunits(recipe, graph=graph), TOPIC_URN.format("orders"))

    ownership = aspects["ownership"]
    assert isinstance(ownership, OwnershipClass)
    assert [o.owner for o in ownership.owners] == ["urn:li:corpuser:steward"]
    tags = aspects["globalTags"]
    assert isinstance(tags, GlobalTagsClass)
    assert [t.tag for t in tags.tags] == ["urn:li:tag:steward-reviewed"]


def test_patch_writes_nothing_when_no_earlier_owners_or_tags_are_its_own() -> None:
    graph = MagicMock()
    graph.get_glossary_terms.return_value = None
    graph.get_ownership.return_value = OwnershipClass(
        owners=[
            OwnerClass(
                owner="urn:li:corpuser:steward", type=OwnershipTypeClass.BUSINESS_OWNER
            )
        ]
    )
    graph.get_tags.return_value = GlobalTagsClass(
        tags=[TagAssociationClass(tag="urn:li:tag:steward-reviewed")]
    )
    recipe = {
        **RECIPE,
        "write_semantics": "PATCH",
        "tag_prefix": "schema.",
        "schema_tags_field": "acme.event.missing",
        "meta_mapping": {},
    }

    aspects = _aspects(_workunits(recipe, graph=graph), TOPIC_URN.format("orders"))

    assert "ownership" not in aspects
    assert "globalTags" not in aspects


def test_field_structured_properties_stay_out_of_the_stateful_checkpoint() -> None:
    workunits = _workunits({**RECIPE, "write_semantics": "OVERRIDE"})
    field_wus = [
        wu
        for wu in workunits
        if getattr(wu.metadata, "entityUrn", "").startswith("urn:li:schemaField:")
        and getattr(wu.metadata, "aspectName", None) == "structuredProperties"
    ]
    assert field_wus
    # Primary workunits go into the checkpoint, and an entity missing from a later
    # checkpoint is soft-deleted, which would remove a renamed field's properties.
    assert not any(wu.is_primary_source for wu in field_wus)


def test_json_schema_annotations_next_to_a_ref_are_kept() -> None:
    schema = {
        "title": "Contact",
        "type": "object",
        "definitions": {"Email": {"type": "string", "description": "An email."}},
        "properties": {
            "email": {
                "$ref": "#/definitions/Email",
                "acme": {"field": {"glossary_terms": ["Email"]}},
            }
        },
    }
    subjects = {
        "contacts-value": _registered("contacts-value", json.dumps(schema), "JSON")
    }
    workunits = _workunits({**RECIPE, "write_semantics": "OVERRIDE"}, subjects=subjects)

    email = _fields(_aspects(workunits, TOPIC_URN.format("contacts")))["email"]
    assert email.glossaryTerms is not None
    assert [t.urn for t in email.glossaryTerms.terms] == ["urn:li:glossaryTerm:Email"]


def test_json_schema_title_next_to_a_ref_keeps_field_paths() -> None:
    # title feeds the [type=...] segment of the field path; letting the one next
    # to a $ref win would change every nested field's URN.
    address = {
        "title": "Address",
        "type": "object",
        "properties": {"city": {"type": "string"}},
    }

    def paths(billing: Dict) -> List[str]:
        schema = {
            "title": "Order",
            "type": "object",
            "definitions": {"Address": address},
            "properties": {"billing": billing},
        }
        subjects = {
            "orders2-value": _registered("orders2-value", json.dumps(schema), "JSON")
        }
        aspects = _aspects(
            _workunits({**RECIPE, "write_semantics": "OVERRIDE"}, subjects=subjects),
            TOPIC_URN.format("orders2"),
        )
        schema_metadata = aspects["schemaMetadata"]
        assert isinstance(schema_metadata, SchemaMetadataClass)
        return [f.fieldPath for f in schema_metadata.fields]

    plain = {"$ref": "#/definitions/Address"}
    assert paths({**plain, "title": "Billing address", "javaType": "x.Billing"}) == (
        paths(plain)
    )


def test_json_schema_title_next_to_a_ref_in_a_referenced_schema_keeps_field_paths() -> (
    None
):
    # The referenced subject goes through the same $ref merge as the root.
    def paths(billing: Dict) -> List[str]:
        common = {
            "definitions": {
                "Address": {
                    "title": "Address",
                    "type": "object",
                    "properties": {"city": {"type": "string"}},
                }
            },
            "title": "Common",
            "type": "object",
            "properties": {"billing": billing},
        }
        root = {
            "title": "Order",
            "type": "object",
            "properties": {"common": {"$ref": "common.json"}},
        }
        subjects = {
            "common": _registered("common", json.dumps(common), "JSON"),
            "orders3-value": _registered(
                "orders3-value",
                json.dumps(root),
                "JSON",
                references=[
                    SchemaReference(name="common.json", subject="common", version=1)
                ],
            ),
        }
        aspects = _aspects(
            _workunits({**RECIPE, "write_semantics": "OVERRIDE"}, subjects=subjects),
            TOPIC_URN.format("orders3"),
        )
        schema_metadata = aspects["schemaMetadata"]
        assert isinstance(schema_metadata, SchemaMetadataClass)
        return [f.fieldPath for f in schema_metadata.fields]

    plain = {"$ref": "#/definitions/Address"}
    plain_paths = paths(plain)
    assert any("city" in p for p in plain_paths)
    assert paths({**plain, "title": "Billing address"}) == plain_paths


@pytest.mark.parametrize("container", ["definitions", "$defs"])
def test_json_schema_root_ref_into_its_own_definitions_keeps_fields(
    container: str,
) -> None:
    # A bundled schema: the root is a $ref into the definitions written beside it.
    schema = {
        "$ref": f"#/{container}/Contact",
        container: {
            "Contact": {
                "title": "Contact",
                "description": "A contact.",
                "type": "object",
                "acme": {"event": {"owner": "contacts-team", "tags": ["alpha"]}},
                "properties": {"email": {"type": "string"}},
            }
        },
    }
    subjects = {
        "bundled-value": _registered("bundled-value", json.dumps(schema), "JSON")
    }
    aspects = _aspects(
        _workunits({**RECIPE, "write_semantics": "OVERRIDE"}, subjects=subjects),
        TOPIC_URN.format("bundled"),
    )
    assert "email" in _fields(aspects)
    # Topic-level meta comes from the $ref's target, as the fields do.
    properties = aspects["datasetProperties"]
    assert isinstance(properties, DatasetPropertiesClass)
    assert properties.description == "A contact."
    assert properties.customProperties["Schema Record Name"] == "Contact"
    ownership = aspects["ownership"]
    assert isinstance(ownership, OwnershipClass)
    assert [o.owner for o in ownership.owners] == ["urn:li:corpGroup:contacts-team"]
    tags = aspects["globalTags"]
    assert isinstance(tags, GlobalTagsClass)
    assert "urn:li:tag:alpha" in [t.tag for t in tags.tags]


def test_json_schema_root_ref_keeps_what_the_root_says_itself() -> None:
    schema = {
        "$ref": "#/definitions/Contact",
        "title": "ContactEvent",
        "description": "A contact changed.",
        "definitions": {
            "Contact": {
                "title": "Contact",
                "description": "A contact.",
                "type": "object",
                "properties": {"email": {"type": "string"}},
            }
        },
    }
    subjects = {"titled-value": _registered("titled-value", json.dumps(schema), "JSON")}
    aspects = _aspects(
        _workunits({**RECIPE, "write_semantics": "OVERRIDE"}, subjects=subjects),
        TOPIC_URN.format("titled"),
    )
    properties = aspects["datasetProperties"]
    assert isinstance(properties, DatasetPropertiesClass)
    assert properties.description == "A contact changed."
    assert properties.customProperties["Schema Record Name"] == "ContactEvent"


def test_json_schema_root_ref_meta_failure_keeps_fields_and_warns() -> None:
    schema = {
        "$ref": "#/definitions/Contact",
        "definitions": {
            "Contact": {
                "type": "object",
                "x-owner": "contacts-team",
                "properties": {"email": {"type": "string"}},
            }
        },
    }
    subjects = {"broken-value": _registered("broken-value", json.dumps(schema), "JSON")}
    with patch(
        "datahub.ingestion.source.confluent_schema_registry._plain_json",
        side_effect=RuntimeError("boom"),
    ):
        workunits, source = _run(
            {**RECIPE, "write_semantics": "OVERRIDE"}, subjects=subjects
        )
    assert "email" in _fields(_aspects(workunits, TOPIC_URN.format("broken")))
    assert any(
        warning.title == "Failed to read JSON Schema topic annotations"
        for warning in source.get_report().warnings
    )


def test_json_schema_map_java_type_does_not_rename_the_value_field() -> None:
    value_schema = {"type": "object", "properties": {"text": {"type": "string"}}}

    def paths(map_schema: Dict) -> List[str]:
        schema = {"type": "object", "properties": {"labels": map_schema}}
        return [
            f.fieldPath
            for f in JsonSchemaTranslator.get_fields_from_schema(
                schema, keep_annotations=True
            )
        ]

    plain = {"type": "object", "additionalProperties": value_schema}
    with_java_type = {**plain, "javaType": "com.acme.LabelsMap"}
    assert paths(with_java_type) == paths(plain)


def test_protobuf_annotations_include_nested_messages() -> None:
    annotations = get_protobuf_annotations(
        ProtobufSchema("orders-value.proto", EVENT_PROTO),
        [ProtobufSchema("acme/annotations.proto", ANNOTATIONS_PROTO)],
    )
    assert annotations.main_message == "acme.events.OrderPlaced"
    main = annotations.messages["acme.events.OrderPlaced"]
    assert main.description == "A customer placed an order."
    assert main.props == {
        "acme": {
            "event": {
                "owner": "orders-team",
                "tags": ["alpha", "beta"],
                "classification": "PII",
            }
        }
    }
    nested = annotations.fields[("acme.events.OrderPlaced.Detail", "seconds")]
    assert nested.description == "Seconds the checkout took."


def test_protobuf_annotations_of_an_uncompilable_schema_raise() -> None:
    # The caller reports the failure; an empty result would hide it.
    with pytest.raises(ValueError):
        get_protobuf_annotations(
            ProtobufSchema("broken.proto", 'syntax = "proto3"; message {')
        )


def test_protobuf_annotations_use_google_type_fallbacks() -> None:
    # The field compile adds bundled google/type definitions when the registry does
    # not supply them; the annotation compile must too, or comments are lost.
    dated = """
syntax = "proto3";
package dated;
import "google/type/date.proto";
// A booking was made.
message Booking {
  // Day of the stay.
  google.type.Date day = 1;
}
"""
    annotations = get_protobuf_annotations(ProtobufSchema("dated-value.proto", dated))
    assert annotations.messages["dated.Booking"].description == "A booking was made."
    assert (
        annotations.fields[("dated.Booking", "day")].description == "Day of the stay."
    )


def test_protobuf_annotations_of_imported_messages_reach_their_fields() -> None:
    common = """
syntax = "proto3";
package shipping.common;
message Address {
  // City of delivery.
  string city = 1;
}
"""
    main = """
syntax = "proto3";
package shipping.events;
import "shipping/common.proto";
message Shipped {
  shipping.common.Address address = 1;
}
"""
    main_schema = ProtobufSchema("shipped-value.proto", main)
    imported = [ProtobufSchema("shipping/common.proto", common)]
    annotations = get_protobuf_annotations(main_schema, list(imported))
    fields = protobuf_schema_to_mce_fields(
        main_schema, imported, annotations=annotations
    )
    city = next(f for f in fields if f.fieldPath.endswith(".city"))
    assert city.description == "City of delivery."


def test_json_schema_custom_keywords_are_kept_in_json_props() -> None:
    fields = list(
        JsonSchemaTranslator.get_fields_from_schema(EVENT_JSON, keep_annotations=True)
    )
    email = next(f for f in fields if f.fieldPath.endswith(".email"))
    assert email.jsonProps is not None
    props = json.loads(email.jsonProps)
    assert props["acme"] == {
        "field": {"glossary_terms": ["Email"], "classification": "PII"}
    }
    # Standard JSON Schema keywords stay out.
    assert "description" not in props and "type" not in props


def test_json_schema_annotations_are_opt_in() -> None:
    # OpenAPI, Glue, Hightouch and other sources share the translator; their jsonProps
    # must not pick up extra keywords such as OpenAPI's `example`.
    fields = list(
        JsonSchemaTranslator.get_fields_from_schema(
            {
                "type": "object",
                "properties": {
                    "email": {"type": "string", "example": "a@b.c", "x-owner": "me"}
                },
            }
        )
    )
    email = next(f for f in fields if f.fieldPath.endswith(".email"))
    assert email.jsonProps == json.dumps({"required": False})


def test_protobuf_builtin_options_without_descriptor_import_keep_fields() -> None:
    # Built-in options need no import of descriptor.proto, so the options types are
    # missing from the annotation pool; that must not cost the topic its fields.
    legacy = """
syntax = "proto3";
package legacy;
message Reading {
  option deprecated = true;
  int32 value = 1 [deprecated = true];
  repeated int32 samples = 2 [packed = true];
}
"""
    annotations = get_protobuf_annotations(ProtobufSchema("legacy-value.proto", legacy))
    assert annotations.main_message == "legacy.Reading"
    assert not annotations.fields

    aspects = _aspects(
        _workunits(
            RECIPE,
            subjects={"legacy-value": _registered("legacy-value", legacy, "PROTOBUF")},
        ),
        TOPIC_URN.format("legacy"),
    )
    assert set(_fields(aspects)) == {"value", "samples"}


def test_protobuf_annotation_failure_keeps_fields_and_warns() -> None:
    with patch(
        "datahub.ingestion.extractor.protobuf_util.get_protobuf_annotations",
        side_effect=RuntimeError("boom"),
    ):
        workunits, source = _run(RECIPE, subjects=SUBJECTS)
    assert "customer_id" in _fields(_aspects(workunits, TOPIC_URN.format("orders")))
    assert any(
        warning.title == "Failed to read protobuf schema annotations"
        for warning in source.get_report().warnings
    )


def test_protobuf_document_meta_is_not_shared_between_topics_with_the_same_text() -> (
    None
):
    # The same schema text can import different schemas, so one topic's options must
    # not reach another topic, here one whose own annotations failed to compile.
    subjects = {
        **SUBJECTS,
        "orders-copy-value": _registered(
            "orders-copy-value",
            EVENT_PROTO,
            "PROTOBUF",
            references=SUBJECTS["orders-value"].schema.references,
        ),
    }
    real = get_protobuf_annotations

    def annotations_failing_for_the_copy(
        main_schema: ProtobufSchema,
        imported_schemas: Optional[List[ProtobufSchema]] = None,
    ) -> ProtobufAnnotations:
        if main_schema.name.startswith("orders-copy"):
            raise RuntimeError("boom")
        return real(main_schema, imported_schemas)

    with patch(
        "datahub.ingestion.extractor.protobuf_util.get_protobuf_annotations",
        side_effect=annotations_failing_for_the_copy,
    ):
        workunits = _workunits(
            {**RECIPE, "write_semantics": "OVERRIDE"}, subjects=subjects
        )

    orders = _aspects(workunits, TOPIC_URN.format("orders"))
    orders_properties = orders["datasetProperties"]
    assert isinstance(orders_properties, DatasetPropertiesClass)
    assert orders_properties.description == "A customer placed an order."

    copy = _aspects(workunits, TOPIC_URN.format("orders-copy"))
    copy_properties = copy["datasetProperties"]
    assert isinstance(copy_properties, DatasetPropertiesClass)
    assert copy_properties.description != "A customer placed an order."
    assert "ownership" not in copy


def test_avro_field_tags_follow_a_dotted_schema_tags_field() -> None:
    payment = {
        "type": "record",
        "name": "Payment",
        "fields": [
            {"name": "card", "type": "string", "acme": {"event": {"tags": ["pci"]}}}
        ],
    }
    aspects = _aspects(
        _workunits(
            RECIPE,
            subjects={
                "payments-value": _registered(
                    "payments-value", json.dumps(payment), "AVRO"
                )
            },
        ),
        TOPIC_URN.format("payments"),
    )
    card = _fields(aspects)["card"]
    assert card.globalTags is not None
    assert [t.tag for t in card.globalTags.tags] == ["urn:li:tag:pci"]


@pytest.mark.parametrize(
    "tags_value, expected_tags",
    [
        pytest.param("pci", ["urn:li:tag:pci"], id="string-is-one-tag"),
        pytest.param(["pci", 7], ["urn:li:tag:pci"], id="non-string-items-skipped"),
        pytest.param(7, None, id="non-iterable-ignored"),
    ],
)
def test_avro_field_tags_normalize_the_dotted_schema_tags_field_value(
    tags_value: Any, expected_tags: Optional[List[str]]
) -> None:
    payment = {
        "type": "record",
        "name": "Payment",
        "fields": [
            {"name": "card", "type": "string", "acme": {"event": {"tags": tags_value}}},
            {"name": "amount", "type": "long"},
        ],
    }
    aspects = _aspects(
        _workunits(
            RECIPE,
            subjects={
                "payments-value": _registered(
                    "payments-value", json.dumps(payment), "AVRO"
                )
            },
        ),
        TOPIC_URN.format("payments"),
    )
    fields = _fields(aspects)
    assert set(fields) == {"card", "amount"}
    card_tags = fields["card"].globalTags
    if expected_tags is None:
        assert card_tags is None
    else:
        assert card_tags is not None
        assert [t.tag for t in card_tags.tags] == expected_tags


def test_json_schema_map_annotations_reach_the_value_field() -> None:
    schema = {
        "type": "object",
        "properties": {
            "labels": {
                "type": "object",
                "additionalProperties": {"type": "string"},
                "acme": {"field": {"glossary_terms": ["Label"]}},
            }
        },
    }
    fields = list(
        JsonSchemaTranslator.get_fields_from_schema(schema, keep_annotations=True)
    )
    value = next(f for f in fields if "labels" in f.fieldPath)
    assert value.jsonProps is not None
    assert json.loads(value.jsonProps)["acme"] == {
        "field": {"glossary_terms": ["Label"]}
    }


def test_patch_keeps_owners_that_differ_only_in_provenance() -> None:
    steward = "urn:li:corpuser:steward"
    graph = MagicMock()
    graph.get_ownership.return_value = OwnershipClass(
        owners=[
            OwnerClass(owner=steward, type=OwnershipTypeClass.BUSINESS_OWNER),
            OwnerClass(
                owner=steward,
                type=OwnershipTypeClass.BUSINESS_OWNER,
                source=OwnershipSourceClass(type="SOURCE_CONTROL"),
            ),
        ]
    )
    merged = merge_owners(
        graph,
        TOPIC_URN.format("orders"),
        OwnershipClass(
            owners=[
                OwnerClass(
                    owner="urn:li:corpGroup:orders-team",
                    type=OwnershipTypeClass.TECHNICAL_OWNER,
                )
            ]
        ),
        "SERVICE",
    )
    assert len([o for o in merged.owners if o.owner == steward]) == 2


def test_protobuf_repeated_custom_options_become_lists() -> None:
    labelled = """
syntax = "proto3";
package labels;
import "google/protobuf/descriptor.proto";
message Steward { string name = 1; }
enum Sensitivity { LOW = 0; HIGH = 1; }
extend google.protobuf.FieldOptions {
  repeated string tags = 50010;
  repeated Steward stewards = 50011;
  Sensitivity sensitivity = 50012;
  bytes checksum = 50013;
}
message Signup {
  string email = 1 [
    (tags) = "pii", (tags) = "contact",
    (stewards) = {name: "privacy"}, (sensitivity) = HIGH, (checksum) = "ab"
  ];
}
"""
    annotations = get_protobuf_annotations(
        ProtobufSchema("labelled-value.proto", labelled)
    )
    assert annotations.fields[("labels.Signup", "email")].props == {
        "labels": {
            "tags": ["pii", "contact"],
            "stewards": [{"name": "privacy"}],
            "sensitivity": "HIGH",
            "checksum": "YWI=",
        }
    }

    aspects = _aspects(
        _workunits(
            {**RECIPE, "schema_tags_field": "labels.tags"},
            subjects={
                "labelled-value": _registered("labelled-value", labelled, "PROTOBUF")
            },
        ),
        TOPIC_URN.format("labelled"),
    )
    email = _fields(aspects)["email"]
    assert email.globalTags is not None
    assert [t.tag for t in email.globalTags.tags] == [
        "urn:li:tag:pii",
        "urn:li:tag:contact",
    ]


def test_avro_topics_have_no_schema_record_name_property() -> None:
    payment = {
        "type": "record",
        "name": "Payment",
        "namespace": "acme.payments",
        "doc": "A payment was made.",
        "fields": [{"name": "amount", "type": "long"}],
    }
    aspects = _aspects(
        _workunits(
            RECIPE,
            subjects={
                "payments-value": _registered(
                    "payments-value", json.dumps(payment), "AVRO"
                )
            },
        ),
        TOPIC_URN.format("payments"),
    )
    properties = aspects["datasetProperties"]
    assert isinstance(properties, DatasetPropertiesClass)
    assert properties.description == "A payment was made."
    assert "Schema Record Name" not in properties.customProperties
