"""Nested schema fields: the hierarchy GraphQL returns, and governance on deep and map children."""

import logging
from typing import Any, Dict, Iterator, List

import pytest

import datahub.metadata.schema_classes as models
from datahub.emitter.mce_builder import (
    make_data_platform_urn,
    make_dataset_urn,
    make_schema_field_urn,
    make_tag_urn,
    make_term_urn,
)
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.graph.client import DataHubGraph
from datahub.metadata.urns import Urn
from datahub.utilities.hive_schema_to_avro import get_schema_fields_for_hive_column
from tests.e2e.utils import (
    delete_urns,
    execute_graphql,
    unique_suffix,
    wait_for_writes_to_sync,
    with_test_retry,
)
from utilities.domains import Domain
from utilities.metadata_operations import add_tag, add_term, update_description

logger = logging.getLogger(__name__)

pytestmark = pytest.mark.domain(Domain.CATALOG)

# A struct with an array of structs and a map of structs, plus a struct nested 24 levels deep.
TOTALS_TYPE = (
    "struct<visits:bigint,hits:array<struct<page:struct<path:string>>>,"
    "cd:map<string,struct<idx:int>>>"
)
DEEP_LEVELS = 24


def _deep_type() -> str:
    type_string = "int"
    for level in range(DEEP_LEVELS):
        type_string = f"struct<l{level}:{type_string}>"
    return type_string


def _schema_fields() -> List[models.SchemaFieldClass]:
    return get_schema_fields_for_hive_column(
        "totals", TOTALS_TYPE, default_nullable=True
    ) + get_schema_fields_for_hive_column("deep", _deep_type(), default_nullable=True)


def _path_ending(fields: List[models.SchemaFieldClass], suffix: str) -> str:
    matches = [f.fieldPath for f in fields if f.fieldPath.endswith(suffix)]
    assert len(matches) == 1, f"expected one field ending in {suffix}: {matches}"
    return matches[0]


@pytest.fixture(scope="module")
def nested_dataset(graph_client: DataHubGraph) -> Iterator[Dict[str, Any]]:
    suffix = unique_suffix()
    dataset_urn = make_dataset_urn("hive", f"my_db.nested_events_{suffix}")
    tag_urn = make_tag_urn(f"nested_field_tag_{suffix}")
    term_urn = make_term_urn(f"nested_field_term_{suffix}")
    property_urn = f"urn:li:structuredProperty:io.datahubproject.test.nested_{suffix}"
    fields = _schema_fields()

    mcps = [
        MetadataChangeProposalWrapper(
            entityUrn=dataset_urn,
            aspect=models.SchemaMetadataClass(
                schemaName="nested_events",
                platform=make_data_platform_urn("hive"),
                version=0,
                hash="",
                platformSchema=models.OtherSchemaClass(rawSchema=""),
                fields=fields,
            ),
        ),
        MetadataChangeProposalWrapper(
            entityUrn=tag_urn, aspect=models.TagPropertiesClass(name=tag_urn)
        ),
        MetadataChangeProposalWrapper(
            entityUrn=term_urn,
            aspect=models.GlossaryTermInfoClass(
                name=term_urn, definition="Nested field term", termSource="INTERNAL"
            ),
        ),
        MetadataChangeProposalWrapper(
            entityUrn=property_urn,
            aspect=models.StructuredPropertyDefinitionClass(
                qualifiedName=property_urn.split(":")[-1],
                valueType=Urn.make_data_type_urn("string"),
                entityTypes=[Urn.make_entity_type_urn("schemaField")],
                cardinality="SINGLE",
            ),
        ),
    ]
    for mcp in mcps:
        graph_client.emit(mcp)
    wait_for_writes_to_sync()

    yield {
        "dataset_urn": dataset_urn,
        "tag_urn": tag_urn,
        "term_urn": term_urn,
        "property_urn": property_urn,
        "fields": fields,
    }

    try:
        delete_urns(graph_client, [dataset_urn, tag_urn, term_urn, property_urn])
    except Exception:
        logger.exception("cleanup of nested field test data failed")


SCHEMA_QUERY = """
query getNestedSchema($urn: String!) {
  dataset(urn: $urn) {
    schemaMetadata {
      topLevelFieldCount
      fields {
        fieldPath
        parentFieldPath
        depth
        name
        childFieldPaths
        schemaFieldEntity {
          structuredProperties {
            properties {
              structuredProperty { urn }
              values { ... on StringValue { stringValue } }
            }
          }
        }
      }
    }
    editableSchemaMetadata {
      editableSchemaFieldInfo {
        fieldPath
        description
        tags { tags { tag { urn } } }
        glossaryTerms { terms { term { urn } } }
      }
    }
  }
}
"""


def _get_dataset(auth_session, dataset_urn: str) -> Dict[str, Any]:
    return execute_graphql(auth_session, SCHEMA_QUERY, {"urn": dataset_urn})["data"][
        "dataset"
    ]


def test_schema_returns_the_nested_field_hierarchy(auth_session, nested_dataset):
    fields = nested_dataset["fields"]
    cd = _path_ending(fields, "].cd")
    idx = _path_ending(fields, "].idx")
    deepest = _path_ending(fields, "].l0")

    @with_test_retry()
    def _assert_hierarchy() -> None:
        schema = _get_dataset(auth_session, nested_dataset["dataset_urn"])[
            "schemaMetadata"
        ]
        by_path = {f["fieldPath"]: f for f in schema["fields"]}
        assert schema["topLevelFieldCount"] == 2
        assert by_path[idx]["parentFieldPath"] == cd
        assert by_path[idx]["depth"] == 2
        assert by_path[idx]["name"] == "idx"
        assert by_path[cd]["childFieldPaths"] == [idx]
        assert by_path[idx]["childFieldPaths"] == []
        assert by_path[deepest]["depth"] == DEEP_LEVELS
        assert by_path[deepest]["name"] == "l0"

    _assert_hierarchy()


def _set_structured_property(auth_session, dataset_urn, field_path, property_urn):
    execute_graphql(
        auth_session,
        """
        mutation upsertStructuredProperties($input: UpsertStructuredPropertiesInput!) {
          upsertStructuredProperties(input: $input) {
            properties { structuredProperty { urn } }
          }
        }
        """,
        {
            "input": {
                "assetUrn": make_schema_field_urn(dataset_urn, field_path),
                "structuredPropertyInputParams": [
                    {
                        "structuredPropertyUrn": property_urn,
                        "values": [{"stringValue": "governed"}],
                    }
                ],
            }
        },
    )


def _field_properties(dataset: Dict[str, Any], field_path: str) -> List[Any]:
    fields = {f["fieldPath"]: f for f in dataset["schemaMetadata"]["fields"]}
    properties = fields[field_path]["schemaFieldEntity"]["structuredProperties"][
        "properties"
    ]
    return [
        (p["structuredProperty"]["urn"], p["values"][0]["stringValue"])
        for p in properties
    ]


@pytest.mark.parametrize("leaf", ["].idx", "].l0"])
def test_nested_field_docs_tags_and_terms(auth_session, nested_dataset, leaf):
    """A map child and a field 24 levels deep take a description, a tag and a term."""
    dataset_urn = nested_dataset["dataset_urn"]
    field_path = _path_ending(nested_dataset["fields"], leaf)

    update_description(
        auth_session, dataset_urn, f"about {field_path}", field_path, "DATASET_FIELD"
    )
    add_tag(
        auth_session,
        dataset_urn,
        nested_dataset["tag_urn"],
        field_path,
        "DATASET_FIELD",
    )
    add_term(
        auth_session,
        dataset_urn,
        nested_dataset["term_urn"],
        field_path,
        "DATASET_FIELD",
    )

    @with_test_retry()
    def _assert_governed() -> None:
        dataset = _get_dataset(auth_session, dataset_urn)
        editable = {
            info["fieldPath"]: info
            for info in dataset["editableSchemaMetadata"]["editableSchemaFieldInfo"]
        }
        info = editable[field_path]
        assert info["description"] == f"about {field_path}"
        assert [t["tag"]["urn"] for t in info["tags"]["tags"]] == [
            nested_dataset["tag_urn"]
        ]
        assert [t["term"]["urn"] for t in info["glossaryTerms"]["terms"]] == [
            nested_dataset["term_urn"]
        ]

    _assert_governed()


def test_nested_map_child_structured_property(auth_session, nested_dataset):
    dataset_urn = nested_dataset["dataset_urn"]
    field_path = _path_ending(nested_dataset["fields"], "].idx")
    _set_structured_property(
        auth_session, dataset_urn, field_path, nested_dataset["property_urn"]
    )

    @with_test_retry()
    def _assert_property() -> None:
        dataset = _get_dataset(auth_session, dataset_urn)
        assert _field_properties(dataset, field_path) == [
            (nested_dataset["property_urn"], "governed")
        ]

    _assert_property()
