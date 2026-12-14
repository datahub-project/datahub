"""entity_cleaning: what an entity read looks like once it is bounded for an LLM."""

from typing import Optional
from unittest.mock import patch

from datahub_core_mcp_tools import entity_cleaning
from datahub_core_mcp_tools.entity_cleaning import (
    clean_get_entities_response,
    documentation_entries,
    sanitize_and_truncate_description,
    truncate_descriptions,
)
from datahub_core_mcp_tools.token_estimator import estimate_dict_tokens

DATASET = "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.sales.orders,PROD)"


def test_embedded_images_become_alt_text_and_sql_survives() -> None:
    text = (
        'Revenue <img src="data:image/png;base64,AAAA" alt="chart"> where a <> b '
        "and ![diagram](data:image/png;base64,BBBB) &amp; more"
    )

    assert sanitize_and_truncate_description(text, 500) == (
        "Revenue chart where a <> b and diagram & more"
    )


def test_a_cut_description_says_how_much_was_dropped() -> None:
    cut = sanitize_and_truncate_description(
        "alpha beta gamma delta", 12, dropped_count=True
    )

    assert cut == "alpha beta… [+12 chars]"


def test_long_custom_property_values_are_marked_as_truncated() -> None:
    entity = {"properties": {"customProperties": [{"key": "sql", "value": "x" * 6000}]}}

    truncate_descriptions(entity)

    value = entity["properties"]["customProperties"][0]["value"]
    assert value.startswith("x" * 5000)
    assert value.endswith("[value truncated: showing 5000 of 6000 chars]")


def test_documentation_entries_carry_their_origin() -> None:
    documentation = {
        "documentations": [
            {
                "documentation": "Copied from upstream.",
                "attribution": {
                    "sourceDetail": [{"key": "propagated", "value": "true"}]
                },
            },
            {
                "documentation": "Model output.",
                "attribution": {"sourceDetail": [{"key": "inferred", "value": "true"}]},
            },
            {"documentation": "Ingested."},
        ]
    }

    assert [
        e["origin"] for e in documentation_entries(documentation, max_length=100)
    ] == [
        "propagated",
        "ai_generated",
        "unknown",
    ]


def test_documentation_entry_from_a_source_is_declared_by_it() -> None:
    contract = "urn:li:dataContract:accounts-contract"
    documentation = {
        "documentations": [
            {
                "documentation": "One row per account.",
                "attribution": {
                    "source": {"urn": contract, "type": "DATA_CONTRACT"},
                    "sourceDetail": [{"key": "contractVersion", "value": "1.2.0"}],
                },
            },
            {
                # A flag outranks the source: propagation names its action as source.
                "documentation": "Copied from upstream.",
                "attribution": {
                    "source": {"urn": "urn:li:dataHubAction:propagation"},
                    "sourceDetail": [{"key": "propagated", "value": "true"}],
                },
            },
        ]
    }

    assert documentation_entries(documentation, max_length=100) == [
        {"text": "One row per account.", "origin": "declared", "source": contract},
        {"text": "Copied from upstream.", "origin": "propagated"},
    ]


def test_unflagged_propagation_is_declared_by_its_origin_not_the_action() -> None:
    # Propagation with omit_attribution_is_propagated, as logical models use it,
    # names its action as source and sets propagated to "false".
    logical = "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:logical,accounts,PROD),id)"
    action = {"urn": "urn:li:dataHubAction:logical-models", "type": "DATAHUB_ACTION"}
    documentation = {
        "documentations": [
            {
                "documentation": "Account id.",
                "attribution": {
                    "source": action,
                    "sourceDetail": [
                        {"key": "propagated", "value": "false"},
                        {"key": "origin", "value": logical},
                    ],
                },
            },
            {
                "documentation": "No origin recorded.",
                "attribution": {
                    "source": action,
                    "sourceDetail": [{"key": "propagated", "value": "false"}],
                },
            },
        ]
    }

    assert documentation_entries(documentation, max_length=100) == [
        {"text": "Account id.", "origin": "declared", "source": logical},
        {"text": "No origin recorded.", "origin": "unknown"},
    ]


def _schema_entity(fields: list[dict], edits: list[dict] | None = None) -> dict:
    return {
        "urn": DATASET,
        "schemaMetadata": {"fields": fields, "platformSchema": {"schema": ""}},
        "editableSchemaMetadata": {"editableSchemaFieldInfo": edits or []},
    }


def _tags(*names: str) -> dict:
    return {"tags": [{"tag": {"properties": {"name": n}}} for n in names]}


def test_columns_are_ordered_by_usefulness_and_ui_edits_are_merged() -> None:
    entity = _schema_entity(
        [
            {"fieldPath": "z_plain", "nativeDataType": "INT"},
            {"fieldPath": "a_tagged", "tags": _tags("pii")},
            {"fieldPath": "m_described", "description": "Order total."},
            {"fieldPath": "id", "isPartOfKey": True, "nullable": False},
        ],
        edits=[
            {"fieldPath": "a_tagged", "description": "Edited.", "tags": _tags("pii")},
            {"fieldPath": "m_described", "description": "Order total."},
        ],
    )

    schema = clean_get_entities_response(entity)["schemaMetadata"]

    assert [f["fieldPath"] for f in schema["fields"]] == [
        "id",
        "m_described",
        "a_tagged",
        "z_plain",
    ]
    tagged = schema["fields"][2]
    assert tagged["tags"] == ["pii"]
    assert tagged["editedDescription"] == "Edited."
    # Same as what ingestion wrote: not repeated.
    assert "editedTags" not in tagged
    assert "editedDescription" not in schema["fields"][1]
    assert "platformSchema" not in schema


def test_a_key_value_platform_schema_is_kept() -> None:
    entity = _schema_entity([{"fieldPath": "id"}])
    entity["schemaMetadata"]["platformSchema"] = {
        "keySchema": '{"type": "string"}',
        "valueSchema": '{"type": "record", "name": "Order"}',
    }

    schema = clean_get_entities_response(entity)["schemaMetadata"]

    assert schema["platformSchema"] == entity["schemaMetadata"]["platformSchema"]


def test_column_text_is_a_preview_unless_the_column_was_targeted() -> None:
    long_text = "word " * 100
    entity = _schema_entity([{"fieldPath": "notes", "description": long_text}])

    preview = clean_get_entities_response(entity)
    full = clean_get_entities_response(entity, full_text_columns=["notes"])

    assert preview["schemaMetadata"]["fields"][0]["description"].endswith("chars]")
    assert len(preview["schemaMetadata"]["fields"][0]["description"]) < 150
    assert full["schemaMetadata"]["fields"][0]["description"] == long_text


def test_a_named_preview_that_no_longer_fits_the_share_is_left_out() -> None:
    long_text = "word " * 1000
    columns = [
        {"fieldPath": "net_revenue_a", "description": long_text},
        {"fieldPath": "net_revenue_b", "description": long_text},
    ]
    one_preview = clean_get_entities_response(_schema_entity(columns[:1]))[
        "schemaMetadata"
    ]["fields"][0]
    # Room for one preview and not two, and below the whole-entity budget.
    budget = estimate_dict_tokens(one_preview) + 1

    schema = clean_get_entities_response(
        _schema_entity(columns),
        selected_columns=["net_revenue"],
        full_text_columns=["net_revenue_a", "net_revenue_b"],
        schema_token_budget=budget,
    )["schemaMetadata"]

    (kept,) = schema["fields"]
    assert kept["fieldPath"] == "net_revenue_a"
    assert kept["description"].endswith("chars]")
    assert schema["matchedColumns"] == 2
    assert schema["schemaFieldsTruncated"]["includedFields"] == 1


def test_the_schema_budget_keeps_at_least_one_column_and_says_what_it_cut() -> None:
    entity = _schema_entity([{"fieldPath": f"col_{i}"} for i in range(50)])

    schema = clean_get_entities_response(entity, schema_token_budget=1)[
        "schemaMetadata"
    ]

    assert len(schema["fields"]) == 1
    assert schema["schemaFieldsTruncated"] == {
        "totalFields": 50,
        "includedFields": 1,
        "offset": 0,
    }


def test_offset_and_limit_page_through_the_ordered_columns() -> None:
    entity = _schema_entity([{"fieldPath": f"col_{i:02d}"} for i in range(10)])

    schema = clean_get_entities_response(entity, offset=4, limit=3)["schemaMetadata"]

    assert [f["fieldPath"] for f in schema["fields"]] == ["col_04", "col_05", "col_06"]


def test_long_documents_and_view_sql_are_capped() -> None:
    with patch.object(entity_cleaning, "DOCUMENT_CONTENT_CHAR_LIMIT", 10):
        document = clean_get_entities_response(
            {"urn": "urn:li:document:d", "info": {"contents": {"text": "x" * 25}}}
        )
    view = clean_get_entities_response(
        {"urn": DATASET, "viewProperties": {"logic": "SELECT " + "a, " * 3000}}
    )

    contents = document["info"]["contents"]
    assert contents["text"].startswith("x" * 10 + "\n\n[Content truncated.")
    assert contents["_originalLengthChars"] == 25
    assert view["viewProperties"]["logic"].endswith("... [truncated]")


def test_last_modified_stamps_become_dates() -> None:
    cleaned = clean_get_entities_response(
        {"urn": DATASET, "properties": {"lastModified": {"time": 1779284700000}}}
    )

    assert cleaned["properties"]["lastModified"] == "2026-05-20"


def test_a_column_read_by_its_urn_keeps_its_structured_properties() -> None:
    raw = {
        "urn": f"urn:li:schemaField:({DATASET},user_id)",
        "structuredProperties": {
            "properties": [
                {
                    "structuredProperty": {
                        "urn": "urn:li:structuredProperty:retention",
                        "definition": {"displayName": "Retention"},
                    },
                    "values": [{"stringValue": "30 days"}],
                }
            ]
        },
    }

    cleaned = clean_get_entities_response(raw, include_schema_field_entity_attrs=False)

    assert cleaned["structuredProperties"] == [
        {"name": "Retention", "values": ["30 days"]}
    ]


def test_contract_members_are_ranked_by_assertion_status_first() -> None:
    # A member's latest run can pass while DataHub Cloud reports it failing: the
    # status decides the verdict, so it must survive the cap.
    def member(i: int, status: Optional[str] = None) -> dict:
        assertion: dict = {
            "urn": f"urn:li:assertion:a{i}",
            "runEvents": {"runEvents": [{"result": {"type": "SUCCESS"}}]},
        }
        if status:
            assertion["assertionStatus"] = status
        return {"assertion": assertion}

    members = [member(i) for i in range(30)] + [member(30, "FAILING")]
    properties: dict = {"dataQuality": members}

    entity_cleaning.cap_data_contract_members(
        {"urn": "urn:li:dataContract:c", "properties": properties}
    )

    assert properties["dataQuality"][0]["assertion"]["urn"] == "urn:li:assertion:a30"
    assert properties["dataQualityTotal"] == 31
