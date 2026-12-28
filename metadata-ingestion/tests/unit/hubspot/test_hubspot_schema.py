import json

from datahub.ingestion.source.hubspot.models import (
    HubSpotForm,
    HubSpotProperty,
    Pipeline,
    PipelineStage,
    PropertyOption,
)
from datahub.ingestion.source.hubspot.schema import (
    build_property_field,
    map_property_type,
    property_description,
)
from datahub.metadata.schema_classes import ArrayTypeClass, NullTypeClass

PIPELINE = Pipeline(
    id="default",
    label="Sales",
    stages=[
        PipelineStage(id="won", label="Won", display_order=2),
        PipelineStage(id="new", label="New", display_order=1),
        PipelineStage(id="old", label="Old", display_order=0, archived=True),
    ],
)


def test_multi_select_enumeration_maps_to_array() -> None:
    prop = HubSpotProperty(name="tags", type="enumeration", field_type="checkbox")
    assert map_property_type(prop) is ArrayTypeClass


def test_unknown_type_is_a_null_field_not_an_error() -> None:
    prop = HubSpotProperty(name="odd", type="unsupported_type")
    assert map_property_type(prop) is None
    field = build_property_field(prop, None, [], ingest_tags=False)
    assert isinstance(field.type.type, NullTypeClass)


def test_stage_description_lists_active_stages_in_order() -> None:
    prop = HubSpotProperty(name="dealstage", type="enumeration", description="Stage.")
    description = property_description(prop, [PIPELINE])
    assert description is not None
    assert description.index("`new`") < description.index("`won`")
    assert "`old`" not in description


def test_json_props_leave_out_unset_flags() -> None:
    prop = HubSpotProperty(name="email", type="string", calculated=True)
    field = build_property_field(prop, None, [], ingest_tags=False)
    assert field.jsonProps is not None
    assert json.loads(field.jsonProps) == {"calculated": True}


def test_stage_options_are_kept_without_pipelines() -> None:
    prop = HubSpotProperty(
        name="dealstage",
        type="enumeration",
        options=[PropertyOption(label="Won", value="won")],
    )
    description = property_description(prop, [])
    assert description is not None
    assert "`won`" in description


def test_form_fields_keep_one_field_per_object() -> None:
    form = HubSpotForm.model_validate(
        {
            "id": "f1",
            "name": "Signup",
            "fieldGroups": [
                {
                    "fields": [
                        {"name": "phone", "objectTypeId": "0-1"},
                        {"name": "phone", "objectTypeId": "0-2"},
                    ]
                }
            ],
        }
    )
    assert [field.object_type_id for field in form.fields()] == ["0-1", "0-2"]
    assert [field.name for field in form.schema_fields()] == ["phone"]
