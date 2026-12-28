import json
from typing import Dict, List, Optional, Sequence, Type, Union

from datahub.emitter.mce_builder import make_data_platform_urn, make_tag_urn
from datahub.ingestion.source.hubspot.constants import (
    ARRAY_ITEM_TYPE,
    CALCULATED_BY_HUBSPOT,
    CALCULATED_FORMULA,
    DESCRIPTION_SEPARATOR,
    LINE_SEPARATOR,
    MAX_OPTIONS_IN_DESCRIPTION,
    MORE_OPTIONS_LINE,
    MULTI_SELECT_FIELD_TYPE,
    NATIVE_PROPERTY_TYPE,
    OPTION_LINE,
    OPTIONS_HEADER,
    PIPELINE_LINE,
    PIPELINE_PROPERTIES,
    PIPELINES_HEADER,
    PLATFORM,
    RECORD_ID_PROPERTY,
    STAGE_LINE,
    STAGE_PIPELINE_HEADER,
    STAGE_PROPERTIES,
    STAGES_HEADER,
    TAG_HIGHLY_SENSITIVE,
    TAG_PREFIX_PROPERTY_GROUP,
    TAG_SENSITIVE,
    UNKNOWN_FORM_FIELD_TYPE,
    UNKNOWN_HUBDB_TYPE,
    DataSensitivity,
    FormFieldType,
    HubDbColumnType,
    HubSpotPropertyType,
)
from datahub.ingestion.source.hubspot.models import (
    FormField,
    FormFieldJsonProps,
    HubDbColumn,
    HubSpotModel,
    HubSpotProperty,
    Pipeline,
    PropertyJsonProps,
)
from datahub.metadata.schema_classes import (
    ArrayTypeClass,
    BooleanTypeClass,
    DateTypeClass,
    EnumTypeClass,
    ForeignKeyConstraintClass,
    GlobalTagsClass,
    NullTypeClass,
    NumberTypeClass,
    OtherSchemaClass,
    RecordTypeClass,
    SchemaFieldClass,
    SchemaFieldDataTypeClass,
    SchemaMetadataClass,
    StringTypeClass,
    TagAssociationClass,
    TimeTypeClass,
)

FieldTypeClass = Type[
    Union[
        ArrayTypeClass,
        BooleanTypeClass,
        DateTypeClass,
        EnumTypeClass,
        NullTypeClass,
        NumberTypeClass,
        RecordTypeClass,
        StringTypeClass,
        TimeTypeClass,
    ]
]

PROPERTY_TYPE_MAPPING: Dict[str, FieldTypeClass] = {
    HubSpotPropertyType.STRING: StringTypeClass,
    HubSpotPropertyType.PHONE_NUMBER: StringTypeClass,
    HubSpotPropertyType.NUMBER: NumberTypeClass,
    HubSpotPropertyType.BOOL: BooleanTypeClass,
    HubSpotPropertyType.ENUMERATION: EnumTypeClass,
    HubSpotPropertyType.DATE: DateTypeClass,
    HubSpotPropertyType.DATETIME: TimeTypeClass,
    HubSpotPropertyType.JSON: RecordTypeClass,
    HubSpotPropertyType.OBJECT_COORDINATES: StringTypeClass,
}

HUBDB_TYPE_MAPPING: Dict[str, FieldTypeClass] = {
    HubDbColumnType.TEXT: StringTypeClass,
    HubDbColumnType.RICHTEXT: StringTypeClass,
    HubDbColumnType.URL: StringTypeClass,
    HubDbColumnType.IMAGE: StringTypeClass,
    HubDbColumnType.VIDEO: StringTypeClass,
    HubDbColumnType.FILE: StringTypeClass,
    HubDbColumnType.NUMBER: NumberTypeClass,
    HubDbColumnType.CURRENCY: NumberTypeClass,
    HubDbColumnType.BOOLEAN: BooleanTypeClass,
    HubDbColumnType.DATE: DateTypeClass,
    HubDbColumnType.DATETIME: TimeTypeClass,
    HubDbColumnType.SELECT: EnumTypeClass,
    HubDbColumnType.MULTISELECT: ArrayTypeClass,
    HubDbColumnType.FOREIGN_ID: ArrayTypeClass,
    HubDbColumnType.LOCATION: RecordTypeClass,
}

# Form fields are typed by widget, not by the property they write to.
FORM_FIELD_TYPE_MAPPING: Dict[str, FieldTypeClass] = {
    FormFieldType.NUMBER: NumberTypeClass,
    FormFieldType.SINGLE_CHECKBOX: BooleanTypeClass,
    FormFieldType.MULTIPLE_CHECKBOXES: ArrayTypeClass,
    FormFieldType.DROPDOWN: EnumTypeClass,
    FormFieldType.RADIO: EnumTypeClass,
    FormFieldType.DATEPICKER: DateTypeClass,
}


def _data_type(type_class: FieldTypeClass) -> SchemaFieldDataTypeClass:
    if type_class is ArrayTypeClass:
        return SchemaFieldDataTypeClass(
            type=ArrayTypeClass(nestedType=[ARRAY_ITEM_TYPE])
        )
    return SchemaFieldDataTypeClass(type=type_class())


def map_property_type(prop: HubSpotProperty) -> Optional[FieldTypeClass]:
    if (
        prop.type == HubSpotPropertyType.ENUMERATION
        and prop.field_type == MULTI_SELECT_FIELD_TYPE
    ):
        return ArrayTypeClass
    return PROPERTY_TYPE_MAPPING.get(prop.type)


def _options_description(prop: HubSpotProperty) -> Optional[str]:
    visible = [option for option in prop.options if not option.hidden]
    if not visible:
        return None
    shown = visible[:MAX_OPTIONS_IN_DESCRIPTION]
    lines = [
        OPTION_LINE.format(value=option.value, label=option.label) for option in shown
    ]
    if len(visible) > len(shown):
        lines.append(MORE_OPTIONS_LINE.format(count=len(visible) - len(shown)))
    return OPTIONS_HEADER + LINE_SEPARATOR.join(lines)


def _pipeline_description(
    prop_name: str, pipelines: Sequence[Pipeline]
) -> Optional[str]:
    active = [pipeline for pipeline in pipelines if not pipeline.archived]
    if not active:
        return None
    if prop_name in PIPELINE_PROPERTIES:
        lines = [
            PIPELINE_LINE.format(id=pipeline.id, label=pipeline.label)
            for pipeline in active
        ]
        return PIPELINES_HEADER + LINE_SEPARATOR.join(lines)
    if prop_name in STAGE_PROPERTIES:
        sections = []
        for pipeline in active:
            stages = [
                STAGE_LINE.format(id=stage.id, label=stage.label)
                for stage in sorted(
                    pipeline.stages, key=lambda stage: stage.display_order or 0
                )
                if not stage.archived
            ]
            sections.append(
                STAGE_PIPELINE_HEADER.format(label=pipeline.label)
                + LINE_SEPARATOR.join(stages)
            )
        return STAGES_HEADER + LINE_SEPARATOR.join(sections)
    return None


def property_description(
    prop: HubSpotProperty, pipelines: Sequence[Pipeline]
) -> Optional[str]:
    parts: List[str] = []
    if prop.description:
        parts.append(prop.description.strip())
    if prop.calculation_formula:
        parts.append(CALCULATED_FORMULA.format(formula=prop.calculation_formula))
    elif prop.calculated:
        parts.append(CALCULATED_BY_HUBSPOT)
    # Pipeline and stage options repeat the pipeline text, so they are listed only
    # when no pipeline text could be built.
    pipeline_text = _pipeline_description(prop.name, pipelines)
    options_text = None if pipeline_text else _options_description(prop)
    for text in (pipeline_text, options_text):
        if text:
            parts.append(text)
    return DESCRIPTION_SEPARATOR.join(parts) if parts else None


def _json_props(props: HubSpotModel, exclude_none: bool) -> str:
    # Sorted keys keep the emitted aspect stable between runs.
    return json.dumps(
        props.model_dump(mode="json", by_alias=True, exclude_none=exclude_none),
        sort_keys=True,
    )


def _property_json_props(prop: HubSpotProperty) -> str:
    # False flags are left out with None so only the notable ones show.
    props = PropertyJsonProps(
        field_type=prop.field_type or None,
        group_name=prop.group_name or None,
        hubspot_defined=prop.hubspot_defined or None,
        hidden=prop.hidden or None,
        has_unique_value=prop.has_unique_value or None,
        calculated=prop.calculated or None,
        form_field=prop.form_field or None,
        data_sensitivity=prop.data_sensitivity or None,
        sensitive_data_categories=prop.sensitive_data_categories or None,
        referenced_object_type=prop.referenced_object_type or None,
        external_options=prop.external_options or None,
        read_only_value=prop.modification_metadata.read_only_value or None
        if prop.modification_metadata
        else None,
        created_user_id=prop.created_user_id or None,
    )
    return _json_props(props, exclude_none=True)


def _property_tags(prop: HubSpotProperty) -> Optional[GlobalTagsClass]:
    tags: List[str] = []
    if prop.group_name:
        tags.append(f"{TAG_PREFIX_PROPERTY_GROUP}{prop.group_name}")
    if prop.data_sensitivity == DataSensitivity.SENSITIVE:
        tags.append(TAG_SENSITIVE)
    elif prop.data_sensitivity == DataSensitivity.HIGHLY_SENSITIVE:
        tags.append(TAG_HIGHLY_SENSITIVE)
    if not tags:
        return None
    return GlobalTagsClass(
        tags=[TagAssociationClass(tag=make_tag_urn(tag)) for tag in tags]
    )


def build_property_field(
    prop: HubSpotProperty,
    type_class: Optional[FieldTypeClass],
    pipelines: Sequence[Pipeline],
    ingest_tags: bool,
) -> SchemaFieldClass:
    return SchemaFieldClass(
        fieldPath=prop.name,
        type=_data_type(type_class or NullTypeClass),
        nativeDataType=NATIVE_PROPERTY_TYPE.format(
            type=prop.type, field_type=prop.field_type
        )
        if prop.field_type
        else prop.type,
        label=prop.label or None,
        description=property_description(prop, pipelines),
        nullable=prop.name != RECORD_ID_PROPERTY,
        isPartOfKey=prop.name == RECORD_ID_PROPERTY,
        globalTags=_property_tags(prop) if ingest_tags else None,
        jsonProps=_property_json_props(prop),
    )


def build_hubdb_field(column: HubDbColumn) -> SchemaFieldClass:
    type_class = HUBDB_TYPE_MAPPING.get(column.type, NullTypeClass)
    return SchemaFieldClass(
        fieldPath=column.name,
        type=_data_type(type_class),
        nativeDataType=column.type or UNKNOWN_HUBDB_TYPE,
        label=column.label or None,
        description=column.description or None,
        nullable=True,
    )


def build_form_field(field: FormField) -> SchemaFieldClass:
    type_class = (
        FORM_FIELD_TYPE_MAPPING.get(field.field_type, StringTypeClass)
        if field.field_type
        else StringTypeClass
    )
    return SchemaFieldClass(
        fieldPath=field.name,
        type=_data_type(type_class),
        nativeDataType=field.field_type or UNKNOWN_FORM_FIELD_TYPE,
        label=field.label or None,
        description=field.description or None,
        nullable=not field.required,
        jsonProps=_json_props(
            FormFieldJsonProps(
                object_type_id=field.object_type_id, hidden=field.hidden
            ),
            exclude_none=False,
        ),
    )


def build_schema_metadata(
    schema_name: str,
    fields: List[SchemaFieldClass],
    foreign_keys: Optional[List[ForeignKeyConstraintClass]] = None,
) -> SchemaMetadataClass:
    return SchemaMetadataClass(
        schemaName=schema_name,
        platform=make_data_platform_urn(PLATFORM),
        version=0,
        hash="",
        platformSchema=OtherSchemaClass(rawSchema=""),
        fields=sorted(fields, key=lambda field: field.fieldPath),
        foreignKeys=foreign_keys or None,
    )
