from __future__ import annotations

from datetime import datetime, timezone
from typing import Callable, Dict, Generic, List, Optional, Set, TypeVar, Union

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, JsonValue
from pydantic.alias_generators import to_camel
from typing_extensions import Annotated

from datahub.ingestion.api.source import SourceCapability
from datahub.ingestion.source.hubspot.constants import (
    DEFAULT_UI_DOMAIN,
    KNOWN_ACTION_KINDS,
    LIST_SEPARATOR,
    PIPELINE_SUMMARY,
    SNAKE_CASE_SEPARATOR,
    WORD_SEPARATOR,
    WORKFLOW_ID_INPUT_TYPE,
    WorkflowIdInputType,
)
from datahub.metadata.schema_classes import (
    FineGrainedLineageClass,
    ForeignKeyConstraintClass,
    SchemaFieldClass,
    UpstreamClass,
)

JsonObject = Dict[str, JsonValue]
ModelT = TypeVar("ModelT", bound=BaseModel)


def _as_utc(value: datetime) -> datetime:
    return value if value.tzinfo else value.replace(tzinfo=timezone.utc)


UtcDatetime = Annotated[datetime, AfterValidator(_as_utc)]


class HubSpotModel(BaseModel):
    # HubSpot adds response fields within a version, so unknown ones are ignored rather
    # than failing a run; ids are strings in some APIs and integers in others.
    model_config = ConfigDict(
        alias_generator=to_camel,
        populate_by_name=True,
        extra="ignore",
        frozen=True,
        coerce_numbers_to_str=True,
    )


class InternalModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


class ErrorContext(HubSpotModel):
    required_granular_scopes: List[str] = Field(default_factory=list)
    missing_scopes: List[str] = Field(default_factory=list)


class ErrorBody(HubSpotModel):
    message: Optional[str] = None
    category: Optional[str] = None
    policy_name: Optional[str] = None
    context: ErrorContext = Field(default_factory=ErrorContext)


class Results(HubSpotModel, Generic[ModelT]):
    # Required, so a 2xx body of another shape fails the read instead of looking
    # like an empty listing that would let stale-entity removal delete everything.
    results: List[ModelT]


class BatchResults(Results[ModelT], Generic[ModelT]):
    num_errors: int = 0


class PagingCursor(HubSpotModel):
    after: Optional[str] = None


class Paging(HubSpotModel):
    next: Optional[PagingCursor] = None


class Page(HubSpotModel):
    # Required for the same reason as Results.results.
    results: List[JsonObject]
    paging: Optional[Paging] = None

    def next_cursor(self) -> Optional[str]:
        if self.paging is None or self.paging.next is None:
            return None
        return self.paging.next.after


class ObjectEnablement(HubSpotModel):
    enablement_by_object_type_id: Dict[str, bool] = Field(default_factory=dict)


class ListSearchRequest(HubSpotModel):
    offset: int
    count: int
    list_ids: List[str] = Field(default_factory=list)
    processing_types: List[str] = Field(default_factory=list)
    additional_properties: List[str] = Field(default_factory=list)


class ListSummary(HubSpotModel):
    list_id: str


class ListSearchPage(HubSpotModel):
    # Required for the same reason as Results.results.
    lists: List[ListSummary]
    has_more: bool = False
    offset: Optional[int] = None


class WorkflowIdInput(HubSpotModel):
    flow_id: str
    type: WorkflowIdInputType = WORKFLOW_ID_INPUT_TYPE


class WorkflowBatchReadRequest(HubSpotModel):
    inputs: List[WorkflowIdInput]


class AccountDetails(HubSpotModel):
    portal_id: int
    portal_name: Optional[str] = None
    account_type: Optional[str] = None
    ui_domain: Optional[str] = None
    data_hosting_location: Optional[str] = None
    time_zone: Optional[str] = None
    company_currency: Optional[str] = None

    def ui_url(self, template: str, **ids: str) -> str:
        return template.format(
            ui_domain=self.ui_domain or DEFAULT_UI_DOMAIN,
            portal_id=self.portal_id,
            **ids,
        )


class OAuthToken(BaseModel):
    model_config = ConfigDict(extra="ignore")

    access_token: str
    expires_in: int


class PropertyOption(HubSpotModel):
    label: str = ""
    value: str = ""
    description: Optional[str] = None
    hidden: bool = False
    display_order: Optional[int] = None


class PropertyModificationMetadata(HubSpotModel):
    archivable: Optional[bool] = None
    read_only_definition: Optional[bool] = None
    read_only_options: Optional[bool] = None
    read_only_value: Optional[bool] = None


class HubSpotProperty(HubSpotModel):
    name: str
    label: str = ""
    type: str = ""
    field_type: str = ""
    group_name: Optional[str] = None
    description: Optional[str] = None
    options: List[PropertyOption] = Field(default_factory=list)
    archived: bool = False
    calculated: bool = False
    calculation_formula: Optional[str] = None
    hubspot_defined: Optional[bool] = None
    hidden: bool = False
    form_field: Optional[bool] = None
    has_unique_value: bool = False
    external_options: Optional[bool] = None
    data_sensitivity: Optional[str] = None
    sensitive_data_categories: List[str] = Field(default_factory=list)
    referenced_object_type: Optional[str] = None
    display_order: Optional[int] = None
    created_at: Optional[UtcDatetime] = None
    updated_at: Optional[UtcDatetime] = None
    created_user_id: Optional[str] = None
    modification_metadata: Optional[PropertyModificationMetadata] = None


class ObjectSchemaLabels(HubSpotModel):
    singular: Optional[str] = None
    plural: Optional[str] = None


class CustomObjectSchema(HubSpotModel):
    id: str
    name: str
    object_type_id: str
    fully_qualified_name: str = ""
    description: Optional[str] = None
    labels: ObjectSchemaLabels = Field(default_factory=ObjectSchemaLabels)
    primary_display_property: Optional[str] = None
    secondary_display_properties: List[str] = Field(default_factory=list)
    searchable_properties: List[str] = Field(default_factory=list)
    required_properties: List[str] = Field(default_factory=list)
    archived: bool = False
    created_at: Optional[UtcDatetime] = None
    updated_at: Optional[UtcDatetime] = None
    created_by_user_id: Optional[str] = None


class AssociationLabel(HubSpotModel):
    category: str
    type_id: int
    label: Optional[str] = None


class PipelineStage(HubSpotModel):
    id: str
    label: str
    display_order: Optional[int] = None
    archived: bool = False


class Pipeline(HubSpotModel):
    id: str
    label: str
    display_order: Optional[int] = None
    archived: bool = False
    stages: List[PipelineStage] = Field(default_factory=list)


class ObjectTypeUsage(HubSpotModel):
    object_type_id: str
    usage: Optional[int] = None


class CustomObjectUsage(HubSpotModel):
    by_object_type: List[ObjectTypeUsage] = Field(default_factory=list)


class RecordLimits(HubSpotModel):
    hubspot_defined_object_types: List[ObjectTypeUsage] = Field(default_factory=list)
    custom_object_types: CustomObjectUsage = Field(default_factory=CustomObjectUsage)

    def usage_by_object_type_id(self) -> Dict[str, int]:
        usages: Dict[str, int] = {}
        for item in [
            *self.hubspot_defined_object_types,
            *self.custom_object_types.by_object_type,
        ]:
            if item.usage is not None:
                usages[item.object_type_id] = item.usage
        return usages


class HubSpotUser(HubSpotModel):
    id: str
    email: Optional[str] = None
    first_name: Optional[str] = None
    last_name: Optional[str] = None
    primary_team_id: Optional[str] = None
    secondary_team_ids: List[str] = Field(default_factory=list)
    super_admin: bool = False

    def display_name(self) -> Optional[str]:
        name = WORD_SEPARATOR.join(
            part for part in (self.first_name, self.last_name) if part
        )
        return name or None

    def team_ids(self) -> List[str]:
        primary = [self.primary_team_id] if self.primary_team_id else []
        return primary + self.secondary_team_ids


class Team(HubSpotModel):
    id: str
    name: str
    parent_team_id: Optional[str] = None


class HubSpotList(HubSpotModel):
    list_id: str
    name: str
    object_type_id: str
    processing_type: Optional[str] = None
    processing_status: Optional[str] = None
    list_version: Optional[int] = None
    size: Optional[int] = None
    created_at: Optional[UtcDatetime] = None
    updated_at: Optional[UtcDatetime] = None
    filters_updated_at: Optional[UtcDatetime] = None
    created_by_id: Optional[str] = None
    deleted_at: Optional[UtcDatetime] = None
    # Filter trees nest a dozen branch and filter variants; they are walked as plain
    # JSON by the lineage module instead of being modelled one variant at a time.
    filter_branch: Optional[JsonObject] = None


class ListBatch(HubSpotModel):
    lists: List[HubSpotList] = Field(default_factory=list)


class HubDbUser(HubSpotModel):
    id: str
    email: Optional[str] = None


class HubDbColumn(HubSpotModel):
    id: str
    name: str
    label: str = ""
    type: str = ""
    description: Optional[str] = None
    deleted: bool = False
    foreign_table_id: Optional[str] = None
    foreign_column_id: Optional[str] = None


class HubDbTable(HubSpotModel):
    id: str
    name: str
    label: str = ""
    columns: List[HubDbColumn] = Field(default_factory=list)
    row_count: Optional[int] = None
    published: bool = False
    published_at: Optional[UtcDatetime] = None
    created_at: Optional[UtcDatetime] = None
    updated_at: Optional[UtcDatetime] = None
    created_by: Optional[HubDbUser] = None
    allow_public_api_access: Optional[bool] = None
    use_for_pages: Optional[bool] = None
    deleted: bool = False


class FormField(HubSpotModel):
    name: str
    label: Optional[str] = None
    field_type: Optional[str] = None
    object_type_id: Optional[str] = None
    required: bool = False
    hidden: bool = False
    description: Optional[str] = None
    dependent_fields: List[FormDependentField] = Field(default_factory=list)

    def all_fields(self) -> List[FormField]:
        # Dependent fields only show when a parent answer matches, but they still write
        # to a property, so they belong in the form's schema.
        fields: List[FormField] = [self]
        for dependent in self.dependent_fields:
            if dependent.dependent_field is not None:
                fields.extend(dependent.dependent_field.all_fields())
        return fields


class FormDependentField(HubSpotModel):
    dependent_field: Optional[FormField] = None


FormField.model_rebuild()


class FormFieldKey(InternalModel):
    model_config = ConfigDict(frozen=True)

    object_type_id: Optional[str]
    name: str


class FormFieldGroup(HubSpotModel):
    fields: List[FormField] = Field(default_factory=list)


class HubSpotForm(HubSpotModel):
    id: str
    name: str
    form_type: Optional[str] = None
    archived: bool = False
    created_at: Optional[UtcDatetime] = None
    updated_at: Optional[UtcDatetime] = None
    field_groups: List[FormFieldGroup] = Field(default_factory=list)

    def fields(self) -> List[FormField]:
        # A form can collect the same property name for two objects, such as phone
        # for a contact and its company, so a field is its object type and name.
        seen: Dict[FormFieldKey, FormField] = {}
        for group in self.field_groups:
            for top_level in group.fields:
                for field in top_level.all_fields():
                    key = FormFieldKey(
                        object_type_id=field.object_type_id, name=field.name
                    )
                    seen.setdefault(key, field)
        return list(seen.values())

    def schema_fields(self) -> List[FormField]:
        # Schema field paths must be unique, so a name collected for two objects
        # appears once.
        unique: Dict[str, FormField] = {}
        for field in self.fields():
            unique.setdefault(field.name, field)
        return list(unique.values())


class WorkflowSummary(HubSpotModel):
    id: str
    name: Optional[str] = None
    is_enabled: bool = False
    object_type_id: Optional[str] = None
    flow_type: Optional[str] = None


class Workflow(HubSpotModel):
    id: str
    name: Optional[str] = None
    description: Optional[str] = None
    type: Optional[str] = None
    flow_type: Optional[str] = None
    is_enabled: bool = False
    object_type_id: Optional[str] = None
    revision_id: Optional[str] = None
    start_action_id: Optional[str] = None
    created_at: Optional[UtcDatetime] = None
    updated_at: Optional[UtcDatetime] = None
    # Actions and enrollment criteria are discriminated unions with many variants and
    # free-form `fields`; the lineage module walks them as JSON.
    actions: List[JsonObject] = Field(default_factory=list)
    enrollment_criteria: Optional[JsonObject] = None
    suppression_list_ids: List[str] = Field(default_factory=list)
    goal_filter_branch: Optional[JsonObject] = None


class ReportingTag(HubSpotModel):
    id: str
    name: str


class Report(HubSpotModel):
    id: str
    name: str
    description: Optional[str] = None
    owner_user_id: Optional[str] = None
    created_by_user_id: Optional[str] = None
    created_at: Optional[UtcDatetime] = None
    updated_at: Optional[UtcDatetime] = None
    archived: bool = False
    dashboard_ids: List[str] = Field(default_factory=list)
    tags: List[ReportingTag] = Field(default_factory=list)


class DashboardWidget(HubSpotModel):
    report_id: Optional[str] = None


class Dashboard(HubSpotModel):
    id: str
    name: str
    description: Optional[str] = None
    owner_user_id: Optional[str] = None
    created_by_user_id: Optional[str] = None
    created_at: Optional[UtcDatetime] = None
    updated_at: Optional[UtcDatetime] = None
    archived: bool = False
    widgets: List[DashboardWidget] = Field(default_factory=list)
    tags: List[ReportingTag] = Field(default_factory=list)


class DataSyncAccount(HubSpotModel):
    id: str
    name: Optional[str] = None
    account_identifier: Optional[str] = None


class DataSyncConnection(HubSpotModel):
    id: str
    account_id: str
    object_type_id: Optional[str] = None
    # Optional so one malformed connection is skipped instead of failing the listing.
    remote_object_type: Optional[str] = None
    direction: Optional[str] = None


class DataSyncHubSpotField(HubSpotModel):
    crm_property: Optional[str] = None


class DataSyncRemoteField(HubSpotModel):
    # Absent for composite fields, which map several remote fields to one property.
    upstream_field_id: Optional[str] = None


class DataSyncFieldMapping(HubSpotModel):
    hubspot_field: DataSyncHubSpotField = Field(default_factory=DataSyncHubSpotField)
    remote_field: DataSyncRemoteField = Field(default_factory=DataSyncRemoteField)
    direction: Optional[str] = None
    status: Optional[str] = None


class PropertyRef(InternalModel):
    model_config = ConfigDict(frozen=True)

    # None when the filter or workflow names no object type, so the property cannot be
    # resolved to a dataset.
    object_type_id: Optional[str]
    name: str


class FilterReferences(InternalModel):
    properties: Set[PropertyRef] = Field(default_factory=set)
    form_ids: Set[str] = Field(default_factory=set)
    list_ids: Set[str] = Field(default_factory=set)


class WorkflowStepLineage(InternalModel):
    job_id: str
    step_id: Optional[str] = None
    name: str
    kind: Optional[str] = None
    action_type_id: Optional[str] = None
    reads: FilterReferences = Field(default_factory=FilterReferences)
    writes: Set[PropertyRef] = Field(default_factory=set)
    next_step_ids: Set[str] = Field(default_factory=set)
    enrolls_workflow_id: Optional[str] = None
    properties: Dict[str, str] = Field(default_factory=dict)

    @property
    def has_lineage_model(self) -> bool:
        return self.kind in KNOWN_ACTION_KINDS


class StepRef(InternalModel):
    workflow_id: str
    job_id: str


class WorkflowLineage(InternalModel):
    trigger: WorkflowStepLineage
    actions: List[WorkflowStepLineage] = Field(default_factory=list)
    num_actions_without_id: int = 0


class HubSpotObjectType(InternalModel):
    model_config = ConfigDict(frozen=True)

    name: str
    object_type_id: str
    custom_schema: Optional[CustomObjectSchema] = None
    # Whether the account's object library reports the type as activated; None when it
    # does not list the type or could not be read.
    enabled: Optional[bool] = None

    @property
    def is_custom(self) -> bool:
        return self.custom_schema is not None

    @property
    def display_name(self) -> str:
        schema = self.custom_schema
        if schema is not None and schema.labels.plural:
            return schema.labels.plural
        return self.name.replace(SNAKE_CASE_SEPARATOR, WORD_SEPARATOR).title()


class ObjectState(BaseModel):
    model_config = ConfigDict(arbitrary_types_allowed=True, extra="forbid")

    object_type: HubSpotObjectType
    properties: List[HubSpotProperty] = Field(default_factory=list)
    pipelines: List[Pipeline] = Field(default_factory=list)
    foreign_keys: List[ForeignKeyConstraintClass] = Field(default_factory=list)
    upstreams: List[UpstreamClass] = Field(default_factory=list)
    fine_grained: List[FineGrainedLineageClass] = Field(default_factory=list)
    record_count: Optional[int] = None
    schema_fields: Optional[List[SchemaFieldClass]] = None

    def field_names(self) -> Set[str]:
        return {prop.name for prop in self.properties}


class AssociationPair(InternalModel):
    source: ObjectState
    target: ObjectState


class ResolvedPropertyRefs(InternalModel):
    dataset_urns: Set[str] = Field(default_factory=set)
    field_urns: List[str] = Field(default_factory=list)


class HubDbIndex(InternalModel):
    names_by_id: Dict[str, str] = Field(default_factory=dict)
    column_names_by_table_id: Dict[str, Dict[str, str]] = Field(default_factory=dict)

    @classmethod
    def build(cls, tables: List[HubDbTable]) -> HubDbIndex:
        # Deleted tables and columns are not emitted, so foreign keys never target them.
        live = [table for table in tables if not table.deleted]
        return cls(
            names_by_id={table.id: table.name for table in live},
            column_names_by_table_id={
                table.id: {
                    column.id: column.name
                    for column in table.columns
                    if not column.deleted
                }
                for table in live
            },
        )


class CapabilityProbe(InternalModel):
    capability: SourceCapability
    enabled: bool
    probe: Callable[[], object]
    scope: str


class CustomProperties(InternalModel):
    # Field names are the emitted keys; empty values are left out so absent metadata
    # does not show as blank entries.
    def as_dict(self) -> Dict[str, str]:
        props: Dict[str, str] = {}
        for key in type(self).model_fields:
            text = _custom_property_text(getattr(self, key))
            if text:
                props[key] = text
        return props


def _custom_property_text(value: Union[None, bool, int, str, List[str]]) -> str:
    if value is None:
        return ""
    if isinstance(value, bool):
        return str(value).lower()
    if isinstance(value, list):
        return LIST_SEPARATOR.join(value)
    return str(value)


class ObjectCustomProperties(CustomProperties):
    object_type_id: str
    fully_qualified_name: Optional[str] = None
    primary_display_property: Optional[str] = None
    secondary_display_properties: List[str] = Field(default_factory=list)
    searchable_properties: List[str] = Field(default_factory=list)
    required_properties: List[str] = Field(default_factory=list)
    pipelines: List[str] = Field(default_factory=list)

    @classmethod
    def build(
        cls, object_type: HubSpotObjectType, pipelines: List[Pipeline]
    ) -> ObjectCustomProperties:
        schema = object_type.custom_schema
        active = sorted(
            (pipeline for pipeline in pipelines if not pipeline.archived),
            key=lambda pipeline: pipeline.display_order or 0,
        )
        summaries = [
            PIPELINE_SUMMARY.format(
                label=pipeline.label, stage_count=len(pipeline.stages)
            )
            for pipeline in active
        ]
        if schema is None:
            return cls(object_type_id=object_type.object_type_id, pipelines=summaries)
        return cls(
            object_type_id=object_type.object_type_id,
            fully_qualified_name=schema.fully_qualified_name or None,
            primary_display_property=schema.primary_display_property,
            secondary_display_properties=schema.secondary_display_properties,
            searchable_properties=schema.searchable_properties,
            required_properties=schema.required_properties,
            pipelines=summaries,
        )


class FormCustomProperties(CustomProperties):
    form_id: str
    form_type: Optional[str] = None


class AccountCustomProperties(CustomProperties):
    portal_id: str
    account_type: Optional[str] = None
    data_hosting_location: Optional[str] = None
    time_zone: Optional[str] = None
    company_currency: Optional[str] = None

    @classmethod
    def build(cls, account: AccountDetails) -> "AccountCustomProperties":
        return cls(
            portal_id=str(account.portal_id),
            account_type=account.account_type,
            data_hosting_location=account.data_hosting_location,
            time_zone=account.time_zone,
            company_currency=account.company_currency,
        )


class SegmentCustomProperties(CustomProperties):
    list_id: str
    object_type_id: str
    processing_type: Optional[str] = None
    processing_status: Optional[str] = None
    size: Optional[int] = None


class WorkflowCustomProperties(CustomProperties):
    workflow_id: str
    enabled: bool
    object_type_id: Optional[str] = None
    flow_type: Optional[str] = None
    revision_id: Optional[str] = None


class WorkflowStepCustomProperties(CustomProperties):
    action_id: Optional[str] = None
    enrolls_workflow_id: Optional[str] = None


class HubDbCustomProperties(CustomProperties):
    table_id: str
    published: bool
    use_for_pages: Optional[bool] = None
    allow_public_api_access: Optional[bool] = None


class ReportCustomProperties(CustomProperties):
    report_id: str


class DashboardCustomProperties(CustomProperties):
    dashboard_id: str


class PropertyJsonProps(HubSpotModel):
    field_type: Optional[str] = None
    group_name: Optional[str] = None
    hubspot_defined: Optional[bool] = None
    hidden: Optional[bool] = None
    has_unique_value: Optional[bool] = None
    calculated: Optional[bool] = None
    form_field: Optional[bool] = None
    data_sensitivity: Optional[str] = None
    sensitive_data_categories: Optional[List[str]] = None
    referenced_object_type: Optional[str] = None
    external_options: Optional[bool] = None
    read_only_value: Optional[bool] = None
    created_user_id: Optional[str] = None


class FormFieldJsonProps(HubSpotModel):
    object_type_id: Optional[str] = None
    hidden: bool = False
