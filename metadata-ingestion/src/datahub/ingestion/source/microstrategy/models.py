import hashlib
import json
import re
from dataclasses import dataclass, field
from typing import (
    Any,
    Dict,
    Iterable,
    List,
    Literal,
    Optional,
    Set,
    Type,
    TypeVar,
    Union,
)

from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator

from datahub.emitter.mcp_builder import ContainerKey
from datahub.ingestion.source.microstrategy.constants import (
    MSTR_DATABASE_PARAM_RE,
    MSTR_DATASET_CONTAINER_KEYS,
    MSTR_DATASET_KEY_RE,
    MSTR_DEFINITION_ENDPOINT_MODEL_DOCUMENT,
    MSTR_GRID_ATTRIBUTE_TYPE,
    MSTR_GRID_AXES,
    MSTR_GRID_COLUMN_SETS_KEY,
    MSTR_GRID_METRIC_ELEMENT_TYPE,
    MSTR_GRID_TEMPLATE_METRICS_TYPE,
    MSTR_KEYS_DATABASE_NAME,
    MSTR_KEYS_DATABASE_NAME_NESTED,
    MSTR_KEYS_DATABASE_TYPE,
    MSTR_KEYS_DATABASE_VERSION,
    MSTR_KEYS_DATASET_ID,
    MSTR_KEYS_DATASET_OBJECT_ID,
    MSTR_KEYS_DATASOURCE_ID,
    MSTR_KEYS_DATASOURCE_REFERENCE,
    MSTR_KEYS_DATASOURCE_TYPE,
    MSTR_KEYS_DBMS_NAME,
    MSTR_KEYS_DISPLAY_NAME,
    MSTR_KEYS_DRIVER_TYPE,
    MSTR_KEYS_FOLDER_PATH,
    MSTR_KEYS_ID,
    MSTR_KEYS_KEY_ID,
    MSTR_KEYS_LIST_CONTAINERS,
    MSTR_KEYS_NAME,
    MSTR_KEYS_OWNER,
    MSTR_KEYS_PROJECT_ID,
    MSTR_KEYS_PROJECT_NAME,
    MSTR_KEYS_SCHEMA_NAME,
    MSTR_KEYS_SCHEMA_NAME_NESTED,
    MSTR_KEYS_SOURCE_ID,
    MSTR_KEYS_SOURCE_NAME,
    MSTR_KEYS_SOURCE_OBJECT,
    MSTR_KEYS_SOURCE_OBJECT_ID,
    MSTR_KEYS_VISUALIZATION_KEY,
    MSTR_KEYS_VISUALIZATION_TYPE,
    MSTR_METRIC_DEFINITION_TYPE_WORDS,
    MSTR_MODEL_TABLE_DATASOURCE_FIELD,
    MSTR_NON_METRIC_DEFINITION_TYPE_WORDS,
    MSTR_NULL_OBJECT_ID,
    MSTR_OBJECT_ID_PARENT_KEYS,
    MSTR_OBJECT_SUBTYPE_DOCUMENT,
    MSTR_OBJECT_TYPES,
    MSTR_PROMPT_TYPE_ELEMENTS,
    MSTR_SCHEMA_PARAM_RE,
    MSTR_SYNTHESIZED_KEY_MARKER,
    MSTR_VIEW_MEDIA_DOSSIER_FLAGS,
    MSTR_VIEW_MEDIA_DOSSIER_MASK,
)
from datahub.ingestion.source.microstrategy.report import MicroStrategyReport

# Raw MicroStrategy REST payloads; shapes vary across server versions, so values
# stay dynamic (Any) until normalized by the model validators below.
MicroStrategyDict = Dict[str, Any]

_ModelT = TypeVar("_ModelT", bound=BaseModel)


def _validate_items(
    model_cls: Type[_ModelT],
    items: Iterable[object],
    context: str,
    report: Optional[MicroStrategyReport],
) -> List[_ModelT]:
    # Validate one item at a time so a single malformed object is skipped, not the dashboard.
    validated: List[_ModelT] = []
    for item in items:
        if not isinstance(item, dict):
            continue
        try:
            validated.append(model_cls.model_validate(item))
        except ValidationError as error:
            if report is not None:
                report.report_malformed_object(f"{context}: {model_cls.__name__}")
                report.warning(
                    title="Skipped malformed MicroStrategy object",
                    message=(
                        "An embedded definition object did not match the "
                        "expected shape and was skipped."
                    ),
                    context=f"{context}, model={model_cls.__name__}",
                    exc=error,
                )
    return validated


class MicroStrategyBaseModel(BaseModel):
    model_config = ConfigDict(
        coerce_numbers_to_str=True,
        populate_by_name=True,
        extra="allow",
    )


def _first_str(data: MicroStrategyDict, keys: Iterable[str]) -> Optional[str]:
    for key in keys:
        value = data.get(key)
        if isinstance(value, str) and value:
            return value
        if value is not None and not isinstance(value, (dict, list)):
            return str(value)
    return None


class Project(MicroStrategyBaseModel):
    id: str
    name: str
    description: Optional[str] = None

    @model_validator(mode="before")
    @classmethod
    def normalize(cls, data: Any) -> MicroStrategyDict:
        if isinstance(data, dict):
            result = dict(data)
            result["id"] = _first_str(result, MSTR_KEYS_PROJECT_ID)
            result["name"] = _first_str(result, MSTR_KEYS_PROJECT_NAME) or result["id"]
            return result
        return data


class MicroStrategyObject(MicroStrategyBaseModel):
    id: str
    name: str
    type: Optional[str] = None
    subtype: Optional[str] = None
    description: Optional[str] = None
    owner: Optional[str] = None
    date_created: Optional[str] = Field(default=None, alias="dateCreated")
    date_modified: Optional[str] = Field(default=None, alias="dateModified")
    # EnumDSSXMLViewMedia flags, carried by search results; the only field
    # that tells a dossier from a Report Services document (both are type 55,
    # subtype 14081).
    view_media: Optional[int] = Field(default=None, alias="viewMedia")
    # Regenerated on every save; the dossier definition API does not return it.
    version: Optional[str] = None
    certified_info: Optional[Dict[str, object]] = Field(
        default=None, alias="certifiedInfo"
    )

    @model_validator(mode="before")
    @classmethod
    def normalize(cls, data: Any) -> MicroStrategyDict:
        if isinstance(data, dict):
            result = dict(data)
            result["id"] = _first_str(result, MSTR_KEYS_ID)
            result["name"] = _first_str(result, MSTR_KEYS_NAME) or result["id"]
            owner = result.get("owner")
            if isinstance(owner, dict):
                result["owner"] = _first_str(owner, MSTR_KEYS_OWNER)
            return result
        return data


class MetricEnrichment(MicroStrategyBaseModel):
    """Metric model details, fetched separately and joined onto metrics by ID."""

    expression_text: Optional[str] = None
    expression_tokens: Optional[str] = None
    fact_ids: List[str] = Field(default_factory=list)


class GridMetricElement(MicroStrategyBaseModel):
    """One metric element of a compound grid's templateMetrics column. All
    fields optional so a malformed element can never fail the visualization's
    validation; `extra="allow"` keeps unknown server-version fields."""

    id: Optional[str] = None
    name: Optional[str] = None
    derived: bool = False
    data_type: Optional[str] = Field(default=None, alias="dataType")

    @property
    def display_name(self) -> str:
        return self.name or self.id or "unknown"


class GridAttributeForm(MicroStrategyBaseModel):
    id: Optional[str] = None
    name: Optional[str] = None


class GridUnit(MicroStrategyBaseModel):
    """One header cell of a runtime grid, in the order Strategy renders them:
    an attribute (with the forms the grid actually shows) or a metric element
    (whose `name` is the header text -- a dossier-level alias when it differs
    from the catalog object's name). Units inside a compound grid's column set
    carry that group's key and name; row/column/page-by units carry none."""

    kind: Literal["attribute", "metric"]
    id: Optional[str] = None
    name: Optional[str] = None
    derived: bool = False
    column_set_key: Optional[str] = None
    column_set_name: Optional[str] = None
    forms: List[GridAttributeForm] = Field(default_factory=list)

    @property
    def form_ids(self) -> List[str]:
        return [form.id for form in self.forms if form.id]

    @property
    def form_names(self) -> List[str]:
        return [form.name for form in self.forms if form.name]


class ColumnSet(MicroStrategyBaseModel):
    """One column group of a compound-grid visualization. `metrics` holds the
    grid's metric elements (including their `derived` flags) when the runtime
    grid payload is available; static dossier definitions carry only key and
    name."""

    key: Optional[str] = None
    name: Optional[str] = None
    metrics: List[GridMetricElement] = Field(default_factory=list)

    @property
    def identifier(self) -> str:
        """The join key used everywhere a binding is stored or looked up."""
        return self.key or self.name or ""


class DerivedMetricSpec(MicroStrategyBaseModel):
    """A derived metric attached to a dataset. Seen first as a grid element
    flagged `derived: true`; when the dataset is a report whose definition
    exposes the metric (report-level derived metrics are report objects with
    a formula), the spec is upgraded with the report's object name and
    expression and `definition_source` records where the formula came from.
    A spec with no expression is visualization-local as far as the REST API
    can tell: the catalog has no object for it."""

    id: str
    name: str
    data_type: Optional[str] = None
    column_set_name: Optional[str] = None
    source_visualization_key: Optional[str] = None
    source_visualization_name: Optional[str] = None
    expression_text: Optional[str] = None
    expression_tokens: Optional[str] = None
    # "report" or "document" when a definition supplied the formula; None for
    # a grid-only derived metric.
    definition_source: Optional[str] = None
    # Which endpoint the definition came from (MSTR_DEFINITION_ENDPOINT_*), so
    # a formula-less field can say whether the Modeling API was unavailable or
    # answered without an expression.
    definition_endpoint: Optional[str] = None
    # Metadata object name when `name` is the report's display alias.
    object_name: Optional[str] = None


class ReportDerivedMetric(MicroStrategyBaseModel):
    """A derived metric found in a report (or document) definition payload:
    the object name the report shows, plus its expression when the endpoint
    exposed one. `endpoint` records which REST endpoint the payload came from
    (MSTR_DEFINITION_ENDPOINT_*)."""

    id: str
    name: str
    data_type: Optional[str] = None
    expression_text: Optional[str] = None
    expression_tokens: Optional[str] = None
    source: str = "report"
    endpoint: Optional[str] = None
    # The metadata object name when `name` is the report's display alias
    # (an embedded derived metric is often stored as "New Metric" and shown
    # under the alias the Metric Editor calls its display name).
    object_name: Optional[str] = None

    @property
    def has_expression(self) -> bool:
        return bool(self.expression_text or self.expression_tokens)


@dataclass(frozen=True)
class PredefinedFolderResolution:
    """Predefined-folder knowledge for one project: MicroStrategy-assigned
    labels to substitute (keyed by normalized folder id) and system-container
    ids to omit from the browse hierarchy entirely."""

    labels: Dict[str, str]
    hidden_ids: Set[str]

    @staticmethod
    def empty() -> "PredefinedFolderResolution":
        return PredefinedFolderResolution(labels={}, hidden_ids=set())


class PredefinedFolder(MicroStrategyBaseModel):
    """A well-known MicroStrategy folder (EnumDSSXMLFolderNames), resolved via
    /api/folders/preDefined so its MicroStrategy-assigned label can be matched
    against the raw folder id seen while walking an object's ancestors."""

    id: str
    name: str
    folder_type: Optional[int] = Field(default=None, alias="folderType")


@dataclass(frozen=True)
class PersonalFolderResolution:
    """How personal (per-user profile) folders are recognised in one project.
    `root_ids` holds normalized ids of folders whose descendants are all
    personal -- the project's "Profiles" system folder when it could be
    resolved, plus the logged-in principal's own profile folders. Until the
    Profiles folder itself is resolved, other users' folders can only be
    recognised by `names`: an ancestor folder whose lower-cased name is in
    the set marks the object as personal."""

    root_ids: Set[str] = field(default_factory=set)
    names: Set[str] = field(default_factory=set)
    profiles_root_resolved: bool = False

    @property
    def by_name(self) -> bool:
        return not self.profiles_root_resolved

    @staticmethod
    def empty() -> "PersonalFolderResolution":
        return PersonalFolderResolution()


def is_personal_folder_object(
    raw_object: MicroStrategyDict, resolution: PersonalFolderResolution
) -> bool:
    """True when the object's folder ancestry passes through a personal folder:
    by id when a Profiles root was resolved (robust to localized or renamed
    folders), otherwise by ancestor name (case-insensitive)."""
    parts = extract_folder_parts(raw_object)
    for part in parts:
        if part.id and normalize_object_id(part.id) in resolution.root_ids:
            return True
        # A path given as a string has no ids, so it can only match by name.
        if (resolution.by_name or not part.id) and (
            part.name.strip().lower() in resolution.names
        ):
            return True
    return False


def is_dossier_view_media(view_media: int) -> bool:
    """True when a type-55 object's viewMedia flags mark it as a dossier
    (what Strategy now calls a dashboard) rather than a Report Services
    document: bits 30 and 29 set with bits 31 and 27 clear, the test
    mstrio-py applies to search results."""
    return (view_media & MSTR_VIEW_MEDIA_DOSSIER_MASK) == MSTR_VIEW_MEDIA_DOSSIER_FLAGS


def is_document_object(mstr_object: MicroStrategyObject) -> bool:
    """Report Services document: object subtype 14081 whose viewMedia, when
    the object carries one, does not mark a dossier. Dossiers share the
    subtype, so a search hit is only a document once its viewMedia says it
    is not a dossier; an object without viewMedia (object-info responses,
    older fixtures) is classified on the subtype alone, as before."""
    if (mstr_object.subtype or "").strip() != MSTR_OBJECT_SUBTYPE_DOCUMENT:
        return False
    if mstr_object.view_media is None:
        return True
    return not is_dossier_view_media(mstr_object.view_media)


class ModelTablesResponse(MicroStrategyBaseModel):
    """Model-tables envelope; tables stay untyped as their shape varies by server version."""

    # None (absent) differs from [] (empty page) so pagination can spot an unrecognized shape.
    tables: Optional[List[MicroStrategyDict]] = None
    total: Optional[int] = None


class PromptElement(MicroStrategyBaseModel):
    """An attribute element an element prompt can be answered with."""

    id: str
    name: Optional[str] = None


class ReportPrompt(MicroStrategyBaseModel):
    """A prompt of a report or dashboard instance."""

    id: Optional[str] = None
    key: Optional[str] = None
    name: Optional[str] = None
    type: Optional[str] = None
    required: bool = False
    default_answer: Optional[object] = Field(default=None, alias="defaultAnswer")

    def has_default(self) -> bool:
        return self.default_answer not in (None, [], "")

    def label(self) -> str:
        return self.name or self.key or self.id or "unnamed"

    def is_element_prompt(self) -> bool:
        return self.type == MSTR_PROMPT_TYPE_ELEMENTS

    def matches(self, name_or_id: str) -> bool:
        return name_or_id == self.name or (
            self.id is not None and name_or_id.upper() == self.id.upper()
        )

    def default_answer_payload(self) -> Dict[str, Union[str, bool]]:
        payload: Dict[str, Union[str, bool]] = {"useDefault": True}
        payload.update(self._identity())
        return payload

    def elements_answer_payload(
        self, elements: List[PromptElement]
    ) -> Dict[str, object]:
        # An empty list leaves an optional prompt unanswered.
        return {
            **self._identity(),
            "answers": [
                {"id": element.id, "name": element.name or element.id}
                for element in elements
            ],
        }

    def _identity(self) -> Dict[str, str]:
        return {
            name: value
            for name, value in (("key", self.key), ("id", self.id), ("type", self.type))
            if value is not None
        }


class SqlView(MicroStrategyBaseModel):
    """SQL-view response; the statement may arrive under several keys or nested in `result`."""

    sql_statement: Optional[str] = Field(default=None, alias="sqlStatement")
    sql: Optional[str] = None
    statement: Optional[str] = None
    result: Optional["SqlView"] = None

    def get_statement(self) -> str:
        for value in (self.sql_statement, self.sql, self.statement):
            if isinstance(value, str) and value:
                return value
        if self.result is not None:
            return self.result.get_statement()
        return ""


class DatasetObject(MicroStrategyBaseModel):
    id: str
    name: str
    description: Optional[str] = None
    available_objects: MicroStrategyDict = Field(
        default_factory=dict, alias="availableObjects"
    )
    object_ids: List[str] = Field(default_factory=list)
    source_warehouse: Optional["DatasourceReference"] = Field(
        default=None,
        alias="sourceWarehouse",
    )
    warehouse_upstream_urns: List[str] = Field(default_factory=list)
    # MicroStrategy datasets this one is built on, such as the cube a view
    # report reads.
    source_dataset_urns: List[str] = Field(default_factory=list)
    # Built without its definition, so an empty object list says nothing about
    # the metrics it uses.
    definition_unread: bool = False
    field_warehouse_upstreams: Dict[str, List[str]] = Field(default_factory=dict)
    # Keyed by normalized (upper-cased) metric object ID.
    metric_enrichments: Dict[str, MetricEnrichment] = Field(default_factory=dict)
    # Visualization-local derived metrics attached to this dataset, keyed by
    # normalized (upper-cased) object ID.
    derived_metrics: Dict[str, DerivedMetricSpec] = Field(default_factory=dict)
    # Column-group name per member object ID (normalized upper-cased), recorded
    # from the first visualization that groups the object. Viz-scoped context
    # attached best-effort to the dataset; first match wins.
    column_groups_by_object_id: Dict[str, str] = Field(default_factory=dict)

    @classmethod
    def from_available_objects(
        cls,
        object_id: str,
        name: str,
        description: Optional[str],
        available_objects: MicroStrategyDict,
    ) -> "DatasetObject":
        return cls.model_validate(
            {
                "id": object_id,
                "name": name,
                "description": description,
                "availableObjects": available_objects,
            }
        )

    def normalized_object_ids(self) -> Set[str]:
        """Catalog object ids normalized for cross-API comparison."""
        return {normalize_object_id(object_id) for object_id in self.object_ids}

    @model_validator(mode="before")
    @classmethod
    def normalize(cls, data: Any) -> MicroStrategyDict:
        if isinstance(data, dict):
            result = dict(data)
            result["id"] = _first_str(result, MSTR_KEYS_DATASET_OBJECT_ID)
            result["name"] = _first_str(result, MSTR_KEYS_NAME) or result["id"]
            result["availableObjects"] = _normalize_available_objects(
                result.get("availableObjects") or result.get("available_objects")
            )
            result["object_ids"] = _extract_object_ids(result)
            result["sourceWarehouse"] = _extract_datasource_reference(result)
            return result
        return data


class DatasourceReference(MicroStrategyBaseModel):
    id: Optional[str] = None
    name: Optional[str] = None
    datasource_type: Optional[str] = Field(default=None, alias="datasourceType")
    database_type: Optional[str] = Field(default=None, alias="databaseType")
    database_version: Optional[str] = Field(default=None, alias="databaseVersion")
    dbms_name: Optional[str] = Field(default=None, alias="dbmsName")
    connection_id: Optional[str] = Field(default=None, alias="connectionId")
    connection_name: Optional[str] = Field(default=None, alias="connectionName")
    connection_embedded: Optional[bool] = Field(
        default=None,
        alias="connectionEmbedded",
    )
    database_name: Optional[str] = Field(default=None, alias="databaseName")
    schema_name: Optional[str] = Field(default=None, alias="schemaName")

    @model_validator(mode="before")
    @classmethod
    def normalize(cls, data: Any) -> MicroStrategyDict:
        if isinstance(data, dict):
            return _normalize_datasource_reference(data)
        return data


class ModelTableDatasourceRef(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    id: Optional[str] = None
    name: Optional[str] = None

    @classmethod
    def from_table(
        cls, table: MicroStrategyDict
    ) -> Optional["ModelTableDatasourceRef"]:
        reference = table.get(MSTR_MODEL_TABLE_DATASOURCE_FIELD)
        if not isinstance(reference, dict):
            return None
        return cls(
            id=_first_str(reference, MSTR_KEYS_ID),
            name=_first_str(reference, MSTR_KEYS_NAME),
        )


class Datasource(DatasourceReference):
    id: str
    name: str


class DatasourceConnection(MicroStrategyBaseModel):
    id: str
    name: str
    driver_type: Optional[str] = Field(default=None, alias="driverType")
    database_type: Optional[str] = Field(default=None, alias="databaseType")
    database_version: Optional[str] = Field(default=None, alias="databaseVersion")
    connection_string_present: bool = Field(
        default=False,
        alias="connectionStringPresent",
    )
    database_name: Optional[str] = Field(default=None, alias="databaseName")
    schema_name: Optional[str] = Field(default=None, alias="schemaName")

    @model_validator(mode="before")
    @classmethod
    def normalize(cls, data: Any) -> MicroStrategyDict:
        if isinstance(data, dict):
            database = data.get("database")
            if not isinstance(database, dict):
                database = {}
            connection_string = str(data.get("connectionString") or "")
            result = dict(data)
            result["id"] = _first_str(result, MSTR_KEYS_ID)
            result["name"] = _first_str(result, MSTR_KEYS_NAME) or result["id"]
            result["driverType"] = _first_str(result, MSTR_KEYS_DRIVER_TYPE)
            result["databaseType"] = _first_str(database, MSTR_KEYS_DATABASE_TYPE)
            result["databaseVersion"] = _first_str(database, MSTR_KEYS_DATABASE_VERSION)
            result["databaseName"] = _first_str(
                result, MSTR_KEYS_DATABASE_NAME
            ) or _first_str(database, MSTR_KEYS_DATABASE_NAME_NESTED)
            result["schemaName"] = _first_str(
                result, MSTR_KEYS_SCHEMA_NAME
            ) or _first_str(database, MSTR_KEYS_SCHEMA_NAME_NESTED)
            result["databaseName"] = result["databaseName"] or _connection_param(
                connection_string, MSTR_DATABASE_PARAM_RE
            )
            result["schemaName"] = result["schemaName"] or _connection_param(
                connection_string, MSTR_SCHEMA_PARAM_RE
            )
            result["connectionStringPresent"] = bool(connection_string)
            result.pop("connectionString", None)
            return result
        return data


class Visualization(MicroStrategyBaseModel):
    key: str
    name: str
    type: Optional[str] = None
    chapter_key: Optional[str] = Field(default=None, alias="chapterKey")
    chapter_name: Optional[str] = Field(default=None, alias="chapterName")
    # 1-based position of the chapter in the dossier and of the page within
    # its chapter, so charts can be ordered the way the dossier reads.
    chapter_index: Optional[int] = Field(default=None, alias="chapterIndex")
    page_key: Optional[str] = Field(default=None, alias="pageKey")
    page_name: Optional[str] = Field(default=None, alias="pageName")
    page_index: Optional[int] = Field(default=None, alias="pageIndex")
    datasets: List[str] = Field(default_factory=list)
    object_ids: List[str] = Field(default_factory=list)
    column_sets: List[ColumnSet] = Field(default_factory=list)
    # Header cells in grid order (rows, columns, page-by, then each column
    # set's units); empty when no runtime grid definition was fetched.
    grid_units: List[GridUnit] = Field(default_factory=list)
    raw: MicroStrategyDict = Field(default_factory=dict)
    # False when the key was made up from the definition, so the server
    # cannot be asked about this visualization by key.
    native_key: bool = True
    # The runtime detail could not be read, so object_ids may miss objects it
    # would have named.
    details_unread: bool = False

    @model_validator(mode="before")
    @classmethod
    def normalize(cls, data: Any) -> MicroStrategyDict:
        if isinstance(data, dict):
            result = dict(data)
            native_key = _first_str(result, MSTR_KEYS_VISUALIZATION_KEY)
            key = native_key or _visualization_fallback_key(data)
            result["key"] = key
            result["native_key"] = bool(native_key) and not data.get(
                MSTR_SYNTHESIZED_KEY_MARKER
            )
            result["name"] = (
                _first_str(result, MSTR_KEYS_DISPLAY_NAME) or f"Visualization {key}"
            )
            result["type"] = _first_str(result, MSTR_KEYS_VISUALIZATION_TYPE)
            result["datasets"] = _extract_dataset_ids(result)
            result["object_ids"] = _extract_object_ids(result)
            result["column_sets"] = _extract_column_sets(result)
            result["grid_units"] = _extract_grid_units(result)
            result["raw"] = data
            return result
        return data


class DashboardDefinition(MicroStrategyBaseModel):
    id: str
    name: str
    description: Optional[str] = None
    datasets: List[DatasetObject] = Field(default_factory=list)
    visualizations: List[Visualization] = Field(default_factory=list)
    dependencies: List[MicroStrategyObject] = Field(default_factory=list)
    # Layout names of a Report Services document, in definition order. A
    # document definition lists its layouts as chapters that carry no pages
    # (and so no visualizations); a dossier's chapters carry pages, which
    # are recorded on each visualization instead, so this stays empty.
    layouts: List[str] = Field(default_factory=list)

    @classmethod
    def from_api_response(
        cls,
        object_id: str,
        object_name: str,
        response: MicroStrategyDict,
        description: Optional[str] = None,
        report: Optional[MicroStrategyReport] = None,
    ) -> "DashboardDefinition":
        definition = _unwrap_definition(response)
        context = f"dashboard definition dashboard_id={object_id}"
        datasets = _validate_items(
            DatasetObject, _extract_datasets(definition), context, report
        )
        visualizations = _validate_items(
            Visualization, _extract_visualizations(definition), context, report
        )
        return cls(
            id=object_id,
            name=object_name,
            description=description,
            datasets=datasets,
            visualizations=visualizations,
            layouts=_extract_layouts(definition),
        )


class ReportSource(MicroStrategyBaseModel):
    """The dataset, cube, or data source a report reads from; both fields optional."""

    id: Optional[str] = None
    name: Optional[str] = None


class ReportDefinition(MicroStrategyBaseModel):
    id: str
    name: str
    description: Optional[str] = None
    source_id: Optional[str] = Field(default=None, alias="sourceId")
    source_name: Optional[str] = Field(default=None, alias="sourceName")
    available_objects: MicroStrategyDict = Field(
        default_factory=dict, alias="availableObjects"
    )
    object_ids: List[str] = Field(default_factory=list)
    prompt_count: int = Field(default=0, alias="promptCount")
    has_filter: bool = Field(default=False, alias="hasFilter")

    @classmethod
    def from_api_response(
        cls,
        object_id: str,
        object_name: str,
        response: MicroStrategyDict,
        description: Optional[str] = None,
    ) -> "ReportDefinition":
        result = response.get("result", response)
        root = result if isinstance(result, dict) else response
        definition = _unwrap_definition(response)
        source = _extract_report_source(definition, root)
        available_objects = _normalize_available_objects(
            definition.get("availableObjects") or root.get("availableObjects")
        )
        prompts = _list_items(definition.get("prompts") or root.get("prompts"))
        return cls(
            id=object_id,
            name=object_name,
            description=(
                description
                or _first_str(definition, ["description"])
                or _first_str(root, ["description"])
            ),
            source_id=source.id,
            source_name=source.name,
            available_objects=available_objects,
            object_ids=_extract_object_ids({"availableObjects": available_objects}),
            prompt_count=len(prompts),
            has_filter=bool(
                definition.get("filter")
                or definition.get("viewFilter")
                or definition.get("qualification")
                or root.get("filter")
                or root.get("viewFilter")
                or root.get("qualification")
            ),
        )

    @classmethod
    def from_search_result(
        cls, report_object: MicroStrategyObject
    ) -> "ReportDefinition":
        raw = report_object.model_dump(by_alias=True, exclude_none=True)
        source = _extract_report_source(raw)
        available_objects = _normalize_available_objects(raw.get("availableObjects"))
        return cls(
            id=report_object.id,
            name=report_object.name,
            description=report_object.description,
            source_id=source.id,
            source_name=source.name,
            available_objects=available_objects,
            object_ids=_extract_object_ids({"availableObjects": available_objects}),
        )


class ProjectKey(ContainerKey):
    project_id: str


class FolderKey(ProjectKey):
    folder_path: str


@dataclass(frozen=True)
class FolderPart:
    """One level of a folder ancestor chain: the raw metadata name, plus its
    object id when known (ids are absent for the string-path fallback, since
    that path carries no per-level identifiers to resolve against)."""

    name: str
    id: Optional[str] = None


def normalize_object_id(value: object) -> str:
    """Canonical form for MicroStrategy object-id comparison across APIs."""
    return str(value).strip().upper()


def object_cache_key(project_id: str, object_id: str) -> str:
    return f"{normalize_object_id(project_id)}:{normalize_object_id(object_id)}"


def _unwrap_definition(response: MicroStrategyDict) -> MicroStrategyDict:
    result = response.get("result", response)
    if isinstance(result, dict):
        definition = result.get("definition", result)
        if isinstance(definition, dict):
            return definition
    return response


def _extract_datasets(definition: MicroStrategyDict) -> List[MicroStrategyDict]:
    datasets = definition.get("datasets")
    if isinstance(datasets, list):
        return [dataset for dataset in datasets if isinstance(dataset, dict)]
    if isinstance(datasets, dict):
        values = datasets.get("datasets") or datasets.get("items") or datasets.values()
        return [dataset for dataset in values if isinstance(dataset, dict)]
    return []


def _normalize_available_objects(value: object) -> MicroStrategyDict:
    if isinstance(value, dict):
        return value
    if not isinstance(value, list):
        return {}

    metrics: List[MicroStrategyDict] = []
    attributes: List[MicroStrategyDict] = []
    others: List[MicroStrategyDict] = []
    for item in value:
        if not isinstance(item, dict):
            continue
        object_type = str(
            item.get("type") or item.get("objectType") or item.get("subtype") or ""
        ).lower()
        if "metric" in object_type:
            metrics.append(item)
        elif "attribute" in object_type:
            attributes.append(item)
        else:
            others.append(item)

    normalized: MicroStrategyDict = {}
    if metrics:
        normalized["metrics"] = metrics
    if attributes:
        normalized["attributes"] = attributes
    if others:
        normalized["objects"] = others
    return normalized


def _extract_report_source(*locations: MicroStrategyDict) -> ReportSource:
    for location in locations:
        for source_key in MSTR_KEYS_SOURCE_OBJECT:
            source = location.get(source_key)
            if isinstance(source, dict):
                source_id = _first_str(source, MSTR_KEYS_SOURCE_OBJECT_ID)
                if source_id:
                    return ReportSource(
                        id=source_id, name=_first_str(source, MSTR_KEYS_NAME)
                    )
            elif isinstance(source, str) and source:
                return ReportSource(id=source)

        source_id = _first_str(location, MSTR_KEYS_SOURCE_ID)
        if source_id:
            return ReportSource(
                id=source_id, name=_first_str(location, MSTR_KEYS_SOURCE_NAME)
            )
    return ReportSource()


def _normalize_datasource_reference(data: MicroStrategyDict) -> MicroStrategyDict:
    database = data.get("database")
    if not isinstance(database, dict):
        database = {}
    dbms = data.get("dbms")
    if not isinstance(dbms, dict):
        dbms = {}
    connection = data.get("connection")
    if not isinstance(connection, dict):
        connection = database.get("connection")
    if not isinstance(connection, dict):
        connection = {}

    result = dict(data)
    result["id"] = _first_str(result, MSTR_KEYS_DATASOURCE_ID)
    result["name"] = _first_str(result, MSTR_KEYS_NAME) or result.get("id")
    result["datasourceType"] = _first_str(result, MSTR_KEYS_DATASOURCE_TYPE)
    result["databaseType"] = _first_str(database, MSTR_KEYS_DATABASE_TYPE)
    result["databaseVersion"] = _first_str(database, MSTR_KEYS_DATABASE_VERSION)
    result["dbmsName"] = _first_str(dbms, MSTR_KEYS_DBMS_NAME)
    result["connectionId"] = _first_str(connection, MSTR_KEYS_ID)
    result["connectionName"] = _first_str(connection, MSTR_KEYS_NAME)
    result["databaseName"] = _first_str(result, MSTR_KEYS_DATABASE_NAME) or _first_str(
        database, MSTR_KEYS_DATABASE_NAME_NESTED
    )
    result["schemaName"] = _first_str(result, MSTR_KEYS_SCHEMA_NAME) or _first_str(
        database, MSTR_KEYS_SCHEMA_NAME_NESTED
    )
    embedded = connection.get("embedded")
    if embedded is None:
        embedded = connection.get("isEmbedded")
    if isinstance(embedded, bool):
        result["connectionEmbedded"] = embedded
    return result


def _list_items(value: object) -> List[object]:
    if isinstance(value, list):
        return value
    if isinstance(value, dict):
        for key in MSTR_KEYS_LIST_CONTAINERS:
            nested = value.get(key)
            if isinstance(nested, list):
                return nested
    return []


def _connection_param(
    connection_string: str, pattern: re.Pattern[str]
) -> Optional[str]:
    if not connection_string:
        return None
    match = pattern.search(connection_string)
    if not match:
        return None
    return match.group(1).strip().strip("'\"")


def _looks_like_datasource_reference(value: object) -> bool:
    if not isinstance(value, dict):
        return False
    database = value.get("database")
    dbms = value.get("dbms")
    connection = value.get("connection")
    return any(
        [
            "datasourceType" in value,
            "sourceType" in value,
            isinstance(database, dict)
            and any(key in database for key in ("type", "databaseType", "connection")),
            isinstance(dbms, dict) and any(key in dbms for key in ("name", "type")),
            isinstance(connection, dict)
            and any(key in connection for key in ("id", "name", "embedded")),
        ]
    )


def _extract_datasource_reference(
    data: MicroStrategyDict,
) -> Optional[MicroStrategyDict]:
    for key in MSTR_KEYS_DATASOURCE_REFERENCE:
        value = data.get(key)
        if _looks_like_datasource_reference(value):
            return value
    if _looks_like_datasource_reference(data):
        return data
    return None


def _visualization_fallback_key(data: MicroStrategyDict) -> str:
    seed = json.dumps(data, sort_keys=True, default=str)
    return hashlib.sha1(seed.encode("utf-8")).hexdigest()[:16]


def _visualizations_under(node: object) -> List[MicroStrategyDict]:
    """Every visualization in a page subtree: those listed on the page itself
    and those inside its panel stacks, which nest panels (and further panel
    stacks) under the page rather than listing them in its
    `visualizations`."""
    found: List[MicroStrategyDict] = []
    if isinstance(node, dict):
        visualizations = node.get("visualizations")
        if isinstance(visualizations, list):
            found.extend(item for item in visualizations if isinstance(item, dict))
        for key, nested in node.items():
            if key != "visualizations":
                found.extend(_visualizations_under(nested))
    elif isinstance(node, list):
        for nested in node:
            found.extend(_visualizations_under(nested))
    return found


def _page_visualizations(chapters: List[object]) -> List[MicroStrategyDict]:
    """Visualizations placed on dossier pages, including those inside panel
    stacks, each annotated with the chapter and page it sits on: definition
    key, name and 1-based position."""
    found: List[MicroStrategyDict] = []
    for chapter_index, chapter in enumerate(chapters, start=1):
        if not isinstance(chapter, dict):
            continue
        chapter_key = _first_str(chapter, MSTR_KEYS_KEY_ID)
        chapter_name = _first_str(chapter, MSTR_KEYS_NAME)
        pages = chapter.get("pages")
        if not isinstance(pages, list):
            continue
        for page_index, page in enumerate(pages, start=1):
            if not isinstance(page, dict):
                continue
            page_key = _first_str(page, MSTR_KEYS_KEY_ID)
            page_name = _first_str(page, MSTR_KEYS_NAME)
            for visualization in _visualizations_under(page):
                annotated = dict(visualization)
                # Keyed as the unannotated copy the definition walk also finds,
                # so a visualization without a native key collapses into one.
                if not _first_str(annotated, MSTR_KEYS_VISUALIZATION_KEY):
                    annotated["key"] = _visualization_fallback_key(visualization)
                    annotated[MSTR_SYNTHESIZED_KEY_MARKER] = True
                if chapter_key:
                    annotated["chapterKey"] = chapter_key
                if chapter_name:
                    annotated["chapterName"] = chapter_name
                annotated["chapterIndex"] = chapter_index
                if page_key:
                    annotated["pageKey"] = page_key
                if page_name:
                    annotated["pageName"] = page_name
                annotated["pageIndex"] = page_index
                found.append(annotated)
    return found


def _extract_layouts(definition: MicroStrategyDict) -> List[str]:
    """Names of the chapters when none of them carries a page: the shape a
    Report Services document definition takes, with one chapter per layout.
    Empty for a dossier, whose chapters carry the pages its visualizations
    sit on. Unnamed chapters are skipped."""
    chapters = definition.get("chapters")
    if not isinstance(chapters, list):
        return []
    names: List[str] = []
    for chapter in chapters:
        if not isinstance(chapter, dict):
            continue
        pages = chapter.get("pages")
        if isinstance(pages, list) and pages:
            return []
        name = _first_str(chapter, MSTR_KEYS_NAME)
        if name:
            names.append(name)
    return names


def _extract_visualizations(definition: MicroStrategyDict) -> List[MicroStrategyDict]:
    found: List[MicroStrategyDict] = []

    def visit(value: object) -> None:
        if isinstance(value, dict):
            maybe_visualizations = value.get("visualizations")
            if isinstance(maybe_visualizations, list):
                found.extend(
                    item for item in maybe_visualizations if isinstance(item, dict)
                )
            for nested in value.values():
                visit(nested)
        elif isinstance(value, list):
            for nested in value:
                visit(nested)

    chapters = definition.get("chapters")
    if isinstance(chapters, list):
        found.extend(_page_visualizations(chapters))

    visit(definition.get("chapters", definition))

    unique: Dict[str, MicroStrategyDict] = {}
    for item in found:
        parsed = Visualization.model_validate(item)
        unique.setdefault(parsed.key, item)
    return list(unique.values())


def _extract_dataset_ids(value: object) -> List[str]:
    dataset_ids: List[str] = []

    def add(candidate: object) -> None:
        if isinstance(candidate, str) and candidate:
            dataset_ids.append(candidate)
        elif isinstance(candidate, dict):
            candidate_id = _first_str(candidate, MSTR_KEYS_DATASET_ID)
            if candidate_id:
                dataset_ids.append(candidate_id)

    def visit(node: object, parent_key: Optional[str] = None) -> None:
        if isinstance(node, dict):
            for key, child in node.items():
                if key.lower() in MSTR_DATASET_CONTAINER_KEYS:
                    if isinstance(child, list):
                        for item in child:
                            add(item)
                    else:
                        add(child)
                else:
                    visit(child, key)
        elif isinstance(node, list):
            for child in node:
                visit(child, parent_key)
        elif parent_key and MSTR_DATASET_KEY_RE.search(parent_key):
            add(node)

    visit(value)
    return sorted(set(dataset_ids))


def _extract_column_sets(data: MicroStrategyDict) -> List[MicroStrategyDict]:
    """Column groups of a compound-grid visualization. The runtime grid payload
    carries each group's member metric elements (including `derived` flags);
    the static dossier definition carries only key and name. Prefer runtime."""
    grid = _runtime_grid_definition(data)
    column_sets = grid.get("columnSets") if grid is not None else None
    if isinstance(column_sets, list):
        extracted = [
            _column_set_from_grid(column_set)
            for column_set in column_sets
            if isinstance(column_set, dict)
        ]
        if extracted:
            return extracted
    static_sets = data.get("columnSets")
    if isinstance(static_sets, list):
        return [
            {"key": column_set.get("key"), "name": column_set.get("name")}
            for column_set in static_sets
            if isinstance(column_set, dict)
        ]
    return []


def _runtime_grid_definition(data: MicroStrategyDict) -> Optional[MicroStrategyDict]:
    """The runtime grid dict (rows/columns/pageBy/columnSets): nested under
    `definition.grid` for dossier visualizations, or directly under
    `definition` on servers that flatten it."""
    runtime = data.get("runtimeDefinition")
    if not isinstance(runtime, dict):
        return None
    definition = runtime.get("definition")
    if not isinstance(definition, dict):
        return None
    grid = definition.get("grid")
    if isinstance(grid, dict):
        return grid
    if any(key in definition for key in MSTR_GRID_AXES):
        return definition
    return None


def _extract_grid_units(data: MicroStrategyDict) -> List[MicroStrategyDict]:
    """Header cells of a runtime grid in render order. Row, column and page-by
    units are ungrouped; a compound grid's column-set units carry their group."""
    grid = _runtime_grid_definition(data)
    if grid is None:
        return []
    units: List[MicroStrategyDict] = []
    for axis in MSTR_GRID_AXES:
        units.extend(_grid_units_from_columns(grid.get(axis), None))
    column_sets = grid.get(MSTR_GRID_COLUMN_SETS_KEY)
    for column_set in column_sets if isinstance(column_sets, list) else []:
        if not isinstance(column_set, dict):
            continue
        units.extend(_grid_units_from_columns(column_set.get("columns"), column_set))
    return units


def _grid_units_from_columns(
    columns: object, column_set: Optional[MicroStrategyDict]
) -> List[MicroStrategyDict]:
    group: MicroStrategyDict = {}
    if column_set is not None:
        group = {
            "column_set_key": _first_str(column_set, ("key",))
            or _first_str(column_set, ("name",)),
            "column_set_name": _first_str(column_set, ("name",)),
        }
    units: List[MicroStrategyDict] = []
    for column in columns if isinstance(columns, list) else []:
        if not isinstance(column, dict):
            continue
        column_type = str(column.get("type") or "").lower()
        if column_type == MSTR_GRID_ATTRIBUTE_TYPE:
            forms = column.get("forms")
            units.append(
                {
                    "kind": "attribute",
                    "id": _first_str(column, MSTR_KEYS_ID),
                    "name": _first_str(column, MSTR_KEYS_NAME),
                    "forms": [
                        {
                            "id": _first_str(form, MSTR_KEYS_ID),
                            "name": _first_str(form, MSTR_KEYS_NAME),
                        }
                        for form in (forms if isinstance(forms, list) else [])
                        if isinstance(form, dict)
                    ],
                    **group,
                }
            )
        elif column_type == MSTR_GRID_TEMPLATE_METRICS_TYPE:
            elements = column.get("elements")
            for element in elements if isinstance(elements, list) else []:
                if (
                    not isinstance(element, dict)
                    or str(element.get("type") or "").lower()
                    != MSTR_GRID_METRIC_ELEMENT_TYPE
                ):
                    continue
                units.append(
                    {
                        "kind": "metric",
                        "id": _first_str(element, MSTR_KEYS_ID),
                        "name": _first_str(element, MSTR_KEYS_NAME),
                        "derived": bool(element.get("derived")),
                        **group,
                    }
                )
    return units


def _column_set_from_grid(column_set: MicroStrategyDict) -> MicroStrategyDict:
    metrics: List[MicroStrategyDict] = []
    columns = column_set.get("columns")
    for column in columns if isinstance(columns, list) else []:
        if not isinstance(column, dict):
            continue
        if str(column.get("type") or "").lower() != MSTR_GRID_TEMPLATE_METRICS_TYPE:
            continue
        elements = column.get("elements")
        for element in elements if isinstance(elements, list) else []:
            if (
                isinstance(element, dict)
                and str(element.get("type") or "").lower()
                == MSTR_GRID_METRIC_ELEMENT_TYPE
            ):
                metrics.append(element)
    return {
        "key": column_set.get("key"),
        "name": column_set.get("name"),
        "metrics": metrics,
    }


def _extract_object_ids(value: object) -> List[str]:
    object_ids: List[str] = []

    def visit(node: object, parent_key: Optional[str] = None) -> None:
        if isinstance(node, dict):
            node_type = str(node.get("type") or node.get("objectType") or "").lower()
            parent = (parent_key or "").lower()
            if node_type in MSTR_OBJECT_TYPES or parent in MSTR_OBJECT_ID_PARENT_KEYS:
                object_id = _first_str(node, MSTR_KEYS_ID)
                if object_id and object_id != MSTR_NULL_OBJECT_ID:
                    object_ids.append(object_id)
            for child_key, child in node.items():
                visit(child, str(child_key))
        elif isinstance(node, list):
            for child in node:
                visit(child, parent_key)

    visit(value)
    return sorted(set(object_ids))


def metric_enrichment_from_expression(expression: object) -> Optional[MetricEnrichment]:
    """Text and object-reference tokens of a Modeling API `expression` value.
    Object references may nest under a token's target/value or sit directly on
    the token, depending on the MicroStrategy version."""
    if isinstance(expression, str):
        return MetricEnrichment(expression_text=expression) if expression else None
    if not isinstance(expression, dict):
        return None
    expression_text: Optional[str] = None
    expression_tokens: Optional[str] = None
    text = expression.get("text") or expression.get("tree")
    if text:
        expression_text = str(text)
    tokens = expression.get("tokens")
    if isinstance(tokens, list):
        object_tokens = []
        for token in tokens:
            if not isinstance(token, dict):
                continue
            reference = token.get("target") or token.get("value")
            if not isinstance(reference, dict):
                reference = token
            token_id = reference.get("objectId") or reference.get("id")
            token_name = reference.get("name")
            token_type = reference.get("type")
            if token_id or token_name:
                object_tokens.append(
                    {
                        key: str(value)
                        for key, value in {
                            "id": token_id,
                            "name": token_name,
                            "type": token_type,
                        }.items()
                        if value is not None
                    }
                )
        if object_tokens:
            expression_tokens = json.dumps(object_tokens, sort_keys=True)
    if expression_text is None and expression_tokens is None:
        return None
    return MetricEnrichment(
        expression_text=expression_text,
        expression_tokens=expression_tokens,
    )


def _node_type_words(node: MicroStrategyDict) -> str:
    return " ".join(
        str(node.get(key) or "") for key in ("type", "subType", "subtype", "objectType")
    ).lower()


def _is_metric_definition_node(
    node: MicroStrategyDict, identity: MicroStrategyDict, parent_key: str
) -> bool:
    words = f"{_node_type_words(node)} {_node_type_words(identity)}"
    if any(word in words for word in MSTR_NON_METRIC_DEFINITION_TYPE_WORDS):
        return False
    if any(word in words for word in MSTR_METRIC_DEFINITION_TYPE_WORDS):
        return True
    if any(word in parent_key.lower() for word in MSTR_METRIC_DEFINITION_TYPE_WORDS):
        return True
    return bool(node.get("derived") or node.get("isDerived") or node.get("isEmbedded"))


def _definition_identity(
    node: MicroStrategyDict, parent: Optional[MicroStrategyDict]
) -> Optional[MicroStrategyDict]:
    """The dict carrying an expression-bearing node's id and name: the node
    itself, its `information` block, or (for a `definition` sub-object) its
    parent element."""
    for candidate in (node, node.get("information"), parent):
        if isinstance(candidate, dict) and _first_str(candidate, MSTR_KEYS_ID):
            return candidate
    return None


def extract_embedded_metric_definitions(
    payload: MicroStrategyDict,
    endpoint: Optional[str] = None,
    source: str = "report",
) -> List[ReportDerivedMetric]:
    """Metric definitions embedded in a report or document definition payload:
    any metric-typed node carrying an `expression`, plus metric nodes flagged
    `derived`/`isDerived` (which name a derived metric even when the endpoint
    omits its formula). Walked generically because the Modeling API nests
    report objects differently across versions; filters, thresholds and
    attributes are excluded by type so their expression text is never
    mistaken for a metric formula. Keyed by normalized id; the first
    expression-bearing occurrence wins. `endpoint` is stamped on every
    definition (see MSTR_DEFINITION_ENDPOINT_*), and `source` records where
    the metric is defined ("report", or "document" for a dossier/document)."""
    found: Dict[str, ReportDerivedMetric] = {}

    def record(
        node: MicroStrategyDict, identity: MicroStrategyDict, source: str
    ) -> None:
        object_id = _first_str(identity, MSTR_KEYS_ID)
        if not object_id or object_id == MSTR_NULL_OBJECT_ID:
            return
        object_name = _first_str(identity, MSTR_KEYS_NAME) or _first_str(
            node, MSTR_KEYS_NAME
        )
        # A grid element's alias is what the report displays (the Metric
        # Editor's "display name"); the object itself is often still called
        # "New Metric". Prefer the alias and keep the object name alongside.
        alias = node.get("alias")
        name = alias if isinstance(alias, str) and alias.strip() else object_name
        if not name:
            return
        enrichment = metric_enrichment_from_expression(
            node.get("expression") or node.get("formula")
        )
        key = normalize_object_id(object_id)
        existing = found.get(key)
        if existing is not None:
            # The same metric appears in the template units (object name only)
            # and in the grid (alias): keep one entry, upgraded with whichever
            # occurrence adds the alias or the expression.
            if alias and existing.name == existing.object_name:
                existing.name = name
            if enrichment is not None and not existing.has_expression:
                existing.expression_text = enrichment.expression_text
                existing.expression_tokens = enrichment.expression_tokens
            return
        found[key] = ReportDerivedMetric(
            id=object_id,
            name=name,
            object_name=object_name,
            data_type=_first_str(identity, ("dataType",))
            or _first_str(node, ("dataType",)),
            expression_text=enrichment.expression_text if enrichment else None,
            expression_tokens=enrichment.expression_tokens if enrichment else None,
            source=source,
            endpoint=endpoint,
        )

    def visit(
        value: object, parent_key: str, parent: Optional[MicroStrategyDict]
    ) -> None:
        if isinstance(value, dict):
            has_expression = isinstance(value.get("expression"), (dict, str)) or (
                isinstance(value.get("formula"), str)
            )
            # The Modeling report definition marks report-level derived metrics
            # with isEmbedded (their definition lives inside the report, not
            # the metadata catalog) and gives them the plain "metric" subtype.
            flagged_derived = bool(
                value.get("derived")
                or value.get("isDerived")
                or value.get("isEmbedded")
            )
            if has_expression or flagged_derived:
                identity = _definition_identity(value, parent)
                if identity is not None and _is_metric_definition_node(
                    value, identity, parent_key
                ):
                    record(value, identity, source)
            for child_key, child in value.items():
                visit(child, str(child_key), value)
        elif isinstance(value, list):
            for child in value:
                visit(child, parent_key, parent)

    # The Modeling definition's data template lists report objects in Report
    # Objects order; walking it first fixes the definitions' order to that
    # (dataset schema fields follow it) regardless of the payload's key
    # order. The full walk then only adds grid aliases and anything the
    # template does not carry.
    template_parent = payload.get("dataSource")
    if not isinstance(template_parent, dict):
        template_parent = payload
    template = template_parent.get("dataTemplate")
    if isinstance(template, dict):
        visit(template, "dataTemplate", template_parent)
    visit(payload, "", None)
    return list(found.values())


def extract_document_derived_metric_definitions(
    model_document: MicroStrategyDict,
) -> Dict[str, List[ReportDerivedMetric]]:
    """Document/dossier-level derived metrics from GET /api/model/documents/{id},
    keyed by the normalized id of the dataset that defines them. Only each
    dataset's `derivedMetrics` list is walked: `derivedAttributes` carry
    attribute-form expressions that must never be read as metric formulas."""
    by_dataset: Dict[str, List[ReportDerivedMetric]] = {}
    datasets = model_document.get("datasets")
    if not isinstance(datasets, list):
        return by_dataset
    for dataset in datasets:
        if not isinstance(dataset, dict):
            continue
        information = dataset.get("information")
        dataset_id = (
            _first_str(information, MSTR_KEYS_ID)
            if isinstance(information, dict)
            else None
        )
        derived_metrics = dataset.get("derivedMetrics")
        if not dataset_id or not isinstance(derived_metrics, list):
            continue
        definitions = extract_embedded_metric_definitions(
            {"derivedMetrics": derived_metrics},
            endpoint=MSTR_DEFINITION_ENDPOINT_MODEL_DOCUMENT,
            source="document",
        )
        if definitions:
            by_dataset[normalize_object_id(dataset_id)] = definitions
    return by_dataset


def extract_folder_parts(raw_object: MicroStrategyDict) -> List[FolderPart]:
    # Quick-search results requested with getAncestors carry the folder path
    # as a top-down list of ancestor objects.
    ancestors = raw_object.get("ancestors")
    if isinstance(ancestors, list) and ancestors:
        candidates = [
            FolderPart(
                name=_first_str(ancestor, MSTR_KEYS_NAME) or "",
                id=_first_str(ancestor, MSTR_KEYS_ID),
            )
            for ancestor in ancestors
            if isinstance(ancestor, dict)
        ]
        # Only trust the ancestor path when every entry resolved to a name;
        # a nameless entry mid-list would silently collapse the hierarchy
        # (A/B/C -> A/C), so fall back to folder/location instead.
        if (
            candidates
            and len(candidates) == len(ancestors)
            and all(part.name for part in candidates)
        ):
            return candidates
    folder = raw_object.get("folder") or raw_object.get("location")
    if isinstance(folder, dict):
        path = _first_str(folder, MSTR_KEYS_FOLDER_PATH)
    else:
        path = str(folder) if folder else None
    return [
        FolderPart(name=part) for part in (path or "").strip("/").split("/") if part
    ]
