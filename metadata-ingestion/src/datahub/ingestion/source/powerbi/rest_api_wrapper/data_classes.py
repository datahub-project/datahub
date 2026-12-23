import dataclasses
import json
import logging
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, Dict, List, Literal, Optional, Set, Union

from datahub.emitter.mcp_builder import ContainerKey
from datahub.ingestion.source.common.subtypes import BIAssetSubTypes
from datahub.ingestion.source.powerbi.config import Constant
from datahub.metadata.schema_classes import (
    BooleanTypeClass,
    DateTypeClass,
    NullTypeClass,
    NumberTypeClass,
    StringTypeClass,
)

logger = logging.getLogger(__name__)

FIELD_TYPE_MAPPING: Dict[
    str,
    Union[
        BooleanTypeClass, DateTypeClass, NullTypeClass, NumberTypeClass, StringTypeClass
    ],
] = {
    "Int64": NumberTypeClass(),
    "Double": NumberTypeClass(),
    "Boolean": BooleanTypeClass(),
    "Datetime": DateTypeClass(),
    "DateTime": DateTypeClass(),
    "String": StringTypeClass(),
    "Decimal": NumberTypeClass(),
    "Null": NullTypeClass(),
}


class WorkspaceKey(ContainerKey):
    workspace: str


class DatasetKey(ContainerKey):
    dataset: str


class DataflowKey(ContainerKey):
    dataflow: str


@dataclass
class AppDashboard:
    id: str
    original_dashboard_id: str


@dataclass
class AppReport:
    id: str
    original_report_id: str


@dataclass
class App:
    id: str
    name: str
    description: Optional[str]
    last_update: Optional[str]
    dashboards: List["AppDashboard"]
    reports: List["AppReport"]

    def get_urn_part(self):
        return App.get_urn_part_by_id(self.id)

    @staticmethod
    def get_urn_part_by_id(id_: str) -> str:
        return f"apps.{id_}"


@dataclass
class Workspace:
    id: str
    name: str
    type: str  # This is used as a subtype of the Container entity.
    dashboards: Dict[str, "Dashboard"]  # key = dashboard id
    reports: Dict[str, "Report"]  # key = report id
    datasets: Dict[str, "PowerBIDataset"]  # key = dataset id
    report_endorsements: Dict[str, List[str]]  # key = report id
    dashboard_endorsements: Dict[str, List[str]]  # key = dashboard id
    scan_result: dict
    independent_datasets: Dict[str, "PowerBIDataset"]  # key = dataset id
    app: Optional["App"]
    # Built locally from the environment base URL + workspace id; the
    # getGroupsAsAdmin payload does not include a webUrl for workspaces.
    # None when the workspace type is not directly addressable in the
    # PowerBI UI by id (e.g. PersonalGroup, which is only reachable via
    # the /groups/me alias by its owner).
    webUrl: Optional[str] = None
    # Fabric artifacts (Lakehouse, Warehouse, SQLAnalyticsEndpoint) for DirectLake lineage
    fabric_artifacts: Dict[str, "FabricArtifact"] = field(
        default_factory=dict
    )  # key = artifact id
    # Lowercased SQL analytics endpoint hosts of this workspace, read from
    # lakehouse properties in workspace_apis mode; empty when unknown.
    fabric_sql_endpoint_hosts: Set[str] = field(default_factory=set)
    # Dataflow Gen2 items; populated only with extract_dataflows in
    # workspace_apis mode.
    dataflows: Dict[str, "Dataflow"] = field(default_factory=dict)  # key = dataflow id

    def format_name_for_logger(self) -> str:
        return f"{self.name} ({self.id})"


@dataclass
class DataSource:
    id: str
    type: str
    raw_connection_detail: Dict

    def __members(self):
        return (self.id,)

    def __eq__(self, instance):
        return (
            isinstance(instance, DataSource)
            and self.__members() == instance.__members()
        )

    def __hash__(self):
        return hash(self.__members())


FabricArtifactType = Literal["Lakehouse", "Warehouse", "SQLAnalyticsEndpoint"]
FABRIC_ARTIFACT_LAKEHOUSE: FabricArtifactType = "Lakehouse"
FABRIC_ARTIFACT_WAREHOUSE: FabricArtifactType = "Warehouse"
FABRIC_ARTIFACT_SQL_ANALYTICS_ENDPOINT: FabricArtifactType = "SQLAnalyticsEndpoint"


@dataclass
class FabricArtifact:
    """Represents a Microsoft Fabric artifact (Lakehouse, Warehouse, SQLAnalyticsEndpoint).

    Used for DirectLake lineage extraction to identify upstream OneLake tables.
    """

    id: str
    name: str
    artifact_type: FabricArtifactType  # casing really matters here
    workspace_id: str
    # Raw relation ids from API (relations[].dependentOnArtifactId); used to resolve physical_item_ids.
    relation_dependent_ids: Optional[List[str]] = None
    # For SQLAnalyticsEndpoint: Lakehouse/Warehouse ids to use in lineage URNs (so they match OneLake connector).
    # None or empty for Lakehouse/Warehouse; lineage then uses id.
    physical_item_ids: Optional[List[str]] = None


@dataclass
class FabricWorkspaceItems:
    """The Fabric items of one workspace that lineage over a SQL analytics
    endpoint is resolved against. Kept for the whole run, after the
    workspace itself may have been evicted, because a semantic model shared
    into another workspace's reports must resolve against its own."""

    id: str
    name: str
    fabric_artifacts: Dict[str, FabricArtifact]
    fabric_sql_endpoint_hosts: Set[str]

    @classmethod
    def from_workspace(cls, workspace: "Workspace") -> "FabricWorkspaceItems":
        return cls(
            id=workspace.id,
            name=workspace.name,
            fabric_artifacts=workspace.fabric_artifacts,
            fabric_sql_endpoint_hosts=workspace.fabric_sql_endpoint_hosts,
        )


def urn_safe_name(name: str) -> str:
    """Power BI table, query and dataset names as they appear in URNs."""
    return name.replace(" ", "_")


@dataclass
class DataflowQuery:
    """One member query of a Dataflow Gen2 mashup. Only entities (queries
    that land in the dataflow's storage) are emitted as datasets; the others
    are helper queries kept so that references between queries resolve for
    lineage."""

    name: str
    expression: str
    is_shared: bool
    # From queryMetadata.json; None when the query has no metadata entry.
    load_enabled: Optional[bool] = None

    @property
    def is_entity(self) -> bool:
        """The metadata flag is authoritative; without it ``shared`` is the
        best signal that a query is readable through PowerPlatform.Dataflows."""
        if self.load_enabled is not None:
            return self.load_enabled
        return self.is_shared


@dataclass
class Dataflow:
    id: str
    name: str
    description: Optional[str]
    workspace_name: str
    queries: List["DataflowQuery"]
    webUrl: Optional[str] = None

    def entities(self) -> List["DataflowQuery"]:
        return [query for query in self.queries if query.is_entity]

    def get_entity(self, name: str) -> Optional["DataflowQuery"]:
        # Power Query identifiers are case-sensitive, so no folding here.
        return next((q for q in self.entities() if q.name == name), None)

    def get_urn_part(self) -> str:
        return f"dataflows.{self.id}"

    def get_dataflow_key(
        self,
        platform_name: str,
        platform_instance: Optional[str] = None,
        env: Optional[str] = None,
    ) -> DataflowKey:
        return DataflowKey(
            dataflow=self.id,
            platform=platform_name,
            instance=platform_instance,
            env=env,
        )


@dataclass
class MeasureProfile:
    min: Optional[str] = None
    max: Optional[str] = None
    unique_count: Optional[int] = None
    sample_values: Optional[List[str]] = None


@dataclass(frozen=True)
class DaxFieldReference:
    """A `'Table'[Field]` (or bare `[Field]`, table None) reference in DAX,
    found in a measure's or a calculated column's expression."""

    table: Optional[str]
    field: str
    # A bare `[Field]` whose every occurrence sits inside a row-context
    # iterator (SUMX, FILTER, ...): it may be a column of the iterated table
    # rather than of the table that owns the expression. Not part of the
    # reference's identity. Qualified because this class has a `field`
    # attribute.
    in_row_context: bool = dataclasses.field(default=False, compare=False)


# Earlier name, kept for callers that still import it.
MeasureReference = DaxFieldReference


@dataclass
class DaxReferences:
    """Model fields and tables a DAX expression reads, distinct and in order
    of first appearance."""

    fields: List[DaxFieldReference] = field(default_factory=list)
    tables: List[str] = field(default_factory=list)
    # True when the expression calls an iterator or other table function
    # (SUMX, FILTER, RELATEDTABLE, ...); which bare `[Column]` references sit
    # inside one is recorded on each reference (`in_row_context`).
    has_row_context_iterators: bool = False


@dataclass
class Column:
    name: str
    dataType: str
    isHidden: bool
    datahubDataType: Union[
        BooleanTypeClass, DateTypeClass, NullTypeClass, NumberTypeClass, StringTypeClass
    ]
    columnType: Optional[str] = None
    expression: Optional[str] = None
    description: Optional[str] = None
    measure_profile: Optional[MeasureProfile] = None
    # Name of the column in the M query output (TMDL `sourceColumn`); the
    # upstream column lineage resolves against it when it differs from the
    # Power BI display name. Only populated from TMDL definitions.
    source_column: Optional[str] = None
    # Model fields a calculated column's DAX reads, and whether that DAX
    # iterates other tables (see DaxReferences). Only populated from TMDL
    # definitions (workspace_apis mode).
    references: List[DaxFieldReference] = field(default_factory=list)
    has_row_context_iterators: bool = False
    # TMDL model properties, emitted with extract_model_properties; only
    # populated from TMDL definitions (workspace_apis mode).
    model_properties: Optional["FieldModelProperties"] = None

    @property
    def is_calculated(self) -> bool:
        return is_calculated_column(self)


@dataclass
class Measure:
    name: str
    expression: str
    isHidden: bool
    dataType: str = "measure"
    datahubDataType: Union[
        BooleanTypeClass, DateTypeClass, NullTypeClass, NumberTypeClass, StringTypeClass
    ] = field(default_factory=NullTypeClass)
    description: Optional[str] = None
    measure_profile: Optional[MeasureProfile] = None
    # Only populated from TMDL definitions (workspace_apis mode).
    references: List[DaxFieldReference] = field(default_factory=list)
    has_row_context_iterators: bool = False
    model_properties: Optional["FieldModelProperties"] = None


# Power BI Desktop writes `summarizeBy: none` on most columns; it carries no
# information, so it is neither emitted nor counted as a property.
SUMMARIZE_BY_DEFAULT = "none"


@dataclass(frozen=True)
class FieldModelProperties:
    """TMDL column / measure properties beyond the data type. `isHidden`
    lives on the owning Column / Measure and is passed in when serializing."""

    format_string: Optional[str] = None
    display_folder: Optional[str] = None
    data_category: Optional[str] = None
    sort_by_column: Optional[str] = None
    summarize_by: Optional[str] = None
    is_key: bool = False
    # TOM defaults isNullable to true, so TMDL only writes it when false.
    is_nullable: Optional[bool] = None
    has_kpi: bool = False

    def _json_items(self, is_hidden: bool) -> Dict[str, Union[str, bool]]:
        items: Dict[str, Union[str, bool]] = {}
        if is_hidden:
            items[Constant.IS_HIDDEN] = True
        if self.has_kpi:
            items[Constant.HAS_KPI] = True
        for key, value in (
            (Constant.FORMAT_STRING, self.format_string),
            (Constant.DISPLAY_FOLDER, self.display_folder),
            (Constant.DATA_CATEGORY, self.data_category),
            (Constant.SORT_BY_COLUMN, self.sort_by_column),
            (Constant.SUMMARIZE_BY, self.summarize_by),
        ):
            if value is not None and not (
                key == Constant.SUMMARIZE_BY and value == SUMMARIZE_BY_DEFAULT
            ):
                items[key] = value
        return items

    def to_json_props(self, is_hidden: bool) -> Optional[str]:
        """The properties not modelled on SchemaFieldClass (`isKey` and
        `isNullable` are), as the field's jsonProps; None when there are none."""
        items = self._json_items(is_hidden)
        return json.dumps(items, sort_keys=True) if items else None

    def has_non_default_properties(self, is_hidden: bool) -> bool:
        return bool(
            self.is_key or self.is_nullable is not None or self._json_items(is_hidden)
        )


def is_calculated_column(column: Column) -> bool:
    """Computed by DAX inside the model, so it has no column in the
    partition's source. The scanner API and TMDL do not agree on casing
    ("Calculated", "DATA")."""
    return (column.columnType or "").casefold() == (
        Constant.COLUMN_TYPE_CALCULATED.casefold()
    )


@dataclass(frozen=True)
class RefreshPolicy:
    """TMDL `refreshPolicy` of a table: incremental refresh settings."""

    rolling_window_granularity: Optional[str] = None
    rolling_window_periods: Optional[str] = None
    incremental_granularity: Optional[str] = None
    incremental_periods: Optional[str] = None


@dataclass(frozen=True)
class RlsTableFilter:
    """A row-level-security role's DAX filter on one table."""

    role: str
    filter: str


@dataclass
class Relationship:
    """A semantic-model relationship (TMDL `relationship`); modelled as a
    foreign key from the `from` table to the `to` table."""

    name: str
    from_table: str
    from_column: str
    to_table: str
    to_column: str
    is_active: bool = True


@dataclass
class DatasetRefresh:
    """One entry of GET /groups/{ws}/datasets/{id}/refreshes."""

    request_id: Optional[str]
    refresh_type: Optional[str]
    status: Optional[str]
    start_time: Optional[str]
    end_time: Optional[str]
    # Raw error payload of a Failed refresh (a JSON string in the API).
    service_exception_json: Optional[str] = None


@dataclass
class DatasetRefreshSchedule:
    """GET /groups/{ws}/datasets/{id}/refreshSchedule."""

    days: List[str]
    times: List[str]
    local_time_zone_id: Optional[str]
    enabled: Optional[bool]


@dataclass(frozen=True)
class RemoteModelReference:
    """Another Power BI semantic model that a composite model reads through a
    `DirectQuery to AS` shared expression: named by workspace and model, and
    by dataset id when the expression carries one."""

    workspace_name: str
    model_name: str
    dataset_id: Optional[str] = None


@dataclass
class Table:
    name: str
    full_name: str
    expression: Optional[str] = None
    columns: Optional[List[Column]] = None
    measures: Optional[List[Measure]] = None
    row_count: Optional[int] = None
    column_count: Optional[int] = None

    # Pointer to the parent dataset.
    dataset: Optional["PowerBIDataset"] = None

    # DirectLake support fields
    storage_mode: Optional[str] = None  # e.g., "DirectLake", "Import", "DirectQuery"
    source_schema: Optional[str] = None  # From source[].schemaName (e.g., "dbo")
    source_expression: Optional[str] = (
        None  # From source[].expression (upstream table name)
    )
    # DAX of a calculated table (TMDL `partition ... = calculated`); the model
    # tables it reads become same-platform upstreams. workspace_apis mode only.
    calculated_expression: Optional[str] = None
    description: Optional[str] = None
    # Storage / partition metadata and RLS filters from TMDL; emitted as
    # custom properties with extract_model_properties (workspace_apis mode).
    partition_count: Optional[int] = None
    refresh_policy: Optional[RefreshPolicy] = None
    rls_filters: List[RlsTableFilter] = field(default_factory=list)
    # A composite model's remote table (TMDL `partition ... = entity` with
    # `mode: directQuery` over a `DirectQuery to AS` expression): the semantic
    # model it reads and the table's name in that model. workspace_apis only.
    remote_model: Optional[RemoteModelReference] = None
    remote_table_name: Optional[str] = None


@dataclass
class PowerBIDataset:
    id: str
    name: Optional[str]
    description: str
    webUrl: Optional[str]
    workspace_id: str
    workspace_name: str
    parameters: Dict[str, str]

    # Table in datasets
    tables: List["Table"]
    tags: List[str]
    configuredBy: Optional[str] = None

    # DirectLake support: artifact ID this dataset depends on (Lakehouse/Warehouse)
    # From relations[].dependentOnArtifactId
    dependent_on_artifact_id: Optional[str] = None
    # Populated only in workspace_apis mode (from TMDL / refresh history).
    relationships: List["Relationship"] = field(default_factory=list)
    # Newest completed / newest failed refresh among the fetched history.
    last_refresh: Optional["DatasetRefresh"] = None
    last_failed_refresh: Optional["DatasetRefresh"] = None
    refresh_schedule: Optional["DatasetRefreshSchedule"] = None
    # enrich_from_item_definitions: getDefinition failed transiently this run,
    # so lineage built from the bare scan would replace richer lineage stored
    # by an earlier enriched run.
    definition_fetch_failed: bool = False

    # Azure Analysis Services models this dataset is connected to. A live
    # connection has one of these and no tables.
    analysis_services_models: List["AnalysisServicesModel"] = field(
        default_factory=list
    )
    # The dataset has no datasource other than those models.
    analysis_services_only: bool = False
    # Asking which models a dataset without tables reads failed this run, so
    # an empty `analysis_services_models` does not mean it reads none.
    analysis_services_models_unknown: bool = False

    def get_urn_part(self):
        return f"datasets.{self.id}"

    def __members(self):
        return (self.id,)

    def __eq__(self, instance):
        return (
            isinstance(instance, PowerBIDataset)
            and self.__members() == instance.__members()
        )

    def __hash__(self):
        return hash(self.__members())


# A "hierarchy" reference names a model hierarchy or one of its levels, which
# need not share a name with the column behind it, so it proves only that its
# table is read.
FieldReferenceKind = Literal["column", "measure", "hierarchy"]


@dataclass
class RemoteModelMatch:
    """Outcome of resolving a RemoteModelReference against the datasets
    ingested this run: the dataset, or none, or `ambiguous` when the
    workspace and model name matched more than one dataset."""

    dataset: Optional[PowerBIDataset] = None
    ambiguous: bool = False


RemoteModelLookup = Callable[[RemoteModelReference], RemoteModelMatch]


@dataclass(frozen=True)
class PageFieldReference:
    """A model column or measure a page's visuals read (from the report
    definition)."""

    table: str
    field: str
    kind: FieldReferenceKind

    @property
    def label(self) -> str:
        """``Table[Column]`` for a column, ``[Measure]`` for a measure (the
        DAX spelling, so measures are not tied to their home table)."""
        if self.kind == "measure":
            return f"[{self.field}]"
        return f"{self.table}[{self.field}]"


FilterScope = Literal["report", "page", "visual"]


@dataclass(frozen=True)
class ReportFilter:
    """A filter declared on a report, a page or a visual in the report
    definition.

    `target` is the field the filter is declared on (None when the definition
    names none); `fields` is every model field the filter reads, the target
    first, so a TopN's ordering measure counts as lineage too. `condition` is
    a human-readable rendering when the condition's shape is simple, otherwise
    the raw condition JSON (truncated); None when no condition is declared.
    """

    scope: FilterScope
    name: str
    filter_type: Optional[str]
    target: Optional[PageFieldReference]
    fields: List[PageFieldReference]
    condition: Optional[str]

    def to_dict(self) -> Dict[str, str]:
        result: Dict[str, str] = {
            Constant.FILTER_SCOPE: self.scope,
            Constant.NAME: self.name,
        }
        if self.filter_type:
            result[Constant.TYPE] = self.filter_type
        if self.target is not None:
            result[Constant.FILTER_TARGET] = self.target.label
        if self.condition:
            result[Constant.FILTER_CONDITION] = self.condition
        return result


@dataclass
class Visual:
    """One visual on a report page, from the report definition.

    `name` is the visual's stable id in the definition (the folder name in
    PBIR); `title` is its displayed title when the definition declares one.
    """

    name: str
    # The owning page's id (`<reportId>.<pageName>`), which keys the URN.
    page_id: str
    title: Optional[str] = None
    visual_type: Optional[str] = None
    field_references: List[PageFieldReference] = field(default_factory=list)
    filters: List[ReportFilter] = field(default_factory=list)

    def get_urn_part(self) -> str:
        return f"visuals.{self.page_id}.{self.name}"


@dataclass
class Page:
    id: str
    displayName: str
    name: str
    order: int
    # Populated only when extract_report_field_usage is enabled.
    field_references: List[PageFieldReference] = field(default_factory=list)
    # True only when the page was found in a fully parsed report definition,
    # so `field_references` lists every field its visuals and filters read.
    # Chart inputs are only narrowed to those tables when this holds.
    field_usage_complete: bool = False
    visual_count: Optional[int] = None
    visual_types: List[str] = field(default_factory=list)
    filters: List[ReportFilter] = field(default_factory=list)
    # Populated only when extract_report_visuals is enabled.
    visuals: List[Visual] = field(default_factory=list)

    def get_urn_part(self):
        return f"pages.{self.id}"


@dataclass
class User:
    id: str
    displayName: str
    # Users with principalType=App do not have emailAddress.
    emailAddress: Optional[str]
    graphId: str
    principalType: str
    datasetUserAccessRight: Optional[str] = None
    reportUserAccessRight: Optional[str] = None
    dashboardUserAccessRight: Optional[str] = None
    groupUserAccessRight: Optional[str] = None

    def get_urn_part(self, use_email: bool, remove_email_suffix: bool) -> str:
        if use_email and self.emailAddress:
            if remove_email_suffix:
                return self.emailAddress.split("@")[0]
            else:
                return self.emailAddress
        return f"users.{self.id}"

    def __members(self):
        return (self.id,)

    def __eq__(self, instance):
        return isinstance(instance, User) and self.__members() == instance.__members()

    def __hash__(self):
        return hash(self.__members())


class ReportType(Enum):
    PaginatedReport = BIAssetSubTypes.POWERBI_PAGINATED_REPORT.value
    PowerBIReport = "Report"


# Power BI binds a paginated (RDL) report to a semantic model through an
# AnalysisServices datasource whose database (the RDL "Initial Catalog") is
# "sobe_wowvirtualserver-<datasetId>". The trailing GUID is the dataset id.
PBI_DATASET_CATALOG_PREFIX = "sobe_wowvirtualserver-"


@dataclass
class ReportDatasource:
    """A datasource bound to a paginated (RDL) report.

    Populated from ``GET /groups/{groupId}/reports/{reportId}/datasources``;
    not surfaced by the workspace scan API.
    """

    datasource_type: str
    server: str
    database: Optional[str]

    @staticmethod
    def from_raw(raw: Dict[str, Any]) -> Optional["ReportDatasource"]:
        """Build from a /datasources API row, or return None if unmappable."""
        connection = raw.get("connectionDetails") or {}
        datasource_type = raw.get("datasourceType")
        server = connection.get("server")
        if not datasource_type or not server:
            logger.debug(
                "Skipping report datasource without datasourceType/server: %r",
                raw,
            )
            return None
        database = connection.get("database")
        if not database and datasource_type.replace(" ", "") == "AnalysisServices":
            database = connection.get("initialCatalog")
        return ReportDatasource(
            datasource_type=datasource_type, server=server, database=database
        )

    @property
    def powerbi_dataset_id(self) -> Optional[str]:
        """Semantic-model id when this is an RDL -> Power BI dataset binding.

        Returns None for external datasources (Sql, Oracle, ...), which are
        resolved to upstream URNs via ``server_to_platform_instance`` instead.
        """
        if (
            self.datasource_type == "AnalysisServices"
            and self.server.startswith("pbiazure")
            and self.database
            and self.database.startswith(PBI_DATASET_CATALOG_PREFIX)
        ):
            return self.database[len(PBI_DATASET_CATALOG_PREFIX) :]
        return None


# Azure Analysis Services. `powerbi://` and `pbiazure://` servers are Power BI
# semantic models, and any other server is an on-premises SSAS instance.
AZURE_ANALYSIS_SERVICES_SCHEME = "asazure://"


def is_azure_analysis_services_server(server: str) -> bool:
    return server.strip().lower().startswith(AZURE_ANALYSIS_SERVICES_SCHEME)


@dataclass(frozen=True)
class AnalysisServicesModel:
    """An Azure Analysis Services model. ``database`` is the model catalog,
    which is the name of the dataset the Analysis Services connector emits."""

    server: str
    database: str


def analysis_services_models_from_rows(
    rows: List[Dict[str, Any]],
) -> List[AnalysisServicesModel]:
    """Azure Analysis Services models among datasource API rows."""
    models: List[AnalysisServicesModel] = []
    for raw in rows:
        parsed = ReportDatasource.from_raw(raw)
        if (
            parsed is None
            or parsed.datasource_type.replace(" ", "") != "AnalysisServices"
            or not is_azure_analysis_services_server(parsed.server)
            or not parsed.database
        ):
            continue
        model = AnalysisServicesModel(server=parsed.server, database=parsed.database)
        if model not in models:
            models.append(model)
    return models


def set_analysis_services_models_from_scan(
    dataset: PowerBIDataset,
    dataset_raw: Dict[str, Any],
    datasource_instances: Dict[str, Dict[str, Any]],
) -> None:
    """Set the Azure Analysis Services models a scanned dataset is connected to.

    The scan response lists `datasourceInstances` next to `workspaces`, and a
    dataset names the ones it uses in `datasourceUsages`.
    `datasource_instances` is that list keyed by `datasourceId`.
    """
    usage_ids = {
        usage.get("datasourceInstanceId")
        for usage in dataset_raw.get("datasourceUsages") or []
    }
    models_by_usage = [
        analysis_services_models_from_rows([datasource_instances[usage_id]])
        if usage_id in datasource_instances
        else []
        for usage_id in usage_ids
    ]
    for models in models_by_usage:
        dataset.analysis_services_models.extend(
            m for m in models if m not in dataset.analysis_services_models
        )
    dataset.analysis_services_models.sort(key=lambda m: (m.server, m.database))
    dataset.analysis_services_only = bool(models_by_usage) and all(models_by_usage)


def scan_lists_datasources(
    dataset_raw: Dict[str, Any], datasource_instances: Dict[str, Dict[str, Any]]
) -> bool:
    """Whether the scan names at least one datasource of this dataset that it
    also describes, so it already says which sources the dataset reads."""
    return any(
        usage.get("datasourceInstanceId") in datasource_instances
        for usage in dataset_raw.get("datasourceUsages") or []
    )


@dataclass
class Report:
    id: str
    name: str
    type: ReportType
    webUrl: Optional[str]
    embedUrl: Optional[str]
    description: str
    dataset_id: Optional[str]  # dataset_id is coming from REST API response
    dataset: Optional[
        "PowerBIDataset"
    ]  # This the dataclass later initialise by powerbi_api.py
    pages: List["Page"]
    users: List["User"]
    tags: List[str]
    # Only populated for paginated reports without a shared dataset_id.
    datasources: List["ReportDatasource"] = field(default_factory=list)
    # Report-level filters; populated only when extract_report_filters is enabled.
    filters: List[ReportFilter] = field(default_factory=list)
    # True once this run read the report definition's filters. Stored filter
    # properties are only replaced when they were, so an unread definition
    # does not erase them.
    filters_read: bool = False

    def get_urn_part(self):
        return Report.get_urn_part_by_id(self.id)

    @staticmethod
    def get_urn_part_by_id(id_: str) -> str:
        return f"reports.{id_}"


@dataclass
class Tile:
    class CreatedFrom(Enum):
        REPORT = "Report"
        DATASET = "Dataset"
        VISUALIZATION = "Visualization"
        UNKNOWN = "UNKNOWN"

    id: str
    title: Optional[str]
    embedUrl: Optional[str]
    dataset_id: Optional[str]
    report_id: Optional[str]
    createdFrom: CreatedFrom

    # In a first pass, `dataset_id` and/or `report_id` are filled in.
    # In a subsequent pass, the objects are populated.
    dataset: Optional["PowerBIDataset"]
    report: Optional[Report]

    def get_urn_part(self):
        return f"charts.{self.id}"


@dataclass
class Dashboard:
    id: str
    displayName: str
    description: str
    embedUrl: Optional[str]
    isReadOnly: Any
    workspace_id: str
    workspace_name: str
    tiles: List["Tile"]
    users: List["User"]
    tags: List[str]
    webUrl: Optional[str]

    def get_urn_part(self):
        return Dashboard.get_urn_part_by_id(self.id)

    @staticmethod
    def get_urn_part_by_id(id_: str) -> str:
        return f"dashboards.{id_}"

    def __members(self):
        return (self.id,)

    def __eq__(self, instance):
        return (
            isinstance(instance, Dashboard) and self.__members() == instance.__members()
        )

    def __hash__(self):
        return hash(self.__members())


def new_powerbi_dataset(workspace: Workspace, raw_instance: dict) -> PowerBIDataset:
    # Extract dependent artifact ID from relations (for DirectLake lineage)
    dependent_on_artifact_id = None
    relations = raw_instance.get(Constant.RELATIONS, [])
    for relation in relations:
        if relation.get(Constant.DEPENDENT_ON_ARTIFACT_ID):
            dependent_on_artifact_id = relation[Constant.DEPENDENT_ON_ARTIFACT_ID]
            break

    # Prefer the dataset-level webUrl from the scan result; fall back to a
    # workspace-rooted URL when the scan omits it. workspace.webUrl is None
    # for non-addressable workspaces (personal / legacy personal), so the
    # final branch leaves webUrl unset rather than emit a dead UI link.
    if raw_instance.get("webUrl") is not None:
        web_url = f"{raw_instance.get('webUrl')}/details"
    elif workspace.webUrl:
        web_url = f"{workspace.webUrl}/datasets/{raw_instance['id']}/details"
    else:
        web_url = None

    return PowerBIDataset(
        id=raw_instance["id"],
        name=raw_instance.get("name"),
        description=raw_instance.get("description") or "",
        webUrl=web_url,
        workspace_id=workspace.id,
        workspace_name=workspace.name,
        parameters={},
        tables=[],
        tags=[],
        configuredBy=raw_instance.get("configuredBy"),
        dependent_on_artifact_id=dependent_on_artifact_id,
    )


def new_powerbi_dashboards(
    workspace: Workspace, raw_instances: List[Dict[str, Any]]
) -> List[Dashboard]:
    def build_dashboard(raw_instance: Dict[str, Any]) -> Optional[Dashboard]:
        dashboard_id = raw_instance.get(Constant.ID)
        display_name = raw_instance.get(Constant.DISPLAY_NAME)
        if not dashboard_id or not display_name:
            logger.warning(
                "Skipping dashboard with missing id or displayName (id=%r)",
                dashboard_id,
            )
            return None

        web_url_val = raw_instance.get(Constant.WEB_URL)
        if web_url_val:
            web_url = web_url_val
        elif workspace.webUrl:
            web_url = f"{workspace.webUrl}/dashboards/{dashboard_id}"
        else:
            web_url = None

        return Dashboard(
            id=dashboard_id,
            isReadOnly=raw_instance.get(Constant.IS_READ_ONLY),
            displayName=display_name,
            description=raw_instance.get(Constant.DESCRIPTION, ""),
            embedUrl=raw_instance.get(Constant.EMBED_URL),
            webUrl=web_url,
            workspace_id=workspace.id,
            workspace_name=workspace.name,
            tiles=new_powerbi_tiles(raw_instance.get(Constant.TILES) or []),
            users=[
                user
                for user_instance in (raw_instance.get(Constant.USERS) or [])
                if (user := new_powerbi_user(user_instance)) is not None
            ],
            tags=[],  # filled from workspace.dashboard_endorsements in fill_regular_metadata_detail()
        )

    return [
        dashboard
        for raw_instance in raw_instances
        if raw_instance is not None
        # As we add dashboards to the App, Power BI starts providing duplicate dashboard information,
        # where the duplicate includes an AppId, while the original dashboard does not.
        and Constant.APP_ID not in raw_instance
        if (dashboard := build_dashboard(raw_instance)) is not None
    ]


def new_powerbi_tiles(raw_instances: List[Dict[str, Any]]) -> List[Tile]:
    result = []
    for raw_instance in raw_instances:
        if raw_instance is None:
            continue
        tile_id = raw_instance.get(Constant.ID)
        if not tile_id:
            logger.warning(
                "Skipping tile with missing id: raw=%r",
                {
                    k: raw_instance.get(k)
                    for k in (Constant.TITLE, Constant.DATASET_ID, Constant.REPORT_ID)
                },
            )
            continue
        result.append(
            Tile(
                id=tile_id,
                title=raw_instance.get(Constant.TITLE),
                embedUrl=raw_instance.get(Constant.EMBED_URL),
                dataset_id=raw_instance.get(Constant.DATASET_ID),
                report_id=raw_instance.get(Constant.REPORT_ID),
                dataset=None,
                report=None,
                createdFrom=(
                    # In the past we considered that only one of the two report_id or dataset_id would be present
                    # but we have seen cases where both are present. If both are present, we prioritize the report.
                    Tile.CreatedFrom.REPORT
                    if raw_instance.get(Constant.REPORT_ID)
                    else Tile.CreatedFrom.DATASET
                    if raw_instance.get(Constant.DATASET_ID)
                    else Tile.CreatedFrom.VISUALIZATION
                ),
            )
        )
    return result


def new_powerbi_reports(
    workspace: Workspace, raw_instances: List[Dict[str, Any]]
) -> List[Report]:
    def build_report(raw_instance: Dict[str, Any]) -> Optional[Report]:
        report_id = raw_instance.get(Constant.ID)
        report_name = raw_instance.get(Constant.NAME)
        if not report_id or not report_name:
            logger.warning("Skipping report with missing id or name (id=%r)", report_id)
            return None

        report_type_raw = raw_instance.get(Constant.REPORT_TYPE)
        if not isinstance(report_type_raw, str):
            logger.warning(
                "Skipping report with missing or non-string reportType=%r (id=%s)",
                report_type_raw,
                report_id,
            )
            return None
        try:
            report_type = ReportType[report_type_raw]
        except KeyError:
            logger.warning(
                "Skipping report with unknown reportType=%r (id=%s)",
                report_type_raw,
                report_id,
            )
            return None

        web_url_val = raw_instance.get(Constant.WEB_URL)
        if web_url_val:
            web_url = web_url_val
        elif workspace.webUrl:
            if report_type is ReportType.PaginatedReport:
                web_url = f"{workspace.webUrl}/rdlreports/{report_id}"
            else:
                web_url = f"{workspace.webUrl}/reports/{report_id}"
        else:
            web_url = None

        return Report(
            id=report_id,
            name=report_name,
            type=report_type,
            webUrl=web_url,
            embedUrl=raw_instance.get(Constant.EMBED_URL),
            description=raw_instance.get(Constant.DESCRIPTION) or "",
            pages=[],  # populated in PowerBiAPI.get_reports() via get_pages_by_report()
            dataset_id=raw_instance.get(Constant.DATASET_ID),
            users=[
                user
                for user_instance in (raw_instance.get(Constant.USERS) or [])
                if (user := new_powerbi_user(user_instance)) is not None
            ],
            tags=[],  # filled by fill_tags() in get_reports() from workspace.report_endorsements
            dataset=None,  # It will come from dataset_registry defined in powerbi_api.py
        )

    return [
        report
        for raw_instance in raw_instances
        # As we add reports to the App, Power BI starts providing duplicate report information,
        # where the duplicate includes an AppId, while the original report does not.
        if raw_instance is not None and Constant.APP_ID not in raw_instance
        if (report := build_report(raw_instance)) is not None
    ]


def new_powerbi_user(raw_instance: Dict[str, Any]) -> Optional[User]:
    if not raw_instance:
        return None
    required = (
        Constant.IDENTIFIER,
        Constant.DISPLAY_NAME,
        Constant.GRAPH_ID,
        Constant.PRINCIPAL_TYPE,
    )
    # Reject fields that are absent, None, or empty string — all would produce malformed URNs.
    missing = [k for k in required if raw_instance.get(k) in (None, "")]
    if missing:
        logger.warning(
            "Skipping malformed user entry missing required fields: %s", missing
        )
        return None
    return User(
        id=raw_instance[Constant.IDENTIFIER],
        displayName=raw_instance[Constant.DISPLAY_NAME],
        emailAddress=raw_instance.get(Constant.EMAIL_ADDRESS),
        graphId=raw_instance[Constant.GRAPH_ID],
        principalType=raw_instance[Constant.PRINCIPAL_TYPE],
        datasetUserAccessRight=raw_instance.get(Constant.DATASET_USER_ACCESS_RIGHT),
        reportUserAccessRight=raw_instance.get(Constant.REPORT_USER_ACCESS_RIGHT),
        dashboardUserAccessRight=raw_instance.get(Constant.DASHBOARD_USER_ACCESS_RIGHT),
        groupUserAccessRight=raw_instance.get(Constant.GROUP_USER_ACCESS_RIGHT),
    )
