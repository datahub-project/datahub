import logging
from dataclasses import dataclass, field as dataclass_field
from enum import Enum
from typing import (
    Annotated,
    Callable,
    Dict,
    Iterable,
    List,
    Literal,
    Optional,
    Sequence,
    Set,
    Tuple,
    Union,
)

import pydantic
from pydantic import field_validator, model_validator

import datahub.emitter.mce_builder as builder
from datahub.configuration.common import (
    AllowDenyPattern,
    ConfigEnum,
    ConfigModel,
    Enables,
    Filters,
    HiddenFromDocs,
    TransparentSecretStr,
)
from datahub.configuration.source_common import DatasetSourceConfigMixin, PlatformDetail
from datahub.configuration.validate_field_deprecation import pydantic_field_deprecated
from datahub.ingestion.agent.verdicts import Verdict, VerdictContext, ancestors_in
from datahub.ingestion.api.incremental_lineage_helper import (
    IncrementalLineageConfigMixin,
)
from datahub.ingestion.source.common.subtypes import (
    BIAssetSubTypes,
    BIContainerSubTypes,
)
from datahub.ingestion.source.powerbi.m_query.odbc import (
    ODBC_ONLY_MODELED_PLATFORMS,
    normalize_dsn_key,
    normalize_platform_name,
)
from datahub.ingestion.source.powerbi.powerbi_selection import (
    ACTIVE_WORKSPACE_STATE,
    probe_workspace_verdict,
)
from datahub.ingestion.source.state.stale_entity_removal_handler import (
    StaleEntityRemovalSourceReport,
    StatefulStaleMetadataRemovalConfig,
)
from datahub.ingestion.source.state.stateful_ingestion_base import (
    StatefulIngestionConfigBase,
)
from datahub.utilities.global_warning_util import add_global_warning
from datahub.utilities.lossy_collections import LossyList
from datahub.utilities.perf_timer import PerfTimer

logger = logging.getLogger(__name__)


class Constant:
    """
    keys used in powerbi plugin
    """

    DASHBOARD_LIST = "DASHBOARD_LIST"
    TILE_LIST = "TILE_LIST"
    REPORT_LIST = "REPORT_LIST"
    PAGE_BY_REPORT = "PAGE_BY_REPORT"
    REPORT_DATASOURCES = "REPORT_DATASOURCES"
    DATASET_PARAMS_GET = "DATASET_PARAMS_GET"
    DATASET_LIST = "DATASET_LIST"
    WORKSPACE_MODIFIED_LIST = "WORKSPACE_MODIFIED_LIST"
    REPORT_GET = "REPORT_GET"
    TILE_GET = "TILE_GET"
    ENTITY_USER_LIST = "ENTITY_USER_LIST"
    SCAN_CREATE = "SCAN_CREATE"
    SCAN_GET = "SCAN_GET"
    SCAN_RESULT_GET = "SCAN_RESULT_GET"
    Authorization = "Authorization"
    WORKSPACE_ID = "workspaceId"
    DASHBOARD_ID = "powerbi.linkedin.com/dashboards/{}"
    DATASET_EXECUTE_QUERIES = "DATASET_EXECUTE_QUERIES_POST"
    GET_WORKSPACE_APP = "GET_WORKSPACE_APP"
    DATASET_ID = "datasetId"
    REPORT_ID = "reportId"
    SCAN_ID = "ScanId"
    CHART_URN = "ChartURN"
    CHART = "chart"
    CORP_USER = "corpuser"
    CORP_USER_INFO = "corpUserInfo"
    CORP_USER_KEY = "corpUserKey"
    CHART_INFO = "chartInfo"
    GLOBAL_TAGS = "globalTags"
    STATUS = "status"
    CHART_ID = "powerbi.linkedin.com/charts/{}"
    CHART_KEY = "chartKey"
    COLUMN_TYPE = "columnType"
    DATA_TYPE = "dataType"
    DASHBOARD = "dashboard"
    DASHBOARDS = "dashboards"
    DASHBOARD_KEY = "dashboardKey"
    DESCRIPTION = "description"
    OWNERSHIP = "ownership"
    BROWSERPATH = "browsePaths"
    DASHBOARD_INFO = "dashboardInfo"
    DATAPLATFORM_INSTANCE = "dataPlatformInstance"
    DATASET = "dataset"
    DATASETS = "datasets"
    DATASET_KEY = "datasetKey"
    DATASET_PROPERTIES = "datasetProperties"
    VIEW_PROPERTIES = "viewProperties"
    SCHEMA_METADATA = "schemaMetadata"
    SUBTYPES = "subTypes"
    VALUE = "value"
    ENTITY = "ENTITY"
    ID = "id"
    HTTP_RESPONSE_TEXT = "HttpResponseText"
    HTTP_RESPONSE_STATUS_CODE = "HttpResponseStatusCode"
    NAME = "name"
    DISPLAY_NAME = "displayName"
    CURRENT_VALUE = "currentValue"
    ORDER = "order"
    IDENTIFIER = "identifier"
    EMAIL_ADDRESS = "emailAddress"
    PRINCIPAL_TYPE = "principalType"
    DATASET_USER_ACCESS_RIGHT = "datasetUserAccessRight"
    REPORT_USER_ACCESS_RIGHT = "reportUserAccessRight"
    DASHBOARD_USER_ACCESS_RIGHT = "dashboardUserAccessRight"
    GROUP_USER_ACCESS_RIGHT = "groupUserAccessRight"
    GRAPH_ID = "graphId"
    WORKSPACES = "workspaces"
    TITLE = "title"
    EMBED_URL = "embedUrl"
    ACCESS_TOKEN = "access_token"
    ACCESS_TOKEN_EXPIRY = "expires_in"
    IS_READ_ONLY = "isReadOnly"
    WEB_URL = "webUrl"
    ODATA_COUNT = "@odata.count"
    DESCRIPTION = "description"
    REPORT = "report"
    REPORTS = "reports"
    CREATED_FROM = "createdFrom"
    SUCCEEDED = "SUCCEEDED"
    ENDORSEMENT = "endorsement"
    ENDORSEMENT_DETAIL = "endorsementDetails"
    TABLES = "tables"
    EXPRESSION = "expression"
    SOURCE = "source"
    SCHEMA_METADATA = "schemaMetadata"
    PLATFORM_NAME = "powerbi"
    REPORT_TYPE_NAME = BIAssetSubTypes.REPORT
    CHART_COUNT = "chartCount"
    WORKSPACE_NAME = "workspaceName"
    DATASET_WEB_URL = "datasetWebUrl"
    TYPE = "type"
    REPORT_TYPE = "reportType"
    LAST_UPDATE = "lastUpdate"
    APP_ID = "appId"
    REPORTS = "reports"
    ORIGINAL_REPORT_OBJECT_ID = "originalReportObjectId"
    APP_SUB_TYPE = "App"
    STATE = "state"
    ACTIVE = ACTIVE_WORKSPACE_STATE
    SQL_PARSING_FAILURE = "SQL Parsing Failure"
    EXTERNAL_QUERY_NOT_MAPPED = "BigQuery EXTERNAL_QUERY connection not mapped"
    M_QUERY_NAVIGATION_UNRESOLVED = "M-Query navigation not resolved to a table"
    M_QUERY_NULL = '"null"'
    REPORT_WEB_URL = "reportWebUrl"
    USERS = "users"
    TILES = "tiles"

    # DirectLake / Fabric artifact constants
    RELATIONS = "relations"
    DEPENDENT_ON_ARTIFACT_ID = "dependentOnArtifactId"
    SCHEMA_NAME = "schemaName"
    STORAGE_MODE = "storageMode"

    # Fabric artifact API keys (for parsing workspace metadata)
    PARSING_KEY_LAKEHOUSE = "Lakehouse"
    PARSING_KEY_WAREHOUSES = "warehouses"  # API key is lowercase
    PARSING_KEY_SQL_ANALYTICS_ENDPOINT = "SQLAnalyticsEndpoint"

    # Storage mode values
    DIRECT_LAKE = "DirectLake"
    ADD_ROWS_API_ENABLED = "addRowsAPIEnabled"
    STORAGE_MODE_IMPORT = "Import"
    STORAGE_MODE_DIRECT_QUERY = "DirectQuery"
    STORAGE_MODE_DUAL = "Dual"
    STORAGE_MODE_PUSH = "Push"
    STORAGE_MODE_HYBRID = "Hybrid"

    # extract_model_properties: table custom properties ...
    PARTITION_COUNT = "partitionCount"
    INCREMENTAL_REFRESH = "incrementalRefresh"
    REFRESH_POLICY_ROLLING_WINDOW_GRANULARITY = "refreshPolicy.rollingWindowGranularity"
    REFRESH_POLICY_ROLLING_WINDOW_PERIODS = "refreshPolicy.rollingWindowPeriods"
    REFRESH_POLICY_INCREMENTAL_GRANULARITY = "refreshPolicy.incrementalGranularity"
    REFRESH_POLICY_INCREMENTAL_PERIODS = "refreshPolicy.incrementalPeriods"
    RLS_ROLES = "rlsRoles"
    RLS_ROLE_COUNT = "rlsRoleCount"
    ROLE = "role"
    FILTER = "filter"
    PARAMETER_PREFIX = "parameter."
    MASKED_VALUE = "***"
    # ... and schema-field jsonProps keys
    IS_HIDDEN = "isHidden"
    FORMAT_STRING = "formatString"
    DISPLAY_FOLDER = "displayFolder"
    DATA_CATEGORY = "dataCategory"
    SORT_BY_COLUMN = "sortByColumn"
    SUMMARIZE_BY = "summarizeBy"
    HAS_KPI = "hasKpi"
    TRUE_VALUE = "true"
    TMDL_ROLE_NOT_PARSED = "TMDL Role Not Parsed"
    RLS_FILTER_TABLE_NOT_FOUND = "RLS Filter Table Not Found"
    DIRECT_QUERY = "DirectQuery"
    # enrich_from_item_definitions: every definition problem is enrichment
    # loss (the scan already provided the entities), reported under one title.
    ITEM_DEFINITION_NOT_FETCHED = "Item Definition Not Fetched"
    DEFINITION_TABLE_NOT_IN_SCAN = "Definition Table Not In Scan"
    SCAN_TABLE_NOT_IN_DEFINITION = "Scan Table Not In Definition"
    DEFINITION_FIELD_NOT_IN_SCAN = "Definition Field Not In Scan"
    SCAN_FIELD_NOT_IN_DEFINITION = "Scan Field Not In Definition"
    TMDL_TABLE_NOT_PARSED = "TMDL Table Not Parsed"
    TMDL_PART_NOT_PARSED = "TMDL Part Not Parsed"
    RELATIONSHIP_NOT_PARSED = "Relationship Not Parsed"
    NO_ITEM_DEFINITIONS_FETCHED = "No Item Definitions Fetched"
    SEMANTIC_MODEL_NOT_ENRICHED = "Semantic Model Not Enriched"
    FABRIC_TOKEN_NOT_ACQUIRED = "Fabric Token Not Acquired"

    # workspace_apis mode: regular-API endpoints and refresh-history keys
    DATASET_REFRESHES = "DATASET_REFRESHES"
    DATASET_REFRESH_SCHEDULE = "DATASET_REFRESH_SCHEDULE"
    WORKSPACE_USERS = "WORKSPACE_USERS"
    REQUEST_ID = "requestId"
    REFRESH_TYPE = "refreshType"
    START_TIME = "startTime"
    END_TIME = "endTime"
    SERVICE_EXCEPTION_JSON = "serviceExceptionJson"
    REFRESH_STATUS_COMPLETED = "Completed"
    REFRESH_STATUS_FAILED = "Failed"
    # Operation.lastUpdatedTimestamp is required; 0 is read as "unknown"
    LAST_UPDATED_UNKNOWN = 0
    CUSTOM_OPERATION_REFRESH = "REFRESH"
    # Operation customProperties keys carrying a failed refresh's error payload:
    # the parsed serviceExceptionJson fields, or the raw string when unparseable
    SERVICE_EXCEPTION = "serviceException"
    ERROR_CODE = "errorCode"
    ERROR_DESCRIPTION = "errorDescription"
    # Error descriptions can embed whole stack traces; keep custom properties
    # to a size a UI can show.
    REFRESH_ERROR_MAX_LENGTH = 1000
    TRUNCATION_MARKER = "..."
    # Power BI error envelope: {"error": {"code": ..., "message": ...}}
    ERROR = "error"
    CODE = "code"
    MESSAGE = "message"
    # A 400 from GET .../refreshSchedule with this code and one of these
    # phrases in the message means the dataset kind has no import refresh
    # schedule (DirectQuery / live-connection / push datasets); any other 400
    # is reported as a real failure.
    REFRESH_SCHEDULE_NOT_SUPPORTED_CODES = ("InvalidRequest",)
    REFRESH_SCHEDULE_NOT_SUPPORTED_PHRASES = (
        "model-based dataset",
        "directquery",
        "push dataset",
    )
    # GET .../refreshSchedule keys and the datasetProperties customProperties
    # they are emitted under
    DAYS = "days"
    TIMES = "times"
    ENABLED = "enabled"
    LOCAL_TIME_ZONE_ID = "localTimeZoneId"
    REFRESH_SCHEDULE_PROPERTY_PREFIX = "refreshSchedule."
    VISUAL_COUNT = "visualCount"
    VISUAL_TYPES = "visualTypes"
    FILTERS = "filters"
    FILTER_COUNT = "filterCount"
    FILTERS_TRUNCATED = "filtersTruncated"
    FILTER_SCOPE = "scope"
    FILTER_TARGET = "target"
    FILTER_CONDITION = "condition"
    VISUAL_TYPE = "visualType"
    VISUAL_NAME = "visualName"
    PAGE_NAME = "pageName"
    VISUAL = "Visual"
    VISUAL_TITLE_FALLBACK = "{visual_type} on {page}"
    # An untitled tile is named by its 1-based order in the dashboard's tile
    # list. The scan-fallback tile listing can renumber untitled tiles
    # between runs, so this name is not stable across them.
    TILE_TITLE_FALLBACK = "Tile {position}"
    PAGE_CONTEXT = "page {page}"
    PAGE_INPUTS_FELL_BACK = "Page Inputs Fell Back To Whole Model"
    URL_QUERY_SEPARATOR = "?"
    TOP = "$top"
    # Scan-API column types reproduced for TMDL-sourced columns
    COLUMN_TYPE_DATA = "Data"
    COLUMN_TYPE_CALCULATED = "Calculated"
    DAX_REFERENCE_NOT_RESOLVED = "DAX Reference Not Resolved"
    COMPOSITE_MODEL_SOURCE_NOT_INGESTED = "Composite Model Source Not Ingested"
    COMPOSITE_MODEL_SOURCE_AMBIGUOUS = "Composite Model Source Ambiguous"
    COMPOSITE_MODEL_SOURCE_TABLE_NOT_FOUND = "Composite Model Source Table Not Found"
    COMPOSITE_MODEL_COLUMN_NOT_RESOLVED = "Composite Model Column Not Resolved"
    NULL_DATA_TYPE = "Null"
    # viewProperties.viewLanguage of M expressions
    M_QUERY_LANGUAGE = "m_query"
    # Dataflow Gen2 (extract_dataflows)
    DATAFLOW_ID = "dataflowId"
    DATAFLOW_NAME = "dataflowName"
    DATAFLOW_ID_PROPERTY = "dataflow_id"
    DATAFLOWS_URL_SEGMENT = "dataflows"


# A dataset parameter whose name contains one of these (case-insensitively,
# substring match: over-masking is the safe direction) has its value masked
# when emitted with extract_model_properties.
SECRET_PARAMETER_MARKERS: Tuple[str, ...] = (
    "secret",
    "token",
    "password",
    "pwd",
    "pass",
    "credential",
    "key",
    "auth",
    "connection",
    "sas",
    "signature",
    "cert",
    "private",
    "jwt",
    "bearer",
)
# Matched as a whole word of the parameter name only: as a substring it would
# also mask FilePath, SourceFolderPath and Pattern.
SECRET_PARAMETER_WORD = "pat"
# Emitted parameter values are cut to this length so one oversized value
# cannot break the datasetProperties aspect.
PARAMETER_VALUE_MAX_LENGTH = 1000


@dataclass
class DataPlatformPair:
    datahub_data_platform_name: str
    powerbi_data_platform_name: str


@dataclass
class PowerBIPlatformDetail:
    data_platform_pair: DataPlatformPair
    data_platform_server: str


class SupportedDataPlatform(Enum):
    POSTGRES_SQL = DataPlatformPair(
        powerbi_data_platform_name="PostgreSQL", datahub_data_platform_name="postgres"
    )

    ORACLE = DataPlatformPair(
        powerbi_data_platform_name="Oracle", datahub_data_platform_name="oracle"
    )

    SNOWFLAKE = DataPlatformPair(
        powerbi_data_platform_name="Snowflake", datahub_data_platform_name="snowflake"
    )

    MS_SQL = DataPlatformPair(
        powerbi_data_platform_name="Sql", datahub_data_platform_name="mssql"
    )

    GOOGLE_BIGQUERY = DataPlatformPair(
        powerbi_data_platform_name="GoogleBigQuery",
        datahub_data_platform_name="bigquery",
    )

    AMAZON_ATHENA = DataPlatformPair(
        powerbi_data_platform_name="Amazon Athena",
        datahub_data_platform_name="athena",
    )

    AMAZON_REDSHIFT = DataPlatformPair(
        powerbi_data_platform_name="AmazonRedshift",
        datahub_data_platform_name="redshift",
    )

    DATABRICKS_SQL = DataPlatformPair(
        powerbi_data_platform_name="Databricks", datahub_data_platform_name="databricks"
    )

    DatabricksMultiCloud_SQL = DataPlatformPair(
        powerbi_data_platform_name="DatabricksMultiCloud",
        datahub_data_platform_name="databricks",
    )

    MYSQL = DataPlatformPair(
        powerbi_data_platform_name="MySQL",
        datahub_data_platform_name="mysql",
    )

    HIVE = DataPlatformPair(
        powerbi_data_platform_name="Hive",
        datahub_data_platform_name="hive",
    )

    ODBC = DataPlatformPair(
        powerbi_data_platform_name="Odbc",
        datahub_data_platform_name="odbc",
    )

    # Starburst's Power BI connectors target Trino-protocol clusters, ingested
    # under the "trino" platform (there is no separate "starburst" platform).
    STARBURST_TRINO = DataPlatformPair(
        powerbi_data_platform_name="Starburst",
        datahub_data_platform_name="trino",
    )

    # Fabric OneLake for DirectLake lineage (Lakehouse/Warehouse tables)
    FABRIC_ONELAKE = DataPlatformPair(
        powerbi_data_platform_name="FabricOneLake",
        datahub_data_platform_name="fabric-onelake",
    )


class DaxReferenceOutcome(Enum):
    RESOLVED = "resolved"
    UNRESOLVED = "unresolved"
    # A bare `[Column]` inside a table iterator, which belongs to the
    # iterated table rather than the expression's own.
    UNATTRIBUTED = "unattributed"


@dataclass
class PowerBiDashboardSourceReport(StaleEntityRemovalSourceReport):
    all_workspace_count: int = 0
    filtered_workspace_names: LossyList[str] = dataclass_field(
        default_factory=LossyList
    )
    filtered_workspace_types: LossyList[str] = dataclass_field(
        default_factory=LossyList
    )

    dashboards_scanned: int = 0
    charts_scanned: int = 0
    filtered_dashboards: LossyList[str] = dataclass_field(default_factory=LossyList)
    filtered_charts: LossyList[str] = dataclass_field(default_factory=LossyList)

    m_query_parse_timer: PerfTimer = dataclass_field(default_factory=PerfTimer)
    m_query_parse_attempts: int = 0
    m_query_parse_successes: int = 0
    m_query_parse_timeouts: int = 0
    m_query_native_query_skipped: int = 0
    # Expressions that reached the parser but are not M-Query at all
    # (e.g. DAX computed-table expressions, empty strings, label rows).
    # These fail with MQueryParseError but are expected and logged at INFO.
    m_query_non_mquery_expressions: int = 0
    m_query_parse_validation_errors: int = 0
    m_query_parse_unexpected_character_errors: int = 0
    # Genuine M-Query expressions that the parser could not handle.
    m_query_parse_unknown_errors: int = 0
    m_query_resolver_errors: int = 0
    m_query_resolver_no_lineage: int = 0
    m_query_resolver_successes: int = 0
    # Per EXTERNAL_QUERY connection (not per upstream table URN).
    m_query_external_query_connections_resolved: int = 0
    m_query_external_query_connections_unmapped: int = 0
    m_query_external_query_failures: int = 0
    # Indexes into athena_table_platform_override of overrides that matched at
    # least one upstream (whether or not a higher-priority entry won); used to warn
    # once per run about overrides that never matched.
    # The leading underscore keeps these meaningless indexes out of the report.
    _athena_table_platform_overrides_matched: Set[int] = dataclass_field(
        default_factory=set
    )

    # workspace_apis mode (Fabric item definitions)
    fabric_definitions_fetched: int = 0
    fabric_definitions_failed: int = 0
    # Semantic models only: the all-failed check must not count reports.
    semantic_model_definitions_fetched: int = 0
    semantic_model_definitions_failed: int = 0
    semantic_model_definitions_unsupported: int = 0
    fabric_report_definitions_denied: int = 0
    dataset_parameters_failed: int = 0
    fabric_lro_timeouts: int = 0
    # Fabric SQL analytics endpoints registered from the item listing: a
    # warehouse is its own endpoint, a lakehouse's comes from its properties.
    fabric_warehouse_endpoints_registered: int = 0
    fabric_lakehouse_endpoints_registered: int = 0
    # Lakehouses whose properties call failed, so their endpoint is unknown;
    # DirectLake tables over them lose only the OneLake edge.
    fabric_lakehouse_endpoints_unresolved: int = 0
    # Distinct (table, endpoint, schema, table name) Sql.Database references
    # over a Fabric endpoint host, not per emission: swapped for OneLake
    # edges, naming an endpoint that is not among the workspace's items
    # (mssql edge kept), or naming a display name shared by several items.
    fabric_endpoint_references_resolved: int = 0
    fabric_endpoint_references_unresolved: int = 0
    fabric_endpoint_references_ambiguous: int = 0
    # Fabric endpoint queries in a shape not mapped to OneLake (Sql.Databases
    # navigation, a navigation without Item, an unqualified native-query
    # table); per table.
    fabric_endpoint_m_shapes_unsupported: int = 0
    tmdl_tables_parsed: int = 0
    tmdl_parts_failed: int = 0
    tmdl_parts_incomplete: int = 0
    report_definitions_parsed: int = 0
    report_definitions_failed: int = 0
    report_definition_parts_failed: int = 0
    report_filters_parsed: int = 0
    report_filters_failed: int = 0
    report_filters_truncated: int = 0
    report_pages_unmatched: int = 0
    report_field_references_resolved: int = 0
    # Page references naming a table the model lacks vs. naming a known
    # table whose field is missing from its schema.
    report_field_references_unresolved: int = 0
    report_field_references_field_unresolved: int = 0
    # Pages with field references that named no table of the model, so
    # their inputs stayed the whole model.
    report_pages_inputs_fallback: int = 0
    report_visuals_emitted: int = 0
    # Visual charts emitted without inputFields: the visual reads no fields at
    # all (a text box, say) vs. it reads fields but none resolved.
    report_visuals_without_fields: int = 0
    report_visuals_fields_unresolved: int = 0
    report_visual_field_references_resolved: int = 0
    report_visual_field_references_unresolved: int = 0
    report_visual_field_references_field_unresolved: int = 0
    report_visual_groups_skipped: int = 0
    report_visuals_skipped_unnamed: int = 0
    report_visuals_duplicate_name: int = 0
    report_visual_filters_failed: int = 0
    report_visual_definitions_lost: int = 0
    relationships_parsed: int = 0
    relationships_skipped: int = 0
    relationships_unresolved: int = 0
    directlake_lineage_unresolved: int = 0
    directlake_lineage_withheld: int = 0
    model_internal_lineage_withheld: int = 0
    # DAX references (calculated columns, calculated tables, measures) that
    # resolved to / did not resolve to a table or field of the parsed model.
    # Each distinct (table, field, reference) is counted once, however many
    # times its dataset is mapped.
    dax_references_resolved: int = 0
    dax_references_unresolved: int = 0
    # Bare `[Column]` references inside a table iterator (SUMX, FILTER, ...):
    # the column exists but belongs to the iterated table, which cannot be
    # told without evaluating the DAX, so no edge and no warning.
    dax_references_unattributed: int = 0
    _dax_references_seen: Set[Tuple[str, str, str]] = dataclass_field(
        default_factory=set
    )
    # Composite models (extract_composite_model_lineage). Source models are
    # counted once per (workspace, model) across the run: resolved to an
    # ingested model with tables, not ingested (absent or without a
    # definition), or ambiguous (the name matched more than one model).
    # Remote tables are counted once each: linked to their source table, that
    # table absent from the source model, or resolved to the remote table's
    # own URN; mirrored columns absent from the source table are counted per
    # column.
    # enrich_from_item_definitions: tables whose lineage was not emitted
    # because their model's definition failed transiently this run.
    definition_lineage_withheld: int = 0
    # Tables and dataflow entities whose lineage was not emitted because a
    # dataflow they read failed this run (definition fetch, mashup parse or
    # workspace item listing), so stored edges to it are kept.
    dataflow_lineage_withheld: int = 0
    composite_model_sources_resolved: int = 0
    composite_model_sources_not_ingested: int = 0
    composite_model_sources_ambiguous: int = 0
    composite_model_source_tables_not_found: int = 0
    composite_model_tables_linked: int = 0
    composite_model_tables_self_resolved: int = 0
    composite_model_columns_unresolved: int = 0
    _composite_models_seen: Set[str] = dataclass_field(default_factory=set)
    _composite_tables_seen: Set[Tuple[str, str]] = dataclass_field(default_factory=set)
    # Native-SQL column lineage whose output column is not a source column
    # of the Power BI table (calculated column, or a column the model dropped).
    cll_dropped_not_a_source_column: int = 0
    cll_dropped_columns: LossyList[str] = dataclass_field(default_factory=LossyList)
    semantic_models_not_processed: int = 0
    refresh_history_fetched: int = 0
    refresh_history_unparseable: int = 0
    # extract_model_properties: counted once per model at definition time.
    model_fields_with_properties: int = 0
    rls_roles_parsed: int = 0
    tmdl_roles_failed: int = 0
    rls_filters_unresolved: int = 0
    dataset_parameters_emitted: int = 0
    # enrich_from_item_definitions (admin_scan mode): scanned models whose
    # definition was overlaid, and the table-set differences between the
    # scan and the definition (the scan wins either way).
    scan_datasets_enriched: int = 0
    scan_datasets_not_enriched: int = 0
    definition_tables_not_in_scan: int = 0
    scan_tables_not_in_definition: int = 0
    # Field-level counterpart within a matched table: scan columns / measures
    # with no TMDL twin (renamed, or dropped from the model) and definition
    # fields the scan does not expose.
    scan_fields_not_in_definition: int = 0
    definition_fields_not_in_scan: int = 0
    # Datasets whose refresh-history call answered 415: system datasets such
    # as the workspace usage-metrics model cannot be refreshed.
    datasets_not_refreshable: int = 0
    # Failed refreshes emitted with no completed refresh in the fetched
    # history window to anchor the dataset's last-updated time on.
    refresh_failed_without_completed_baseline: int = 0
    refresh_schedule_fetched: int = 0
    refresh_schedule_not_configured: int = 0
    refresh_schedule_not_supported: int = 0
    refresh_schedule_failed: int = 0
    # Dataflow Gen2 (extract_dataflows). Definition counts are kept apart
    # from fabric_definitions_* so "every semantic-model definition failed"
    # still escalates when dataflows alone succeeded.
    dataflow_definitions_fetched: int = 0
    dataflows_fetched: int = 0
    dataflow_entities_parsed: int = 0
    dataflow_queries_unparseable: int = 0
    # Distinct (table, dataflow, entity) references, not per emission.
    dataflow_references_resolved: int = 0
    dataflow_references_not_ingested: int = 0
    # PowerPlatform.Dataflows navigations without a dataflowId/entity step.
    dataflow_references_unresolved: int = 0

    def report_dashboards_scanned(self, count: int = 1) -> None:
        self.dashboards_scanned += count

    def report_charts_scanned(self, count: int = 1) -> None:
        self.charts_scanned += count

    def report_dashboards_dropped(self, model: str) -> None:
        self.filtered_dashboards.append(model)

    def report_charts_dropped(self, view: str) -> None:
        self.filtered_charts.append(view)

    def report_athena_overrides_matched(self, indexes: Iterable[int]) -> None:
        self._athena_table_platform_overrides_matched.update(indexes)

    def report_dax_reference(
        self, key: Tuple[str, str, str], outcome: DaxReferenceOutcome
    ) -> bool:
        """Count a DAX reference outcome once per (table, field, reference),
        however many times its dataset is mapped. True on the first sighting,
        so the caller warns only once. DAX names are case-insensitive, so
        the key is case-folded."""
        key = (key[0].casefold(), key[1].casefold(), key[2].casefold())
        if key in self._dax_references_seen:
            return False
        self._dax_references_seen.add(key)
        if outcome is DaxReferenceOutcome.RESOLVED:
            self.dax_references_resolved += 1
        elif outcome is DaxReferenceOutcome.UNRESOLVED:
            self.dax_references_unresolved += 1
        else:
            self.dax_references_unattributed += 1
        return True

    def unmatched_athena_overrides(
        self, overrides: Sequence["AthenaPlatformOverride"]
    ) -> List["AthenaPlatformOverride"]:
        return [
            override
            for index, override in enumerate(overrides)
            if index not in self._athena_table_platform_overrides_matched
        ]


# Lookup of PowerBI datasourceType -> DataPlatformPair; safe to share globally.
POWERBI_TYPE_TO_DATA_PLATFORM_PAIR: Dict[str, DataPlatformPair] = {
    item.value.powerbi_data_platform_name: item.value for item in SupportedDataPlatform
}

# Lookup of DataHub platform -> its PowerBI datasourceTypes (dataset_type_mapping
# keys). Databricks has two, so this maps to a list.
DATAHUB_PLATFORM_TO_POWERBI_TYPES: Dict[str, List[str]] = {
    datahub_name: [
        item.value.powerbi_data_platform_name
        for item in SupportedDataPlatform
        if item.value.datahub_data_platform_name == datahub_name
    ]
    for datahub_name in {
        item.value.datahub_data_platform_name for item in SupportedDataPlatform
    }
}


def default_for_dataset_type_mapping() -> Dict[str, str]:
    return {
        powerbi_name: pair.datahub_data_platform_name
        for powerbi_name, pair in POWERBI_TYPE_TO_DATA_PLATFORM_PAIR.items()
    }


class DataBricksPlatformDetail(PlatformDetail):
    """
    metastore is an additional field used in Databricks connector to generate the dataset urn
    """

    metastore: str = pydantic.Field(
        description="Databricks Unity Catalog metastore name.",
    )


def _strip_and_reject_blank(value: Optional[str]) -> Optional[str]:
    if value is None:
        return None
    stripped = value.strip()
    if not stripped:
        raise ValueError("must not be empty or whitespace")
    return stripped


class OraclePlatformDetail(PlatformDetail):
    default_schema: Optional[str] = pydantic.Field(
        default=None,
        description=(
            "Owner/schema applied to unqualified table references inside "
            '``Oracle.Database(…, Query="…")`` inline native SQL, so they resolve '
            "to your ingested Oracle datasets. Also used for ODBC SQL queries "
            "(``Odbc.Query``) when dsn_to_database_schema gives the DSN no schema. "
            "Not used by hierarchical navigation."
        ),
    )
    default_database: Optional[str] = pydantic.Field(
        default=None,
        description=(
            "Database segment prepended to the table name to opt into 3-part "
            "``database.schema.table`` Oracle URNs. Used on three paths: (1) native "
            "``Oracle.Database`` SQL when the connection is a bare TNS alias or "
            "descriptor (which carries no database), (2) ODBC hierarchical "
            "navigation when the navigation does not itself supply a database node, "
            "and (3) ODBC SQL queries (``Odbc.Query``). On the ODBC paths a "
            "navigation database wins, then the database segment of a "
            "dsn_to_database_schema value (including a one-part value), and only "
            "then default_database; without default_database, ODBC URNs carry no "
            "database. Set this to match the "
            "database segment your Oracle ingestion uses, only when that ingestion "
            "emits 3-part ``database.schema.table`` URNs "
            "(``add_database_name_to_urn: true``); leave unset for the default "
            "2-part URNs and for EZ-Connect ``host:port/service`` connections."
        ),
    )

    @field_validator("default_schema", "default_database")
    @classmethod
    def _validate_optional_str(cls, value: Optional[str]) -> Optional[str]:
        return _strip_and_reject_blank(value)

    # Requires at least one knob. This is also relied on to disambiguate
    # OraclePlatformDetail from a plain PlatformDetail in the
    # server_to_platform_instance Union: a plain {platform_instance} entry fails
    # this check, so it is never a valid OraclePlatformDetail candidate —
    # independent of pydantic's union-resolution order.
    @model_validator(mode="after")
    def _require_at_least_one_default(self) -> "OraclePlatformDetail":
        if self.default_schema is None and self.default_database is None:
            raise ValueError(
                "OraclePlatformDetail requires 'default_schema' and/or "
                "'default_database'; use a plain platform-instance mapping if "
                "you need neither."
            )
        return self


class OwnershipMapping(ConfigModel):
    create_corp_user: bool = pydantic.Field(
        default=True,
        description=(
            "Whether to create user entities from PowerBI data. "
            "When False (RECOMMENDED): PowerBI emits ownership URNs only (soft references). "
            "User profiles must come from LDAP/SCIM/Okta. "
            "When True (OPT-IN): PowerBI creates users with displayName and email from PowerBI. "
            "WARNING: May overwrite existing user profiles from other sources. Use only if "
            "PowerBI is your authoritative user source."
        ),
    )
    use_powerbi_email: bool = pydantic.Field(
        # TODO: Deprecate and remove this config, since the non-email format
        # doesn't make much sense.
        default=True,
        description="Use PowerBI User email to ingest as corpuser, default is powerbi user identifier",
    )
    remove_email_suffix: bool = pydantic.Field(
        default=False,
        description="Remove PowerBI User email suffix for example, @acryl.io",
    )
    dataset_configured_by_as_owner: bool = pydantic.Field(
        default=False,
        description="Take PBI dataset configuredBy as dataset owner if exist",
    )
    owner_criteria: Optional[List[str]] = pydantic.Field(
        default=None,
        description="Need to have certain authority to qualify as owner for example ['ReadWriteReshareExplore','Owner','Admin']",
    )


class PowerBiProfilingConfig(ConfigModel):
    enabled: bool = pydantic.Field(
        default=False,
        description="Whether profiling of PowerBI datasets should be done",
    )


class AthenaPlatformOverride(ConfigModel):
    """
    Configuration for overriding the platform of Athena federated tables.

    Use this when Athena queries data from federated sources (e.g., MySQL) and you
    want the lineage to point to the actual source platform instead of Athena. The
    rewritten URN keeps Athena's database.table name, so it only matches targets whose
    own source plugin emits two-part names.
    """

    database: str = pydantic.Field(
        min_length=1,
        description="The database name in the Athena query (after catalog stripping).",
    )
    table: str = pydantic.Field(
        min_length=1,
        description="The table name in the Athena query.",
    )
    platform: str = pydantic.Field(
        min_length=1,
        description="The target DataHub platform name (e.g., 'mysql'). The URN keeps "
        "Athena's database.table name, so only targets whose source plugin emits "
        "two-part names match; a three-tier target such as 'postgres' (which emits "
        "database.schema.table) never joins.",
    )
    dsn: Optional[str] = pydantic.Field(
        default=None,
        description="Optional DSN to scope this override to a specific data source. "
        "If specified, this override only applies when the query comes from this DSN.",
    )
    platform_instance: Optional[str] = pydantic.Field(
        default=None,
        description="Optional platform_instance of the target platform. Set this when "
        "the federated source (e.g. the MySQL server) is ingested under a "
        "platform_instance, so the overridden lineage URN matches that connector's "
        "entities. The Athena platform_instance is never carried over — it names an "
        "Athena deployment, not the source. Leave unset to target instance-less "
        "entities.",
    )
    env: Optional[str] = pydantic.Field(
        default=None,
        description="Optional environment of the target platform's entities (e.g. "
        "'PROD'). Set this when the federated source is ingested under a different "
        "env than the Athena server. Leave unset to keep the Athena server's env.",
    )

    @field_validator("platform_instance")
    @classmethod
    def _validate_platform_instance(cls, value: Optional[str]) -> Optional[str]:
        return _strip_and_reject_blank(value)

    @field_validator("env")
    @classmethod
    def _validate_env(cls, value: Optional[str]) -> Optional[str]:
        if value is None:
            return None
        if value.upper() not in builder.ALL_ENV_TYPES:
            raise ValueError(
                f"env must be one of {builder.ALL_ENV_TYPES}, found {value}"
            )
        return value.upper()


class BigQueryExternalQueryPlatformDetail(PlatformDetail):
    """Maps a BigQuery ``EXTERNAL_QUERY`` connection to the external source it federates to.

    BigQuery federation (``EXTERNAL_QUERY(connection, sql)``) runs the inner SQL on an
    external engine such as Cloud SQL or AlloyDB (which expose MySQL/PostgreSQL). The
    connection id (``project.region.connection``) does not reveal the external platform,
    so this mapping supplies it, letting PowerBI lineage point at the real upstream table
    on that platform instead of failing to resolve a URN. ``platform`` must be a
    recognized DataHub platform (see ``SupportedDataPlatform``).
    """

    platform: str = pydantic.Field(
        min_length=1,
        description="Target DataHub platform of the external source the EXTERNAL_QUERY "
        "federates to (e.g. 'postgres', 'mysql', 'snowflake').",
    )
    default_database: Optional[str] = pydantic.Field(
        default=None,
        description="Database prepended to unqualified or 2-part table names in the "
        "federated (inner) SQL. The EXTERNAL_QUERY connection id does not carry the "
        "external database name, so set this when your external source's ingestion emits "
        "3-part database.schema.table URNs so the lineage URNs match.",
    )
    default_schema: Optional[str] = pydantic.Field(
        default=None,
        description="Schema applied to unqualified table references in the federated "
        "(inner) SQL.",
    )

    @field_validator("platform")
    @classmethod
    def _validate_known_platform(cls, value: str) -> str:
        known_platforms = {
            item.value.datahub_data_platform_name for item in SupportedDataPlatform
        }
        if value not in known_platforms:
            raise ValueError(
                f"platform '{value}' is not a recognized DataHub platform. "
                f"Known platforms: {sorted(known_platforms)}."
            )
        return value

    @field_validator("default_schema", "default_database")
    @classmethod
    def _validate_optional_str(cls, value: Optional[str]) -> Optional[str]:
        return _strip_and_reject_blank(value)


# Workspace ``type`` values returned by the PowerBI admin API for personal
# workspaces. These are not addressable by id in the PowerBI UI - they are
# reachable only via the ``/groups/me`` alias and only by their owner, so
# ``/groups/{guid}`` for these types resolves to ``GroupNotAccessible``.
PERSONAL_WORKSPACE_TYPE = "PersonalGroup"
LEGACY_PERSONAL_WORKSPACE_TYPE = "Personal"
NON_ADDRESSABLE_WORKSPACE_TYPES = frozenset(
    {PERSONAL_WORKSPACE_TYPE, LEGACY_PERSONAL_WORKSPACE_TYPE}
)


class PowerBiEnvironment(ConfigEnum):
    COMMERCIAL = "COMMERCIAL"
    GOVERNMENT = "GOVERNMENT"

    @property
    def web_app_base_url(self) -> str:
        if self == PowerBiEnvironment.GOVERNMENT:
            return "https://app.powerbigov.us"
        return "https://app.powerbi.com"

    def workspace_url(self, workspace_id: str, workspace_type: str) -> Optional[str]:
        """Build a clickable PowerBI UI URL for a workspace.

        Returns ``None`` for personal workspace types (see
        ``NON_ADDRESSABLE_WORKSPACE_TYPES``); surfacing ``/groups/{guid}``
        for those would produce a dead ``GroupNotAccessible`` link.
        """
        if workspace_type in NON_ADDRESSABLE_WORKSPACE_TYPES:
            return None
        return f"{self.web_app_base_url}/groups/{workspace_id}"


class PowerBiAppUrlPattern(ConfigEnum):
    WORKSPACE_BASED = "WORKSPACE_BASED"
    REDIRECT_BASED = "REDIRECT_BASED"


# Workspace role names returned by GET /groups/{id}/users (groupUserAccessRight).
WORKSPACE_ROLES = ("Admin", "Member", "Contributor", "Viewer")


class PowerBiMetadataApiMode(ConfigEnum):
    # Admin Scanner API (POST /admin/workspaces/getInfo): needs tenant-admin
    # API access; the only source of endorsements, apps and per-item users.
    ADMIN_SCAN = "ADMIN_SCAN"
    # Workspace-scoped Power BI + Fabric APIs (semantic-model TMDL and report
    # definitions): needs the Contributor role on each workspace instead.
    WORKSPACE_APIS = "WORKSPACE_APIS"


class PowerBiDashboardSourceConfig(
    StatefulIngestionConfigBase, DatasetSourceConfigMixin, IncrementalLineageConfigMixin
):
    platform_name: HiddenFromDocs[str] = pydantic.Field(default=Constant.PLATFORM_NAME)

    environment: PowerBiEnvironment = pydantic.Field(
        default=PowerBiEnvironment.COMMERCIAL,
        description="PowerBI environment to connect to. Options: 'commercial' (default) for commercial PowerBI, 'government' for PowerBI Government Community Cloud (GCC)",
    )

    platform_urn: HiddenFromDocs[str] = pydantic.Field(
        default=builder.make_data_platform_urn(platform=Constant.PLATFORM_NAME),
    )

    # Organization Identifier
    tenant_id: str = pydantic.Field(description="PowerBI tenant identifier")
    # PowerBi workspace identifier
    workspace_id: HiddenFromDocs[Optional[str]] = pydantic.Field(
        default=None,
        description="[deprecated] Use workspace_id_pattern instead",
    )
    # PowerBi workspace identifier
    workspace_id_pattern: AllowDenyPattern = pydantic.Field(
        default=AllowDenyPattern.allow_all(),
        description="Regex patterns to filter PowerBI workspaces in ingestion by ID."
        " By default all IDs are allowed unless they are filtered by name using 'workspace_name_pattern'."
        " Note: This field works in conjunction with 'workspace_type_filter' and both must be considered when filtering workspaces.",
    )
    # PowerBi workspace name
    workspace_name_pattern: Annotated[
        AllowDenyPattern, Filters(BIContainerSubTypes.POWERBI_WORKSPACE)
    ] = pydantic.Field(
        default=AllowDenyPattern.allow_all(),
        description="Regex patterns to filter PowerBI workspaces in ingestion by name."
        " By default all names are allowed unless they are filtered by ID using 'workspace_id_pattern'."
        " Note: This field works in conjunction with 'workspace_type_filter' and both must be considered when filtering workspaces.",
    )

    # Dataset type mapping PowerBI support many type of data-sources. Here user needs to define what type of PowerBI
    # DataSource needs to be mapped to corresponding DataHub Platform DataSource. For example, PowerBI `Snowflake` is
    # mapped to DataHub `snowflake` PowerBI `PostgreSQL` is mapped to DataHub `postgres` and so on.
    dataset_type_mapping: HiddenFromDocs[
        Union[Dict[str, str], Dict[str, PlatformDetail]]
    ] = pydantic.Field(
        default_factory=default_for_dataset_type_mapping,
        description="[deprecated] Use server_to_platform_instance instead. Mapping of PowerBI datasource type to "
        "DataHub supported datasources."
        "You can configured platform instance for dataset lineage. "
        "See Quickstart Recipe for mapping",
    )
    # PowerBI datasource's server to platform instance mapping
    server_to_platform_instance: Dict[
        str, Union[OraclePlatformDetail, DataBricksPlatformDetail, PlatformDetail]
    ] = pydantic.Field(
        default={},
        description="Mapping from a PowerBI datasource server to the DataHub platform instance "
        "(and env) of its upstream tables, so lineage URNs match your other DataHub sources. "
        "The key is the server as it appears in the M-query, i.e. `host[:port]` (`:port` only for "
        "non-standard ports); for Google BigQuery it is the project name, for Databricks Unity "
        "Catalog the workspace FQDN, and for Oracle the EZ-Connect host, bare TNS alias, or "
        "descriptor SERVICE_NAME (case-insensitive). The value is a platform-detail object; Oracle "
        "servers may add `default_schema`/`default_database` and Databricks servers `metastore`.",
    )
    # ODBC DSN to platform mapping
    dsn_to_platform_name: Dict[str, str] = pydantic.Field(
        default={},
        description="A mapping of ODBC DSN to DataHub data platform name. "
        "For example with an ODBC connection string 'DSN=database' where the database type "
        "is 'PostgreSQL' you would configure the mapping as 'database: postgres'.",
    )
    # ODBC DSN to database (or database.schema) mapping
    dsn_to_database_schema: Dict[str, str] = pydantic.Field(
        default={},
        description="A mapping of ODBC DSN to database names with optional schema names "
        "(some database platforms such a MySQL use the table name pattern 'database.table', "
        "while others use the pattern 'database.schema.table'). "
        "This mapping is used both for ODBC SQL query parsing and for ODBC "
        "hierarchical navigation. If ODBC SQL queries do not reference fully "
        "qualified table names, or if the hierarchical navigation steps do not "
        "expose every level of the qualified name (e.g. a driver that reports no "
        "catalog, so navigation starts at the schema), then you should "
        "configure mappings for your DSNs to supply the missing high-order levels. "
        "For example with an ODBC connection string 'DSN=database' where the database "
        "is 'prod' you would configure the mapping as 'database: prod'. "
        "If the database is 'prod' and the schema is 'data' then mapping would be 'database: prod.data'. "
        "For Oracle, on both hierarchical navigation and ODBC SQL queries, use "
        "'database.schema': a one-part value is not used as the schema, and the "
        "database segment only appears in the URN when default_database is set for "
        "the server in server_to_platform_instance. When it does, this mapping's "
        "database (one-part value included) wins over default_database, so a one-part "
        "schema name here would become the database. Oracle ODBC SQL queries fall back "
        "to default_schema when this mapping gives no schema. For MySQL, Teradata and "
        "Hive ODBC SQL queries, the part navigation uses (the database for MySQL and "
        "Teradata, the schema or a one-part value for Hive) fills only unqualified "
        "table names. The other per-platform rules apply to hierarchical "
        "navigation only: for other ODBC SQL queries the value is passed to the SQL "
        "parser as the default database and schema unchanged.",
    )
    # Athena federated table platform override
    athena_table_platform_override: List[AthenaPlatformOverride] = pydantic.Field(
        default=[],
        description="List of platform overrides for Athena federated queries. "
        "Use this to override the platform when Athena queries data from federated sources "
        "(e.g., MySQL) via ODBC. The lineage will point to the actual source "
        "platform instead of Athena. The rewritten URN keeps the database.table name, "
        "so only targets whose source plugin emits two-part names (not three-tier "
        "platforms such as Postgres) match. "
        "This override is applied AFTER catalog stripping, so use 2-part names "
        "(database.table), not 3-part names (catalog.database.table). "
        "Overrides with a DSN specified take precedence over those without.",
    )
    bigquery_external_query_connection_to_platform: Dict[
        str, BigQueryExternalQueryPlatformDetail
    ] = pydantic.Field(
        default={},
        description="Mapping from a BigQuery ``EXTERNAL_QUERY`` connection id "
        "(``project.region.connection``, the first argument of EXTERNAL_QUERY) to the "
        "external source it federates to. BigQuery federation runs the inner SQL on an "
        "external engine such as Cloud SQL or AlloyDB (which expose MySQL/PostgreSQL); "
        "configure this so PowerBI lineage resolves to the real upstream table on that "
        "platform instead of failing. The value sets the target `platform` (required, "
        "must be one of `athena`, `bigquery`, `databricks`, `fabric-onelake`, "
        "`hive`, `mssql`, `mysql`, `odbc`, `oracle`, `postgres`, `redshift` or "
        "`snowflake`, and its "
        "PowerBI name must remain in `dataset_type_mapping` if you narrow that mapping) "
        "plus optional `platform_instance`, `env`, `default_database`, and "
        "`default_schema`. Requires `extract_lineage`, `native_query_parsing`, and "
        "`enable_advance_lineage_sql_construct`. If the outer native query cannot be "
        "parsed, lineage is skipped for the whole table (native upstreams included), "
        "not just the federated part.",
    )
    # deprecated warning
    _dataset_type_mapping = pydantic_field_deprecated(
        "dataset_type_mapping",
        message="dataset_type_mapping is deprecated, use server_to_platform_instance instead",
    )
    # Azure app client identifier
    client_id: str = pydantic.Field(description="Azure app client identifier")
    # Azure app client secret
    client_secret: TransparentSecretStr = pydantic.Field(
        description="Azure app client secret"
    )
    # timeout for meta-data scanning
    scan_timeout: int = pydantic.Field(
        default=60,
        description="Seconds to wait for a PowerBI admin scan to complete, and, with "
        "`metadata_api_mode: workspace_apis`, for each Fabric getDefinition operation.",
    )
    scan_batch_size: int = pydantic.Field(
        default=1,
        gt=0,
        le=100,
        description="batch size for sending workspace_ids to PBI, 100 is the limit",
    )
    workspace_id_as_urn_part: bool = pydantic.Field(
        default=False,
        description="It is recommended to set this to True only if you have legacy workspaces based on Office 365 groups, as those workspaces can have identical names. "
        "To maintain backward compatibility, this is set to False which uses workspace name",
    )
    # Enable/Disable extracting ownership information of Dashboard
    extract_ownership: bool = pydantic.Field(
        default=False,
        description="Whether ownership should be ingested. Admin API access is required if this setting is enabled, "
        "except with `metadata_api_mode: workspace_apis`, where owners are derived from workspace role assignments. "
        "Note that enabling this may overwrite owners that you've added inside DataHub's web application.",
    )
    # Enable/Disable extracting report information. When off,
    # PowerBiAPI.fill_regular_metadata_detail skips the report listing outright.
    extract_reports: Annotated[
        bool,
        Enables(BIAssetSubTypes.REPORT),
        Enables(BIAssetSubTypes.POWERBI_PAGINATED_REPORT),
    ] = pydantic.Field(default=True, description="Whether reports should be ingested")
    # Configure ingestion of ownership
    ownership: OwnershipMapping = pydantic.Field(
        default=OwnershipMapping(),
        description="Configure how is ownership ingested",
    )
    modified_since: Optional[str] = pydantic.Field(
        default=None,
        description="Get only recently modified workspaces based on modified_since datetime '2023-02-10T00:00:00.0000000Z', excludeInActiveWorkspaces limit to last 30 days",
    )
    # When off, PowerBiAPI.fill_regular_metadata_detail skips the dashboard
    # listing outright.
    extract_dashboards: Annotated[bool, Enables(BIAssetSubTypes.DASHBOARD)] = (
        pydantic.Field(
            default=True,
            description="Whether to ingest PBI Dashboard and Tiles as Datahub Dashboard and Chart",
        )
    )
    # Enable/Disable extracting dataset schema
    extract_dataset_schema: bool = pydantic.Field(
        default=True,
        description="Whether to ingest PBI Dataset Table columns and measures."
        " Note: this setting must be `true` for schema extraction and column lineage to be enabled.",
    )
    # Enable/Disable extracting lineage information of PowerBI Dataset
    extract_lineage: bool = pydantic.Field(
        default=True,
        description="Whether lineage should be ingested between X and Y. Admin API access is required if this setting is enabled, "
        "except with `metadata_api_mode: workspace_apis`, where lineage is read from the semantic-model definitions "
        "(TMDL partitions).",
    )
    emit_report_dataset_edges: bool = pydantic.Field(
        default=True,
        description="Whether to emit direct lineage between Power BI reports and their input tables. "
        "When false, the next ingestion run removes all direct report-to-table edges on non-paginated reports, "
        "including edges added manually or by other sources. "
        "Page lineage is unchanged. Paginated reports keep their direct edges because they have no pages.",
    )
    # Enable/Disable extracting endorsements to tags. Please notice this may overwrite
    # any existing tags defined to those entities
    extract_endorsements_to_tags: bool = pydantic.Field(
        default=False,
        description="Whether to extract endorsements to tags, note that this may overwrite existing tags. "
        "Admin API access is required if this setting is enabled.",
    )
    filter_dataset_endorsements: AllowDenyPattern = pydantic.Field(
        default=AllowDenyPattern.allow_all(),
        description="Filter and ingest datasets which are 'Certified' or 'Promoted' endorsement. If both are added, dataset which are 'Certified' or 'Promoted' will be ingested . Default setting allows all dataset to be ingested",
    )
    # Enable/Disable extracting workspace information to DataHub containers
    extract_workspaces_to_containers: bool = pydantic.Field(
        default=True, description="Extract workspaces to DataHub containers"
    )
    # Enable/Disable grouping PBI dataset tables into Datahub container (PBI Dataset)
    extract_datasets_to_containers: bool = pydantic.Field(
        default=False,
        description="PBI tables will be grouped under a Datahub Container, the container reflect a PBI Dataset",
    )
    # Enable/Disable extracting lineage information from PowerBI Native query
    native_query_parsing: bool = pydantic.Field(
        default=True,
        description="Whether PowerBI native query should be parsed to extract lineage",
    )

    # convert PowerBI dataset URN to lower-case
    convert_urns_to_lowercase: bool = pydantic.Field(
        default=False,
        description="Whether to convert the PowerBI assets urns to lowercase",
    )

    # convert lineage dataset's urns to lowercase
    convert_lineage_urns_to_lowercase: bool = pydantic.Field(
        default=True,
        description="Whether to convert the urns of ingested lineage dataset to lowercase",
    )
    # Configuration for stateful ingestion
    stateful_ingestion: Optional[StatefulStaleMetadataRemovalConfig] = pydantic.Field(
        default=None, description="PowerBI Stateful Ingestion Config."
    )
    # Retrieve PowerBI Metadata using Admin API only
    admin_apis_only: bool = pydantic.Field(
        default=False,
        description="Retrieve metadata using PowerBI Admin API only. If this is enabled, then Report Pages will not "
        "be extracted. Admin API access is required if this setting is enabled",
    )
    # Extract independent datasets
    extract_independent_datasets: bool = pydantic.Field(
        default=False,
        description="Whether to extract datasets not used in any PowerBI visualization",
    )

    platform_instance: Optional[str] = pydantic.Field(
        default=None,
        description="The instance of the platform that all assets produced by this recipe belong to",
    )

    # Enable advance sql construct
    enable_advance_lineage_sql_construct: bool = pydantic.Field(
        default=True,
        description="Whether to enable advance native sql construct for parsing like join, sub-queries. "
        "along this flag , the native_query_parsing should be enabled. "
        "By default convert_lineage_urns_to_lowercase is enabled, in-case if you have disabled it in previous "
        "ingestion execution then it may break lineage"
        "as this option generates the upstream datasets URN in lowercase.",
    )

    # Enable CLL extraction
    extract_column_level_lineage: bool = pydantic.Field(
        default=True,
        description="Whether to extract column level lineage. "
        "Works only if configs `native_query_parsing`, `enable_advance_lineage_sql_construct` & `extract_lineage` are "
        "enabled. "
        "Works for M-Query where native SQL is used for transformation.",
    )

    profile_pattern: AllowDenyPattern = pydantic.Field(
        default=AllowDenyPattern.allow_all(),
        description="Regex patterns to filter tables for profiling during ingestion. Note that only tables "
        "allowed by the `table_pattern` will be considered. Matched format is 'workspacename.datasetname.tablename'",
    )
    profiling: PowerBiProfilingConfig = PowerBiProfilingConfig()

    patch_metadata: bool = pydantic.Field(
        default=True,
        description="Patch dashboard metadata",
    )

    workspace_type_filter: List[
        Literal[
            "Workspace", "PersonalGroup", "Personal", "AdminWorkspace", "AdminInsights"
        ]
    ] = pydantic.Field(
        default=["Workspace"],
        description="Ingest the metadata of the workspace where the workspace type corresponds to the specified workspace_type_filter."
        " Note: This field works in conjunction with 'workspace_id_pattern'. Both must be matched for a workspace to be processed.",
    )

    include_workspace_name_in_dataset_urn: bool = pydantic.Field(
        default=False,
        description="It is recommended to set this to true, as it helps prevent the overwriting of datasets."
        "Read section #11560 at https://docs.datahub.com/docs/how/breaking-changes/ before enabling this option."
        "To maintain backward compatibility, this is set to False.",
    )

    extract_app: bool = pydantic.Field(
        default=False,
        description="Whether to ingest workspace app. Requires DataHub server 0.14.2+.",
    )

    app_url_pattern: PowerBiAppUrlPattern = pydantic.Field(
        default=PowerBiAppUrlPattern.WORKSPACE_BASED,
        description="URL pattern for Power BI App external links. "
        "'workspace_based' uses /groups/{workspace-id}/apps/{app-id} (default). "
        "'redirect_based' uses /Redirect?action=OpenApp&appId={app-id}.",
    )

    m_query_parse_timeout: int = pydantic.Field(
        default=70,
        description="Timeout for PowerBI M-query parsing in seconds. Table-level lineage is determined by analyzing the M-query expression. "
        "Increase this value if you encounter the 'M-Query Parsing Timeout' message in the connector report.",
    )

    metadata_api_timeout: HiddenFromDocs[int] = pydantic.Field(
        default=30,
        description="timeout in seconds for Metadata Rest Api.",
    )

    metadata_api_mode: PowerBiMetadataApiMode = pydantic.Field(
        default=PowerBiMetadataApiMode.ADMIN_SCAN,
        description="Which API family supplies semantic-model metadata (tables, columns, "
        "measures, M expressions, lineage). `admin_scan` (default) uses the Admin Scanner "
        "API and requires tenant-level admin API access. `workspace_apis` instead reads "
        "semantic-model (TMDL) and report definitions through the Fabric item APIs and "
        "needs only the Contributor role on each ingested workspace plus the tenant "
        "setting 'Service principals can use Fabric APIs'. In `workspace_apis` mode "
        "endorsements, apps, `modified_since` and per-report owners are unavailable "
        "(ownership comes from workspace roles), and the `environment` must be COMMERCIAL.",
    )
    enrich_from_item_definitions: bool = pydantic.Field(
        default=False,
        description="With `metadata_api_mode: admin_scan`, also read each semantic model's "
        "TMDL definition (and, with `extract_report_field_usage`, each report's "
        "definition) through the Fabric item APIs and overlay what the Admin Scanner "
        "API lacks onto the scanned tables: column `sourceColumn` names for column "
        "lineage, calculated-column and measure DAX references, descriptions, "
        "relationships, model properties and report field usage. The scan stays the "
        "source of truth for which tables and columns exist; tables present only in "
        "the definition are not added and are reported. A definition that cannot be "
        "fetched is an `Item Definition Not Fetched` warning, never a failure; unless "
        "the call was refused (401/403), that model's tables also emit no lineage that "
        "run, so lineage stored by an earlier enriched run is kept. Needs "
        "the Contributor role on each workspace and the tenant setting 'Service "
        "principals can use Fabric APIs', like `workspace_apis` mode; cannot be "
        "combined with `admin_apis_only` or `metadata_api_mode: workspace_apis` "
        "(which always reads the definitions). Unlocks `extract_model_relationships`, "
        "`extract_report_field_usage` (and with it `extract_report_visuals`), "
        "`extract_dax_reference_lineage`, "
        "`extract_model_properties` and `extract_composite_model_lineage` in "
        "`admin_scan` mode.",
    )
    extract_model_relationships: bool = pydantic.Field(
        default=False,
        description="Emit semantic-model relationships as foreign-key constraints on the "
        "`from` table's schema. Requires `extract_dataset_schema` and either "
        "`metadata_api_mode: workspace_apis` or `enrich_from_item_definitions`.",
    )
    extract_report_field_usage: bool = pydantic.Field(
        default=False,
        description="Read each report's definition to record which model columns and "
        "measures its visuals use, emitted as `inputFields` on the page charts together "
        "with visual counts and types. The fields a page-level filter reads join that "
        "page's `inputFields`, and the fields a report-level filter reads join every "
        "page's; set `extract_report_filters` to also record the filters themselves. "
        "When the report definition parses completely and the model is emitted, "
        "page charts and tiles pinned from the report list only the model "
        "tables their fields read as inputs, instead of every table of the model "
        "(a model excluded by `filter_dataset_endorsements` gives its charts no "
        "table inputs). A table counts as read when a field reference names it, "
        "even if that field is missing from the fetched schema; a page or tile "
        "whose references match no table keeps the whole emitted model, and a "
        "visual in that state has no table inputs. "
        "Adds one Fabric getDefinition call per report. "
        "Requires `extract_reports`, `extract_dataset_schema` and either "
        "`metadata_api_mode: workspace_apis` or `enrich_from_item_definitions`.",
    )
    extract_report_filters: bool = pydantic.Field(
        default=False,
        description="Record each report's report-level and page-level filters as a "
        "`filters` property (a JSON-encoded list of name, type, target field and "
        "condition) plus `filterCount` on the report and its page charts, and the "
        "visual-level filters on visual charts when `extract_report_visuals` is on. A filter's "
        "condition includes the literal values it compares against (for example the "
        "selected categories or thresholds), which may be business data, so this is "
        "a separate opt-in. Turning it off removes these properties from reports on "
        "the next run. Requires `extract_report_field_usage`.",
    )
    extract_dax_reference_lineage: bool = pydantic.Field(
        default=False,
        description="Derive lineage inside a semantic model from the rest of its DAX: "
        "a calculated column gets column-level edges from the columns and measures its "
        "expression reads, and a measure that references another measure gets an edge "
        "from it. A calculated table's table-level lineage from the tables its DAX "
        "reads, and a measure's edges from columns of other tables, are emitted "
        "without this flag. Edges are only emitted to tables and fields that exist in "
        "the model. "
        "A DAX reference that does not resolve is counted and reported as a "
        "`DAX Reference Not Resolved` warning; DAX is only read from TMDL definitions "
        "(`metadata_api_mode: workspace_apis` or `enrich_from_item_definitions`), "
        "and without this flag only the "
        "table-qualified references of measures and the tables read by calculated "
        "tables are checked. Enabling it makes the connector write `upstreamLineage` "
        "on tables that previously had none (for example a table whose only lineage "
        "is a measure reading another measure), replacing upstreams authored in the "
        "UI for those tables. Requires `extract_column_level_lineage` and either "
        "`metadata_api_mode: workspace_apis` or `enrich_from_item_definitions`.",
    )
    extract_model_properties: bool = pydantic.Field(
        default=False,
        description="Emit semantic-model properties read from the TMDL definition. "
        "On each schema field: `isKey` becomes `isPartOfKey`, an explicit "
        "`isNullable` becomes `nullable` (an explicit `isNullable: false` equals "
        "the aspect default), and the remaining field properties (`isHidden`, "
        "only written when true; `formatString`, `displayFolder`, `dataCategory`, "
        "`sortByColumn`, `summarizeBy` unless it is the default `none`, and "
        "`hasKpi` for measures) are serialized as a JSON object in the field's "
        "`jsonProps`. On each table's `datasetProperties.customProperties`: "
        "`storageMode` (`Import`, `DirectQuery`, `Dual`, `DirectLake`, `Push`, or `Hybrid` for mixed partition modes), "
        "`partitionCount`, `incrementalRefresh` with the `refreshPolicy.*` "
        "settings when the table has a refresh policy, `rlsRoles` (a JSON list of "
        "`{role, filter}` for the row-level-security roles that filter the table; "
        "`filter` is the role's DAX exactly as authored and may contain hard-coded "
        "user names or emails) with `rlsRoleCount`, and `parameter.<name>` for "
        "each dataset parameter, cut to 1000 characters. A parameter value is "
        "replaced by `***` when its name contains (as a substring, so over-masking "
        "is the safe direction) `secret`, `token`, `password`, `pwd`, `pass`, "
        "`credential`, `key`, `auth`, `connection`, `sas`, `signature`, `cert`, "
        "`private`, `jwt` or `bearer`, or has `pat` as a whole word (`PAT`, "
        "`GitHubPAT`, `my_pat`, but not `FilePath`). Role members are never "
        "ingested. Requires `extract_dataset_schema` and either "
        "`metadata_api_mode: workspace_apis` or `enrich_from_item_definitions`.",
    )
    extract_composite_model_lineage: bool = pydantic.Field(
        default=False,
        description="Link the remote tables of a composite model (one that uses "
        "'DirectQuery to Power BI semantic model') to the tables of the semantic "
        "model they read: table-level lineage to the source table and, with "
        "`extract_column_level_lineage`, column-level lineage for each column the "
        "remote table mirrors. The source model is matched by dataset id when the "
        "connection carries one, else by workspace and model name, and only against "
        "the semantic models ingested in this run, so its workspace must be in the "
        "workspace pattern and readable by the principal. A source that was not "
        "ingested, or a name that matches more than one ingested model, is reported "
        "(`Composite Model Source Not Ingested` / `Composite Model Source Ambiguous`) "
        "and gets no edge. Requires `extract_lineage` and either "
        "`metadata_api_mode: workspace_apis` or `enrich_from_item_definitions`.",
    )
    extract_report_visuals: bool = pydantic.Field(
        default=False,
        description="Emit each visual of a report page (except visual groups and "
        "visuals without a unique name on their page) as its own Chart entity "
        "(subtype `PowerBI Visual`) under the report, with `inputFields` for exactly "
        "the model columns and measures that visual reads, the visual's title and "
        "type, and, with `extract_report_filters`, its visual-level filters as "
        "`filters` / `filterCount` properties. "
        "Page charts are unchanged. Requires `extract_report_field_usage`, and so "
        "either `metadata_api_mode: workspace_apis` or `enrich_from_item_definitions`. Note: with `patch_metadata: true` the "
        "report's chart list is patched add-only, so a visual removed from the "
        "report (or all visuals when this flag is turned off again) stays listed on "
        "the report dashboard even though its chart is soft-deleted; run once with "
        "`patch_metadata: false` to rewrite the list.",
    )
    extract_refresh_history: bool = pydantic.Field(
        default=False,
        description="Fetch each dataset's recent refreshes and configured refresh "
        "schedule. The latest completed and the latest failed refresh are emitted as "
        "Operation aspects on the dataset's tables, and the schedule as "
        "`refreshSchedule.*` custom properties. Adds two API calls per dataset; works "
        "in both metadata API modes, but reading the refresh history needs write "
        "permission on the dataset (for example the Contributor role), and it uses the "
        "workspace API, so it cannot be combined with `admin_apis_only`.",
    )
    extract_dataflows: bool = pydantic.Field(
        default=False,
        description="Ingest Dataflow Gen2 items: each dataflow becomes a container in its "
        "workspace and each of its load-enabled queries a dataset with subtype `Dataflow Entity`, "
        "with upstream lineage parsed from the query's M expression and downstream "
        "lineage to the semantic-model tables that read it through "
        "`PowerPlatform.Dataflows` / `PowerBI.Dataflows`. Dataflow datasets are named "
        "`dataflows.<dataflow id>.<query name>`: keyed by id like dashboards and charts, "
        "so they cannot collide with a semantic model of the same name, and "
        "deliberately unaffected by `include_workspace_name_in_dataset_urn`. Adds one "
        "Fabric getDefinition call per dataflow. Requires `metadata_api_mode: workspace_apis`.",
    )

    @classmethod
    def probe_provider_class(cls) -> type:
        # Late import: powerbi_probe imports this module, so a top-level import
        # would be circular.
        from datahub.ingestion.source.powerbi.powerbi_probe import (
            PowerBiMetadataProbe,
        )

        return PowerBiMetadataProbe

    @classmethod
    def probe_unfiltered_kinds(cls) -> Set[str]:
        """Reports and dashboards are ingested whole for every workspace the
        recipe keeps; no pattern applies below a workspace (powerbi.py filters
        only in get_allowed_workspaces)."""
        return {
            str(BIAssetSubTypes.REPORT),
            str(BIAssetSubTypes.POWERBI_PAGINATED_REPORT),
            str(BIAssetSubTypes.DASHBOARD),
        }

    def probe_ancestor_kinds(self, kind: str) -> Optional[Sequence[str]]:
        """Reports and dashboards are fetched only for allowed workspaces
        (get_workunits_internal iterates get_allowed_workspaces). A parent
        judged this way is judged by name only, since --parent carries no id
        or type; the override below warns about the other two halves."""
        return ancestors_in(
            (str(BIContainerSubTypes.POWERBI_WORKSPACE),),
            kind,
            self.probe_unfiltered_kinds(),
        )

    def probe_verdict_override(self, ctx: VerdictContext) -> Optional[Verdict]:
        return probe_workspace_verdict(
            self,
            ctx,
            workspace_kind=str(BIContainerSubTypes.POWERBI_WORKSPACE),
            child_kinds=self.probe_unfiltered_kinds(),
        )

    @model_validator(mode="after")
    def validate_workspace_apis_mode(self) -> "PowerBiDashboardSourceConfig":
        if self.metadata_api_mode != PowerBiMetadataApiMode.WORKSPACE_APIS:
            return self
        if self.admin_apis_only:
            raise ValueError(
                "metadata_api_mode: workspace_apis cannot be combined with "
                "admin_apis_only: true; the two modes use disjoint API families."
            )
        admin_only_features = [
            name
            for name, enabled in (
                ("modified_since", self.modified_since is not None),
                ("extract_app", self.extract_app),
                ("extract_endorsements_to_tags", self.extract_endorsements_to_tags),
                (
                    "filter_dataset_endorsements",
                    not self.filter_dataset_endorsements.is_allow_all(),
                ),
            )
            if enabled
        ]
        if admin_only_features:
            raise ValueError(
                f"{admin_only_features} require the Admin Scanner API and are not "
                "available with metadata_api_mode: workspace_apis."
            )
        if self.environment == PowerBiEnvironment.GOVERNMENT:
            raise ValueError(
                "metadata_api_mode: workspace_apis is only supported for the "
                "COMMERCIAL environment; the Fabric API has no verified GCC endpoint."
            )
        owner_criteria = self.ownership.owner_criteria
        if (
            self.extract_ownership
            and owner_criteria
            and not set(owner_criteria) & set(WORKSPACE_ROLES)
        ):
            # Owners come from workspace roles in this mode, so criteria that
            # name only item-level access rights would silently match nobody.
            raise ValueError(
                f"With metadata_api_mode: workspace_apis, ownership.owner_criteria "
                f"is matched against workspace roles and must include at least one "
                f"of {list(WORKSPACE_ROLES)}; got {owner_criteria}."
            )
        return self

    @model_validator(mode="after")
    def validate_refresh_history_needs_workspace_api(
        self,
    ) -> "PowerBiDashboardSourceConfig":
        # /groups/{id}/datasets/{id}/refreshes has no admin-API variant.
        if self.extract_refresh_history and self.admin_apis_only:
            raise ValueError(
                "extract_refresh_history requires the workspace API and cannot be "
                "combined with admin_apis_only: true."
            )
        return self

    @property
    def item_definitions_available(self) -> bool:
        """Whether the run reads Fabric item definitions (TMDL / PBIR): always
        in workspace_apis mode, and in admin_scan mode when opted in."""
        return (
            self.metadata_api_mode == PowerBiMetadataApiMode.WORKSPACE_APIS
            or self.enrich_from_item_definitions
        )

    @model_validator(mode="after")
    def validate_enrich_from_item_definitions(self) -> "PowerBiDashboardSourceConfig":
        if not self.enrich_from_item_definitions:
            return self
        if self.metadata_api_mode == PowerBiMetadataApiMode.WORKSPACE_APIS:
            raise ValueError(
                "enrich_from_item_definitions only applies to metadata_api_mode: "
                "admin_scan; metadata_api_mode: workspace_apis always reads the "
                "item definitions."
            )
        if self.admin_apis_only:
            raise ValueError(
                "enrich_from_item_definitions reads item definitions through the "
                "Fabric API, which needs workspace membership, and cannot be "
                "combined with admin_apis_only: true."
            )
        if self.environment == PowerBiEnvironment.GOVERNMENT:
            raise ValueError(
                "enrich_from_item_definitions is only supported for the COMMERCIAL "
                "environment; the Fabric API has no verified GCC endpoint."
            )
        return self

    @model_validator(mode="after")
    def validate_report_filters_flag(self) -> "PowerBiDashboardSourceConfig":
        if self.extract_report_filters and not self.extract_report_field_usage:
            raise ValueError(
                "extract_report_filters requires extract_report_field_usage: true."
            )
        return self

    @model_validator(mode="after")
    def validate_definition_enrichment_flags(self) -> "PowerBiDashboardSourceConfig":
        # These flags are derived from TMDL / report definitions, which are only
        # read in workspace_apis mode or with enrich_from_item_definitions, and
        # attach to schema fields.
        for flag, extra_requirements in (
            ("extract_model_relationships", ("extract_dataset_schema",)),
            (
                "extract_report_field_usage",
                ("extract_dataset_schema", "extract_reports"),
            ),
            ("extract_report_visuals", ("extract_report_field_usage",)),
            ("extract_dax_reference_lineage", ("extract_column_level_lineage",)),
            ("extract_model_properties", ("extract_dataset_schema",)),
            ("extract_composite_model_lineage", ("extract_lineage",)),
        ):
            if not getattr(self, flag):
                continue
            if not self.item_definitions_available:
                raise ValueError(
                    f"{flag} requires metadata_api_mode: workspace_apis or "
                    "enrich_from_item_definitions: true."
                )
            missing = [name for name in extra_requirements if not getattr(self, name)]
            if missing:
                raise ValueError(f"{flag} requires these flags enabled: {missing}")
        # Dataflow Gen2 items are listed and fetched in Phase 1 of
        # workspace_apis mode only; enrich_from_item_definitions overlays the
        # scanned semantic models and never lists dataflows.
        if (
            self.extract_dataflows
            and self.metadata_api_mode != PowerBiMetadataApiMode.WORKSPACE_APIS
        ):
            raise ValueError(
                "extract_dataflows requires metadata_api_mode: workspace_apis."
            )
        return self

    @model_validator(mode="after")
    def validate_extract_column_level_lineage(self) -> "PowerBiDashboardSourceConfig":
        flags = [
            "native_query_parsing",
            "enable_advance_lineage_sql_construct",
            "extract_lineage",
            "extract_dataset_schema",
        ]

        if self.extract_column_level_lineage is False:
            # Flag is not set. skip validation
            return self

        logger.debug(f"Validating additional flags: {flags}")

        is_flag_enabled: bool = True
        for flag in flags:
            if not getattr(self, flag, True):
                is_flag_enabled = False

        if not is_flag_enabled:
            raise ValueError(f"Enable all these flags in recipe: {flags} ")

        return self

    @model_validator(mode="after")
    def validate_external_query_requires_advanced_sql(
        self,
    ) -> "PowerBiDashboardSourceConfig":
        # Federation resolution only runs while extracting lineage inside
        # parse_custom_sql, which requires all of these flags. Fail fast so a configured
        # mapping cannot silently no-op.
        if not self.bigquery_external_query_connection_to_platform:
            return self
        missing = [
            flag
            for flag in (
                "extract_lineage",
                "native_query_parsing",
                "enable_advance_lineage_sql_construct",
            )
            if not getattr(self, flag)
        ]
        if missing:
            raise ValueError(
                "bigquery_external_query_connection_to_platform requires these "
                f"flags enabled: {missing}"
            )
        return self

    @field_validator("server_to_platform_instance", mode="after")
    @classmethod
    def _reject_case_insensitive_duplicate_server_keys(cls, value: Dict) -> Dict:
        # Oracle TNS lookup is case-insensitive in the source system, and the
        # resolver falls back to a case-insensitive key match. If a recipe
        # contained both ``EDWPSFN`` and ``edwpsfn``, that fallback would pick
        # one silently by dict insertion order — a wrong-platform-instance
        # outcome. Reject the ambiguity at config-load time.
        # The resolver's fallback also drops surrounding braces (ODBC DSN keys),
        # so "{My DSN}" and "my dsn" collide the same way.
        seen: Dict[str, str] = {}
        for key in value:
            folded = normalize_dsn_key(key)
            if folded in seen:
                raise ValueError(
                    "server_to_platform_instance has case-insensitive duplicate keys: "
                    f"{seen[folded]!r} and {key!r}. Recipe keys must differ in more "
                    "than case or surrounding braces (the resolver falls back to a "
                    "case-insensitive match for Oracle TNS aliases and ODBC DSNs)."
                )
            seen[folded] = key
        return value

    @field_validator("dataset_type_mapping", mode="after")
    @classmethod
    def map_data_platform(cls, value):
        # For backward compatibility convert input PostgreSql to PostgreSQL
        # PostgreSQL is name of the data-platform in M-Query
        if "PostgreSql" in value:
            platform_name = value["PostgreSql"]
            del value["PostgreSql"]
            value["PostgreSQL"] = platform_name

        return value

    @model_validator(mode="after")
    def workspace_id_backward_compatibility(self) -> "PowerBiDashboardSourceConfig":
        if self.workspace_id_pattern.is_allow_all() and self.workspace_id:
            logger.warning(
                "workspace_id_pattern is not set but workspace_id is set, setting workspace_id as "
                "workspace_id_pattern. workspace_id will be deprecated, please use workspace_id_pattern instead."
            )
            self.workspace_id_pattern = AllowDenyPattern(
                allow=[f"^{self.workspace_id}$"]
            )
        elif not self.workspace_id_pattern.is_allow_all() and self.workspace_id:
            logger.warning(
                "workspace_id will be ignored in favour of workspace_id_pattern. workspace_id will be deprecated, "
                "please use workspace_id_pattern only."
            )
            self.workspace_id = None
        return self

    @model_validator(mode="before")
    @classmethod
    def raise_error_for_dataset_type_mapping(cls, values: Dict) -> Dict:
        if (
            values.get("dataset_type_mapping") is not None
            and values.get("server_to_platform_instance") is not None
        ):
            raise ValueError(
                "dataset_type_mapping is deprecated. Use server_to_platform_instance only."
            )

        return values

    @model_validator(mode="after")
    def validate_extract_dataset_schema(self) -> "PowerBiDashboardSourceConfig":
        if self.extract_dataset_schema is False:
            add_global_warning(
                "Please use `extract_dataset_schema: true`, otherwise dataset schema extraction will be skipped."
            )
        return self

    @model_validator(mode="after")
    def validate_dsn_to_database_schema(self) -> "PowerBiDashboardSourceConfig":
        if self.dsn_to_database_schema is not None:
            dsn_mapping = self.dsn_to_database_schema
            if not isinstance(dsn_mapping, dict):
                raise ValueError("dsn_to_database_schema must contain key-value pairs")

            for _key, value in dsn_mapping.items():
                if not isinstance(value, str):
                    raise ValueError(
                        "dsn_to_database_schema mapping values must be strings"
                    )
                parts = value.split(".")
                if len(parts) != 1 and len(parts) != 2:
                    raise ValueError(
                        f"dsn_to_database_schema invalid mapping value: {value!r} — "
                        "expected 'database' or 'database.schema'"
                    )
                # Reject blank segments (e.g. "project.", ".dataset", "."); an empty
                # segment would otherwise backfill an empty database/schema level and
                # produce malformed qualified names like "project..table".
                if any(not part.strip() for part in parts):
                    raise ValueError(
                        f"dsn_to_database_schema invalid mapping value: {value!r} — "
                        "segments must not be blank or whitespace-only"
                    )
                # Normalise so downstream lookups need not re-strip; also collapses
                # e.g. "prod . data" to "prod.data".
                dsn_mapping[_key] = ".".join(part.strip() for part in parts)

        return self

    # Defined after validate_dsn_to_database_schema so shape errors win and the
    # values compared here are already normalised.
    @model_validator(mode="after")
    def _reject_case_insensitive_duplicate_dsn_keys(
        self,
    ) -> "PowerBiDashboardSourceConfig":
        # Windows ODBC DSNs are case-insensitive, so DSN lookups fall back to a
        # case- and brace-insensitive key match. Keys differing only in case or
        # braces are allowed when they map to the same value (recipes written
        # before that fallback had to list every spelling), but conflicting values
        # would be picked by dict order. Values are compared the way they are consumed: platform names by
        # exactly what normalize_platform_name resolves them to (e.g. "Amazon
        # Redshift" and "AmazonRedshift" are both redshift; unrecognised names all
        # resolve to None and are skipped identically), database/schema values
        # ignoring case when lineage URNs are lowercased.
        def platform(mapped: str) -> Optional[str]:
            return normalize_platform_name(mapped)[0]

        def database_schema(mapped: str) -> str:
            return mapped.lower() if self.convert_lineage_urns_to_lowercase else mapped

        checks: List[Tuple[str, Dict[str, str], Callable[[str], Optional[str]]]] = [
            ("dsn_to_platform_name", self.dsn_to_platform_name, platform),
            ("dsn_to_database_schema", self.dsn_to_database_schema, database_schema),
        ]
        for field_name, mapping, comparable in checks:
            seen: Dict[str, str] = {}
            for key, mapped in mapping.items():
                folded = normalize_dsn_key(key)
                if folded in seen and comparable(mapping[seen[folded]]) != comparable(
                    mapped
                ):
                    raise ValueError(
                        f"{field_name} maps keys that name the same DSN to "
                        f"different values: {seen[folded]!r} and {key!r}. DSN names "
                        "are case-insensitive and may be written with or without "
                        "braces, so give each DSN a single value."
                    )
                seen.setdefault(folded, key)
        return self

    def get_from_dataset_type_mapping(
        self, platform_name: str
    ) -> Optional[Union[str, PlatformDetail]]:
        """
        Get a value from dataset_type_mapping using normalized lookup.

        Handles naming mismatches by normalizing platform names (removing spaces).
        For example, "Amazon Redshift" (from ODBC) will match "AmazonRedshift" (in enum).

        Args:
            platform_name: The PowerBI platform name to look up

        Returns:
            The value from dataset_type_mapping if found, None otherwise
        """
        # Try exact match first
        if platform_name in self.dataset_type_mapping:
            return self.dataset_type_mapping[platform_name]

        # Try normalized version (removes spaces)
        # This handles cases like "Amazon Redshift" -> "AmazonRedshift"
        normalized_name = platform_name.replace(" ", "")
        if normalized_name != platform_name:
            return self.dataset_type_mapping.get(normalized_name)

        return None

    def is_platform_in_dataset_type_mapping(self, platform_name: str) -> bool:
        """
        Check if a platform name exists in dataset_type_mapping using normalized lookup.

        Args:
            platform_name: The PowerBI platform name to check

        Returns:
            True if the platform (or its normalized version) exists in the mapping
        """
        return self.get_from_dataset_type_mapping(platform_name) is not None

    def get_upstream_from_dataset_type_mapping(
        self, platform_pair: DataPlatformPair
    ) -> Optional[Union[str, PlatformDetail]]:
        platform_name = platform_pair.powerbi_data_platform_name
        value = self.get_from_dataset_type_mapping(platform_name)
        if value is not None:
            return value
        is_known_platform = (
            platform_name in POWERBI_TYPE_TO_DATA_PLATFORM_PAIR
            or platform_name.replace(" ", "") in POWERBI_TYPE_TO_DATA_PLATFORM_PAIR
        )
        if is_known_platform:
            return None
        # ODBC upstreams carry the driver's platform name (e.g. "SQL Server",
        # "IBM DB2", "Teradata"), which is not a dataset_type_mapping key. A
        # platform with a SupportedDataPlatform member follows that member's key
        # ("Sql" for SQL Server); one without has no default key, so if
        # OdbcLineage models its URN shape it follows the Odbc entry, for both the
        # lineage filter and the platform instance. Any other platform is emitted
        # only when the recipe maps its PowerBI name explicitly (caught above).
        native_keys = DATAHUB_PLATFORM_TO_POWERBI_TYPES.get(
            platform_pair.datahub_data_platform_name
        )
        if native_keys:
            for key in native_keys:
                value = self.get_from_dataset_type_mapping(key)
                if value is not None:
                    return value
            return None
        if platform_pair.datahub_data_platform_name not in ODBC_ONLY_MODELED_PLATFORMS:
            return None
        return self.get_from_dataset_type_mapping(
            SupportedDataPlatform.ODBC.value.powerbi_data_platform_name
        )

    def is_upstream_platform_in_dataset_type_mapping(
        self, platform_pair: DataPlatformPair
    ) -> bool:
        return self.get_upstream_from_dataset_type_mapping(platform_pair) is not None

    @model_validator(mode="after")
    def validate_athena_table_platform_override(
        self,
    ) -> "PowerBiDashboardSourceConfig":
        if not self.athena_table_platform_override:
            return self

        # Build set of known DataHub platform names for validation
        known_platforms = {
            item.value.datahub_data_platform_name for item in SupportedDataPlatform
        }

        for override in self.athena_table_platform_override:
            if override.platform not in known_platforms:
                raise ValueError(
                    f"athena_table_platform_override: platform '{override.platform}' "
                    f"for {override.database}.{override.table} is not a recognized DataHub platform. "
                    f"Known platforms: {sorted(known_platforms)}."
                )

        # Matching ignores case, so entries for the same dsn/database/table
        # (including ones that differ only in case) must not point at different
        # targets, or the first one listed would win silently.
        seen: Dict[
            Tuple[Optional[str], str, str], Tuple[str, Optional[str], Optional[str]]
        ] = {}
        for override in self.athena_table_platform_override:
            key = (
                normalize_dsn_key(override.dsn) if override.dsn is not None else None,
                override.database.casefold(),
                override.table.casefold(),
            )
            target = (override.platform, override.platform_instance, override.env)
            if key in seen and seen[key] != target:
                raise ValueError(
                    "athena_table_platform_override: entries for "
                    f"{override.database}.{override.table} (dsn={override.dsn}) "
                    "map to different targets. Matching ignores case, so keep "
                    "one entry per table."
                )
            seen.setdefault(key, target)

        return self
