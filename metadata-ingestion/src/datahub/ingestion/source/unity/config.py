import logging
import os
import pathlib
from datetime import datetime, timedelta, timezone
from typing import Annotated, Callable, Dict, List, Optional, Sequence, Union

import pydantic
from pydantic import Field, field_validator, model_validator
from typing_extensions import Literal

from datahub.configuration.common import (
    AllowDenyPattern,
    ConfigEnum,
    ConfigModel,
    Enables,
    Filters,
    HiddenFromDocs,
)
from datahub.configuration.source_common import (
    DatasetSourceConfigMixin,
    LowerCaseDatasetUrnConfigMixin,
    validate_env,
)
from datahub.configuration.validate_field_removal import pydantic_removed_field
from datahub.configuration.validate_field_rename import pydantic_renamed_field
from datahub.ingestion.agent.verdicts import (
    ClassifyContext,
    Verdict,
    VerdictContext,
    ancestors_in,
)
from datahub.ingestion.api.incremental_ownership_helper import (
    IncrementalOwnershipConfigMixin,
)
from datahub.ingestion.api.incremental_properties_helper import (
    IncrementalPropertiesConfigMixin,
)
from datahub.ingestion.source.common.subtypes import (
    DatasetContainerSubTypes,
    DatasetSubTypes,
)
from datahub.ingestion.source.profiling.config import ProfilingConfig
from datahub.ingestion.source.sql.sql_config import (
    SQLCommonConfig,
    sql_structural_verdict,
)
from datahub.ingestion.source.state.stale_entity_removal_handler import (
    StatefulStaleMetadataRemovalConfig,
)
from datahub.ingestion.source.state.stateful_ingestion_base import (
    StatefulIngestionConfigBase,
    StatefulProfilingConfigMixin,
)
from datahub.ingestion.source.unity.connection import UnityCatalogConnectionConfig
from datahub.ingestion.source.unity.proxy_types import (
    escape_unity_name,
    qualified_table_name,
)
from datahub.ingestion.source.usage.usage_common import BaseUsageConfig
from datahub.ingestion.source_config.operation_config import (
    OperationConfig,
    is_profiling_enabled,
)
from datahub.utilities.global_warning_util import add_global_warning

logger = logging.getLogger(__name__)

# Configuration default constants
INCLUDE_TAGS_DEFAULT = True
INCLUDE_HIVE_METASTORE_DEFAULT = True

# Each catalog's information_schema holds Databricks metadata views, never
# user data. The deny is anchored so a schema such as information_schema_archive
# is still ingested.
INFORMATION_SCHEMA = "information_schema"
INFORMATION_SCHEMA_DENY = rf".*\.{INFORMATION_SCHEMA}$"

# The kinds process_tables judges in one loop, by table_like_rejected_by.
_TABLE_LIKE_KINDS = (
    DatasetSubTypes.TABLE,
    DatasetSubTypes.VIEW,
    DatasetSubTypes.METRIC_VIEW,
)


class LineageDataSource(ConfigEnum):
    AUTO = "AUTO"
    SYSTEM_TABLES = "SYSTEM_TABLES"
    API = "API"


class UsageDataSource(ConfigEnum):
    AUTO = "AUTO"
    SYSTEM_TABLES = "SYSTEM_TABLES"
    API = "API"


class UnityCatalogProfilerConfig(ConfigModel):
    method: str = Field(
        description=(
            "Profiling method to use."
            " Options supported are `analyze` and `sqlalchemy`."
            " `analyze` calls ANALYZE TABLE on profiled tables. Only works for delta tables."
            " `sqlalchemy` uses the custom SQLAlchemy-based profiler."
        ),
    )

    # TODO: Support cluster compute as well, for profiling
    warehouse_id: Optional[str] = Field(
        default=None, description="SQL Warehouse id, for running profiling queries."
    )

    pattern: AllowDenyPattern = Field(
        default=AllowDenyPattern.allow_all(),
        description=(
            "Regex patterns to filter tables for profiling during ingestion. "
            "Specify regex to match the `catalog.schema.table` format. "
            "Note that only tables allowed by the `table_pattern` will be considered."
        ),
    )


class DeltaLakeDetails(ConfigModel):
    platform_instance_name: Optional[str] = Field(
        default=None, description="Delta-lake platform instance name"
    )
    env: str = Field(default="PROD", description="Delta-lake environment")


class UnityCatalogAnalyzeProfilerConfig(UnityCatalogProfilerConfig):
    method: Literal["analyze"] = "analyze"

    # TODO: Reduce duplicate code with DataLakeProfilerConfig, ProfilingConfig, SQLAlchemyConfig
    enabled: bool = Field(
        default=False, description="Whether profiling should be done."
    )
    operation_config: OperationConfig = Field(
        default_factory=OperationConfig,
        description="Experimental feature. To specify operation configs.",
    )

    profile_table_level_only: bool = Field(
        default=False,
        description="Whether to perform profiling at table-level only or include column-level profiling as well.",
    )

    call_analyze: bool = Field(
        default=True,
        description=(
            "Whether to call ANALYZE TABLE as part of profile ingestion."
            "If false, will ingest the results of the most recent ANALYZE TABLE call, if any."
        ),
    )

    max_wait_secs: int = Field(
        default=int(timedelta(hours=1).total_seconds()),
        description="Maximum time to wait for an ANALYZE TABLE query to complete.",
    )

    max_workers: int = Field(
        default=5 * (os.cpu_count() or 4),
        description="Number of worker threads to use for profiling. Set to 1 to disable.",
    )

    @property
    def include_columns(self):
        return not self.profile_table_level_only


# TODO: should this max_wait_secs had been implemented as a global profiler feature instead of keeping it specific to Unity Catalog?
class UnityCatalogSQLAlchemyProfilerConfig(UnityCatalogProfilerConfig, ProfilingConfig):
    method: Literal["sqlalchemy"] = "sqlalchemy"

    max_wait_secs: Optional[int] = Field(
        default=None,
        description="Maximum time to wait for a table to be profiled.",
    )

    # Unity Catalog still uses `method` as a real discriminator (analyze vs
    # sqlalchemy), so cancel the `_method_removed` validator inherited from
    # ProfilingConfig (see profiling/config.py) — otherwise it would warn
    # and strip `method` on every Unity profiling config. The attribute name must
    # match the inherited validator's for the override to take effect.
    @model_validator(mode="before")
    @classmethod
    def _method_removed(cls, values: object) -> object:
        return values


class FederationConnectionDetail(ConfigModel):
    platform: Optional[str] = pydantic.Field(
        default=None,
        description="Override the DataHub platform auto-detected from the Unity Catalog "
        "connection type (e.g. 'mssql', 'postgres').",
    )
    platform_instance: Optional[str] = pydantic.Field(
        default=None,
        description="platform_instance the external source was ingested under. Must match "
        "for the lineage link to resolve.",
    )
    env: Optional[str] = pydantic.Field(
        default=None,
        description="env of the external dataset (defaults to the source env).",
    )
    database: Optional[str] = pydantic.Field(
        default=None,
        description="Override the remote database name (falls back to the foreign catalog's "
        "connection options).",
    )
    convert_urns_to_lowercase: bool = pydantic.Field(
        default=True,
        description="Lower-case the external URN's name. Enabled by default because "
        "DataHub SQL connectors lower-case identifiers; set to false for a connection "
        "whose external source was ingested case-sensitively so the URN still matches.",
    )

    @field_validator("env", mode="after")
    @classmethod
    def env_must_be_one_of(cls, v: Optional[str]) -> Optional[str]:
        return validate_env(v) if v is not None else v


class UnityCatalogDataQualityConfig(ConfigModel):
    enabled: bool = Field(
        default=False,
        description="Publish Databricks anomaly-detection results "
        "(system.data_quality_monitoring.table_results) as DataHub assertions: one "
        "assertion per table per check (commit freshness, daily row count, total row "
        "count), with a run event per scan carrying Databricks' own verdict. Requires "
        "warehouse_id, since the system table is read over SQL. Disabled by default.",
    )
    max_window_days: int = Field(
        default=7,
        ge=1,
        description="Only publish anomaly-detection scans whose event_time is within "
        "this many days before the ingestion end_time, so each run reports the most "
        "recent scans rather than replaying all history. Defaults to 7 so a daily "
        "monitor that last scanned a day or two ago still surfaces its latest results. "
        "The window is counted back from end_time and ignores start_time, so pinning "
        "end_time (for example to backfill lineage or usage) moves this window too.",
    )


class UnityCatalogPipelineExpectationsConfig(ConfigModel):
    enabled: bool = Field(
        default=False,
        description="Publish pipeline expectation results from Lakeflow pipelines "
        "(also called Spark Declarative Pipelines, formerly Delta Live Tables) as "
        "DataHub dataset assertions. Reads the pipeline event log over the REST API, "
        "so no SQL warehouse is required. An update is published once it has both "
        "started and finished between start_time and end_time; continuous pipelines "
        "are not supported. Disabled by default.",
    )
    pipeline_pattern: AllowDenyPattern = Field(
        default=AllowDenyPattern.allow_all(),
        description="Which pipelines to publish expectation assertions for, matched "
        "on the pipeline name (not its id).",
    )


class UnityCatalogSourceConfig(
    UnityCatalogConnectionConfig,
    SQLCommonConfig,
    StatefulIngestionConfigBase,
    BaseUsageConfig,
    DatasetSourceConfigMixin,
    StatefulProfilingConfigMixin,
    LowerCaseDatasetUrnConfigMixin,
    IncrementalOwnershipConfigMixin,
    IncrementalPropertiesConfigMixin,
):
    include_metastore: bool = pydantic.Field(
        default=False,
        description=(
            "Whether to ingest the workspace's metastore as a container and include it in all urns."
            " Changing this will affect the urns of all entities in the workspace."
            " This config is deprecated and will be removed in the future,"
            " so it is recommended to not set this to `True` for new ingestions."
            " If you have an existing unity catalog ingestion, you'll want to avoid duplicates by soft deleting existing data."
            " If stateful ingestion is enabled, running with `include_metastore: false` should be sufficient."
            " Otherwise, we recommend deleting via the cli: `datahub delete --platform databricks` and re-ingesting with `include_metastore: false`."
        ),
    )

    ingest_data_platform_instance_aspect: Optional[bool] = pydantic.Field(
        default=False,
        description=(
            "Option to enable/disable ingestion of the data platform instance aspect."
            " The default data platform instance id for a dataset is workspace_name"
        ),
    )

    _only_ingest_assigned_metastore_removed = pydantic_removed_field(
        "only_ingest_assigned_metastore", month="June", year=2023
    )

    _metastore_id_pattern_removed = pydantic_removed_field(
        "metastore_id_pattern", month="June", year=2023
    )

    catalogs: Optional[List[str]] = pydantic.Field(
        default=None,
        description=(
            "Fixed list of catalogs to ingest."
            " If not specified, catalogs will be ingested based on `catalog_pattern`."
        ),
    )

    catalog_pattern: Annotated[
        AllowDenyPattern, Filters(DatasetContainerSubTypes.CATALOG)
    ] = Field(
        default=AllowDenyPattern.allow_all(),
        description="Regex patterns for catalogs to filter in ingestion. Specify regex to match the full `metastore.catalog` name.",
    )

    # Annotated, not a bare redeclaration: pydantic v2 replaces the annotation
    # wholesale, so restating an inherited field silently drops the Filters(...)
    # the parent attached. Nothing failed when it did -- the `<kind>_pattern`
    # name convention covered for it -- which is how BigQuery came to resolve
    # to a deprecated alias and report wrong verdicts.
    schema_pattern: Annotated[
        AllowDenyPattern, Filters(DatasetContainerSubTypes.SCHEMA)
    ] = Field(
        default=AllowDenyPattern.allow_all(),
        # pydantic v2 skips validators on defaults, and the information_schema deny lives in one.
        validate_default=True,
        description="Regex patterns for schemas to filter in ingestion. Specify regex to the full `metastore.catalog.schema` name. e.g. to match all tables in schema analytics, use the regex `^mymetastore\\.mycatalog\\.analytics$`. Every catalog's `information_schema` is always denied, whether or not this is set.",
    )

    # also_filters: process_tables checks table_pattern first whatever the
    # kind, so a view or metric view can be decided by it. `view_pattern` and
    # `metric_view_pattern` stay the fields a caller edits for those kinds;
    # this only tells the probe which patterns a verdict may have consulted.
    table_pattern: Annotated[
        AllowDenyPattern,
        Filters(
            DatasetSubTypes.TABLE,
            also_filters=[DatasetSubTypes.VIEW, DatasetSubTypes.METRIC_VIEW],
        ),
    ] = Field(
        default=AllowDenyPattern.allow_all(),
        description="Regex patterns for tables to filter in ingestion. Specify regex to match the entire table name in `catalog.schema.table` format. e.g. to match all tables starting with customer in Customer catalog and public schema, use the regex `Customer\\.public\\.customer.*`.",
    )

    notebook_pattern: Annotated[AllowDenyPattern, Filters(DatasetSubTypes.NOTEBOOK)] = (
        Field(
            default=AllowDenyPattern.allow_all(),
            description=(
                "Regex patterns for notebooks to filter in ingestion, based on notebook *path*."
                " Specify regex to match the entire notebook path in `/<dir>/.../<name>` format."
                " e.g. to match all notebooks in the root Shared directory, use the regex `/Shared/.*`."
            ),
        )
    )

    volume_pattern: Annotated[
        AllowDenyPattern, Filters(DatasetContainerSubTypes.DATABRICKS_VOLUME)
    ] = Field(
        default=AllowDenyPattern.allow_all(),
        description="Regex patterns for volumes to filter in ingestion. Specify regex to match the entire volume name in `catalog.schema.volume` format. e.g. to match all volumes starting with landing in the Customer catalog and public schema, use the regex `Customer\\.public\\.landing.*`.",
    )

    # view_pattern and include_views are inherited from SQLCommonConfig and applied
    # in process_tables; not redeclared here to avoid drift from the base defaults.

    metric_view_pattern: Annotated[
        AllowDenyPattern, Filters(DatasetSubTypes.METRIC_VIEW)
    ] = Field(
        default=AllowDenyPattern.allow_all(),
        description=(
            "Regex patterns for Unity Catalog Metric Views to filter in ingestion."
            " Specify regex to match the full `catalog.schema.metric_view_name`."
            " Only applies when `include_metric_views` is True."
        ),
    )

    include_genie_spaces: bool = Field(
        default=False,
        description="Ingest Genie spaces as external AI agents, including text instructions and declared dataset lineage. Requires CAN EDIT permission on each space. Requires a DataHub server with the aiAgent entity (v1.7.0 or later).",
    )

    genie_space_pattern: AllowDenyPattern = Field(
        default=AllowDenyPattern.allow_all(),
        description="Regex patterns for Genie agent IDs. Only applies when include_genie_spaces is enabled.",
    )

    include_metric_views: bool = pydantic.Field(
        default=False,
        description=(
            "Enable enriched ingestion of Unity Catalog Metric Views: YAML body as"
            " ViewProperties, upstream and column-level lineage from `source` / `joins`"
            " / `dimensions.expr` / `measures.expr`, `Dimension` / `Measure` tags on"
            " matching columns, `materialization` → `ViewProperties.materialized`, and"
            " `filter` as a custom property. Metric views are always assigned the"
            " 'Metric View' subtype regardless of this flag (they are never plain"
            " Tables); this flag only controls the additional enrichment above."
            " Requires a `databricks-sdk` recent enough to expose"
            " `TableType.METRIC_VIEW`."
        ),
    )

    emit_semantic_model_entities: Optional[bool] = Field(
        default=None,
        description=(
            "Tri-state control for emitting metric views as semanticModel entities"
            " (one logical dataset per `source` / `joins` entry, and a metric entity"
            " per measure) instead of datasets subtyped `Metric View`. Only applies"
            " when `include_metric_views` is true. "
            "`None` (default): follow the server - on DataHub Cloud >= 2.1.0 it is"
            " enabled unless the Metrics feature is explicitly disabled; OSS/self-hosted,"
            " older Cloud, and connectionless runs (e.g. file sink) stay off. It also"
            " falls back to datasets if the server version cannot be parsed or the"
            " Metrics probe cannot be read. "
            "`true`: request emission - on Cloud it is honored unless the server is"
            " below 2.1.0 or Metrics is disabled (else warns and falls back to"
            " datasets); on OSS it enables emission (the operator must run a server"
            " that registers these entities). "
            "`false`: always emit metric views as datasets. "
            "In semantic-model mode, usage statistics and profiling are not collected"
            " for metric views, and previously ingested `Metric View` datasets are"
            " removed by stateful ingestion. A metric view whose YAML cannot be read is"
            " still emitted as a dataset."
        ),
    )

    domain: Dict[str, AllowDenyPattern] = Field(
        default=dict(),
        description='Attach domains to catalogs, schemas or tables during ingestion using regex patterns. Domain key can be a guid like *urn:li:domain:ec428203-ce86-4db3-985d-5a8ee6df32ba* or a string like "Marketing".) If you provide strings, then datahub will attempt to resolve this name to a guid, and will error out if this fails. There can be multiple domain keys specified.',
    )

    include_table_lineage: bool = pydantic.Field(
        default=True,
        description="Option to enable/disable lineage generation.",
    )

    include_external_lineage: bool = pydantic.Field(
        default=True,
        description=(
            "Option to enable/disable lineage generation for external tables."
            " Only external S3 tables are supported at the moment."
        ),
    )

    # get_workunits_internal runs process_notebooks only with this on.
    include_notebooks: Annotated[bool, Enables(DatasetSubTypes.NOTEBOOK)] = (
        pydantic.Field(
            default=False,
            description="Ingest notebooks, represented as DataHub datasets.",
        )
    )

    include_volumes: Annotated[
        bool, Enables(DatasetContainerSubTypes.DATABRICKS_VOLUME)
    ] = pydantic.Field(
        default=False,
        description="Ingest Unity Catalog volumes, represented as DataHub containers "
        "with the `Volume` subtype inside their schema container. Only volume-level "
        "metadata is ingested, not the files or folders inside.",
    )

    include_volume_files: bool = pydantic.Field(
        default=False,
        description=(
            "Ingest files inside Unity Catalog Volumes as DataHub datasets with "
            "subtype Volume File, nested under their volume (and any subfolder "
            "containers derived from the file path). Off by default because a "
            "volume can contain a large number of objects. Requires "
            "`include_volumes: true`. Listing uses the Databricks Files API "
            "(`READ VOLUME`)."
        ),
    )

    volume_file_pattern: AllowDenyPattern = Field(
        default=AllowDenyPattern.allow_all(),
        description=(
            "Regex patterns for volume files to filter in ingestion. Match the "
            "full `catalog.schema.volume/relative/path` name. Only applies when "
            "`include_volume_files` is True."
        ),
    )

    volume_file_max_results: int = pydantic.Field(
        default=1000,
        ge=0,
        description=(
            "Maximum number of files to ingest per volume when "
            "`include_volume_files` is True, counted after `volume_file_pattern` "
            "filtering. Extra files are skipped and counted in the report. "
            "Set to 0 to ingest none."
        ),
    )

    include_volume_file_schemas: bool = pydantic.Field(
        default=False,
        description=(
            "Infer and attach a schema to each volume-file dataset for supported "
            "formats (parquet, csv, tsv, json, jsonl, avro) by downloading the "
            "file contents via the Databricks Files API. Off by default because it "
            "pulls file bytes. Requires `include_volume_files: true`."
        ),
    )

    volume_file_schema_max_rows: int = pydantic.Field(
        default=100,
        ge=1,
        description=(
            "Number of rows sampled per file when inferring csv/tsv/json/jsonl "
            "schemas. Only applies when `include_volume_file_schemas` is True."
        ),
    )

    volume_file_schema_max_bytes: int = pydantic.Field(
        default=100 * 1024 * 1024,
        ge=1,
        description=(
            "Files larger than this (bytes) are skipped for schema inference and "
            "counted in the report, since the content is buffered in memory. Only "
            "applies when `include_volume_file_schemas` is True."
        ),
    )

    include_ownership: bool = pydantic.Field(
        default=False,
        description="Option to enable/disable ownership generation for metastores, catalogs, schemas, and tables.",
    )

    include_tags: bool = pydantic.Field(
        default=INCLUDE_TAGS_DEFAULT,
        description=(
            "Option to enable/disable column/table tag extraction. "
            "Requires warehouse_id to be set since tag extraction needs to query system.information_schema.tags. "
            "If warehouse_id is not provided, this will be automatically disabled to allow ingestion to continue."
        ),
    )

    _rename_table_ownership = pydantic_renamed_field(
        "include_table_ownership", "include_ownership"
    )

    include_column_lineage: bool = pydantic.Field(
        default=True,
        description="Option to enable/disable lineage generation. Currently we have to call a rest call per column to get column level lineage due to the Databrick api which can slow down ingestion. "
        "Also controls the column lineage of metric views and their metrics.",
    )

    include_federation_lineage: bool = pydantic.Field(
        default=True,
        description="Emit an upstream COPY lineage edge from each Lakehouse Federation "
        "foreign catalog table to its external source dataset (with column-level lineage "
        "when include_column_lineage is set). Disable to skip the cross-platform link.",
    )
    emit_federation_structured_properties: bool = pydantic.Field(
        default=True,
        description="Define and assign structured properties marking foreign catalogs as "
        "federated (facetable in the UI).",
    )
    federation_structured_property_namespace: str = pydantic.Field(
        default="databricks.federation",
        description="Qualified-name prefix for the federation structured properties; "
        "each property is this prefix plus its suffix (e.g. 'databricks.federation.platform').",
    )
    federation_connection_details: Dict[str, FederationConnectionDetail] = (
        pydantic.Field(
            default_factory=dict,
            description="Per-connection overrides keyed by Unity Catalog connection name.",
        )
    )
    include_federation_column_backfill: bool = pydantic.Field(
        default=True,
        description="For foreign (Lakehouse Federation) catalog tables whose columns "
        "Unity Catalog has not synced yet, resolve the schema from the already-ingested "
        "external source dataset via the DataHub graph. Requires a graph connection "
        "(e.g. a datahub-rest sink) and the external source to be ingested; otherwise "
        "it is a no-op.",
    )

    include_table_constraints: bool = pydantic.Field(
        default=False,
        description=(
            "If enabled, fetches primary key and foreign key constraints for each table "
            "via an additional tables.get() API call per table (one call per table). "
            "Disabled by default to avoid unexpected API load on large catalogs. "
            "Enables PK/FK visualisation in the DataHub schema view when set to true."
        ),
    )

    include_partition_keys: bool = pydantic.Field(
        default=False,
        description=(
            "If enabled, the `isPartitioningKey` field is populated on schema fields "
            "for columns that are part of the table's partition key. "
            "Partition key information is already present in the tables.list() response "
            "so no additional API calls are made."
        ),
    )

    data_quality: UnityCatalogDataQualityConfig = pydantic.Field(
        default_factory=UnityCatalogDataQualityConfig,
        description=(
            "Publish Databricks anomaly-detection results as DataHub assertions. "
            "Disabled by default; requires warehouse_id since the "
            "system.data_quality_monitoring.table_results system table is queried "
            "over SQL."
        ),
    )

    pipeline_expectations: UnityCatalogPipelineExpectationsConfig = pydantic.Field(
        default_factory=UnityCatalogPipelineExpectationsConfig,
        description=(
            "Publish expectation results from Lakeflow pipelines (Spark Declarative "
            "Pipelines, formerly Delta Live Tables) as DataHub assertions. Disabled by "
            "default; reads the pipeline event log over the REST API."
        ),
    )

    lineage_data_source: LineageDataSource = pydantic.Field(
        default=LineageDataSource.AUTO,
        description=(
            "Source for lineage data extraction. Options: "
            f"'{LineageDataSource.AUTO.value}' - Use system tables when SQL warehouse is available, fallback to API; "
            f"'{LineageDataSource.SYSTEM_TABLES.value}' - Force use of system.access.table_lineage and system.access.column_lineage tables (requires SQL warehouse); "
            f"'{LineageDataSource.API.value}' - Force use of REST API endpoints for lineage data"
        ),
    )

    ignore_start_time_lineage: bool = pydantic.Field(
        default=False,
        description="Option to ignore the start_time and retrieve all available lineage. When enabled, the start_time filter will be set to zero to extract all lineage events regardless of the configured time window.",
    )

    column_lineage_column_limit: int = pydantic.Field(
        default=300,
        description="Limit the number of columns to get column level lineage. ",
    )

    lineage_max_workers: HiddenFromDocs[int] = pydantic.Field(
        default=5 * (os.cpu_count() or 4),
        description="Number of worker threads to use for column lineage thread pool executor. Set to 1 to disable.",
    )

    databricks_api_page_size: int = pydantic.Field(
        default=0,
        ge=0,
        description=(
            "Page size for Databricks API calls when listing resources (catalogs, schemas, tables, etc.). "
            "When set to 0 (default), uses server-side configured page length (recommended). "
            "When set to a positive value, the page length is the minimum of this value and the server configured value. "
            "Must be a non-negative integer."
        ),
    )

    include_usage_statistics: bool = Field(
        default=True,
        description="Generate usage statistics.",
    )

    usage_data_source: UsageDataSource = pydantic.Field(
        default=UsageDataSource.AUTO,
        description=(
            "Source for usage/query history data extraction. Options: "
            f"'{UsageDataSource.AUTO.value}' (default) - Automatically use system.query.history table when SQL warehouse is configured, otherwise fall back to REST API. "
            "This provides better performance for multi-workspace setups and large query volumes when warehouse_id is set. "
            f"'{UsageDataSource.SYSTEM_TABLES.value}' - Force use of system.query.history table (requires SQL warehouse and SELECT permission on system.query.history). "
            f"'{UsageDataSource.API.value}' - Force use of REST API endpoints for query history (legacy method, may have limitations with multiple workspaces)."
        ),
    )

    include_queries: bool = pydantic.Field(
        default=True,
        description=(
            "If enabled, emit DataHub Query entities for the SQL statements seen in query "
            "history (the statement text and the datasets it reads/writes). Only effective "
            "on the system-tables usage path; identical statements are de-duplicated by "
            "fingerprint."
        ),
    )
    include_query_usage_statistics: bool = pydantic.Field(
        default=True,
        description=(
            "If enabled, emit per-query usage/popularity statistics (queryUsageStatistics) "
            "for the emitted Query entities. Only effective when include_queries is enabled."
        ),
    )

    push_down_database_pattern_access_history: bool = Field(
        default=False,
        description=(
            "If enabled, pushes down catalog pattern filtering to system.access.table_lineage "
            "for improved performance during usage extraction. This filters on source and target "
            "catalogs in table_lineage. Maps to Snowflake's database_pattern semantics via "
            "catalog_pattern (Unity catalog = Snowflake database). Only applies when usage is "
            "fetched via system tables (usage_data_source AUTO with warehouse or SYSTEM_TABLES). "
            "Also adds a statement_id semi-join against table_lineage, so only queries that "
            "have at least one lineage row in the configured time window are fetched; queries "
            "without system.access.table_lineage rows are omitted entirely (not sqlglot-fallbacked)."
        ),
    )

    skip_sqlglot_when_system_table_lineage_missing: bool = Field(
        default=False,
        description=(
            "If enabled on the system-tables usage path, queries with no matching rows "
            "in system.access.table_lineage (for their statement_id within the configured "
            "time window) are skipped instead of parsed with sqlglot. Only applies when "
            "usage is fetched via system.query.history joined with system.access.table_lineage. "
            "Queries that have lineage but unresolvable dataset URNs still fall back to sqlglot."
        ),
    )

    include_column_usage_stats: bool = Field(
        default=False,
        description=(
            "If enabled, force full sqlglot parsing of usage queries so column-level "
            "usage statistics (fieldCounts) are produced. This bypasses the faster "
            "system-table preparsed lineage path, so usage extraction is slower. Only "
            "changes behavior on the system-tables usage path (the REST API path already "
            "parses every query). Takes precedence over "
            "push_down_database_pattern_access_history and "
            "skip_sqlglot_when_system_table_lineage_missing, which are ignored when set."
        ),
    )

    local_temp_path: HiddenFromDocs[Optional[pathlib.Path]] = pydantic.Field(
        default=None,
        description=(
            "Advanced/dev only. Local directory in which to persist the drained "
            "query-history audit log (SQLite). When set, the audit log is kept across "
            "runs so the next run over the same time window reloads it and skips "
            "re-fetching (including after a crash). The file name is keyed by the usage "
            "source and time window so it never serves a stale window; files for other "
            "windows are not pruned automatically. When unset, an ephemeral, "
            "self-cleaning buffer is used and no caching occurs."
        ),
    )

    # TODO: Remove `type:ignore` by refactoring config
    profiling: Union[
        UnityCatalogAnalyzeProfilerConfig,
        UnityCatalogSQLAlchemyProfilerConfig,
    ] = Field(  # type: ignore
        default=UnityCatalogSQLAlchemyProfilerConfig(),
        description="Data profiling configuration",
        discriminator="method",
    )

    emit_siblings: bool = pydantic.Field(
        default=True,
        description="Whether to emit siblings relation with corresponding delta-lake platform's table. If enabled, this will also ingest the corresponding delta-lake table.",
    )

    delta_lake_options: DeltaLakeDetails = Field(
        default=DeltaLakeDetails(),
        description="Details about the delta lake, incase to emit siblings",
    )

    include_ml_models: bool = pydantic.Field(
        default=True,
        description="Whether to ingest ML models (MLModelGroups and MLModels) "
        "registered in Unity Catalog. Set to False to skip ML model discovery "
        "entirely — no calls are made to the registered-models API.",
    )

    include_ml_model_aliases: bool = pydantic.Field(
        default=False,
        description="Whether to include ML model aliases in the ingestion.",
    )

    ml_model_max_results: int = pydantic.Field(
        default=1000,
        ge=0,
        description="Maximum total number of ML models to ingest per schema. "
        "Set to 0 to ingest none. To disable ML model ingestion entirely "
        "(including API calls), use `include_ml_models: false` instead.",
    )

    _forced_disable_tag_extraction: bool = pydantic.PrivateAttr(default=False)
    _forced_disable_hive_metastore_extraction = pydantic.PrivateAttr(default=False)
    _forced_disable_data_quality_extraction = pydantic.PrivateAttr(default=False)

    include_hive_metastore: bool = pydantic.Field(
        default=INCLUDE_HIVE_METASTORE_DEFAULT,
        description="Whether to ingest legacy `hive_metastore` catalog. This requires executing queries on SQL warehouse.",
    )

    workspace_name: Optional[str] = pydantic.Field(
        default=None,
        description="Name of the workspace. Default to deployment name present in workspace_url",
    )

    def __init__(self, **data):
        # First, let the parent handle the root validators and field processing
        super().__init__(**data)

        # After model creation, check if we need to auto-disable features
        # based on the final warehouse_id value (which may have been set by root validators)
        include_tags_original = data.get("include_tags", INCLUDE_TAGS_DEFAULT)
        include_hive_metastore_original = data.get(
            "include_hive_metastore", INCLUDE_HIVE_METASTORE_DEFAULT
        )

        # Track what we're force-disabling
        forced_disable_tag_extraction = False
        forced_disable_hive_metastore_extraction = False

        # Check if features should be auto-disabled based on final warehouse_id
        if include_tags_original and not self.warehouse_id:
            forced_disable_tag_extraction = True
            self.include_tags = False  # Modify the model attribute directly
            logger.warning(
                "warehouse_id is not set but include_tags=True. "
                "Automatically disabling tag extraction since it requires SQL queries. "
                "Set warehouse_id to enable tag extraction."
            )

        if include_hive_metastore_original and not self.warehouse_id:
            forced_disable_hive_metastore_extraction = True
            self.include_hive_metastore = False  # Modify the model attribute directly
            logger.warning(
                "warehouse_id is not set but include_hive_metastore=True. "
                "Automatically disabling hive metastore extraction since it requires SQL queries. "
                "Set warehouse_id to enable hive metastore extraction."
            )

        forced_disable_data_quality_extraction = False
        if self.data_quality.enabled and not self.warehouse_id:
            forced_disable_data_quality_extraction = True
            self.data_quality.enabled = False
            logger.warning(
                "warehouse_id is not set but data_quality.enabled=True. "
                "Automatically disabling data-quality assertion extraction since it "
                "requires SQL queries against the anomaly-detection results system "
                "table. Set warehouse_id to enable it."
            )

        # Set private attributes
        self._forced_disable_tag_extraction = forced_disable_tag_extraction
        self._forced_disable_hive_metastore_extraction = (
            forced_disable_hive_metastore_extraction
        )
        self._forced_disable_data_quality_extraction = (
            forced_disable_data_quality_extraction
        )

    def usage_uses_system_tables(self, warehouse_id: Optional[str]) -> bool:
        """Return True when usage data should come from the system-tables join path."""
        src = self.usage_data_source
        if src == UsageDataSource.SYSTEM_TABLES:
            return True
        if src == UsageDataSource.AUTO:
            return bool(warehouse_id)
        return False

    def is_profiling_enabled(self) -> bool:
        return self.profiling.enabled and is_profiling_enabled(
            self.profiling.operation_config
        )

    def is_sqlalchemy_profiling(self) -> bool:
        return self.profiling.method == "sqlalchemy"

    def uses_table_level_profiler(self) -> bool:
        return self.is_sqlalchemy_profiling()

    def probe_filter_target(
        self,
        schema: str,
        entity: str,
        warn: Callable[[str], None],
        database: Optional[str] = None,
    ) -> Optional[str]:
        """sql_probe.py's generic get_identifier shim has no get_identifier to
        call for Unity Catalog: UnityCatalogSource doesn't extend
        SQLAlchemySource, and process_tables (source.py) matches table_pattern
        against `table.ref.qualified_table_name`, i.e.
        `<catalog>.<schema>.<table>` (see proxy_types.qualified_table_name,
        reused here rather than reimplemented).

        The catalog is the caller's --parent when given (`database` here), else
        the one `catalogs` pins. With neither there is no single answer, and
        the degrade is reported rather than returned silently.
        """
        catalog = database
        if catalog is None and self.catalogs is not None and len(self.catalogs) == 1:
            catalog = self.catalogs[0]
        if catalog is not None:
            return qualified_table_name(catalog, schema, entity)

        warn(
            "unity-catalog: no catalog given, so table verdicts are matched "
            "against `schema.table` while ingestion matches "
            "`catalog.schema.table`; pass the catalog with --parent (or pin a "
            "single one in `catalogs`) for exact verdicts."
        )
        return None

    def probe_match_target(self, ctx: ClassifyContext) -> Optional[str]:
        """For a catalog or schema, the id catalog_pattern and schema_pattern
        are matched against; the SQL family's identifier for anything else.

        Not the bare name: UnityCatalogApiProxy builds Catalog.id and Schema.id
        from the escaped names joined with ".", prefixed by the metastore's
        when include_metastore is set, and process_catalogs / process_schemas
        filter on those ids.
        """
        if ctx.kind == DatasetContainerSubTypes.CATALOG:
            depth = 0
        elif ctx.kind == DatasetContainerSubTypes.SCHEMA:
            depth = 1
        else:
            return super().probe_match_target(ctx)
        if self.include_metastore:
            depth += 1

        containers = list(ctx.parent_path[-depth:]) if depth else []
        if (
            len(containers) < depth
            and ctx.kind == DatasetContainerSubTypes.SCHEMA
            and not self.include_metastore
            and self.catalogs is not None
            and len(self.catalogs) == 1
        ):
            containers = [self.catalogs[0]]
        if len(containers) < depth:
            ctx.warn(
                "unity-catalog matches catalog_pattern and schema_pattern "
                "against the full id (`[metastore.]catalog[.schema]`); pass the "
                "containing names with --parent, outermost first, for exact "
                "verdicts. Judged on the bare name instead."
            )
            return ctx.name
        return ".".join(escape_unity_name(part) for part in [*containers, ctx.name])

    def probe_ancestor_kinds(self, kind: str) -> Optional[Sequence[str]]:
        # The metastore has no pattern, so it is left out of the chain; a
        # --parent naming it is simply not judged. Notebooks live in the
        # workspace tree, not under a catalog, so they have no container.
        if kind == DatasetSubTypes.NOTEBOOK:
            return ()
        return ancestors_in(
            (DatasetContainerSubTypes.CATALOG, DatasetContainerSubTypes.SCHEMA),
            kind,
            (
                DatasetSubTypes.TABLE,
                DatasetSubTypes.VIEW,
                DatasetSubTypes.METRIC_VIEW,
                DatasetContainerSubTypes.DATABRICKS_VOLUME,
            ),
        )

    def pinned_catalogs(self) -> Optional[List[str]]:
        """The catalogs _get_catalogs reads one by one, or None when it lists
        every catalog: `catalogs: []` lists all, as an unset one does."""
        return self.catalogs or None

    def table_like_rejected_by(
        self, qualified_name: str, *, is_view: bool, is_metric_view: bool
    ) -> Optional[str]:
        """The field that makes process_tables drop one table, view or metric
        view, in the order it checks them, or None when it is ingested.
        table_pattern applies to every kind; metric_view_pattern only while
        include_metric_views is on."""
        if not self.table_pattern.allowed(qualified_name):
            return "table_pattern"
        if is_view:
            if not self.include_views:
                return "include_views"
            if not self.view_pattern.allowed(qualified_name):
                return "view_pattern"
        elif is_metric_view:
            if self.include_metric_views and not self.metric_view_pattern.allowed(
                qualified_name
            ):
                return "metric_view_pattern"
        elif not self.include_tables:
            return "include_tables"
        return None

    def notebook_ingested(self, path: str) -> bool:
        return self.include_notebooks and self.notebook_pattern.allowed(path)

    def probe_verdict_override(self, ctx: VerdictContext) -> Optional[Verdict]:
        # A kind switch's exclusion (include_views: false) stands.
        if ctx.structural is not None:
            return None
        if ctx.kind in _TABLE_LIKE_KINDS:
            # Read off this config, which is the copy --try-allow/--try-deny
            # edited; a tried view_pattern cannot rescue a view table_pattern
            # drops, and the verdict says which pattern to change.
            rejected_by = self.table_like_rejected_by(
                ctx.target,
                is_view=ctx.kind == DatasetSubTypes.VIEW,
                is_metric_view=ctx.kind == DatasetSubTypes.METRIC_VIEW,
            )
            if rejected_by is None:
                return Verdict.include()
            return Verdict.exclude(rejected_by)
        pinned = self.pinned_catalogs()
        if ctx.kind == DatasetContainerSubTypes.CATALOG and pinned is not None:
            # Case-folded because catalogs.get resolves names
            # case-insensitively and the listing reports the stored name.
            if ctx.name.casefold() not in {name.casefold() for name in pinned}:
                return Verdict.exclude("catalogs")
        return sql_structural_verdict(self, ctx)

    @classmethod
    def probe_provider_class(cls) -> type:
        # lazy: unity_probe imports proxy.py, which imports this module
        from datahub.ingestion.source.unity.unity_probe import (
            UnityCatalogMetadataProbe,
        )

        return UnityCatalogMetadataProbe

    stateful_ingestion: Optional[StatefulStaleMetadataRemovalConfig] = pydantic.Field(
        default=None, description="Unity Catalog Stateful Ingestion Config."
    )

    def _validate_start_time_window(self) -> None:
        # Called at the end of set_warehouse_id_from_profiling so self.warehouse_id is
        # already resolved from profiling before this check runs.
        # Intentionally checks BOTH usage and lineage data sources: either path using
        # system tables extends the allowed history window from 30 to 365 days.
        uses_system_tables = bool(self.warehouse_id) and (
            self.usage_data_source != UsageDataSource.API
            or self.lineage_data_source != LineageDataSource.API
        )
        # system.query.history / system.access.* retain ~365 days; the REST API is limited to 30.
        max_days = 365 if uses_system_tables else 30
        age_days = (datetime.now(timezone.utc) - self.start_time).days
        if age_days > max_days:
            raise ValueError(
                f"start_time is {age_days} days old; the configured source retains at "
                f"most {max_days} days of history."
            )

    @field_validator("workspace_url", mode="after")
    @classmethod
    def workspace_url_should_start_with_http_scheme(cls, workspace_url: str) -> str:
        if not workspace_url.lower().startswith(("http://", "https://")):
            raise ValueError(
                "Workspace URL must start with http scheme. e.g. https://my-workspace.cloud.databricks.com"
            )
        return workspace_url

    @field_validator("local_temp_path", mode="after")
    @classmethod
    def local_temp_path_must_be_dir(
        cls, v: Optional[pathlib.Path]
    ) -> Optional[pathlib.Path]:
        # Fail fast with a clear message instead of a confusing extraction error when
        # the audit-log cache directory doesn't exist (matches Snowflake/BigQuery).
        if v is not None and not v.is_dir():
            raise ValueError(f"local_temp_path must be an existing directory, got: {v}")
        return v

    @field_validator("include_metastore", mode="after")
    @classmethod
    def include_metastore_warning(cls, v: bool) -> bool:
        if v:
            msg = (
                "`include_metastore` is enabled."
                " This is not recommended and this option will be removed in the future, which is a breaking change."
                " All databricks urns will change if you re-ingest with this disabled."
                " We recommend soft deleting all databricks data and re-ingesting with `include_metastore` set to `False`."
            )
            logger.warning(msg)
            add_global_warning(msg)
        return v

    @model_validator(mode="after")
    def volume_files_require_volumes(self) -> "UnityCatalogSourceConfig":
        if self.include_volume_files and not self.include_volumes:
            raise ValueError("include_volume_files requires include_volumes to be true")
        if self.include_volume_file_schemas and not self.include_volume_files:
            raise ValueError(
                "include_volume_file_schemas requires include_volume_files to be true"
            )
        return self

    @model_validator(mode="after")
    def set_warehouse_id_from_profiling(self):
        profiling = self.profiling
        if not self.warehouse_id and profiling and profiling.warehouse_id:
            self.warehouse_id = profiling.warehouse_id
        if (
            self.warehouse_id
            and profiling
            and profiling.warehouse_id
            and self.warehouse_id != profiling.warehouse_id
        ):
            raise ValueError(
                "When `warehouse_id` is set, it must match the `warehouse_id` in `profiling`."
            )

        if self.warehouse_id and profiling and not profiling.warehouse_id:
            profiling.warehouse_id = self.warehouse_id

        if profiling and profiling.enabled and not profiling.warehouse_id:
            raise ValueError("warehouse_id must be set when profiling is enabled.")

        # Run after warehouse_id is resolved so the 30 vs 365-day cap is correct.
        self._validate_start_time_window()

        return self

    @model_validator(mode="after")
    def validate_lineage_data_source_with_warehouse(self):
        lineage_data_source = self.lineage_data_source or LineageDataSource.AUTO

        if (
            lineage_data_source == LineageDataSource.SYSTEM_TABLES
            and not self.warehouse_id
        ):
            raise ValueError(
                f"lineage_data_source='{LineageDataSource.SYSTEM_TABLES.value}' requires warehouse_id to be set"
            )

        return self

    @model_validator(mode="after")
    def validate_usage_data_source_with_warehouse(self):
        usage_data_source = self.usage_data_source or UsageDataSource.AUTO

        if usage_data_source == UsageDataSource.SYSTEM_TABLES and not self.warehouse_id:
            raise ValueError(
                f"usage_data_source='{UsageDataSource.SYSTEM_TABLES.value}' requires warehouse_id to be set"
            )

        return self

    @model_validator(mode="after")
    def warn_system_table_usage_flags_without_system_tables(self):
        # These flags only affect the system.query.history + table_lineage path.
        # warehouse_id is already resolved here (set_warehouse_id_from_profiling runs
        # first), so we can tell whether usage will actually use system tables and
        # warn — rather than fail — when the flags would be silent no-ops.
        if self.usage_uses_system_tables(self.warehouse_id):
            return self

        set_flags = [
            name
            for name, enabled in (
                (
                    "push_down_database_pattern_access_history",
                    self.push_down_database_pattern_access_history,
                ),
                (
                    "skip_sqlglot_when_system_table_lineage_missing",
                    self.skip_sqlglot_when_system_table_lineage_missing,
                ),
            )
            if enabled
        ]
        if set_flags:
            msg = (
                f"{', '.join(set_flags)} only affect the system-tables usage path "
                "but usage is not configured to use system tables "
                f"(usage_data_source={self.usage_data_source.value}, "
                f"warehouse_id={'set' if self.warehouse_id else 'unset'}). "
                "These options will have no effect."
            )
            logger.warning(msg)
            add_global_warning(msg)
        return self

    @model_validator(mode="after")
    def warn_column_usage_stats_overrides_system_table_flags(self):
        if not self.include_column_usage_stats:
            return self

        overridden = [
            name
            for name, enabled in (
                (
                    "push_down_database_pattern_access_history",
                    self.push_down_database_pattern_access_history,
                ),
                (
                    "skip_sqlglot_when_system_table_lineage_missing",
                    self.skip_sqlglot_when_system_table_lineage_missing,
                ),
            )
            if enabled
        ]
        if overridden:
            msg = (
                f"{', '.join(overridden)} are ignored because include_column_usage_stats "
                "is enabled: usage queries are fully sqlglot-parsed for column-level "
                "statistics."
            )
            logger.warning(msg)
            add_global_warning(msg)
        return self

    @field_validator("schema_pattern", mode="after")
    @classmethod
    def schema_pattern_should__always_deny_information_schema(
        cls, v: AllowDenyPattern
    ) -> AllowDenyPattern:
        return v.with_deny(INFORMATION_SCHEMA_DENY)

    @field_validator("profiling", mode="before")
    @classmethod
    def _default_profiling_method(cls, v: object) -> object:
        if isinstance(v, dict) and "method" not in v:
            return {**v, "method": "sqlalchemy"}
        return v
