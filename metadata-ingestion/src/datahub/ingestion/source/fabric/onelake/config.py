"""Configuration classes for Fabric OneLake connector."""

from typing import Annotated, Literal, Optional, Sequence

from pydantic import Field, model_validator

from datahub.configuration import ConfigModel
from datahub.configuration.common import AllowDenyPattern, Enables, Filters
from datahub.configuration.source_common import (
    DatasetSourceConfigMixin,
    LowerCaseDatasetUrnConfigMixin,
)
from datahub.ingestion.agent.verdicts import ClassifyContext, parent_required
from datahub.ingestion.api.incremental_lineage_helper import (
    IncrementalLineageConfigMixin,
)
from datahub.ingestion.source.azure.azure_auth import AzureCredentialConfig
from datahub.ingestion.source.common.subtypes import (
    DatasetContainerSubTypes,
    DatasetSubTypes,
    GenericContainerSubTypes,
)
from datahub.ingestion.source.fabric.common.ownership import FabricOwnershipConfigMixin
from datahub.ingestion.source.fabric.common.sensitivity import (
    FabricSensitivityLabelConfigMixin,
)
from datahub.ingestion.source.fabric.onelake.filter_names import (
    qualified_filter_name,
)
from datahub.ingestion.source.profiling.config import ProfilingConfig
from datahub.ingestion.source.state.stale_entity_removal_handler import (
    StatefulStaleMetadataRemovalConfig,
)
from datahub.ingestion.source.state.stateful_ingestion_base import (
    StatefulIngestionConfigBase,
)
from datahub.ingestion.source.usage.usage_common import BaseUsageConfig
from datahub.ingestion.source_config.operation_config import is_profiling_enabled


class ExtractSchemaConfig(ConfigModel):
    """Configuration for schema extraction."""

    enabled: bool = Field(default=True, description="Enable schema extraction")
    method: Literal["sql_analytics_endpoint"] = Field(
        default="sql_analytics_endpoint",
        description=(
            "Schema extraction method. Currently only 'sql_analytics_endpoint' is supported."
        ),
    )


class ShortcutsConfig(ConfigModel):
    """Configuration for OneLake shortcut detection on lakehouse tables."""

    enabled: bool = Field(
        default=True,
        description=(
            "Identify lakehouse tables that are OneLake shortcuts by calling "
            "`GET /workspaces/{workspaceId}/items/{lakehouseId}/shortcuts`. "
            "Matching tables are tagged `shortcut` and get `shortcut_origin_*` "
            "custom properties: original table name and path, plus the target "
            "workspace and item ids and display names for OneLake targets. "
            "Requires OneLake.Read.All (or OneLake.ReadWrite.All)."
        ),
    )
    include_lineage: bool = Field(
        default=False,
        description=(
            "When the shortcut target is another OneLake table, emit that table "
            "as an upstream of the shortcut dataset. External targets (ADLS, S3, "
            "and similar) still receive the `shortcut` tag and origin properties, "
            "but no dataset upstream. Requires `enabled=True`."
        ),
    )

    @model_validator(mode="after")
    def validate_lineage_requires_enabled(self):
        if self.include_lineage and not self.enabled:
            raise ValueError(
                "shortcuts.include_lineage=True requires shortcuts.enabled=True."
            )
        return self


class NotebookExecutionConfig(ConfigModel):
    """Notebook pipeline lineage and run history from executed Spark plans."""

    enabled: bool = Field(
        default=False,
        description=(
            "Model each notebook as a pipeline (a DataFlow with one Spark-job "
            "DataJob per table it writes) built from its run history over "
            "`history_days`. This emits both: (1) table-level lineage derived "
            "from each run's Spark physical plans, read via the Spark monitoring "
            "API (`livySessions` + the Spark History Server SQL API) - grouped "
            "per write so each output table gets its own precise upstreams, "
            "accumulated across runs (which may each execute different cells), "
            "including edges to tables this run did not ingest; and (2) run "
            "history as DataProcessInstances of the DataFlow, one per run, from "
            "the Job Scheduler API "
            "(`GET /workspaces/{id}/items/{id}/jobs/instances`). "
            "Adds API calls per notebook run. Requires `include_notebooks=True`."
        ),
    )
    history_days: int = Field(
        default=7,
        description=(
            "How many days of notebook run history to scan when `enabled` "
            "(Spark-plan lineage and run instances)."
        ),
        ge=1,
        le=90,
    )
    reconcile_code: bool = Field(
        default=False,
        description=(
            "Narrow Spark-plan lineage using the notebook source. Each write "
            "the Python code shows keeps only the tables its dataframe actually "
            "uses; reads in commented-out code do not count. Outputs the code "
            "does not show, or whose dataframe comes from `spark.sql` or a "
            "helper's return value, keep their plan lineage. The plans still "
            "supply the resolved OneLake path. Off by default, so plan lineage "
            "is emitted unchanged. Requires `enabled=True`."
        ),
    )

    @model_validator(mode="after")
    def validate_reconcile_code_requires_enabled(self):
        if self.reconcile_code and not self.enabled:
            raise ValueError(
                "notebook_execution.reconcile_code=True requires "
                "notebook_execution.enabled=True."
            )
        return self


class SqlEndpointConfig(ConfigModel):
    """Configuration for SQL Analytics Endpoint schema extraction.

    References:
    - https://learn.microsoft.com/en-us/fabric/data-warehouse/warehouse-connectivity
    - https://learn.microsoft.com/en-us/fabric/data-warehouse/connect-to-fabric-data-warehouse
    - https://learn.microsoft.com/en-us/fabric/data-warehouse/what-is-the-sql-analytics-endpoint-for-a-lakehouse
    - https://learn.microsoft.com/en-us/sql/connect/odbc/dsn-connection-string-attribute?view=sql-server-ver17#encrypt
    """

    enabled: bool = Field(
        default=True, description="Enable SQL Analytics Endpoint connection"
    )
    odbc_driver: str = Field(
        default="ODBC Driver 18 for SQL Server",
        description="ODBC driver name for SQL Server connections.",
    )
    encrypt: Literal["yes", "no", "mandatory", "optional", "strict"] = Field(
        default="yes",
        description=(
            "Enable encryption for SQL Server connections. "
            "Valid values: 'yes'/'mandatory' (enable encryption, default in ODBC Driver 18.0+), "
            "'no'/'optional' (disable encryption), or 'strict' (ODBC Driver 18.0+, TDS 8.0 protocol only, "
            "always verifies server certificate). "
            "See: https://learn.microsoft.com/en-us/sql/connect/odbc/dsn-connection-string-attribute?view=sql-server-ver17#encrypt"
        ),
    )
    trust_server_certificate: Literal["yes", "no"] = Field(
        default="no",
        description=(
            "Trust server certificate without validation. "
            "Set to 'yes' only if certificate validation fails. "
            "When 'encrypt=strict', this setting is ignored and certificate validation is always performed. "
            "See: https://learn.microsoft.com/en-us/sql/connect/odbc/dsn-connection-string-attribute?view=sql-server-ver17"
        ),
    )

    query_timeout: int = Field(
        default=30,
        description="Timeout for SQL queries in seconds",
        ge=1,
        le=300,
    )


class FabricUsageConfig(BaseUsageConfig):
    """Usage tracking configuration for Fabric OneLake.

    Retention is 30 days per Microsoft Fabric documentation:
    https://learn.microsoft.com/en-us/fabric/data-warehouse/query-insights
    """

    include_usage_statistics: bool = Field(
        default=True,
        description=(
            "Master toggle for Fabric usage extraction. When False, no "
            "`datasetUsageStatistics` or `operation` aspects are emitted from "
            "queryinsights, regardless of `include_operational_stats`."
        ),
    )

    skip_failed_queries: bool = Field(
        default=True,
        description=(
            "When True, the SQL filter excludes rows where status != 'Succeeded' "
            "(canceled / failed queries are skipped at the source)."
        ),
    )

    include_queries: bool = Field(
        default=True,
        description=(
            "If enabled, emit a `Query` entity for each unique parsed queryinsights "
            "row so the SQL becomes a first-class, searchable asset in DataHub "
            "(visible on the Queries tab and as standalone Query pages). "
            "Requires `include_usage_statistics=True`."
        ),
    )


class FabricOneLakeSourceConfig(
    StatefulIngestionConfigBase,
    DatasetSourceConfigMixin,
    LowerCaseDatasetUrnConfigMixin,
    IncrementalLineageConfigMixin,
    FabricOwnershipConfigMixin,
    FabricSensitivityLabelConfigMixin,
):
    """Configuration for Fabric OneLake source.

    This connector extracts metadata from Microsoft Fabric OneLake including:
    - Workspaces as Containers
    - Lakehouses as Containers
    - Warehouses as Containers
    - Schemas as Containers
    - Tables as Datasets with schema metadata

    Note on Tenant/Platform Instance:
    The Fabric REST API does not expose tenant-level endpoints or operations.
    All API operations are performed at the workspace level. To represent tenant-level
    organization in DataHub, users should set the `platform_instance` configuration
    field to their tenant identifier (e.g., "contoso-tenant"). This will be included
    in all container and dataset URNs, effectively grouping all workspaces under the
    specified platform instance/tenant.
    """

    # Azure Authentication
    credential: AzureCredentialConfig = Field(
        default_factory=AzureCredentialConfig,
        description=(
            "Azure authentication configuration. Supports service principal, "
            "managed identity, Azure CLI, or auto-detection (DefaultAzureCredential). "
            "See AzureCredentialConfig for detailed options."
        ),
    )

    # Filtering options
    workspace_pattern: Annotated[
        AllowDenyPattern, Filters(GenericContainerSubTypes.FABRIC_WORKSPACE)
    ] = Field(
        default=AllowDenyPattern.allow_all(),
        description=(
            "Regex patterns to filter workspaces by name. "
            "Example: allow=['prod-.*'], deny=['.*-test']"
        ),
    )

    lakehouse_pattern: Annotated[
        AllowDenyPattern, Filters(DatasetContainerSubTypes.FABRIC_LAKEHOUSE)
    ] = Field(
        default=AllowDenyPattern.allow_all(),
        description=(
            "Regex patterns to filter lakehouses by name. "
            "Applied to all workspaces matching workspace_pattern."
        ),
    )

    warehouse_pattern: Annotated[
        AllowDenyPattern, Filters(DatasetContainerSubTypes.FABRIC_WAREHOUSE)
    ] = Field(
        default=AllowDenyPattern.allow_all(),
        description=(
            "Regex patterns to filter warehouses by name. "
            "Applied to all workspaces matching workspace_pattern."
        ),
    )

    schema_pattern: Annotated[
        AllowDenyPattern, Filters(DatasetContainerSubTypes.FABRIC_SCHEMA)
    ] = Field(
        default=AllowDenyPattern.allow_all(),
        description=(
            "Regex patterns to filter schemas by name. "
            "Schemas denied by this pattern are skipped entirely, "
            "including all their tables and views."
        ),
    )

    table_pattern: Annotated[AllowDenyPattern, Filters(DatasetSubTypes.TABLE)] = Field(
        default=AllowDenyPattern.allow_all(),
        description=(
            "Regex patterns to filter tables by name. "
            "Format: 'schema.table' or just 'table' for default schema."
        ),
    )

    view_pattern: Annotated[AllowDenyPattern, Filters(DatasetSubTypes.VIEW)] = Field(
        default=AllowDenyPattern.allow_all(),
        description=(
            "Regex patterns to filter views by name. "
            "Format: 'schema.view_name' or just 'view_name' for default schema."
        ),
    )

    # No Filters marker: this pattern picks which ingested tables get profiled,
    # not which tables are ingested, so the probe must not treat it as a table
    # filter alongside table_pattern.
    profile_pattern: AllowDenyPattern = Field(
        default=AllowDenyPattern.allow_all(),
        description=(
            "Regex patterns for tables and columns to profile. Matched against "
            "`schema.table`, and against `schema.table.column` for column-level "
            "metrics. Only tables allowed by `table_pattern` are considered. "
            "Same behavior as the `mssql-odbc` `profile_pattern`."
        ),
    )

    # Feature flags. source.py _process_workspace_items and _process_lakehouse /
    # _process_warehouse never list a kind whose switch is off.
    extract_lakehouses: Annotated[
        bool, Enables(DatasetContainerSubTypes.FABRIC_LAKEHOUSE)
    ] = Field(
        default=True,
        description="Whether to extract lakehouses and their tables.",
    )

    extract_warehouses: Annotated[
        bool, Enables(DatasetContainerSubTypes.FABRIC_WAREHOUSE)
    ] = Field(
        default=True,
        description="Whether to extract warehouses and their tables.",
    )

    extract_views: Annotated[bool, Enables(DatasetSubTypes.VIEW)] = Field(
        default=True,
        description=(
            "Whether to extract views and their definitions. "
            "Requires a configured sql_endpoint, because views are discovered via "
            "INFORMATION_SCHEMA.VIEWS over the SQL Analytics Endpoint."
        ),
    )

    shortcuts: ShortcutsConfig = Field(
        default_factory=ShortcutsConfig,
        description=(
            "OneLake shortcut detection for lakehouse tables. Enabled by default; "
            "set `shortcuts.include_lineage` to also emit the origin table as an "
            "upstream."
        ),
    )

    include_notebooks: bool = Field(
        default=False,
        description=(
            "Ingest notebooks as DataHub datasets, with their source code in the "
            "`content` custom property. Notebook code can contain credentials."
        ),
    )

    notebook_pattern: AllowDenyPattern = Field(
        default=AllowDenyPattern.allow_all(),
        description=(
            "Regex patterns to filter notebooks for ingestion. "
            "Specify regex to match the full notebook path. "
            "The path is `/<folder>/.../<name>`, or `/<name>` when the notebook "
            "is in the workspace root. Example: `^/Shared/.*`"
        ),
    )

    notebook_execution: NotebookExecutionConfig = Field(
        default_factory=NotebookExecutionConfig,
        description=(
            "Notebook pipeline lineage and run history. Off by default. "
            "Set `notebook_execution.reconcile_code` to narrow each write's "
            "upstreams to the tables the notebook code actually uses."
        ),
    )

    extract_schemas: bool = Field(
        default=True,
        description="Whether to extract schema containers. "
        "If False, tables will be directly under lakehouse/warehouse containers.",
    )

    # API timeout
    api_timeout: int = Field(
        default=30,
        description="Timeout for REST API calls in seconds.",
        ge=1,
        le=300,
    )

    # Schema extraction configuration
    extract_schema: ExtractSchemaConfig = Field(
        default_factory=ExtractSchemaConfig,
        description="Configuration for schema extraction from tables.",
    )

    # SQL Analytics Endpoint configuration
    sql_endpoint: Optional[SqlEndpointConfig] = Field(
        default_factory=SqlEndpointConfig,
        description="SQL Analytics Endpoint configuration. "
        "Required when extract_views=True or when extract_schema.enabled=True with "
        "method='sql_analytics_endpoint'.",
    )

    # Stateful Ingestion
    stateful_ingestion: Optional[StatefulStaleMetadataRemovalConfig] = Field(
        default=None,
        description=(
            "Configuration for stateful ingestion and stale entity removal. "
            "When enabled, tracks ingested entities and removes those that "
            "no longer exist in Fabric."
        ),
    )

    # Table and column profiling. Same options as the mssql-odbc SQL profiler.
    profiling: ProfilingConfig = Field(
        default_factory=ProfilingConfig,
        description=(
            "Table and column profiling, run through the SQL Analytics Endpoint "
            "with the Microsoft ODBC Driver for SQL Server. Uses the same "
            "profiler and options as the `mssql-odbc` source. Disabled by default. "
            "Requires `sql_endpoint.enabled=True`. `profile_table_row_limit`, "
            "`profile_table_size_limit` and `profile_if_updated_since_days` are "
            "not enforced; use `profile_pattern` to exclude large tables."
        ),
    )

    # Usage tracking
    usage: FabricUsageConfig = Field(
        default_factory=FabricUsageConfig,
        description=(
            "Usage tracking configuration. Reads `queryinsights.exec_requests_history` "
            "on each Lakehouse/Warehouse SQL Analytics Endpoint. Requires a "
            "configured and enabled `sql_endpoint`."
        ),
    )

    @classmethod
    def probe_provider_class(cls) -> type:
        # Late import: onelake_probe imports this module, so a top-level
        # import here would be circular.
        from datahub.ingestion.source.fabric.onelake.onelake_probe import (
            FabricOneLakeMetadataProbe,
        )

        return FabricOneLakeMetadataProbe

    def probe_ancestor_kinds(self, kind: str) -> Optional[Sequence[str]]:
        """What contains each kind, outermost first.

        Stops at the schema: the level above it is a Lakehouse OR a Warehouse,
        filtered by different patterns, and a --parent path carries names, not
        item types. Declaring either would judge a warehouse by
        lakehouse_pattern. Schema returns None so the framework says the item
        and workspace were not judged, instead of implying they were.
        """
        workspace = str(GenericContainerSubTypes.FABRIC_WORKSPACE)
        schema = str(DatasetContainerSubTypes.FABRIC_SCHEMA)
        return {
            workspace: (),
            str(DatasetContainerSubTypes.FABRIC_LAKEHOUSE): (workspace,),
            str(DatasetContainerSubTypes.FABRIC_WAREHOUSE): (workspace,),
            str(DatasetSubTypes.TABLE): (schema,),
            str(DatasetSubTypes.VIEW): (schema,),
        }.get(kind)

    def probe_match_target(self, ctx: ClassifyContext) -> Optional[str]:
        """`schema.name` for tables and views, the string table_pattern and
        view_pattern are matched against; the immediate --parent is the schema.
        None, the bare name, for workspaces, items and schemas: ingestion
        matches those on their display names (source.py
        _process_workspace_items / _process_item_tables)."""
        if ctx.kind not in (DatasetSubTypes.TABLE, DatasetSubTypes.VIEW):
            return None
        if parent_required(ctx):
            return None
        return qualified_filter_name(ctx.parent_path[-1], ctx.name)

    @model_validator(mode="after")
    def validate_notebook_feature_dependencies(self):
        """Notebook execution (lineage + run history) requires notebook ingestion."""
        if self.notebook_execution.enabled and not self.include_notebooks:
            raise ValueError(
                "notebook_execution.enabled=True requires include_notebooks=True."
            )
        return self

    @model_validator(mode="after")
    def validate_sql_endpoint_dependencies(self):
        """sql_endpoint must be configured when any feature that uses it is enabled.

        View discovery (INFORMATION_SCHEMA.VIEWS), column-level schema extraction
        (INFORMATION_SCHEMA.COLUMNS), and usage statistics
        (queryinsights.exec_requests_history) all go through the SQL Analytics
        Endpoint but are otherwise independent.
        """
        sql_endpoint_enabled = (
            self.sql_endpoint is not None and self.sql_endpoint.enabled
        )
        if sql_endpoint_enabled:
            return self

        requiring_features = []
        if self.extract_views:
            requiring_features.append("extract_views=True")
        if (
            self.extract_schema.enabled
            and self.extract_schema.method == "sql_analytics_endpoint"
        ):
            requiring_features.append(
                "extract_schema with method='sql_analytics_endpoint'"
            )
        if self.usage.include_usage_statistics:
            requiring_features.append("usage.include_usage_statistics=True")
        if self.is_profiling_enabled():
            requiring_features.append("profiling.enabled=True")

        if requiring_features:
            raise ValueError(
                f"sql_endpoint must be configured with enabled=True when any of "
                f"the following are set: {', '.join(requiring_features)}. "
                f"These features all query the SQL Analytics Endpoint."
            )
        return self

    def is_profiling_enabled(self) -> bool:
        return self.profiling.enabled and is_profiling_enabled(
            self.profiling.operation_config
        )

    @model_validator(mode="after")
    def pass_profile_pattern_to_profiling(self):
        """Column filters inside the SQL profiler read `profiling._allow_deny_patterns`.

        Copied whether or not profiling is enabled: the copy is cheap, and the
        profiler then never runs with the allow-all default in place of the
        recipe's pattern.
        """
        self.profiling._allow_deny_patterns = self.profile_pattern
        return self
