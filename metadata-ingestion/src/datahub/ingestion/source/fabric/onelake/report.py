"""Custom report class for Fabric OneLake connector."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import TYPE_CHECKING, List, Optional

from datahub.ingestion.source.fabric.common.report import FabricClientReport
from datahub.ingestion.source.sql.sql_report import SQLSourceReport
from datahub.utilities.lossy_collections import LossyDict, LossyList
from datahub.utilities.stats_collections import TopKDict

if TYPE_CHECKING:
    from datahub.ingestion.source.fabric.onelake.schema_report import (
        SqlAnalyticsEndpointReport,
    )


@dataclass
class FabricOneLakeClientReport(FabricClientReport):
    """Client report for Fabric OneLake REST API operations.

    Extends FabricClientReport for OneLake-specific client metrics.
    Currently inherits all functionality from FabricClientReport but can be
    extended with OneLake-specific metrics in the future.
    """


@dataclass
class FabricOneLakeSourceReport(SQLSourceReport):
    """Ingestion report for Fabric OneLake source.

    Tracks metrics specific to OneLake ingestion including counts of
    workspaces, lakehouses, warehouses, schemas, and tables.
    """

    # Entity counts
    workspaces_scanned: int = 0
    lakehouses_scanned: int = 0
    warehouses_scanned: int = 0
    schemas_scanned: int = 0
    shortcuts_found: int = 0
    # Shortcut origins linked at table level only: this run did not ingest
    # them, so their columns are unknown.
    shortcut_upstreams_not_ingested: LossyList[str] = field(default_factory=LossyList)
    notebooks_scanned: int = 0
    notebook_runs_scanned: int = 0
    notebook_spark_sessions_scanned: int = 0
    notebook_spark_lineage_extracted: int = 0
    # Notebook code reconciliation. An output the code does not attribute
    # (a %%sql cell, spark.sql, a Delta merge, a name built at run time) keeps
    # its Spark plan sources, which may include tables it does not use.
    notebook_code_reconciled: int = 0
    notebook_code_outputs_narrowed: int = 0
    notebook_code_outputs_not_attributed: int = 0
    notebook_code_outputs_not_attributed_samples: LossyList[str] = field(
        default_factory=LossyList
    )
    notebook_code_unparseable: LossyList[str] = field(default_factory=LossyList)
    entities_profiled: int = 0
    # Spark write executions whose target is not a mapped OneLake table
    # (catalog writes such as saveAsTable or MERGE INTO, or Files/ and external
    # paths), and the notebooks they came from. These get no job or lineage.
    notebook_spark_writes_unmapped: int = 0
    # Requests made for notebook_execution: Spark SQL plan pages count
    # one each; the Livy session and job-instance listings count once per
    # notebook however many pages they read.
    notebook_execution_api_requests: int = 0
    notebooks_with_unmapped_spark_writes: LossyList[str] = field(
        default_factory=LossyList
    )
    # Notebooks whose source was cut at NOTEBOOK_CONTENT_MAX_CHARS.
    notebooks_content_truncated: LossyList[str] = field(default_factory=LossyList)
    # Notebooks emitted without properties because getDefinition failed or was
    # skipped after a timeout; their properties from the last run are kept.
    notebooks_definition_skipped: LossyList[str] = field(default_factory=LossyList)
    notebook_definition_fetch_sec: float = 0.0

    # Filtered entities
    filtered_workspaces: LossyList[str] = field(default_factory=LossyList)
    filtered_lakehouses: LossyList[str] = field(default_factory=LossyList)
    filtered_warehouses: LossyList[str] = field(default_factory=LossyList)
    filtered_schemas: LossyList[str] = field(default_factory=LossyList)
    schemas_not_accessible: LossyList[str] = field(default_factory=LossyList)
    schemas_not_found: LossyList[str] = field(default_factory=LossyList)
    filtered_tables: LossyList[str] = field(default_factory=LossyList)
    filtered_views: LossyList[str] = field(default_factory=LossyList)
    filtered_notebooks: LossyList[str] = field(default_factory=LossyList)

    # Views whose definition was unavailable (e.g. caller lacks
    # `VIEW DEFINITION` permission); their lineage cannot be parsed.
    views_missing_definition: LossyList[str] = field(default_factory=LossyList)

    # API metrics (can be populated from FabricClientReport)
    api_calls_total_count: int = 0
    api_calls_total_error_count: int = 0

    # Client report (optional, can be set from OneLakeClient)
    client_report: Optional[FabricOneLakeClientReport] = None

    # Schema extraction report (optional, can be set from schema extraction client)
    schema_report: Optional["SqlAnalyticsEndpointReport"] = None

    num_usage_queries_fetched: int = 0
    num_usage_queries_skipped: TopKDict[str, int] = field(default_factory=TopKDict)
    usage_extraction_per_item_sec: LossyDict[str, float] = field(
        default_factory=LossyDict
    )
    usage_start_time: Optional[datetime] = None
    usage_end_time: Optional[datetime] = None
    usage_run_skipped: bool = False

    def report_usage_query_skipped(self, reason: str) -> None:
        """Record a queryinsights row that was skipped before reaching the aggregator."""
        self.num_usage_queries_skipped[reason] = (
            self.num_usage_queries_skipped.get(reason, 0) + 1
        )

    def report_workspace_scanned(self) -> None:
        """Increment workspaces scanned counter."""
        self.workspaces_scanned += 1

    def report_workspace_filtered(self, workspace_name: str) -> None:
        """Record a filtered workspace."""
        self.filtered_workspaces.append(workspace_name)

    def report_lakehouse_scanned(self) -> None:
        """Increment lakehouses scanned counter."""
        self.lakehouses_scanned += 1

    def report_lakehouse_filtered(self, lakehouse_name: str) -> None:
        """Record a filtered lakehouse."""
        self.filtered_lakehouses.append(lakehouse_name)

    def report_warehouse_scanned(self) -> None:
        """Increment warehouses scanned counter."""
        self.warehouses_scanned += 1

    def report_warehouse_filtered(self, warehouse_name: str) -> None:
        """Record a filtered warehouse."""
        self.filtered_warehouses.append(warehouse_name)

    def report_schema_scanned(self) -> None:
        """Increment schemas scanned counter."""
        self.schemas_scanned += 1

    def report_schema_filtered(self, schema_name: str) -> None:
        """Record a filtered schema."""
        self.filtered_schemas.append(schema_name)

    def report_table_scanned(self) -> None:
        """Increment tables scanned counter."""
        self.tables_scanned += 1

    def report_table_filtered(self, table_name: str) -> None:
        """Record a filtered table."""
        self.filtered_tables.append(table_name)

    def report_view_scanned(self) -> None:
        """Increment views scanned counter."""
        self.views_scanned += 1

    def report_view_filtered(self, view_name: str) -> None:
        """Record a filtered view."""
        self.filtered_views.append(view_name)

    def report_notebook_scanned(self) -> None:
        """Increment notebooks scanned counter."""
        self.notebooks_scanned += 1

    def report_notebook_filtered(self, notebook_path: str) -> None:
        """Record a notebook excluded by notebook_pattern."""
        self.filtered_notebooks.append(notebook_path)

    def report_notebook_run_scanned(self) -> None:
        """Increment notebook runs scanned counter."""
        self.notebook_runs_scanned += 1

    def report_notebook_spark_session_scanned(self) -> None:
        """Increment Spark sessions inspected for plan-based lineage."""
        self.notebook_spark_sessions_scanned += 1

    def report_notebook_spark_writes_unmapped(self, notebook: str, count: int) -> None:
        self.notebook_spark_writes_unmapped += count
        self.notebooks_with_unmapped_spark_writes.append(notebook)

    def report_notebook_spark_lineage_extracted(self) -> None:
        """Record a notebook that produced lineage from its Spark plans."""
        self.notebook_spark_lineage_extracted += 1

    def report_notebook_code_reconciled(
        self, notebook: str, narrowed: int, not_attributed: List[str]
    ) -> None:
        """Record a notebook whose source was used to narrow its plan lineage."""
        self.notebook_code_reconciled += 1
        self.notebook_code_outputs_narrowed += narrowed
        self.notebook_code_outputs_not_attributed += len(not_attributed)
        for output in not_attributed:
            self.notebook_code_outputs_not_attributed_samples.append(
                f"{notebook}: {output}"
            )

    def report_notebook_code_unparseable(self, notebook: str) -> None:
        """Record a notebook whose source could not be parsed as Python."""
        self.notebook_code_unparseable.append(notebook)

    def report_view_missing_definition(self, view_name: str) -> None:
        """Record a view whose SQL definition was unavailable for lineage parsing."""
        self.views_missing_definition.append(view_name)

    def report_api_call(self) -> None:
        """Track an API call."""
        self.api_calls_total_count += 1

    def report_api_error(self, endpoint: str, error: str) -> None:
        """Record an API error."""
        self.api_calls_total_error_count += 1
        self.warning(
            title="API Error",
            message="Failed to call Fabric REST API.",
            context=f"endpoint={endpoint}, error={error}",
            log=False,
        )
