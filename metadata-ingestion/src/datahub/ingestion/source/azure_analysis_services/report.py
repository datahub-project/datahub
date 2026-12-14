from dataclasses import dataclass, field

from datahub.ingestion.source.common.m_query.report import MQueryLineageReport
from datahub.ingestion.source.state.stale_entity_removal_handler import (
    StaleEntityRemovalSourceReport,
)
from datahub.utilities.lossy_collections import LossyList


@dataclass
class AzureAnalysisServicesReport(StaleEntityRemovalSourceReport, MQueryLineageReport):
    # Entity counters.
    databases_scanned: int = 0
    tables_scanned: int = 0
    columns_scanned: int = 0
    measures_scanned: int = 0
    calculated_tables_scanned: int = 0
    relationships_scanned: int = 0
    roles_scanned: int = 0
    dimensions_emitted: int = 0
    metrics_emitted: int = 0

    # Lineage counters.
    tables_with_upstream_lineage: int = 0
    tables_without_upstream_lineage: int = 0
    column_lineage_edges: int = 0
    intra_model_dax_edges: int = 0

    # Degradation counters.
    tables_skipped: int = 0
    dmv_rows_skipped: int = 0
    empty_models: int = 0
    model_definition_failures: int = 0
    sql_partitions_without_lineage: int = 0

    filtered_databases: LossyList[str] = field(default_factory=LossyList)
    filtered_tables: LossyList[str] = field(default_factory=LossyList)

    def report_database_filtered(self, name: str) -> None:
        self.filtered_databases.append(name)

    def report_table_filtered(self, name: str) -> None:
        self.filtered_tables.append(name)
