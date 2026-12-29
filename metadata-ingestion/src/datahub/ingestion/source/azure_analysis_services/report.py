from dataclasses import dataclass, field
from typing import Optional

from typing_extensions import LiteralString

from datahub.ingestion.api.source import StructuredLogCategory
from datahub.ingestion.source.azure_analysis_services.connection_string import (
    redact_credentials,
)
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
    # Whole aspects left out because a read that feeds them was incomplete.
    aspects_withheld_after_partial_read: int = 0
    sql_partitions_without_lineage: int = 0

    filtered_databases: LossyList[str] = field(default_factory=LossyList)
    filtered_tables: LossyList[str] = field(default_factory=LossyList)

    # The shared M-Query engine and SQL parser quote the whole partition text,
    # and exception messages, in a report context. That text can carry an
    # inline PWD= or AccountKey=, so every context is redacted here, where
    # over-redacting costs nothing, instead of redacting the text before it is
    # parsed, where it would destroy lineage (``a.api_token = b.api_token``).
    # The exception is folded into the context so neither the report nor the
    # console log quotes it unredacted.
    @staticmethod
    def _redact_context(
        context: Optional[str], exc: Optional[BaseException]
    ) -> Optional[str]:
        if exc is not None:
            exc_text = f"{type(exc)}: {exc}"
            context = f"{context} {exc_text}" if context else exc_text
        return redact_credentials(context) if context else context

    def warning(
        self,
        message: LiteralString,
        context: Optional[str] = None,
        title: Optional[LiteralString] = None,
        exc: Optional[BaseException] = None,
        log: bool = True,
        log_category: Optional[StructuredLogCategory] = None,
    ) -> None:
        super().warning(
            message=message,
            context=self._redact_context(context, exc),
            title=title,
            log=log,
            log_category=log_category,
        )

    def failure(
        self,
        message: LiteralString,
        context: Optional[str] = None,
        title: Optional[LiteralString] = None,
        exc: Optional[BaseException] = None,
        log: bool = True,
        log_category: Optional[StructuredLogCategory] = None,
    ) -> None:
        super().failure(
            message=message,
            context=self._redact_context(context, exc),
            title=title,
            log=log,
            log_category=log_category,
        )

    def info(
        self,
        message: LiteralString,
        context: Optional[str] = None,
        title: Optional[LiteralString] = None,
        exc: Optional[BaseException] = None,
        log: bool = True,
        log_category: Optional[StructuredLogCategory] = None,
    ) -> None:
        super().info(
            message=message,
            context=self._redact_context(context, exc),
            title=title,
            log=log,
            log_category=log_category,
        )

    def report_database_filtered(self, name: str) -> None:
        self.filtered_databases.append(name)

    def report_table_filtered(self, name: str) -> None:
        self.filtered_tables.append(name)
