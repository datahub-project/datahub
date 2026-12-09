from dataclasses import dataclass, field
from typing import Dict, Optional

from datahub.ingestion.glossary.classification_mixin import ClassificationReportMixin
from datahub.ingestion.source.sqlalchemy_profiler.query_combiner import (
    SQLAlchemyQueryCombinerReport,
)
from datahub.ingestion.source.state.stale_entity_removal_handler import (
    StaleEntityRemovalSourceReport,
)
from datahub.sql_parsing.sql_parsing_aggregator import SqlAggregatorReport
from datahub.utilities.lossy_collections import LossyList
from datahub.utilities.stats_collections import (
    TopKDict,
    float_top_k_dict,
    int_top_k_dict,
)


@dataclass
class DetailedProfilerReportMixin:
    profiling_skipped_not_updated: TopKDict[str, int] = field(
        default_factory=int_top_k_dict
    )
    profiling_skipped_size_limit: TopKDict[str, int] = field(
        default_factory=int_top_k_dict
    )

    profiling_skipped_row_limit: TopKDict[str, int] = field(
        default_factory=int_top_k_dict
    )

    profiling_skipped_table_profile_pattern: TopKDict[str, int] = field(
        default_factory=int_top_k_dict
    )

    profiling_skipped_other: TopKDict[str, int] = field(default_factory=int_top_k_dict)

    num_tables_not_eligible_profiling: Dict[str, int] = field(
        default_factory=int_top_k_dict
    )

    # Per-table profiling elapsed time (seconds), keyed by pretty_name. Survives a
    # run that dies early (islice in run/pipeline.py, or an OOM) — exactly when an
    # operator most needs to know which table cost the most. TopKDict bounds the
    # rendered top-N, not memory (every entry is retained); the top-N is global across
    # the whole run, not per-database.
    profiling_time_taken_per_table_secs: TopKDict[str, float] = field(
        default_factory=float_top_k_dict
    )


@dataclass
class SQLSourceReport(
    StaleEntityRemovalSourceReport,
    ClassificationReportMixin,
    DetailedProfilerReportMixin,
):
    tables_scanned: int = 0
    # Tables, views and procedures skipped one by one because the database
    # connection dropped and could not be re-opened; see
    # SQLAlchemySource.recover_lost_connection. Objects in a schema step that was
    # skipped as a whole (for example all of a schema's views) are not counted.
    objects_skipped_after_connection_loss: int = 0
    views_scanned: int = 0
    entities_profiled: int = 0
    filtered: LossyList[str] = field(default_factory=LossyList)

    query_combiner: Optional[SQLAlchemyQueryCombinerReport] = None

    num_view_definitions_parsed: int = 0
    num_view_definitions_view_urn_mismatch: int = 0
    num_view_definitions_failed_parsing: int = 0
    num_view_definitions_failed_column_parsing: int = 0
    view_definitions_parsing_failures: LossyList[str] = field(default_factory=LossyList)
    sql_aggregator: Optional[SqlAggregatorReport] = None

    # Query-based lineage (e.g., Postgres pg_stat_statements)
    num_queries_extracted: int = 0
    num_queries_parsed: int = 0
    num_queries_parse_failures: int = 0
    # Extracted queries with no executions in the start_time/end_time window:
    # they still feed lineage but get no per-query usage, so read-only ones
    # produce no Query entity.
    num_queries_without_window_executions: int = 0
    # MSSQL audit / Extended Events query logs: executions whose statement Azure
    # SQL Auditing truncated at 4000 characters (skipped), executions recorded
    # as driver RPC wrappers (sp_executesql / sp_prepexec / sp_execute) and
    # attributed to their inner SQL, and sp_execute calls whose prepare was not
    # found in the same session (skipped).
    num_query_log_truncated_statements: int = 0
    num_query_log_rpc_executions_unwrapped: int = 0
    num_query_log_unmapped_executions: int = 0

    # Query-history references the aggregator resolved lineage through but did
    # not emit, because the table is absent from discovered_datasets. This is
    # broader than genuine temp tables: it also covers references filtered by
    # database_pattern/table_pattern and real tables whose schema fetch failed
    # (separately reported). Read it as "not among ingested tables", not "temp
    # tables only", when triaging missing lineage.
    num_usage_references_suppressed_as_temp: int = 0
    usage_references_suppressed_as_temp_sample: LossyList[str] = field(
        default_factory=LossyList
    )

    # performance_schema digests that ran in the usage window but whose execution
    # count there is unknown (first seen before the window, no earlier snapshot),
    # and digests whose text performance_schema truncated.
    num_performance_schema_digests_without_baseline: int = 0
    num_performance_schema_digests_truncated: int = 0
    performance_schema_digests_truncated_sample: LossyList[str] = field(
        default_factory=LossyList
    )

    # Partitions dropped by a source's _get_table_names override (e.g. Postgres
    # with include_table_partitions disabled). The parent table is still ingested.
    num_table_partitions_skipped: int = 0
    table_partitions_skipped: LossyList[str] = field(default_factory=LossyList)

    def report_entity_scanned(self, name: str, ent_type: str = "table") -> None:
        """
        Entity could be a view or a table
        """
        if ent_type == "table":
            self.tables_scanned += 1
        elif ent_type == "view":
            self.views_scanned += 1
        else:
            raise KeyError(f"Unknown entity {ent_type}.")

    def report_entity_profiled(self, name: str) -> None:
        self.entities_profiled += 1

    def report_dropped(self, ent_name: str) -> None:
        self.filtered.append(ent_name)

    def report_from_query_combiner(
        self, query_combiner_report: SQLAlchemyQueryCombinerReport
    ) -> None:
        self.query_combiner = query_combiner_report
