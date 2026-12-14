from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Optional, Tuple

from datahub.ingestion.api.report import EntityFilterReport
from datahub.ingestion.source.common.semantic_model_gate import (
    SemanticModelEmissionReport,
)
from datahub.ingestion.source.sql.sql_report import SQLSourceReport
from datahub.utilities.lossy_collections import LossyDict, LossyList, LossySet
from datahub.utilities.perf_timer import PerfTimer

if TYPE_CHECKING:
    from datahub.ingestion.source.unity.platform_resource_repository import (
        UnityCatalogPlatformResourceRepository,
    )


@dataclass
class UnityCatalogReport(SQLSourceReport, SemanticModelEmissionReport):
    metastores: EntityFilterReport = EntityFilterReport.field(type="metastore")
    catalogs: EntityFilterReport = EntityFilterReport.field(type="catalog")
    schemas: EntityFilterReport = EntityFilterReport.field(type="schema")
    # Metric views also count as tables so soft-delete keeps tracking them.
    tables: EntityFilterReport = EntityFilterReport.field(type="table/view")
    table_profiles: EntityFilterReport = EntityFilterReport.field(type="table profile")
    notebooks: EntityFilterReport = EntityFilterReport.field(type="notebook")
    volumes: EntityFilterReport = EntityFilterReport.field(type="volume")
    genie_spaces: EntityFilterReport = EntityFilterReport.field(type="genie_space")
    ml_models: EntityFilterReport = EntityFilterReport.field(type="ml_model")
    ml_model_versions: EntityFilterReport = EntityFilterReport.field(
        type="ml_model_version"
    )
    metric_views: EntityFilterReport = EntityFilterReport.field(type="metric_view")
    volume_files: EntityFilterReport = EntityFilterReport.field(type="volume file")

    hive_metastore_catalog_found: Optional[bool] = None

    num_column_lineage_skipped_column_count: int = 0
    # Upstream tables outside the run whose columns came back empty, so column
    # lineage keeps the names the lineage reports.
    num_column_lineage_upstream_without_columns: int = 0
    num_external_upstreams_lacking_permissions: int = 0
    num_external_upstreams_unsupported: int = 0
    num_external_upstreams_partition_stripped: int = 0

    num_queries: int = 0
    num_queries_dropped: int = 0
    num_queries_preparsed_from_lineage: int = 0
    num_queries_observed_sqlglot: int = 0
    num_queries_without_system_table_lineage: int = 0
    num_queries_skipped_without_system_table_lineage: int = 0
    num_queries_preparsed_fallback_to_sqlglot: int = 0
    num_queries_preparsed_fingerprint_fallback: int = 0
    num_lineage_tables_unresolvable: int = 0
    lineage_tables_unresolvable_sample: LossyList[str] = field(
        default_factory=LossyList
    )
    num_lineage_tables_not_ingested: int = 0
    lineage_tables_not_ingested_sample: LossySet[str] = field(default_factory=LossySet)
    num_lineage_tables_system_skipped: int = 0
    num_queries_skipped_system_tables_only: int = 0
    num_queries_skipped_no_ingested_tables: int = 0
    num_queries_hive_metastore_fallback_to_sqlglot: int = 0
    num_lineage_row_field_read_errors: int = 0
    num_usage_query_fetch_failures: int = 0

    # Usage step timers. fetch = draining query history off the warehouse cursor
    # (released as soon as the generator is consumed); parsing = sqlglot/preparsed
    # processing of the buffered queries. Splitting them makes the drain-before-parse
    # behavior measurable and surfaces eviction-risk (fetch time creeping toward
    # parse time) — mirroring BigQuery's query_log_fetch_timer / sql_parsing_sec.
    usage_query_fetch_timer: PerfTimer = field(default_factory=PerfTimer)
    usage_parsing_timer: PerfTimer = field(default_factory=PerfTimer)

    profile_table_timeouts: LossyList[str] = field(default_factory=LossyList)
    profile_table_empty: LossyList[str] = field(default_factory=LossyList)
    profile_table_errors: LossyDict[str, LossyList[Tuple[str, str]]] = field(
        default_factory=LossyDict
    )
    num_profile_missing_size_in_bytes: int = 0
    num_profile_missing_row_count: int = 0
    num_profile_failed_unsupported_column_type: int = 0
    num_profile_failed_int_casts: int = 0

    num_quality_scan_rows_read: int = 0
    num_quality_assertions_emitted: int = 0
    num_quality_run_events_emitted: int = 0
    num_quality_checks_skipped: int = 0
    num_quality_query_failures: int = 0
    num_quality_checks_unrecognised_status: int = 0
    num_quality_rows_failed: int = 0

    num_pipelines_scanned: int = 0
    num_pipeline_expectations_found: int = 0
    num_pipeline_expectation_datasets_filtered: int = 0
    num_pipeline_expectations_without_counts: int = 0
    num_pipeline_partial_updates_skipped: int = 0
    num_pipeline_events_unparseable: int = 0
    num_pipeline_event_timestamps_unparseable: int = 0
    num_pipeline_updates_unparseable: int = 0
    num_pipeline_expectation_counts_unparseable: int = 0
    num_pipeline_expectations_inconclusive: int = 0
    num_expectation_assertions_emitted: int = 0
    num_expectation_run_events_emitted: int = 0
    num_pipeline_event_errors: int = 0
    pipelines_without_uc_target: LossyList[str] = field(default_factory=LossyList)

    num_catalogs_missing_name: int = 0
    num_schemas_missing_name: int = 0
    num_tables_missing_name: int = 0
    num_volume_files_list_failed: int = 0
    # Volume-file entries skipped because their path/name couldn't be resolved.
    num_volume_file_entries_unresolvable: int = 0
    # Volumes whose file walk stopped at volume_file_max_results (counts volumes,
    # not skipped files).
    num_volumes_file_limit_reached: int = 0
    num_volume_folders_emitted: int = 0
    num_volume_file_schemas_inferred: int = 0
    num_volume_file_schema_inference_failed: int = 0
    # Files skipped for schema inference because their extension is unsupported.
    num_volume_file_schema_skipped: int = 0
    # Files skipped for schema inference because they exceed volume_file_schema_max_bytes.
    num_volume_file_schema_too_large: int = 0
    num_federation_connections_list_failed: int = 0
    num_foreign_catalogs: int = 0
    num_federation_links_emitted: int = 0
    num_federation_links_failed: int = 0
    num_federation_targets_unresolved: int = 0
    num_federation_columns_backfilled: int = 0
    num_federation_columns_backfill_failed: int = 0
    num_federation_cll_skipped: int = 0
    num_federation_cll_edges_emitted: int = 0
    # Edges whose upstream uses the external dataset's original (e.g. v2) field path.
    num_federation_cll_edges_original_path: int = 0
    # Mirror columns with no matching external column, so no column edge.
    num_federation_cll_downstream_unmatched: int = 0
    federation_cll_downstream_unmatched_sample: LossyList[str] = field(
        default_factory=LossyList
    )
    num_federation_external_schema_fetch_failed: int = 0
    num_federation_property_defs_failed: int = 0
    num_ml_models_missing_name: int = 0
    num_columns_missing_name: int = 0
    num_queries_missing_info: int = 0
    num_queries_with_redacted_text: int = 0
    num_metric_views_yaml_parse_failures: int = 0
    num_metric_views_yaml_shape_invalid: int = 0
    num_metric_views_no_parseable_sources: int = 0
    num_metric_views_expr_parse_failures: int = 0
    num_metric_view_joins_skipped: int = 0
    num_metric_view_unresolved_qualifiers: int = 0
    num_metric_view_unparseable_sources: int = 0
    num_metric_view_skipped_dim_measure_entries: int = 0
    num_metric_view_entries_without_name: int = 0
    num_metric_view_duplicate_field_names: int = 0
    num_metric_view_duplicate_measure_names: int = 0
    num_metric_view_columns_metadata_invalid: int = 0
    num_metric_view_expr_empty_tree: int = 0
    num_metric_view_unresolved_measure_refs: int = 0
    num_metric_view_display_name_truncated: int = 0
    num_metric_view_synonyms_overflow: int = 0
    num_metric_view_synonyms_truncated: int = 0
    num_metric_view_synonyms_dropped_invalid: int = 0
    num_metric_view_format_unknown_subkeys: int = 0

    semantic_models_emitted: int = 0
    semantic_model_datasets_emitted: int = 0
    metrics_emitted: int = 0
    num_metric_views_semantic_model_failed: int = 0
    num_metric_view_dimensions_on_source_multi_alias: int = 0
    num_metric_view_relationships_skipped: int = 0
    num_metric_view_unknown_join_cardinality: int = 0
    num_metric_view_datasets_without_upstreams: int = 0
    num_metric_view_lineage_redirected: int = 0
    # Columns a measure reads that no dimension or join key of its logical
    # dataset exposes, so the metric has no column edge for them.
    num_metric_view_measure_columns_without_field: int = 0

    # Platform resource repository for automatic cache statistics via SupportsAsObj
    tag_urn_resolver_cache: Optional["UnityCatalogPlatformResourceRepository"] = None
