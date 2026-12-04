from dataclasses import dataclass, field
from typing import Dict, List, Optional

import pydantic
from pydantic import BaseModel, Field

from datahub.configuration.common import AllowDenyPattern, TransparentSecretStr
from datahub.configuration.source_common import (
    EnvConfigMixin,
    PlatformInstanceConfigMixin,
)
from datahub.ingestion.api.report import EntityFilterReport, Report
from datahub.ingestion.source.state.stale_entity_removal_handler import (
    StaleEntityRemovalSourceReport,
    StatefulStaleMetadataRemovalConfig,
)
from datahub.ingestion.source.state.stateful_ingestion_base import (
    StatefulIngestionConfigBase,
)
from datahub.utilities.stats_collections import TopKDict, int_top_k_dict


class Constant:
    """
    keys used in sigma plugin
    """

    # Rest API response key constants
    REFRESH_TOKEN = "refresh_token"
    ACCESS_TOKEN = "access_token"
    EMAIL = "email"
    ENTRIES = "entries"
    MEMBERID = "memberId"
    EDGES = "edges"
    DEPENDENCIES = "dependencies"
    SOURCE = "source"
    TARGET = "target"
    WORKSPACEID = "workspaceId"
    PATH = "path"
    NAME = "name"
    URL = "url"
    ELEMENTID = "elementId"
    ID = "id"
    PARENTID = "parentId"
    TYPE = "type"
    DATASET = "dataset"
    WORKBOOK = "workbook"
    BADGE = "badge"
    NEXTPAGE = "nextPage"
    NEXTPAGETOKEN = "nextPageToken"
    DATA_MODEL = "data-model"
    DATA_MODEL_ID = "dataModelId"

    # Source Config constants
    DEFAULT_API_URL = "https://aws-api.sigmacomputing.com/v2"


class WorkspaceCounts(BaseModel):
    workbooks_count: int = 0
    datasets_count: int = 0
    elements_count: int = 0
    pages_count: int = 0
    data_models_count: int = 0
    data_model_elements_count: int = 0

    def is_empty(self) -> bool:
        return (
            self.workbooks_count == 0
            and self.datasets_count == 0
            and self.elements_count == 0
            and self.pages_count == 0
            and self.data_models_count == 0
            and self.data_model_elements_count == 0
        )

    def as_obj(self) -> dict:
        return {
            "workbooks_count": self.workbooks_count,
            "datasets_count": self.datasets_count,
            "elements_count": self.elements_count,
            "pages_count": self.pages_count,
            "data_models_count": self.data_models_count,
            "data_model_elements_count": self.data_model_elements_count,
        }


class SigmaWorkspaceEntityFilterReport(EntityFilterReport):
    type: str = "workspace"

    workspace_counts: Dict[str, WorkspaceCounts] = Field(
        default_factory=dict,
        description="Counts of workbooks, datasets, elements and pages in each workspace.",
    )

    def increment_workbooks_count(self, workspace_id: str) -> None:
        if workspace_id not in self.workspace_counts:
            self.workspace_counts[workspace_id] = WorkspaceCounts()
        self.workspace_counts[workspace_id].workbooks_count += 1

    def increment_datasets_count(self, workspace_id: str) -> None:
        if workspace_id not in self.workspace_counts:
            self.workspace_counts[workspace_id] = WorkspaceCounts()
        self.workspace_counts[workspace_id].datasets_count += 1

    def increment_elements_count(self, workspace_id: str) -> None:
        if workspace_id not in self.workspace_counts:
            self.workspace_counts[workspace_id] = WorkspaceCounts()
        self.workspace_counts[workspace_id].elements_count += 1

    def increment_pages_count(self, workspace_id: str) -> None:
        if workspace_id not in self.workspace_counts:
            self.workspace_counts[workspace_id] = WorkspaceCounts()
        self.workspace_counts[workspace_id].pages_count += 1

    def increment_data_models_count(self, workspace_id: str) -> None:
        if workspace_id not in self.workspace_counts:
            self.workspace_counts[workspace_id] = WorkspaceCounts()
        self.workspace_counts[workspace_id].data_models_count += 1

    def increment_data_model_elements_count(self, workspace_id: str) -> None:
        if workspace_id not in self.workspace_counts:
            self.workspace_counts[workspace_id] = WorkspaceCounts()
        self.workspace_counts[workspace_id].data_model_elements_count += 1

    def as_obj(self) -> dict:
        return {
            "filtered": self.dropped_entities.as_obj(),
            "processed": self.processed_entities.as_obj(),
            "workspace_counts": {
                key: item.as_obj() for key, item in self.workspace_counts.items()
            },
        }


@dataclass
class ElementDmEdgeReport(Report):
    """Workbook-to-DM-element bridge counters. Matched by element name."""

    # Edge emitted as a unique chart input.
    resolved: int = 0
    # URN already present on the chart (e.g. diamond lineage).
    deduped: int = 0
    # Multiple elements share the name; deterministic pick.
    ambiguous: int = 0
    # DM ingested but name did not match (no edge; ChartInfo.inputs requires
    # Dataset URNs, not Container URNs).
    name_unmatched_but_dm_known: int = 0
    # Lineage node had no ``name``; distinct from the rename-miss counter.
    upstream_name_missing: int = 0
    # DM not in this run.
    unresolved: int = 0
    # Sigma places the DM-reference node only in ``edges[].source`` (not as a
    # ``dependencies`` key). We synthesize the upstream using the workbook
    # element's own ``name`` (Sigma's default mirrors the DM element name).
    synthesized_from_edge_only: int = 0


@dataclass
class SigmaSourceReport(StaleEntityRemovalSourceReport):
    workspaces: SigmaWorkspaceEntityFilterReport = field(
        default_factory=SigmaWorkspaceEntityFilterReport
    )
    non_accessible_workspaces_count: int = 0

    datasets: EntityFilterReport = EntityFilterReport.field(type="dataset")
    datasets_without_workspace: int = 0

    workbooks: EntityFilterReport = EntityFilterReport.field(type="workbook")
    workbooks_without_workspace: int = 0

    data_models: EntityFilterReport = EntityFilterReport.field(type="data_model")
    data_models_without_workspace: int = 0

    number_of_files_metadata: Dict[str, int] = field(default_factory=dict)
    empty_workspaces: List[str] = field(default_factory=list)

    # Sheet upstream skipped because the upstream element was filtered out
    # of the chart map (e.g. pivot-table blocked by page-element allowlist).
    num_filtered_sheet_upstreams: int = 0

    # Chart upstream node of type=dataset had ``name=None``. The SQL-bridge
    # cannot correlate it against a warehouse table, so the chart-to-Sigma-
    # dataset edge is skipped. Pre-PR this raised ValidationError; this
    # counter restores the observability signal.
    chart_dataset_upstream_name_missing: int = 0

    # Chart InputFields — one counter fires per chart column (not per formula ref).
    # The resolver (_resolve_chart_formula_upstream) is a pure predicate: it
    # returns a resolved (urn, field) pair or None; all counting happens in
    # _build_element_input_fields so every column lands in exactly one bucket.
    # Invariant: resolved + self_ref_fallback + skipped_parameter + skipped_sibling
    #            == total chart columns processed across the workbook.
    chart_input_fields_resolved: int = 0
    # Column emitted with self-referential schemaFieldUrn because no formula ref
    # resolved (includes: no-formula column, unresolvable ref, mixed param+real
    # where the real refs fail). Keeps V2 column list visible unconditionally.
    chart_input_fields_self_ref_fallback: int = 0
    # Column whose formula refs are exclusively parameter refs (e.g. [P_*]).
    chart_input_fields_skipped_parameter: int = 0
    # Column whose formula refs are exclusively bare sibling refs (e.g. [col]).
    chart_input_fields_skipped_sibling: int = 0
    # Extra InputFields emitted for columns whose formula resolves to more than
    # one distinct (upstream_urn, upstream_field) pair. The first resolved pair
    # is counted in chart_input_fields_resolved; each additional pair increments
    # this counter. Non-zero means some chart columns have multi-upstream lineage.
    chart_input_fields_multi_ref_extra: int = 0
    # Per ref: a ref source matching several workbook element or Data Model
    # upstream names that differ only in case, none picked by lineage or spelled
    # as the ref is, so it is refused (warehouse fallback skipped too).
    chart_input_fields_case_mismatch: int = 0
    # Per ref: the ref's column is absent from its upstream's known columns, or
    # matches only several case variants of it, so no edge is emitted.
    chart_input_fields_column_not_found: int = 0
    # Per ref: a 3+ segment ref that neither a known upstream schema nor a
    # join-chain reading resolved.
    chart_input_fields_multi_segment_refused: int = 0
    # Per ref: [JoinElement/.../Owner/Column] resolved to the owner, a sibling
    # of the Data Model join element the chart reads.
    chart_input_fields_join_chain_resolved: int = 0
    # Per ref: resolved to the one element with that name and column in a Data
    # Model the workbook loads, though not a declared upstream of the chart.
    chart_input_fields_loaded_dm_resolved: int = 0
    # Per column: a column computed only from sibling columns (and parameters)
    # that inherited their upstreams. Moves to resolved from skipped_sibling, or
    # from self_ref_fallback when its formula also has parameters.
    chart_input_fields_sibling_inherited: int = 0
    # Sub-category of chart_input_fields_resolved: no formula ref resolved by
    # name, but /workbooks/{id}/schema named another chart's column by id.
    chart_input_fields_recovered_from_schema: int = 0
    # /workbooks/{id}/schema calls that answered.
    workbook_schema_fetched: int = 0
    # /workbooks/{id}/schema failed; that workbook's charts keep their
    # self-referential columns.
    workbook_schema_fetch_failed: int = 0
    # /workbooks/{id}/schema not called: an earlier 410, or 403/404 from
    # several workbooks, before any call succeeded, said the endpoint is gone
    # or refused for this token.
    workbook_schema_skipped: int = 0
    # /workbooks/{id}/schema answered in a shape not recognised, or without an
    # element this run ingested, so which element renders a sheet cannot be
    # trusted; nothing is read.
    workbook_schema_incomplete: int = 0
    # Workbooks whose /columns pagination aborted partway through. InputFields
    # for those workbooks may be missing columns that appear after the failure.
    column_formulas_fetch_partial: int = 0

    # Workbook-lineage warehouse table index for chart formula resolution.
    # A chart's inputFields[].schemaFieldUrn was resolved against a warehouse
    # table entry in the merged (per-element + per-workbook) index. Sub-category
    # of chart_input_fields_resolved.
    chart_input_fields_warehouse_qualified: int = 0
    # Resolved specifically by an entry from the workbook-level index (not the
    # per-element SQL-parser index) — quantifies the added coverage beyond what
    # the SQL parser resolves per element.
    chart_input_fields_warehouse_qualified_via_workbook_index: int = 0
    # /v2/workbooks/{id}/lineage returned None (5xx / network error). 404 is
    # handled silently (workbook deleted since listing).
    chart_input_fields_warehouse_index_lookup_failed: int = 0
    # /v2/files/{inodeId} returned None for a workbook-lineage type=table inode.
    # Only incremented on first failure per inode — the /files cache is shared
    # with the DM element path.
    chart_input_fields_warehouse_table_lookup_failed: int = 0
    # /files path didn't parse as Connection Root/<SCHEMA> (Redshift) or Connection Root/<DB>/<SCHEMA> (Snowflake/Postgres).
    # Only incremented on first occurrence per inode — _files_path_unparseable_seen
    # is shared with the DM element path.
    chart_input_fields_warehouse_path_unparseable: int = 0
    # connectionId not in registry, or is_mappable=False, for a workbook-lineage
    # type=table entry.
    chart_input_fields_warehouse_unknown_connection: int = 0

    # Chart entity-level warehouse upstream — direct BFS type=table edges resolved to warehouse Dataset URNs via the workbook table index.
    chart_warehouse_upstream_emitted: int = 0
    chart_warehouse_table_name_unmatched: int = 0
    chart_warehouse_table_node_skipped: int = 0
    chart_warehouse_table_name_ambiguous: int = 0
    # Column-name bridge: Sigma display name -> warehouse-native name.
    chart_input_fields_warehouse_column_bridged: int = 0
    # Warehouse upstream resolved but no native name found; fell back to display name.
    chart_input_fields_warehouse_column_bridge_unresolved: int = 0
    # Two warehouse upstreams on the same element exposed the same display name
    # with different native names; first-written value is kept.
    chart_input_fields_column_native_names_collision: int = 0
    # Two DataModelElementUpstream entries on the same element share a display name
    # mapping to different DM URNs; first-resolved value is kept.
    chart_input_fields_dm_upstream_name_collision: int = 0

    # DM element emission / upstream resolution.
    data_model_elements_emitted: int = 0
    data_model_element_intra_upstreams: int = 0
    # Siblings added as upstreams by orphan recovery or a join-chain ref; not
    # in intra_upstreams, which counts what /lineage reported.
    data_model_element_intra_upstreams_recovered: int = 0
    # Union branches /lineage did not list, added as upstreams from /spec.
    data_model_element_union_upstreams_added: int = 0
    # Joined sides /lineage did not list, added as upstreams from /spec.
    data_model_element_join_key_upstreams_added: int = 0
    data_model_element_external_upstreams: int = 0
    # Split intentionally so operators can triage "upstream dataset
    # exists but wasn't ingested in this run" (typically a pattern
    # filter or missing read perm) vs "source_id shape we do not yet
    # parse" (cross-DM refs ahead of the follow-up PR, or a future
    # Sigma shape). ``data_model_element_upstreams_unresolved`` is
    # kept as an aggregate for dashboards that already read it.
    data_model_element_upstreams_unresolved_external: int = 0
    data_model_element_upstreams_unknown_shape: int = 0
    data_model_element_upstreams_unresolved: int = 0

    # Cross-DM element references (DM-A element pulls from DM-B). Success
    # counters bump once per unique upstream URN (diamonds deduped).
    # ``_resolved = _strict + _ambiguous + _single_element_fallback``
    # (``_ambiguous`` and ``_single_element_fallback`` are sub-shapes of
    # ``_resolved``; clean strict-name-match = _resolved - _ambiguous -
    # _single_element_fallback).
    # Failure counters bump per source_id (each is a distinct missing ref)
    # and also bump ``data_model_element_upstreams_unresolved``:
    # ``_name_unmatched_but_dm_known``: producer DM ingested, no name match
    #   (typically a consumer-side rename).
    # ``_dm_unknown``: producer DM not in this run.
    # ``_consumer_name_missing``: consumer element had a blank name; the
    #   name-bridge was never attempted.
    # ``_self_reference``: producer prefix matches the consuming DM (API
    #   payload anomaly; defensively skipped).
    data_model_element_cross_dm_upstreams_resolved: int = 0
    data_model_element_cross_dm_upstreams_ambiguous: int = 0
    data_model_element_cross_dm_upstreams_single_element_fallback: int = 0
    data_model_element_cross_dm_upstreams_name_unmatched_but_dm_known: int = 0
    data_model_element_cross_dm_upstreams_dm_unknown: int = 0
    data_model_element_cross_dm_upstreams_consumer_name_missing: int = 0
    data_model_element_cross_dm_upstreams_self_reference: int = 0

    # Personal-space / unlisted DMs discovered via /v2/dataModels/{urlId}.
    # ``_discovered``: an unlisted DM was fetched and added to the run.
    # ``_unresolved``: fetch returned non-200 (usually 403 / 404).
    # ``_rate_limited``: fetch returned 429 after the urllib3 retry budget
    #   was exhausted -- sub-count of ``_unresolved`` surfaced separately
    #   so operators can distinguish "Sigma is rate-limiting us" (transient,
    #   re-run the job) from "the DM is genuinely forbidden or deleted"
    #   (steady-state). ``_unresolved`` is still bumped for 429 so the
    #   aggregate stays accurate.
    data_model_external_references_discovered: int = 0
    data_model_external_reference_unresolved: int = 0
    data_model_external_reference_rate_limited: int = 0

    # /columns entries with ``elementId = None`` (DM-global calculations),
    # dropped because there is no element Dataset to attach them to.
    data_model_columns_without_element_dropped: int = 0

    # Two DMs claimed the same ``urlId`` bridge key. The first wins; the
    # second is skipped at emit time to avoid an unlinked orphan. Non-zero
    # means a reissued slug; see warning log for ``(dataModelId, urlId)``.
    data_models_bridge_key_collision: int = 0

    # Duplicate ``column.name`` on a single DM element, dropped to avoid
    # ``SchemaMetadata`` with duplicate ``fieldPath`` values.
    data_model_element_columns_duplicate_fieldpath_dropped: int = 0

    # DM element column-level lineage (FGL) counters.
    # Throughout: "DM" / "dm" = data model.
    # Intra-DM FGL only; total FGL = fgl_emitted + fgl_cross_dm_resolved.
    # Includes orphan-recovered edges (fgl_orphan_recovered).
    data_model_element_fgl_emitted: int = 0
    # Refs where multiple sibling candidates passed the /lineage filter;
    # sorted-first URN was chosen (matches collision precedent).
    data_model_element_fgl_collision_pick_first: int = 0
    # Refs whose source element is outside this DM; deferred to cross-DM resolution.
    data_model_element_fgl_cross_dm_deferred: int = 0
    # Warehouse-passthrough refs where columnId-based resolution failed.
    # Fires only when the columnId is inode-<url_id>/<COL> with url_id one of
    # the element's sources and it fails to resolve (/files miss, unmappable
    # connection), on a self-ref formula (element name == formula source), a
    # formula naming the warehouse table, or an empty formula. Not counted:
    # other columnIds, or an ingested Sigma Dataset. A Sigma Dataset excluded
    # by workspace_pattern still counts: the lookup does not record why it
    # returned nothing.
    # Note: semantics changed in this release — previously this counter fired on
    # every self-ref (a throughput signal); now it fires only on failure.
    data_model_element_fgl_warehouse_passthrough_deferred: int = 0
    # Warehouse-passthrough FGL emitted via columnId (inode-<url_id>/<COL>).
    # Covers the self-ref case, the case where the formula source is the
    # warehouse table name rather than the element name, and a column with an
    # empty formula.
    data_model_element_fgl_warehouse_resolved: int = 0
    # FGL emitted for a ref naming a warehouse table the element reads, for a
    # column with no inode-<url_id>/<COL> columnId.
    data_model_element_fgl_warehouse_table_name_resolved: int = 0
    # Such refs left without that edge, once per column and ref: the name
    # may mean something else (or a Data Model the element reads was not
    # loaded), the ref has three parts, the connection is unmappable, or the
    # column would be a guess on a case-preserving platform or no plain
    # identifier. A declined ref may also count in cross_dm_deferred.
    data_model_element_fgl_warehouse_table_name_declined: int = 0
    # Refs whose source element is in this DM but not listed as an upstream by
    # /lineage, whose cross-DM rescue (_try_emit_self_named_cross_dm_fgl) found
    # no match, and that orphan recovery declined (see
    # _recover_orphan_intra_dm_ref for the reasons). Dropped to avoid orphan
    # FGL the UI silently rejects.
    data_model_element_fgl_dropped_orphan_upstream: int = 0
    # Refs whose column name has no matching fieldPath in the upstream element's
    # schema; dropped to avoid a dangling schemaField URN.
    data_model_element_fgl_dropped_unknown_upstream_column: int = 0
    # Refs to an intra-DM sibling Sigma's /lineage did not list, emitted because
    # that sibling alone owns the referenced column. Inferred, not reported by
    # Sigma, so counted apart from the edges /lineage backs, and emitted with a
    # lower confidenceScore. Counts edges, not refs.
    data_model_element_fgl_orphan_recovered: int = 0
    # Union output-column edges read from /spec, one per branch.
    data_model_element_fgl_union_resolved: int = 0
    # Union branch edges /spec named that could not be matched to an ingested
    # element and column, plus output refs on a union whose /spec is not
    # trusted (unknown schemaVersion, misaligned branches); and branches that
    # are a warehouse table or another Data Model's element, not mapped yet.
    data_model_element_fgl_union_unresolved: int = 0
    data_model_element_fgl_union_branch_unmapped: int = 0
    # Join-key edges read from /spec: the other side of a join predicate an
    # existing edge reaches.
    data_model_element_fgl_join_key_resolved: int = 0
    # Join predicates /spec named whose side could not be matched to an
    # ingested element and column; and predicates with a side that is a
    # warehouse table or another Data Model's element, not mapped yet. Counted
    # once per Data Model.
    data_model_join_key_partner_unresolved: int = 0
    data_model_join_key_partner_unmapped: int = 0
    # Join predicates with a side that transforms its column (``Left([A], 3)``),
    # so the two columns match on values without being the same column.
    data_model_join_key_partner_transformed: int = 0
    # Join elements that join one source more than once, or have a side that
    # cannot be read, so their keys cannot be told apart; they add no join-key
    # edges. Counted once per Data Model.
    data_model_join_key_repeated_side_skipped: int = 0
    # Edges from a `[JoinElement/.../Owner/Column]` ref to the element joined
    # in, de-duplicated. A ref that does not resolve keeps the first-slash
    # reading's outcome and counter.
    data_model_element_fgl_join_chain_resolved: int = 0
    # Data Models whose /spec could not be fetched (see the warning for why),
    # and those whose /spec did not match the shape the parser expects, so
    # what is read from it may be incomplete until the connector is updated.
    data_model_spec_fetch_failed: int = 0
    # /spec not called: an earlier 410, or 403/404 from several Data Models,
    # before any call succeeded.
    data_model_spec_skipped: int = 0
    data_model_spec_drift_detected: int = 0
    # Refs whose listed upstream element came back with no columns, so the column
    # could not be checked; usually a /columns fetch that failed partway.
    # /columns is one list across all elements, so an abort leaves every
    # element on the unread pages empty and only the one straddling the break
    # partial; refs to a partial element land in
    # dropped_unknown_upstream_column. An unlisted sibling with no columns
    # blocks orphan recovery instead (dropped_orphan_upstream).
    data_model_element_fgl_upstream_schema_unavailable: int = 0
    # Cross-DM FGL counters (DM = data model throughout).
    # Refs resolved via global bridge index and emitted as cross-DM FGL.
    # Resolution uses entity-level upstreams as a soft collision tiebreaker,
    # not a hard gate — a resolved entry does not imply entity-level confirmation.
    data_model_element_fgl_cross_dm_resolved: int = 0
    # Refs where multiple cross-DM candidates share a name; sorted-first URN chosen.
    data_model_element_fgl_cross_dm_collision_pick_first: int = 0
    # Cross-DM refs whose column is absent from the resolved upstream element's schema.
    data_model_element_fgl_cross_dm_dropped_unknown_upstream_column: int = 0

    # Entries dropped as duplicates by the pagination-level natural-key
    # dedup in ``_paginated_entries`` / lineage raw dedup. Normally 0;
    # non-zero indicates an echoed pagination cursor or server-side
    # overlap between pages -- correctness is preserved (no double
    # emission) but the signal is surfaced here so operators can spot it.
    pagination_duplicate_entries_dropped: int = 0
    # Entries dropped by per-endpoint ``ValidationError`` handling. Only
    # the first ``_MAX_MALFORMED_WARNINGS_PER_ENDPOINT`` rows per endpoint
    # emit a user-visible warning to prevent report flooding on a
    # vendor-wide regression; this counter captures the rest.
    pagination_malformed_entries_dropped: int = 0
    # Paginated calls that aborted partway, losing every entry after the
    # failure point. The warnings all group under one title, so without this
    # the report shows one warning however many endpoints were truncated.
    pagination_aborted: int = 0

    # Failed Sigma API calls by HTTP status, or by exception class when there
    # is no response (hence ..._or_error). Sourced from ``_log_http_error``,
    # so NOT a total: the handlers that already emit their own entry with a
    # status in it skip it rather than report the same failure twice.
    api_call_failures_by_status_or_error: Dict[str, int] = field(default_factory=dict)
    # The same failures keyed by Sigma's own ``code``, which is the actionable
    # one: a single 400 covers a deleted warehouse object (inode_archived), a
    # broken model (invalid_request) and the customer's own SQL failing
    # (warehouse_query_failed_user_error). TopKDict because the key is
    # server-controlled: it prints the top 10 plus a rollup, and keeps the
    # rest.
    api_call_failures_by_sigma_code: TopKDict[str, int] = field(
        default_factory=int_top_k_dict
    )
    # RUN-WIDE calls whose failure removes entities from the emitted set.
    # A failure, not a warning: the framework suppresses soft-deletion only
    # when the source reports one.
    entity_enumeration_failed: int = 0
    # The same failure scoped to ONE parent: a workbook's pages, a page's
    # elements, a Data Model's elements, or a workspace or file-path lookup.
    # Counted, not failed -- the framework guard is run-wide, so failing here
    # would freeze soft-deletion tenant-wide for one flaky call. The unit is
    # DISTINCT PARENTS; both lookup paths dedupe on their own counted-set.
    #
    # RESIDUAL RISK, accepted: with ingest_shared_entities False a failed
    # workspace lookup drops that workspace's content and the run still
    # passes, so it is soft-deleted, with only fail_safe_threshold behind it.
    # Reached only for workspaces MISSING from the /workspaces listing.
    child_entity_listing_failed: int = 0

    element_dm_edge: ElementDmEdgeReport = field(default_factory=ElementDmEdgeReport)

    # DM customSQL element SQL parsing counters.
    # Elements skipped before aggregator registration (no definition, missing /
    # unknown connection, unsupported platform, duplicate source_id).
    dm_customsql_skipped: int = 0
    dm_customsql_aggregator_invocations: int = 0
    dm_customsql_aggregator_invocation_errors: int = 0
    dm_customsql_parse_failed: int = 0
    dm_customsql_upstream_emitted: int = 0
    dm_customsql_column_lineage_emitted: int = 0
    # FGL downstream fields dropped because the SQL column name had no matching
    # Sigma display column (formula ref absent or element name mismatch).
    dm_customsql_fgl_downstream_unmapped: int = 0
    # Elements whose col mapping was populated (at least partially) via the
    # columnId path rather than formula bracket refs alone.  Non-zero confirms
    # the passthrough-column bridge is active.
    dm_customsql_col_mapping_via_columnid: int = 0
    # columnIds that could not be used as SQL column names (per-column encounter).
    # Fired for bare non-UPPER_SNAKE identifiers, non-inode slash-shaped IDs, and
    # inode entries with an empty native part.  Non-zero on Snowflake means the DM
    # has composition-formula columns (expected); non-zero on other warehouses may
    # indicate unrecognised columnId formats.  Falls back to formula-ref path.
    dm_customsql_col_mapping_columnid_rejected: int = 0

    # Workbook customSQL chart SQL parsing counters (mirrors dm_customsql_* set).
    workbook_customsql_skipped: int = 0
    workbook_customsql_aggregator_invocations: int = 0
    workbook_customsql_aggregator_invocation_errors: int = 0
    workbook_customsql_parse_failed: int = 0
    workbook_customsql_upstream_emitted: int = 0
    workbook_customsql_column_lineage_emitted: int = 0
    workbook_customsql_fgl_downstream_unmapped: int = 0

    # Connection registry counters.
    # Records whose Sigma type mapped to a known DataHub platform.
    connections_resolved: int = 0
    # Records whose Sigma type is not in the platform map -- non-zero is a
    # signal to extend SIGMA_TYPE_TO_DATAHUB_PLATFORM_MAP.
    connections_unmappable_type: int = 0
    # Records dropped because they had no connectionId / id field.
    connections_skipped_missing_id: int = 0
    # Records whose connectionId collided with one already seen; later
    # records overwrite earlier ones in by_id.
    connections_duplicate_id: int = 0

    # DM element -> warehouse table UpstreamLineage counters.
    # Success: one per unique warehouse upstream URN emitted (post-dedup).
    dm_element_warehouse_upstream_emitted: int = 0
    # connectionId not in registry, or registry record has is_mappable=False.
    # Note: this counter overlaps with data_model_element_upstreams_unresolved_external
    # when both warehouse and SD resolution fail for the same source_id — the
    # same edge is tallied in both buckets (warehouse failure sub-category +
    # aggregate unresolved). This is intentional: the new counter sub-categorizes
    # rather than replaces the existing one.
    dm_element_warehouse_unknown_connection: int = 0
    # /files/{inodeId} returned non-200 or raised an exception (first attempt
    # per inode only; cache hits of a prior failure are not double-counted).
    dm_element_warehouse_table_lookup_failed: int = 0
    # Sub-bucket of table_lookup_failed: /files returned 429 after retries.
    dm_element_warehouse_table_lookup_rate_limited: int = 0
    # /files path could not be parsed as Connection Root/<DB>/<SCHEMA>.
    dm_element_warehouse_path_unparseable: int = 0
    # type=table lineage entry missing inodeId or name; skipped to avoid
    # emitting a malformed URN.
    dm_element_warehouse_table_entry_incomplete: int = 0
    # A table an element names but its Data Model's /lineage omits, resolved
    # to its connection via /files/{urlId} and /connections/paths/{inodeId}.
    # An unmappable connection still yields no edge (unknown_connection above).
    # Once per distinct urlId.
    dm_element_warehouse_resolved_by_url_id: int = 0
    # /files/{urlId} returned 404: deleted, or not visible to this token.
    dm_element_warehouse_url_id_unresolvable: int = 0
    # /files/{urlId} failed otherwise (429, 5xx, exception, unusable body);
    # each is also a warning. A /connections/paths failure after it counts as
    # connection_path_lookup_failed instead.
    dm_element_warehouse_url_id_lookup_failed: int = 0

    # --- Sigma Dataset -> warehouse table, via /datasets/{id}/sources ---
    # Replaces the SQL-name match that Sigma's 2026-09-15 dataset deprecation
    # broke (a dataset-backed element's /query now returns 200 with no SQL).
    # The dataset_* counters below are per Sigma Dataset, never per
    # referencing element. connection_path_* are per warehouse table, and
    # dataset_sources_endpoint_removed is effectively once per run.
    #
    # Datasets whose warehouse table(s) were recovered through this route.
    dataset_warehouse_upstream_from_inode: int = 0
    # Datasets whose /sources listed no type=table entry: a CSV upload, a
    # dataset-on-dataset, or a custom-SQL dataset. Not an error.
    dataset_warehouse_no_table_sources: int = 0
    # A /sources entry named a table but could not be used: not a JSON object,
    # or a type=table entry with no inodeId. Mirrors
    # dm_element_warehouse_table_entry_incomplete. Counted per entry, and kept
    # out of no_table_sources, which is documented as the benign case.
    dataset_warehouse_table_entry_incomplete: int = 0
    # /datasets/{id}/sources returned non-200, raised, or was not a JSON list.
    dataset_sources_lookup_failed: int = 0
    # Sub-bucket of the above: 429 after retries.
    dataset_sources_lookup_rate_limited: int = 0
    # Sub-bucket of dataset_sources_lookup_failed: /sources could not resolve one
    # dataset (404, or the 409 inode_archived Sigma actually returns), i.e. it was
    # deleted, archived or re-permissioned after the listing.
    dataset_sources_not_found: int = 0
    # 1 once the endpoint is concluded to be removed: a 410, or a 404/409 that a
    # re-probe confirms (of a known-good dataset, or of the dataset API itself
    # before anything has succeeded). Set at most once per run.
    dataset_sources_endpoint_removed: int = 0
    # Datasets skipped without a request because the endpoint was already
    # latched as removed. Shows how much lineage the latch cost.
    dataset_sources_skipped_endpoint_gone: int = 0
    # /connections/paths/{inodeId} failed or returned an unusable body, so the
    # table could not be tied to a connection. Also counts a failure on the
    # Data Model urlId route.
    connection_path_lookup_failed: int = 0
    # Sub-bucket of the above: 429 after retries.
    connection_path_lookup_rate_limited: int = 0
    # The table's connectionId is absent from the connection registry or is
    # not mappable to a DataHub platform. Mirrors
    # dm_element_warehouse_unknown_connection for this route.
    dataset_warehouse_unknown_connection: int = 0
    # An element reads a Sigma Dataset that /v2/datasets did not return, so its
    # datasetId is unknown and /sources cannot be called. Usually
    # workspace_pattern excludes that dataset's workspace -- unless
    # datasets_listing_failed is also set, in which case the listing itself
    # failed and every referenced dataset lands here.
    dataset_warehouse_unlisted_dataset: int = 0
    # /v2/datasets could not be listed. The per-listing breakdown of
    # entity_enumeration_failed: both fire, the aggregate driving the
    # stale-removal guard and this one telling sigma.py which listing died.
    # Without it the lineage loss looks like a workspace_pattern choice
    # rather than the deprecated endpoint going away.
    datasets_listing_failed: int = 0
    # Datasets present in the listing but dropped because /files metadata was
    # missing for them. _get_files_metadata returning {} drops every dataset
    # without raising, so this distinguishes that from a workspace_pattern
    # exclusion when a dataset later turns out to be unresolvable.
    datasets_dropped_missing_file_metadata: int = 0


class WarehouseConnectionConfig(PlatformInstanceConfigMixin, EnvConfigMixin):
    """Per-connection env / platform_instance overrides for warehouse URN construction.

    Maps a Sigma connectionId to the env and platform_instance of the
    corresponding DataHub warehouse connector run.  When a connection is not
    listed, the Sigma source's own env is used and platform_instance defaults
    to None — correct for single-env, single-instance deployments but
    produces dangling lineage for multi-env or multi-instance setups.
    """

    default_database: Optional[str] = pydantic.Field(
        default=None,
        description=(
            "Default database name for this connection. Used (a) to fill the "
            "database layer when Sigma's /files path omits it (e.g. Redshift: "
            "'Connection Root/SCHEMA') and (b) as the SQL parser fallback when "
            "customSQL definitions reference unqualified tables. Set this to the "
            "database name the warehouse connector uses so the emitted URNs match "
            "(e.g. 'dev' to produce 'dev.public.table')."
        ),
    )

    default_schema: Optional[str] = pydantic.Field(
        default=None,
        description=(
            "Default schema name for this connection. Used as the SQL parser "
            "fallback when customSQL definitions reference unqualified tables. "
            "Required for warehouses where Sigma's connection record does not "
            "include a schema field."
        ),
    )
    convert_urns_to_lowercase: bool = pydantic.Field(
        default=True,
        description=(
            "Whether to lower-case warehouse identifiers when constructing "
            "Dataset URNs. Must match the convert_urns_to_lowercase setting "
            "used by the corresponding warehouse connector recipe. Defaults "
            "to True (matching the Snowflake connector default). Set to False "
            "if the warehouse source was ingested with "
            "convert_urns_to_lowercase: false."
        ),
    )


class PlatformDetail(PlatformInstanceConfigMixin, EnvConfigMixin):
    data_source_platform: str = pydantic.Field(
        description="A chart's data sources platform name.",
    )
    default_db: Optional[str] = pydantic.Field(
        default=None,
        description="Default database name to use when parsing SQL queries. "
        "Used to generate fully qualified table URNs (e.g., 'prod' for 'prod.public.table').",
    )
    default_schema: Optional[str] = pydantic.Field(
        default=None,
        description="Default schema name to use when parsing SQL queries. "
        "Used to generate fully qualified table URNs (e.g., 'public' for 'prod.public.table').",
    )


class SigmaSourceConfig(
    StatefulIngestionConfigBase, PlatformInstanceConfigMixin, EnvConfigMixin
):
    api_url: str = pydantic.Field(
        default=Constant.DEFAULT_API_URL, description="Sigma API hosted URL."
    )
    client_id: str = pydantic.Field(description="Sigma Client ID")
    client_secret: TransparentSecretStr = pydantic.Field(
        description="Sigma Client Secret"
    )
    # Sigma workspace identifier
    workspace_pattern: AllowDenyPattern = pydantic.Field(
        default=AllowDenyPattern.allow_all(),
        description="Regex patterns to filter Sigma workspaces in ingestion."
        "Mention 'My documents' if personal entities also need to ingest.",
    )
    ingest_owner: Optional[bool] = pydantic.Field(
        default=True,
        description="Ingest Owner from source. This will override Owner info entered from UI.",
    )
    ingest_shared_entities: Optional[bool] = pydantic.Field(
        default=False,
        description="Whether to ingest the shared entities or not.",
    )
    extract_lineage: Optional[bool] = pydantic.Field(
        default=True,
        description="Whether to extract lineage of workbook's elements and datasets or not.",
    )
    workbook_lineage_pattern: AllowDenyPattern = pydantic.Field(
        default=AllowDenyPattern.allow_all(),
        description="Regex patterns to filter workbook's elements and datasets lineage in ingestion."
        "Requires extract_lineage to be enabled.",
    )
    chart_sources_platform_mapping: Dict[str, PlatformDetail] = pydantic.Field(
        default={},
        description="A mapping of the sigma workspace/workbook/chart folder path to all chart's data sources platform details present inside that folder path.",
    )
    connection_to_platform_map: Dict[str, WarehouseConnectionConfig] = pydantic.Field(
        default_factory=dict,
        description=(
            "Per-connection env / platform_instance overrides for warehouse URN "
            "construction from DM element lineage. Keys are Sigma connectionIds "
            "(visible in the Sigma admin UI or /v2/connections response). "
            "When a connection is not listed, the Sigma source's own env is used "
            "and platform_instance defaults to None, which is correct for "
            "single-env, single-instance deployments. For multi-env or "
            "multi-instance warehouse setups, add an entry here so the emitted "
            "UpstreamLineage edge points at the URN the warehouse connector "
            "actually produced."
        ),
    )
    stateful_ingestion: Optional[StatefulStaleMetadataRemovalConfig] = pydantic.Field(
        default=None, description="Sigma Stateful Ingestion Config."
    )
    workbook_pattern: AllowDenyPattern = pydantic.Field(
        default=AllowDenyPattern.allow_all(),
        description="Regex patterns to filter Sigma workbook names in ingestion.",
    )
    ingest_datasets: bool = pydantic.Field(
        default=True,
        description="Whether to ingest Sigma Datasets. Sigma ended dataset "
        "support on 2026-09-15, so ``/v2/datasets`` is on a removal path. Set "
        "this to ``False`` once that endpoint has gone for your tenant: the "
        "call is not made and the run stops failing. Sigma Datasets a "
        "previous run emitted are then soft-deleted. Data Model elements "
        "that read one lose that upstream edge; workbook elements are "
        "linked straight to the warehouse table when their SQL names it.",
    )
    ingest_data_models: bool = pydantic.Field(
        default=True,
        description="Whether to ingest Sigma Data Models. Each Data Model is emitted "
        "as a Container with one Dataset per element inside it (plus per-element "
        "``SchemaMetadata`` and, when ``extract_lineage`` is also enabled, "
        "``UpstreamLineage``). Enabling this issues ``/dataModels/{id}/elements`` and "
        "``/columns`` calls per Data Model unconditionally; the ``/lineage`` call is "
        "only issued when ``extract_lineage`` is also ``True`` (so users who opt out "
        "of lineage at the workbook surface don't get a lineage endpoint hit under a "
        "different flag).",
    )
    resolve_chart_refs_from_workbook_schema: bool = pydantic.Field(
        default=True,
        description="Give a chart column that no formula reference resolves "
        "to by name column lineage from Sigma's workbook schema "
        "(``/v2/workbooks/{id}/schema``), which names the referenced column by "
        "id. Costs at most one call per workbook that has such a column. "
        "Sigma has deprecated that endpoint; set this to ``False`` to stop "
        "calling it, and those columns keep pointing at themselves. Requires "
        "extract_lineage to be enabled.",
    )
    extract_data_model_spec_lineage: bool = pydantic.Field(
        default=True,
        description="Whether to read each Data Model's ``/dataModels/{id}/spec`` "
        "for column lineage a formula cannot express. A union element's column "
        "formula names the union's output, not a branch, so without ``/spec`` "
        "no branch gets column lineage; with it, each column reading an output "
        "gets an edge from every branch in the same Data Model (score 1.0). A "
        "join's output column names one side, so with ``/spec`` a column of "
        "the join element that reads a join key also gets the other side's key "
        "(score 0.7, or 0.6 for an outer join, since a join states equality "
        "rather than a copy), marked with transformOperation ``JOIN_KEY``. "
        "Only keys where both sides are a bare ``[Col]`` count; a transformed "
        "side such as ``Left([Zip], 3)`` adds no edge. Elements built on the "
        "join get no join-key edges of their own. Keys chained inside the join "
        "are followed: with A = B and B = C, a column reading A's key gets B's "
        "and C's. A join that joins one source twice, or has a side that cannot "
        "be read, adds no join-key edges, since its keys cannot be told apart. "
        "Costs one API call per Data Model, which needs the same access as "
        "reading its elements. A failed call is counted and reported, with "
        "each model's status, and never fails the run. Requires ``ingest_data_models`` and ``extract_lineage``.",
    )
    data_model_pattern: AllowDenyPattern = pydantic.Field(
        default=AllowDenyPattern.allow_all(),
        description="Regex patterns to filter Sigma Data Model names in ingestion. "
        "Requires ingest_data_models to be enabled.",
    )
    max_personal_dm_discovery_rounds: int = pydantic.Field(
        default=20,
        ge=1,
        description="Belt-and-braces safety cap on the number of passes the "
        "personal-space Data Model discovery loop is allowed to make. Each "
        "pass fetches ``/v2/dataModels/{urlId}`` for every newly-seen "
        "cross-DM ``<urlId>`` prefix; the loop terminates naturally when "
        "``unresolved_seen`` plateaus (monotonically growing set), so under "
        "a well-behaved API this cap is never hit. Must be ``>= 1`` -- set "
        "``ingest_shared_entities: False`` (or leave it at the default) if "
        "the goal is to disable personal-space discovery entirely; ``0`` / "
        "negative values are rejected because the first pass is required "
        "to prepopulate the bridge maps for listed DMs. Exists to protect "
        "against pathological Sigma payloads (e.g. a chain of personal-space "
        "DMs that keep referencing newly-discovered personal-space DMs) by "
        "breaking with a ``SourceReport.warning`` instead of looping "
        "unbounded.",
    )
