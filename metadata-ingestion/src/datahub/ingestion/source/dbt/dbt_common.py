import hashlib
import logging
import re
import warnings
from abc import abstractmethod
from collections import Counter, defaultdict
from copy import deepcopy
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import auto
from functools import cached_property, partial
from typing import (
    Any,
    Dict,
    FrozenSet,
    Iterable,
    Iterator,
    List,
    Literal,
    Mapping,
    Optional,
    Pattern,
    Sequence,
    Set,
    Tuple,
    Type,
    TypeVar,
    Union,
)

import dateutil.parser
import more_itertools
import pydantic
from packaging import version as packaging_version
from pydantic import field_validator, model_validator
from pydantic.fields import Field

from datahub.api.entities.dataprocess.dataprocess_instance import (
    DataProcessInstance,
    InstanceRunResult,
)
from datahub.configuration.common import (
    AllowDenyPattern,
    ConfigEnum,
    ConfigModel,
    ConfigurationError,
    ConfigurationWarning,
)
from datahub.configuration.source_common import (
    EnvConfigMixin,
    LowerCaseDatasetUrnConfigMixin,
    PlatformInstanceConfigMixin,
)
from datahub.configuration.validate_field_deprecation import pydantic_field_deprecated
from datahub.configuration.validate_field_removal import pydantic_removed_field
from datahub.emitter import mce_builder
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.decorators import (
    SourceCapability,
    SupportStatus,
    capability,
    config_class,
    platform_name,
    support_status,
)
from datahub.ingestion.api.incremental_lineage_helper import (
    IncrementalLineageConfigMixin,
    convert_upstream_lineage_to_patch,
)
from datahub.ingestion.api.source import MetadataWorkUnitProcessor
from datahub.ingestion.api.source_helpers import auto_workunit
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.graph.client import DataHubGraph
from datahub.ingestion.graph.openapi import RelationshipDirection
from datahub.ingestion.source.common.semantic_model_gate import (
    SemanticModelEmissionReport,
    resolve_and_report_emission,
)
from datahub.ingestion.source.common.subtypes import DatasetSubTypes
from datahub.ingestion.source.dbt.dbt_tests import (
    ContractRunClassification,
    DBTFreshnessInfo,
    DBTTest,
    DBTTestResult,
    ExistingAssertionNote,
    classify_contract_model_run,
    is_passing_test_result,
    make_assertion_from_freshness,
    make_assertion_from_test,
    make_assertion_note_from_test,
    make_assertion_result_from_freshness,
    make_assertion_result_from_model,
    make_assertion_result_from_test,
    make_contract_assertion_info,
    make_custom_assertion_info,
    select_test_results_to_emit,
)
from datahub.ingestion.source.dremio.dremio_naming import (
    DBT_DREMIO_NO_SCHEMA,
    DbtDremioSchemaResolver,
    dremio_dataset_name,
    is_dremio_platform,
)
from datahub.ingestion.source.sql.sql_types import resolve_sql_type
from datahub.ingestion.source.state.entity_removal_state import GenericCheckpointState
from datahub.ingestion.source.state.stale_entity_removal_handler import (
    StaleEntityRemovalHandler,
    StaleEntityRemovalSourceReport,
    StatefulStaleMetadataRemovalConfig,
    auto_stale_entity_removal,
)
from datahub.ingestion.source.state.stateful_ingestion_base import (
    StatefulIngestionConfigBase,
    StatefulIngestionSourceBase,
)
from datahub.ingestion.workunit_processors.auto_lowercase_urns import (
    recipe_convert_urns_to_lowercase,
)
from datahub.ingestion.workunit_processors.auto_stale_entity_removal import (
    AutoStaleEntityRemovalProcessor,
)
from datahub.metadata.com.linkedin.pegasus2avro.common import (
    AuditStamp,
    GlossaryTermAssociation,
)
from datahub.metadata.com.linkedin.pegasus2avro.dataset import (
    DatasetLineageTypeClass,
    FineGrainedLineage,
    FineGrainedLineageDownstreamType,
    FineGrainedLineageUpstreamType,
    UpstreamClass,
)
from datahub.metadata.com.linkedin.pegasus2avro.schema import (
    MySqlDDL,
    NullTypeClass,
    SchemaField,
    SchemaFieldDataType,
    SchemaMetadata,
)
from datahub.metadata.schema_classes import (
    AssertionInfoClass,
    AssertionNoteClass,
    AssertionResultTypeClass,
    AssertionStdAggregationClass,
    AssertionStdOperatorClass,
    AssertionStdParameterClass,
    AssertionStdParametersClass,
    AssertionStdParameterTypeClass,
    AuditStampClass,
    BrowsePathEntryClass,
    BrowsePathsV2Class,
    ChangeAuditStampsClass,
    ContainerClass,
    DashboardInfoClass,
    DataContractPropertiesClass,
    DataContractStateClass,
    DataContractStatusClass,
    DataPlatformInstanceClass,
    DataQualityContractClass,
    DatasetAssertionScopeClass,
    DatasetProfileClass,
    DatasetPropertiesClass,
    DomainsClass,
    GlobalTagsClass,
    GlossaryTermsClass,
    OwnerClass,
    OwnershipClass,
    OwnershipSourceTypeClass,
    OwnershipTypeClass,
    PartitionSpecClass,
    PartitionTypeClass,
    QueryLanguageClass,
    QueryPropertiesClass,
    QuerySourceClass,
    QueryStatementClass,
    QuerySubjectClass,
    QuerySubjectsClass,
    SiblingsClass,
    StatusClass,
    StructuredPropertiesClass,
    SubTypesClass,
    SystemMetadataClass,
    TagAssociationClass,
    UpstreamLineageClass,
    ViewPropertiesClass,
    _Aspect,
)
from datahub.metadata.urns import (
    DashboardUrn,
    DatasetUrn,
    QueryUrn,
    SchemaFieldUrn,
    TagUrn,
)
from datahub.specific.dataset import DatasetPatchBuilder
from datahub.sql_parsing._models import _TableName
from datahub.sql_parsing.schema_resolver import SchemaInfo, SchemaResolver
from datahub.sql_parsing.sqlglot_lineage import (
    SqlParsingDebugInfo,
    SqlParsingResult,
    infer_output_schema,
    sqlglot_lineage,
)
from datahub.sql_parsing.sqlglot_utils import (
    detach_ctes,
    parse_statements_and_pick,
    try_format_query,
)
from datahub.utilities.groupby import groupby_unsorted
from datahub.utilities.lossy_collections import LossyList
from datahub.utilities.mapping import Constants, OperationProcessor
from datahub.utilities.server_config_util import ServiceFeature
from datahub.utilities.str_enum import StrEnum
from datahub.utilities.time import datetime_to_ts_millis
from datahub.utilities.topological_sort import topological_sort
from datahub.utilities.urns.error import InvalidUrnError
from datahub.utilities.urns.field_paths import get_simple_field_path_from_v2_field_path
from datahub.utilities.urns.urn import Urn
from datahub.utilities.urns.urn_iter import lowercase_dataset_urn

logger = logging.getLogger(__name__)
DBT_PLATFORM = "dbt"

# dbt's own node type for a `semantic_models:` entry. Also the first segment of
# its unique id, and so of the dataset name this connector gives it.
DBT_NODE_TYPE_SEMANTIC_MODEL = "semantic_model"


class _TwoTierSchemaResolver(SchemaResolver):
    """SchemaResolver for dbt with include_database_name=False.

    With include_database_name=False all URNs are registered as schema.table
    (2-part), but dbt compiled SQL running on Trino/Athena references tables as
    catalog.schema.table (3-part). Since no 3-part URN is ever registered, the
    catalog component is stripped before every lookup so the resolved URN always
    matches the 2-part URN that dbt and target_platform_urn_to_dbt_name use.
    """

    def resolve_table(self, table: _TableName) -> Tuple[str, Optional[SchemaInfo]]:
        # All URNs are 2-part — strip any catalog prefix before lookup.
        return super().resolve_table(table.model_copy(update={"database": None}))


_DBT_EXECUTOR_ACTOR = mce_builder.make_user_urn("dbt_executor")
_DBT_MAX_SQL_LENGTH = 1 * 1024 * 1024  # 1MB
_TARGET_PLATFORM_PREFETCH_ASPECT_NAMES = [
    BrowsePathsV2Class.ASPECT_NAME,
    ContainerClass.ASPECT_NAME,
    DatasetPropertiesClass.ASPECT_NAME,
]
_TARGET_PLATFORM_PREFETCH_CHUNK_SIZE = 200
_ASSERTION_NOTE_PREFETCH_CHUNK_SIZE = 200
# dbt added a top-level `description:` on data tests in 1.9.
_DBT_TEST_DESCRIPTION_MIN_VERSION = (1, 9)


# (database, schema) as spelled in the dbt manifest, folded the same way the
# dataset urn is, so a source declared `Analytics` and a model declared
# `analytics` resolve to the same warehouse container.
SiblingContainerKey = Tuple[Optional[str], Optional[str]]


@dataclass
class _TargetPlatformAspects:
    """The subset of a target-platform entity's aspects the prefetch reads.

    Typed so a mismatch between an aspect name and its expected type (three
    aspect types keyed by string in the prefetch response) is a mypy error
    rather than something only caught at runtime.

    ``*_written_here`` records whether this source wrote the aspect on an
    earlier run, so its own output is not mistaken for evidence about the
    warehouse. See ``_written_by_this_pipeline``.
    """

    browse_path: Optional[BrowsePathsV2Class] = None
    container: Optional[ContainerClass] = None
    properties: Optional[DatasetPropertiesClass] = None
    browse_path_written_here: bool = False
    container_written_here: bool = False


_PrefetchedAspectT = TypeVar("_PrefetchedAspectT")


def _get_prefetched_aspect(
    aspects: Dict[str, Tuple[Any, Any]], aspect_class: Type[_PrefetchedAspectT]
) -> Optional[_PrefetchedAspectT]:
    entry = aspects.get(aspect_class.ASPECT_NAME)  # type: ignore[attr-defined]
    return entry[0] if entry is not None else None


def _get_prefetched_system_metadata(
    aspects: Dict[str, Tuple[Any, Any]], aspect_class: Type[Any]
) -> Optional[SystemMetadataClass]:
    entry = aspects.get(aspect_class.ASPECT_NAME)
    if entry is None or len(entry) < 2:
        return None
    system_metadata = entry[1]
    return system_metadata if isinstance(system_metadata, SystemMetadataClass) else None


# URN-safe chars only; names like "Revenue (USD)" become "Revenue_USD_" which can
# collide with "Revenue [USD]" - duplicates are detected and skipped with warnings.
_QUERY_URN_SANITIZE_PATTERN = re.compile(r"[^a-zA-Z0-9_\-\.]+")


class DBTQueryDefinition(pydantic.BaseModel):
    """Pydantic model for validating query definitions in meta.queries."""

    model_config = pydantic.ConfigDict(extra="forbid")  # Catch typos in field names

    name: str = Field(..., min_length=1, description="Unique name for the query")
    sql: str = Field(..., min_length=1, description="SQL statement for the query")
    description: Optional[str] = Field(None, description="Human-readable description")
    tags: Optional[List[str]] = Field(None, description="Tags for categorization")
    terms: Optional[List[str]] = Field(None, description="Glossary terms")

    @field_validator("name", "sql", mode="before")
    @classmethod
    def strip_whitespace(cls, v: Any) -> Any:
        if isinstance(v, str):
            v = v.strip()
            if not v:
                raise ValueError("cannot be empty or whitespace-only")
        return v

    @field_validator("description", mode="before")
    @classmethod
    def coerce_description(cls, v: Any) -> Optional[str]:
        if v is None:
            return None
        if not isinstance(v, str):
            logger.warning(
                f"meta.queries: description must be string, got {type(v).__name__}"
            )
            return None
        return v.strip() or None

    @field_validator("tags", "terms", mode="before")
    @classmethod
    def coerce_string_list(
        cls, v: Any, info: pydantic.ValidationInfo
    ) -> Optional[List[str]]:
        if v is None:
            return None
        if not isinstance(v, list):
            logger.warning(
                f"meta.queries: {info.field_name} must be list, got {type(v).__name__}"
            )
            return None
        return [str(item).strip() for item in v if item and str(item).strip()]

    @staticmethod
    def _list_to_csv(values: Optional[List[str]]) -> Optional[str]:
        """Convert list to comma-separated string for customProperties storage."""
        if not values:
            return None
        return ", ".join(values)


# =============================================================================
# Regex patterns for Snowflake semantic view CLL (Column-Level Lineage) parsing
# =============================================================================
# Parses Snowflake semantic view DDL to extract column lineage from DIMENSIONS,
# FACTS, and METRICS sections. Pattern naming: _SV_ prefix = Semantic View

# Common building blocks for identifier matching
_SV_IDENTIFIER = r"(\w+|\"[^\"]+\")"  # Matches: word OR "quoted identifier"
_SV_COL_END = r"(?=\s*(?:,|\)|COMMENT|--|$|\n))"  # Lookahead for column end

# TABLES section: greedy match with lookahead handles nested parens like PRIMARY KEY(...)
_SV_TABLES_SECTION_RE = re.compile(
    r"TABLES\s*\((.*)\)(?=\s*(?:RELATIONSHIPS|DIMENSIONS|METRICS|FACTS|COMMENT|$))",
    re.IGNORECASE | re.DOTALL,
)

# Alias mapping: "OrdersTable AS db.schema.orders" -> ("OrdersTable", "orders")
_SV_ALIAS_RE = re.compile(r"(\w+)\s+as\s+[\w.]+\.(\w+)", re.IGNORECASE)

# Dimension/fact: "TABLE.COL AS OUTPUT_COL"
_SV_DIMENSION_RE = re.compile(
    rf"{_SV_IDENTIFIER}\.{_SV_IDENTIFIER}\s+AS\s+{_SV_IDENTIFIER}{_SV_COL_END}",
    re.IGNORECASE,
)

# Metric: "TABLE.METRIC AS FUNC(SOURCE_COL)" - matches any aggregation function
_SV_METRIC_RE = re.compile(
    rf"{_SV_IDENTIFIER}\.{_SV_IDENTIFIER}\s+AS\s+\w+\s*\(\s*{_SV_IDENTIFIER}\s*\)",
    re.IGNORECASE,
)

# Derived metric: "OUTPUT AS TABLE.METRIC + TABLE.METRIC"
_SV_DERIVED_METRIC_RE = re.compile(
    rf"{_SV_IDENTIFIER}\s+AS\s+((?:{_SV_IDENTIFIER}\.{_SV_IDENTIFIER}(?:\s*[+\-*/]\s*)?)+)",
    re.IGNORECASE,
)

# Table.column reference extractor for derived metric expressions
_SV_TABLE_METRIC_REF_RE = re.compile(
    rf"{_SV_IDENTIFIER}\.{_SV_IDENTIFIER}", re.IGNORECASE
)


def parse_dbt_timestamp(timestamp: str) -> datetime:
    return dateutil.parser.parse(timestamp)


def _add_cll_entry(
    cll_info: Set["DBTColumnLineageInfo"],
    upstream_dbt_name: str,
    upstream_col: str,
    downstream_col: str,
) -> None:
    """Add a CLL entry to the set (automatically deduplicated)."""
    cll_info.add(
        DBTColumnLineageInfo(
            upstream_dbt_name=upstream_dbt_name,
            upstream_col=upstream_col,
            downstream_col=downstream_col,
        )
    )


@dataclass
class DBTSourceReport(StaleEntityRemovalSourceReport, SemanticModelEmissionReport):
    sql_parser_skipped_missing_code: LossyList[str] = field(default_factory=LossyList)
    sql_parser_skipped_non_sql_model: LossyList[str] = field(default_factory=LossyList)
    sql_parser_parse_failures: int = 0
    sql_parser_detach_ctes_failures: int = 0
    sql_parser_table_errors: int = 0
    sql_parser_column_errors: int = 0
    sql_parser_successes: int = 0

    # Per-model failure isolation counters. A model that hits one of these
    # boundaries is skipped (or degraded), but ingestion continues.
    # node_emission_failures counts failed emission attempts, not unique
    # models: a node can independently fail in more than one emission loop
    # (dbt platform, target platform, test assertions) and be counted once
    # per loop it failed in.
    node_extraction_failures: int = 0
    node_extraction_failures_list: LossyList[str] = field(default_factory=LossyList)
    node_cll_failures: int = 0
    node_cll_failures_list: LossyList[str] = field(default_factory=LossyList)
    node_emission_failures: int = 0
    node_emission_failures_list: LossyList[str] = field(default_factory=LossyList)

    # Non-passing dbt test results skipped because a newer result for the same
    # test was present (only_emit_latest_test_result).
    num_superseded_test_failures_not_emitted: int = 0
    # dbt Cloud test results not emitted because the Discovery API returned
    # neither executeStartedAt nor runGeneratedAt for the test.
    num_test_results_missing_execution_time: int = 0

    # Details on where column info comes from.
    nodes_with_catalog_columns: int = 0
    nodes_with_inferred_columns: int = 0
    nodes_with_graph_columns: int = 0
    nodes_with_no_columns: int = 0

    # Total jobs processed successfully
    total_jobs_retreived_from_api: int = 0
    total_jobs_processed: int = 0
    total_jobs_processed_skipped: int = 0
    processed_jobs_list: List[int] = field(default_factory=list)

    # dbt Cloud auto-discovery: reconciling the copies of a node that several
    # jobs returned (auto_discovery.node_merge_strategy = latest_build).
    auto_discovery_node_copies_seen: int = 0
    auto_discovery_nodes_merged: int = 0
    auto_discovery_padding_rows_dropped: int = 0
    auto_discovery_nodes_not_built_by_any_job: int = 0
    auto_discovery_nodes_not_built_by_any_job_list: LossyList[str] = field(
        default_factory=LossyList
    )
    auto_discovery_test_results_merged: int = 0
    auto_discovery_exposures_deduplicated: int = 0

    sql_parser_parse_failures_list: LossyList[str] = field(default_factory=LossyList)
    sql_parser_detach_ctes_failures_list: LossyList[str] = field(
        default_factory=LossyList
    )

    nodes_filtered: LossyList[str] = field(default_factory=LossyList)

    lineage_upstreams_skipped_missing: int = 0

    duplicate_sources_dropped: int = 0
    duplicate_sources_references_updated: int = 0

    # Query entity emission statistics
    num_queries_emitted: int = 0
    num_queries_failed: int = 0
    queries_failed_list: LossyList[str] = field(default_factory=LossyList)
    query_timestamps_fallback_used: bool = False

    # Catalog stats extraction statistics
    catalog_stats_extracted: int = 0
    catalog_stats_skipped_no_data: int = 0

    # Exposure entity emission statistics
    num_exposures_emitted: int = 0
    num_exposures_by_type: Dict[str, int] = field(
        default_factory=lambda: defaultdict(int)
    )

    # Semantic model entity emission statistics
    num_semantic_models_emitted: int = 0

    # First-class semanticModel/metric emission
    # (emit_semantic_model_entities). Kept separate from
    # num_semantic_models_emitted above, which counts nodes *extracted*.
    num_semantic_model_entities_emitted: int = 0
    num_semantic_model_datasets_annotated: int = 0
    num_semantic_model_relationships_emitted: int = 0
    num_metrics_emitted: int = 0
    num_metrics_from_measures: int = 0
    num_metrics_from_manifest: int = 0
    num_metrics_without_upstreams: int = 0
    # Measures a metric declares that resolve to no annotated measure column,
    # so the metric carries no column-level lineage for them.
    num_metric_upstream_fields_unresolved: int = 0
    # Built but not emitted: the SDK could not represent the entity, or a
    # top-level metric's tags, owners or meta_mapping aspects could not be
    # built or merged with the server's.
    # num_metrics_from_measures + num_metrics_from_manifest ==
    #   num_metrics_emitted + num_metrics_dropped.
    num_metrics_dropped: int = 0
    num_semantic_model_datasets_dropped: int = 0
    semantic_models_skipped: LossyList[str] = field(default_factory=LossyList)
    semantic_model_relationships_unresolved: LossyList[str] = field(
        default_factory=LossyList
    )

    # Target-platform sibling browse path / display name statistics
    num_target_platform_aspect_prefetch_batches: int = 0
    num_assertion_note_prefetch_batches: int = 0
    num_target_browse_paths_written: int = 0
    num_target_display_names_set: int = 0
    num_target_containers_inherited: int = 0
    num_target_container_conflicts: int = 0
    # Data Contract entity emission statistics
    num_contracts_emitted: int = 0
    # Datasets whose existing, non-dbt Data Contract was left untouched.
    num_contracts_skipped_existing: int = 0
    contracts_skipped_existing: LossyList[str] = field(default_factory=LossyList)
    contract_constraints_skipped_unsupported: LossyList[str] = field(
        default_factory=LossyList
    )

    def record_node_failure(
        self,
        context: str,
        exc: Exception,
        *,
        title: str,
        message: str,
        kind: Literal["extraction", "cll", "emission"],
        level: Literal["warning", "failure"] = "warning",
    ) -> None:
        report = self.failure if level == "failure" else self.warning
        report(title=title, message=message, context=context, exc=exc)
        if kind == "extraction":
            self.node_extraction_failures += 1
            self.node_extraction_failures_list.append(context)
        elif kind == "cll":
            self.node_cll_failures += 1
            self.node_cll_failures_list.append(context)
        elif kind == "emission":
            self.node_emission_failures += 1
            self.node_emission_failures_list.append(context)


class EmitDirective(ConfigEnum):
    """A holder for directives for emission for specific types of entities"""

    YES = auto()  # Okay to emit for this type
    NO = auto()  # Do not emit for this type
    ONLY = auto()  # Only emit metadata for this type and no others


class DBTEntitiesEnabled(ConfigModel):
    """Controls which dbt entities are going to be emitted by this source"""

    models: EmitDirective = Field(
        EmitDirective.YES,
        description="Emit metadata for dbt models when set to Yes or Only",
    )
    sources: EmitDirective = Field(
        EmitDirective.YES,
        description="Emit metadata for dbt sources when set to Yes or Only",
    )
    seeds: EmitDirective = Field(
        EmitDirective.YES,
        description="Emit metadata for dbt seeds when set to Yes or Only",
    )
    snapshots: EmitDirective = Field(
        EmitDirective.YES,
        description="Emit metadata for dbt snapshots when set to Yes or Only",
    )
    test_definitions: EmitDirective = Field(
        EmitDirective.YES,
        description="Emit metadata for test definitions when enabled when set to Yes or Only",
    )

    test_results: EmitDirective = Field(
        EmitDirective.YES,
        description="Emit metadata for test results when set to Yes or Only",
    )
    model_performance: EmitDirective = Field(
        EmitDirective.YES,
        description="Emit model performance metadata when set to Yes or Only. "
        "Only supported with dbt core.",
    )
    exposures: EmitDirective = Field(
        EmitDirective.YES,
        description="Emit metadata for dbt exposures when set to Yes or Only. "
        "Exposures represent downstream consumers like dashboards, notebooks, or applications.",
    )
    semantic_models: EmitDirective = Field(
        EmitDirective.YES,
        description="Emit metadata for dbt semantic models when set to Yes or Only. "
        "Semantic models define entities, dimensions, and measures for the dbt semantic layer (dbt 1.6+).",
    )
    queries: EmitDirective = Field(
        EmitDirective.YES,
        description="Emit Query entities from meta.queries field when set to Yes or Only.",
    )
    catalog_stats: EmitDirective = Field(
        EmitDirective.YES,
        description="Emit DatasetProfile aspects with row counts and size from catalog.json stats when set to Yes. "
        "Requires catalog.json to be generated by `dbt docs generate`.",
    )

    @field_validator("*", mode="before")
    @classmethod
    def convert_bool_to_emit_directive(cls, v: Any) -> Any:
        """Allow boolean values as shorthand for EmitDirective.YES/NO."""
        if isinstance(v, bool):
            return EmitDirective.YES if v else EmitDirective.NO
        return v

    @model_validator(mode="after")
    def process_only_directive(self) -> "DBTEntitiesEnabled":
        # Checks that at most one is set to ONLY, and then sets the others to NO.
        only_values = [
            k for k, v in self.model_dump().items() if v == EmitDirective.ONLY
        ]
        if len(only_values) > 1:
            raise ValueError(
                f"Cannot have more than 1 type of entity emission set to ONLY. Found {only_values}"
            )

        if len(only_values) == 1:
            # Set all fields to NO first
            for field_name in self.model_dump():
                setattr(self, field_name, EmitDirective.NO)

            # Set the ONLY one to YES
            setattr(self, only_values[0], EmitDirective.YES)

        return self

    def _node_type_allow_map(self):
        # Node type comes from dbt's node types.
        return {
            "model": self.models,
            "source": self.sources,
            "seed": self.seeds,
            "snapshot": self.snapshots,
            "test": self.test_definitions,
            "exposure": self.exposures,
            "semantic_model": self.semantic_models,
        }

    def can_emit_node_type(self, node_type: str) -> bool:
        allowed = self._node_type_allow_map().get(node_type)
        if allowed is None:
            return False

        return allowed == EmitDirective.YES

    @property
    def can_emit_test_definitions(self) -> bool:
        return self.test_definitions == EmitDirective.YES

    @property
    def can_emit_test_results(self) -> bool:
        return self.test_results == EmitDirective.YES

    def is_only_test_results(self) -> bool:
        return self.test_results == EmitDirective.YES and all(
            v == EmitDirective.NO for v in self._node_type_allow_map().values()
        )

    @property
    def can_emit_model_performance(self) -> bool:
        return self.model_performance == EmitDirective.YES

    @property
    def can_emit_exposures(self) -> bool:
        return self.exposures == EmitDirective.YES

    @property
    def can_emit_semantic_models(self) -> bool:
        return self.semantic_models == EmitDirective.YES

    @property
    def can_emit_queries(self) -> bool:
        return self.queries == EmitDirective.YES

    @property
    def can_emit_catalog_stats(self) -> bool:
        return self.catalog_stats == EmitDirective.YES


class MaterializedNodePatternConfig(ConfigModel):
    """Configuration for filtering materialized nodes based on their physical location"""

    database_pattern: AllowDenyPattern = Field(
        default=AllowDenyPattern.allow_all(),
        description="Regex patterns for database names to filter materialized nodes.",
    )
    schema_pattern: AllowDenyPattern = Field(
        default=AllowDenyPattern.allow_all(),
        description="Regex patterns for schema names in format '{database}.{schema}' to filter materialized nodes.",
    )
    table_pattern: AllowDenyPattern = Field(
        default=AllowDenyPattern.allow_all(),
        description="Regex patterns for table/view names in format '{database}.{schema}.{table}' to filter materialized nodes.",
    )


class DBTCommonConfig(
    StatefulIngestionConfigBase,
    PlatformInstanceConfigMixin,
    EnvConfigMixin,
    IncrementalLineageConfigMixin,
    LowerCaseDatasetUrnConfigMixin,
):
    convert_urns_to_lowercase: bool = Field(
        default=True,
        description="Whether to convert dataset urns to lowercase. Default True to match "
        "historical dbt behavior. Set to False for case-sensitive platforms like BigQuery "
        "if you need to preserve original identifier casing in URNs.",
    )

    env: str = Field(
        default=mce_builder.DEFAULT_ENV,
        description="Environment to use in namespace when constructing URNs.",
    )
    target_platform: str = Field(
        description="The platform that dbt is loading onto. (e.g. bigquery / redshift / postgres etc.)",
    )
    target_platform_instance: Optional[str] = Field(
        default=None,
        description="The platform instance for the platform that dbt is operating on. Use this if you have multiple instances of the same platform (e.g. redshift) and need to distinguish between them.",
    )
    emit_semantic_model_entities: Optional[bool] = Field(
        default=None,
        description="Tri-state control for describing dbt semantic models with "
        "first-class `semanticModel` and `metric` entities, per-field semantic "
        "annotations on each semantic model's existing dbt dataset, and one "
        "`metric` per `create_metric` measure and per top-level `metrics:` "
        "definition. Purely additive: the dataset urns and every aspect the "
        "connector already emits for them are unchanged. "
        "`None` (default): follow the server - enabled on DataHub Cloud new "
        "enough to register these entity types, unless the Metrics feature is "
        "explicitly disabled; off on OSS/self-hosted, older Cloud, and "
        "connectionless runs (e.g. a file sink). It also stays off if the "
        "server version cannot be parsed or the Metrics probe cannot be read. "
        "`true`: request emission - refused with a reported reason where the "
        "server cannot accept these entities. "
        "`false`: force the old dataset-only behavior.",
    )
    semantic_model_project_name: Optional[str] = Field(
        default=None,
        description="Overrides the dbt project name used in the `semanticModel` "
        "and `metric` urns. By default it is read from "
        "`manifest.metadata.project_name` (dbt Core) or from the semantic "
        "models' package name (dbt Cloud). Set this to pin it, since it is part "
        "of the entity identity and must stay stable across runs. Only used "
        "when `emit_semantic_model_entities` resolves to true.",
    )
    emit_target_platform_instance_aspects: bool = Field(
        default=True,
        description="When target_platform_instance is set, emit dataPlatformInstance and "
        "browsePathsV2 aspects for target-platform sibling entities so they are correctly "
        "grouped under their platform instance in browse and filters. Browse paths written "
        "by the warehouse connector are never overwritten. A sibling entity the warehouse "
        "connector has not ingested is also given the `container` of an ingested table in "
        "the same database and schema, so it is a member of that container - counted in "
        "its contents and matched by container-scoped filters - rather than left "
        "unplaced. No container is created: where the warehouse connector has ingested "
        "nothing from a schema, the entity stays under the platform instance.",
    )
    emit_target_platform_display_name: bool = Field(
        default=True,
        description="Set a display name on target-platform entities that the warehouse "
        "connector has not ingested. Those entities have no datasetProperties, so the UI "
        "falls back to the urn and shows the full dotted path (instance.database.schema.table) "
        "rather than just the table name. Enabling this patches datasetProperties.name with "
        "the table name, matching how the warehouse connector's own entities are labelled. "
        "Has no effect unless both `target_platform_instance` is set and "
        "`emit_target_platform_instance_aspects` is enabled - a warning is logged if set "
        "without them.",
    )
    use_identifiers: bool = Field(
        default=False,
        description="Use model identifier instead of model name if defined (if not, default to model name).",
    )
    _deprecate_use_identifiers = pydantic_field_deprecated(
        "use_identifiers", warn_if_value_is_not=False
    )

    entities_enabled: DBTEntitiesEnabled = Field(
        DBTEntitiesEnabled(),
        description="Controls for enabling / disabling metadata emission for different dbt entities (models, test definitions, test results, etc.)",
    )
    prefer_sql_parser_lineage: bool = Field(
        default=False,
        description="Normally we use dbt's metadata to generate table lineage. When enabled, the SQL parser's table and column lineage replaces dbt's lineage for each model it parses. "
        "If the parser reports a table-level error, dbt's table lineage is used instead and no column lineage is emitted for that model. "
        "Models without a usable parser result (for example when `include_column_lineage` is disabled, compiled code is missing, or the model depends on ephemeral models) keep dbt's lineage. "
        "This can be useful when dbt models reference tables directly, instead of using the ref() macro. "
        "This requires that `skip_sources_in_lineage` is enabled.",
    )
    skip_sources_in_lineage: bool = Field(
        default=False,
        description="[Experimental] When enabled, dbt sources will not be included in the lineage graph. "
        "Requires that `entities_enabled.sources` is set to `NO`. "
        "This is mainly useful when you have multiple, interdependent dbt projects. ",
    )
    skip_missing_upstreams_in_lineage: bool = Field(
        default=False,
        description="When enabled, upstream datasets that do not already exist in DataHub are excluded from "
        "lineage, preventing dangling graph edges from appearing in the lineage UI. "
        "Typically used together with `skip_sources_in_lineage` and `entities_enabled.sources: NO`. "
        "Important caveats: (1) if dbt is ingested before its upstream source systems, those lineage "
        "edges will be silently omitted until dbt is re-ingested after the upstreams are present; "
        "(2) adds one graph.exists() round-trip per unique upstream URN per run (cached within the run); "
        "(3) soft-deleted upstream entities are treated as present. "
        "Requires a DataHub graph connection.",
    )
    tag_prefix: str = Field(
        default=f"{DBT_PLATFORM}:", description="Prefix added to tags during ingestion."
    )
    node_name_pattern: AllowDenyPattern = Field(
        default=AllowDenyPattern.allow_all(),
        description="regex patterns for dbt model names to filter in ingestion.",
    )
    materialized_node_pattern: MaterializedNodePatternConfig = Field(
        default=MaterializedNodePatternConfig(),
        description="Advanced filtering for materialized nodes based on their physical database location. "
        "Provides fine-grained control over database.schema.table patterns for catalog consistency.",
    )
    meta_mapping: Dict = Field(
        default={},
        description="mapping rules that will be executed against dbt meta properties. Refer to the section below on dbt meta automated mappings.",
    )
    column_meta_mapping: Dict = Field(
        default={},
        description="mapping rules that will be executed against dbt column meta properties. Refer to the section below on dbt meta automated mappings.",
    )
    enable_meta_mapping: bool = Field(
        default=True,
        description="When enabled, applies the mappings that are defined through the meta_mapping directives.",
    )
    query_tag_mapping: Dict = Field(
        default={},
        description="mapping rules that will be executed against dbt query_tag meta properties. Refer to the section below on dbt meta automated mappings.",
    )
    enable_query_tag_mapping: bool = Field(
        default=True,
        description="When enabled, applies the mappings that are defined through the `query_tag_mapping` directives.",
    )
    write_semantics: str = Field(
        # TODO: Replace with the WriteSemantics enum.
        default="PATCH",
        description='Whether the new tags, terms and owners to be added will override the existing ones added only by this source or not. Applies to dbt nodes and to dbt metrics. Value for this config can be "PATCH" or "OVERRIDE"',
    )
    strip_user_ids_from_email: bool = Field(
        default=False,
        description="Whether or not to strip email id while adding owners using dbt meta actions.",
    )
    enable_owner_extraction: bool = Field(
        default=True,
        description="When enabled, ownership info will be extracted from the dbt meta",
    )
    max_queries_per_model: int = Field(
        default=100,
        ge=0,
        description="Maximum number of Query entities to emit per dbt model. "
        "Prevents metadata explosion from malformed manifests. Set to 0 for unlimited.",
    )
    owner_extraction_pattern: Optional[str] = Field(
        default=None,
        description='Regex string to extract owner from the meta.owner of a dbt node or metric using the `(?P<name>...) syntax` of the [match object](https://docs.python.org/3/library/re.html#match-objects), where the group name must be `owner`. Examples: (1)`r"(?P<owner>(.*)): (\\w+) (\\w+)"` will extract `jdoe` as the owner from `"jdoe: John Doe"` (2) `r"@(?P<owner>(.*))"` will extract `alice` as the owner from `"@alice"`.',
    )

    include_env_in_assertion_guid: bool = Field(
        default=False,
        description="Prior to version 0.9.4.2, the assertion GUIDs did not include the environment. If you're using multiple dbt ingestion "
        "that are only distinguished by env, then you should set this flag to True.",
    )
    stateful_ingestion: Optional[StatefulStaleMetadataRemovalConfig] = pydantic.Field(
        default=None, description="DBT Stateful Ingestion Config."
    )
    convert_column_urns_to_lowercase: bool = Field(
        default=False,
        description="When enabled, converts column URNs to lowercase to ensure cross-platform compatibility. "
        "If `target_platform` is Snowflake, the default is True.",
    )
    test_warnings_are_errors: bool = Field(
        default=False,
        description=(
            "When enabled, dbt test warnings will be treated as failures "
            "(emitted as ``AssertionResult.type = FAILURE`` with ``severity = LOW``). "
            "The default will change to ``true`` in a future release once assertion "
            "result consumers can filter by severity; set ``true`` today to adopt the "
            "forthcoming behavior."
        ),
    )
    only_emit_latest_test_result: bool = Field(
        default=True,
        description=(
            "When multiple run_results files contain a result for the same dbt test "
            "(e.g. a glob over historical runs, or `dbt build` followed by `dbt retry`), "
            "only emit the most recent result. Older results are stale, and replaying "
            "them on every ingestion re-triggers assertion notifications (a failure "
            "immediately followed by a pass). Set to false to emit every result, "
            "e.g. to backfill assertion run history."
        ),
    )
    infer_dbt_schemas: bool = Field(
        default=True,
        description="When enabled, schemas will be inferred from the dbt node definition.",
    )
    include_column_lineage: bool = Field(
        default=True,
        description="When enabled, column-level lineage will be extracted from the dbt node definition, and semantic-layer metrics get column lineage to the measures they aggregate. Requires `infer_dbt_schemas` to be enabled. "
        "If you run into issues where the column name casing does not match up with properly, providing a datahub_api or using the rest sink will improve accuracy.",
    )
    # override default value to True.
    incremental_lineage: bool = Field(
        default=True,
        description="When enabled, emits incremental/patch lineage for non-dbt entities. When disabled, re-states lineage on each run. This would also require enabling 'incremental_lineage' in the counterpart warehouse ingestion (_e.g._ BigQuery, Redshift, etc).",
    )

    _remove_use_compiled_code = pydantic_removed_field(
        "use_compiled_code", month="March", year=2024
    )

    include_compiled_code: bool = Field(
        default=True,
        description="When enabled, includes the compiled code in the emitted metadata.",
    )
    include_database_name: bool = Field(
        default=True,
        description="Whether to add database name to the table urn. "
        "Set to False to skip it for engines like AWS Athena where it's not required. "
        "Applies to physical assets only: dbt semantic models are not materialized in "
        "the warehouse and are named from their dbt unique id, so they ignore this.",
    )

    dbt_is_primary_sibling: bool = Field(
        default=True,
        description="Experimental: Controls sibling relationship primary designation between dbt entities and target platform entities. "
        "When True (default), dbt entities are primary and target platform entities are secondary. "
        "When False, target platform entities are primary and dbt entities are secondary. "
        "Uses aspect patches for precise control. Requires DataHub server 1.3.0+.",
    )

    drop_duplicate_sources: bool = Field(
        default=True,
        description="When enabled, drops sources that have the same name in the target platform as a model. "
        "This ensures that lineage is generated reliably, but will lose any documentation associated only with the source.",
    )

    # Contract ingestion configuration
    ingest_contracts: bool = Field(
        default=False,
        description=(
            "When enabled, create DataHub Data Contracts from dbt models with "
            "``contract.enforced=true``. Schema and constraint checks are "
            "emitted as CUSTOM assertions on the contract's data-quality "
            "section. Schema pass/fail comes from model ``run_results`` "
            "(dbt's preflight). Constraint failures come from matching dbt "
            "tests; DDL-enforced constraints also get a weak pass when a "
            "table model build succeeds."
        ),
    )

    replace_existing_contracts_with_dbt: bool = Field(
        default=False,
        description=(
            "When ``ingest_contracts`` is enabled and a dataset already has a "
            "Data Contract that dbt did not create, replace it with the dbt "
            "contract. By default such contracts are left untouched; the dbt "
            "contract assertions are still emitted as standalone assertions. "
            "Also lets dbt write contracts without a DataHub graph connection, "
            "where existing contracts cannot be checked. Without a graph, dbt "
            "writes to the dataset-derived URN, so a dataset that already has "
            "a contract at another URN (e.g. from the UI) ends up with two."
        ),
    )

    contract_test_tag: str = Field(
        default="contract",
        description=(
            "Tag used to identify extra dbt tests to include in data contracts "
            "(after ``tag_prefix``). Tests that already match a declared "
            "constraint (``not_null``, ``unique``, ``relationships``) are "
            "auto-attached even without this tag."
        ),
    )

    ingest_column_constraints_as_assertions: bool = Field(
        default=True,
        description=(
            "When enabled and ``ingest_contracts`` is true, emit CUSTOM "
            "assertions from dbt contract constraints "
            "(``not_null``, ``unique``, ``primary_key``, ``foreign_key``, "
            "``check``, ``custom``). ``primary_key`` is decomposed into a "
            "uniqueness assertion plus per-column not-null assertions. "
            "Composite keys are emitted as a single multi-column assertion. "
            "Whether a constraint is DDL-enforced is adapter-dependent and "
            "surfaced on each assertion's ``enforced_by`` custom property. "
            "Run events are emitted from model builds (schema + "
            "DDL-enforced constraints on a table build's success; schema on contract "
            "preflight failure) and from matching dbt tests."
        ),
    )

    @field_validator("target_platform", mode="after")
    @classmethod
    def validate_target_platform_value(cls, target_platform: str) -> str:
        if target_platform.lower() == DBT_PLATFORM:
            raise ValueError(
                "target_platform cannot be dbt. It should be the platform which dbt is operating on top of. For e.g "
                "postgres."
            )
        return target_platform

    @model_validator(mode="before")
    @classmethod
    def set_lowercase_defaults_for_snowflake(cls, values: dict) -> dict:
        # In-place update of the input dict would cause state contamination.
        # So a deepcopy is performed first.
        values = deepcopy(values)

        if values.get("target_platform", "").lower() == "snowflake":
            values.setdefault("convert_column_urns_to_lowercase", True)
        return values

    @field_validator("write_semantics", mode="after")
    @classmethod
    def validate_write_semantics(cls, write_semantics: str) -> str:
        if write_semantics.lower() not in {"patch", "override"}:
            raise ValueError(
                "write_semantics cannot be any other value than PATCH or OVERRIDE. Default value is PATCH. "
                "For PATCH semantics consider using the datahub-rest sink or "
                "provide a datahub_api: configuration on your ingestion recipe"
            )
        return write_semantics

    @field_validator("meta_mapping", mode="after")
    @classmethod
    def meta_mapping_validator(cls, meta_mapping: Dict[str, Any]) -> Dict[str, Any]:
        for k, v in meta_mapping.items():
            if "match" not in v:
                raise ValueError(
                    f"meta_mapping section {k} doesn't have a match clause."
                )
            if "operation" not in v:
                raise ValueError(
                    f"meta_mapping section {k} doesn't have an operation clause."
                )
            if v["operation"] == "add_owner":
                owner_category = v["config"].get("owner_category")
                if owner_category:
                    mce_builder.validate_ownership_type(owner_category)
        return meta_mapping

    @model_validator(mode="after")
    def validate_include_column_lineage(self) -> "DBTCommonConfig":
        if self.include_column_lineage and not self.infer_dbt_schemas:
            raise ValueError(
                "`infer_dbt_schemas` must be enabled to use `include_column_lineage`"
            )

        return self

    @field_validator("semantic_model_project_name")
    @classmethod
    def validate_semantic_model_project_name(cls, v: Optional[str]) -> Optional[str]:
        # This lands verbatim in semanticModel and metric urns, where the
        # reserved characters would produce a malformed urn and an empty value
        # would silently fall back to inference.
        if v is None:
            return None
        stripped = v.strip()
        if not stripped:
            raise ValueError(
                "semantic_model_project_name must not be blank; omit it to infer "
                "the project name instead"
            )
        # `,` and `)` terminate a urn's tuple syntax, and `(` opens a nested
        # one. dbt project names are letters, digits and underscores anyway.
        invalid = [c for c in ",()" if c in stripped]
        if invalid:
            raise ValueError(
                f"semantic_model_project_name must not contain {invalid}; it is "
                "used verbatim in the semanticModel and metric urns"
            )
        return stripped

    @model_validator(mode="after")
    def validate_skip_sources_in_lineage(self) -> "DBTCommonConfig":
        if self.prefer_sql_parser_lineage and not self.skip_sources_in_lineage:
            raise ValueError(
                "`prefer_sql_parser_lineage` requires that `skip_sources_in_lineage` is enabled."
            )

        if self.skip_missing_upstreams_in_lineage and not self.skip_sources_in_lineage:
            logger.warning(
                "`skip_missing_upstreams_in_lineage` is most effective with `skip_sources_in_lineage` enabled. "
                "Without it, source nodes appear as dbt URNs in lineage rather than target-platform URNs, "
                "so on the first ingestion run dbt source entities do not yet exist in DataHub and their "
                "lineage edges will be silently dropped. The flag still works correctly for model-to-model "
                "lineage and on subsequent runs once source entities are committed."
            )

        if (
            self.skip_sources_in_lineage
            and self.entities_enabled
            and self.entities_enabled.sources == EmitDirective.YES
            # When `prefer_sql_parser_lineage` is enabled, it's ok to have `skip_sources_in_lineage` enabled
            # without also disabling sources.
            and not self.prefer_sql_parser_lineage
        ):
            raise ValueError(
                "When `skip_sources_in_lineage` is enabled, `entities_enabled.sources` must be set to NO."
            )

        return self

    @model_validator(mode="after")
    def validate_emit_target_platform_display_name(self) -> "DBTCommonConfig":
        # Defaults to True, so only warn when the user explicitly opted in -
        # otherwise every recipe without a platform instance would warn about
        # a flag it never touched.
        if (
            "emit_target_platform_display_name" in self.model_fields_set
            and self.emit_target_platform_display_name
            and not (
                self.target_platform_instance
                and self.emit_target_platform_instance_aspects
            )
        ):
            warnings.warn(
                "`emit_target_platform_display_name` has no effect without both "
                "`target_platform_instance` set and `emit_target_platform_instance_aspects` "
                "enabled - it patches datasetProperties.name on the same target-platform "
                "sibling entities those two produce. Ignoring it.",
                ConfigurationWarning,
                stacklevel=2,
            )

        return self


@dataclass
class DBTConstraint:
    """Represents a dbt column or model-level constraint."""

    type: str  # not_null, unique, primary_key, foreign_key, check, custom
    name: Optional[str] = None
    expression: Optional[str] = None
    columns: Optional[List[str]] = None
    # Foreign keys store the referenced relation here, not in ``expression``.
    to: Optional[str] = None
    to_columns: Optional[List[str]] = None
    warn_unenforced: Optional[bool] = None
    warn_unsupported: Optional[bool] = None


def _normalize_constraint_type(value: str) -> str:
    # The Discovery API types ``type`` as a free string, so accept
    # ``NOT_NULL`` / ``PrimaryKey`` / ``primary_key`` alike.
    return re.sub(r"(?<=[a-z0-9])(?=[A-Z])", "_", value.strip()).lower()


def parse_dbt_constraint(constraint_dict: Dict[str, Any]) -> DBTConstraint:
    """Parse a manifest or Discovery API constraint object."""
    to_columns = constraint_dict.get("to_columns")
    columns = constraint_dict.get("columns")
    return DBTConstraint(
        type=_normalize_constraint_type(constraint_dict.get("type") or "unknown"),
        name=constraint_dict.get("name"),
        expression=constraint_dict.get("expression"),
        columns=list(columns) if columns else None,
        to=constraint_dict.get("to"),
        to_columns=list(to_columns) if to_columns else None,
        warn_unenforced=constraint_dict.get("warn_unenforced"),
        warn_unsupported=constraint_dict.get("warn_unsupported"),
    )


class DBTConstraintType(StrEnum):
    NOT_NULL = "not_null"
    UNIQUE = "unique"
    PRIMARY_KEY = "primary_key"
    FOREIGN_KEY = "foreign_key"
    CHECK = "check"
    CUSTOM = "custom"


class ConstraintEnforcement(StrEnum):
    """Where a contract constraint is enforced, per dbt's adapter matrix."""

    # dbt emits DDL and the warehouse validates the constraint on write.
    DATABASE = "database"
    # Definable as metadata, but nothing validates it at write time.
    DBT_CONTRACT = "dbt_contract"
    # The adapter cannot define this constraint type at all.
    UNSUPPORTED = "unsupported"


_ENFORCEMENT_STRENGTH: Dict[Optional[ConstraintEnforcement], int] = {
    ConstraintEnforcement.UNSUPPORTED: 0,
    ConstraintEnforcement.DBT_CONTRACT: 1,
    ConstraintEnforcement.DATABASE: 2,
}


class ConstraintScope(StrEnum):
    COLUMN = "column"
    MODEL = "model"


_CONTRACT_SCHEMA_SOURCE = "dbt_contract"
_DBT_UNIQUE_ID_PROPERTY = "dbt_unique_id"
_DATA_CONTRACT_ENTITY_TYPE = "dataContract"
_CONTRACT_FOR_RELATIONSHIP = "ContractFor"
# dbt applies constraints only to these materializations; views and
# ephemerals get the column/type preflight but no constraint DDL.
_CONSTRAINT_MATERIALIZATIONS = frozenset({"table", "incremental"})
# Materializations that store no data. Any other, custom ones included,
# counts as materialized.
_UNMATERIALIZED_MATERIALIZATIONS = frozenset(
    {"view", "ephemeral", "semantic_view", "metric_view"}
)
_CONTRACT_PREFETCH_CHUNK_SIZE = 200


# Older foreign key form: ``expression: "other_table (id)"``, optionally
# starting with ``references``.
_FK_EXPRESSION_RE = re.compile(
    r"^\s*(?:references\s+)?([^\s(]+)\s*\(([^)]*)\)\s*$", re.IGNORECASE
)


def _column_key(name: str) -> str:
    # Contract identity and matching ignore column case: dbt and most
    # warehouses treat unquoted identifiers case-insensitively, and an
    # assertion URN must not change when convert_column_urns_to_lowercase is
    # toggled. Field URNs on the assertions still follow that setting. Quotes
    # are dropped too: with ``quote: true`` dbt passes tests ``"ID"``.
    return _unquote_identifier(name).lower()


_REF_OR_SOURCE_RE = re.compile(r"""\b(ref|source)\s*\(""", re.IGNORECASE)
_QUOTED_ARG_RE = re.compile(r"""['"]([^'"]+)['"]""")
# One identifier of a compiled relation name: "quoted", `quoted`, [quoted] or bare.
_RELATION_PART_RE = re.compile(r'"([^"]*)"|`([^`]*)`|\[([^\]]*)\]|([^.]+)')

# Lowercased relation parts, e.g. ("analytics", "public", "customers").
_RelationKey = Tuple[str, ...]


def _split_relation_name(value: str) -> _RelationKey:
    parts: List[str] = []
    for match in _RELATION_PART_RE.finditer(value.strip()):
        part = next(group for group in match.groups() if group is not None)
        # A single quoted token can hold the whole dotted path (BigQuery).
        parts.extend(p.strip().lower() for p in part.split(".") if p.strip())
    return tuple(parts)


def _unquote_identifier(value: str) -> str:
    """``"id"``, `` `id` `` or ``[id]`` -> ``id``, as for relation parts."""
    value = value.strip()
    if len(value) >= 2 and value[0] + value[-1] in ('""', "``", "[]"):
        return value[1:-1]
    return value


def _relation_keys_match(a: _RelationKey, b: _RelationKey) -> bool:
    """True when the shorter key is a suffix of the longer one.

    Lets ``customers`` match ``analytics.public.customers`` when one side
    omits the database/schema (e.g. ``include_database_name: false``).
    """
    if not a or not b:
        return False
    n = min(len(a), len(b))
    return a[-n:] == b[-n:]


# ``v=2`` / ``version="2"`` keyword of a versioned ``ref``.
_REF_VERSION_RE = re.compile(r"""\b(?:v|version)\s*=\s*(['"]?)([^'",)\s]+)\1""")
# Models with no version in their unique id.
_UNVERSIONED = ""


def _normalize_ref_version(version: str) -> str:
    return version.lower().lstrip("v")


class _RelationResolver:
    """Resolves a foreign-key ``to`` value to the referenced relation.

    dbt manifests carry ``to`` either raw (``ref('customers')``, as written)
    or compiled to the referenced relation (``"db"."schema"."customers"``,
    after ``dbt run``/``build``). Test kwargs keep the raw form. Both are
    resolved to the referenced node's relation so aliases and quoting match.
    A ref that cannot be resolved to exactly one node resolves to None,
    except that an unqualified ref prefers the root project's model, as dbt
    does when a package defines a model with the same name.
    """

    def __init__(
        self, nodes: Iterable["DBTNode"], root_package: Optional[str] = None
    ) -> None:
        self._root_package = root_package.lower() if root_package else None
        # (package, name) -> version -> relation; version is "" if unversioned.
        self._refs: Dict[Tuple[str, str], Dict[str, _RelationKey]] = {}
        self._by_source: Dict[Tuple[str, str], _RelationKey] = {}
        self._relations: Set[_RelationKey] = set()
        # (package, name) -> latest version, for unversioned refs.
        self._latest: Dict[Tuple[str, str], str] = {}
        for node in nodes:
            # A source's relation is its identifier, which may differ from
            # its name; compiled ``to`` values use the identifier.
            relation_name = node.identifier or node.name
            key = tuple(
                part.lower()
                for part in (node.database, node.schema, relation_name)
                if part
            )
            id_parts = node.dbt_name.lower().split(".")
            if node.node_type in {"source", "model", "seed", "snapshot"}:
                self._relations.add(key)
            if node.node_type == "source" and len(id_parts) >= 4:
                self._by_source[(id_parts[2], id_parts[3])] = key
            elif node.node_type in {"model", "seed", "snapshot"} and len(id_parts) >= 3:
                # Versioned models have unique ids like ``model.pkg.orders.v2``.
                version = (
                    _normalize_ref_version(id_parts[3])
                    if len(id_parts) >= 4
                    else _UNVERSIONED
                )
                self._refs.setdefault((id_parts[1], id_parts[2]), {})[version] = key
                if node.latest_version is not None:
                    self._latest[(id_parts[1], id_parts[2])] = _normalize_ref_version(
                        node.latest_version
                    )

    def _resolve_ref(
        self, package: Optional[str], name: str, version: Optional[str]
    ) -> Optional[_RelationKey]:
        candidates: List[Tuple[str, _RelationKey]] = []
        for (ref_package, ref_name), versions in self._refs.items():
            if ref_name != name or (package is not None and ref_package != package):
                continue
            # An unversioned ref to a versioned model means its latest version.
            wanted = version or self._latest.get((ref_package, ref_name))
            if wanted is not None:
                if wanted in versions:
                    candidates.append((ref_package, versions[wanted]))
            else:
                candidates.extend((ref_package, key) for key in versions.values())
        if len(candidates) == 1:
            return candidates[0][1]
        root = [key for pkg, key in candidates if pkg == self._root_package]
        # A versioned model without a known latest version, or a name shared
        # across packages none of which is the root project, is unresolved.
        return root[0] if len(root) == 1 else None

    def resolve(
        self, value: Optional[str]
    ) -> Tuple[Optional[_RelationKey], Optional[str]]:
        """The relation a target resolves to (None if it cannot be resolved),
        and the target's lowercased relation name.

        The name identifies an unresolved target the same way whether dbt
        rendered it raw (``ref('pkg', 'x')``) or compiled (``"db"."s"."x"``).
        """
        if not value:
            return None, None
        ref_match = _REF_OR_SOURCE_RE.search(value)
        if ref_match:
            version_match = _REF_VERSION_RE.search(value)
            positional = _REF_VERSION_RE.sub("", value)
            # ``ref('model')``, ``ref('package', 'model')``, ``source('src', 'tbl')``.
            args = [arg.lower() for arg in _QUOTED_ARG_RE.findall(positional)]
            if not args:
                return None, None
            name = args[-1]
            if ref_match.group(1).lower() == "source":
                if len(args) < 2:
                    return None, name
                return self._by_source.get((args[-2], name)), name
            # An unresolvable ref (e.g. to another project) could name a
            # relation in any schema, so it is not matched by name alone.
            return (
                self._resolve_ref(
                    package=args[-2] if len(args) >= 2 else None,
                    name=name,
                    version=(
                        _normalize_ref_version(version_match.group(2))
                        if version_match
                        else None
                    ),
                ),
                name,
            )
        # A compiled or bare relation name resolves to the one known relation
        # it names, so it matches the raw ref()/source() form.
        relation = _split_relation_name(value)
        matches = [
            key for key in self._relations if _relation_keys_match(key, relation)
        ]
        return (
            matches[0] if len(matches) == 1 else None,
            relation[-1] if relation else None,
        )


_ALL_STANDARD_CONSTRAINTS = frozenset(
    {
        DBTConstraintType.NOT_NULL.value,
        DBTConstraintType.UNIQUE.value,
        DBTConstraintType.PRIMARY_KEY.value,
        DBTConstraintType.FOREIGN_KEY.value,
        DBTConstraintType.CHECK.value,
    }
)
_KEY_AND_NOT_NULL_CONSTRAINTS = _ALL_STANDARD_CONSTRAINTS - {
    DBTConstraintType.CHECK.value
}
_NOT_NULL_ONLY = frozenset({DBTConstraintType.NOT_NULL.value})
_COLUMN_LIST_CONSTRAINTS = frozenset(
    {
        DBTConstraintType.NOT_NULL.value,
        DBTConstraintType.UNIQUE.value,
        DBTConstraintType.PRIMARY_KEY.value,
    }
)
_NATIVE_CONSTRAINT_TYPES = frozenset(
    {
        DBTConstraintType.FOREIGN_KEY.value,
        DBTConstraintType.CHECK.value,
        DBTConstraintType.CUSTOM.value,
    }
)
_NOT_NULL_IMPLYING_CONSTRAINTS = frozenset(
    {DBTConstraintType.NOT_NULL.value, DBTConstraintType.PRIMARY_KEY.value}
)
_UNIQUE_IMPLYING_CONSTRAINTS = frozenset(
    {DBTConstraintType.UNIQUE.value, DBTConstraintType.PRIMARY_KEY.value}
)

_NOT_NULL_TEST_NAMES = frozenset(
    {"not_null", "dbt_expectations.expect_column_values_to_not_be_null"}
)
_UNIQUE_TEST_NAMES = frozenset(
    {
        "unique",
        "unique_combination_of_columns",
        "dbt_utils.unique_combination_of_columns",
    }
)
_RELATIONSHIPS_TEST_NAME = "relationships"
# Tests that can be auto-attached to a contract by matching a declared
# constraint, without the contract tag.
_AUTO_LINKABLE_TEST_NAMES = (
    _NOT_NULL_TEST_NAMES | _UNIQUE_TEST_NAMES | {_RELATIONSHIPS_TEST_NAME}
)


@dataclass(frozen=True)
class _NormalizedConstraint:
    """A declared constraint in the one form used for assertion URNs, dedupe
    and test matching, so a value dbt can render two ways (raw ``ref()`` vs
    compiled relation, ``ID`` vs ``id``) has one identity."""

    constraint: DBTConstraint
    scope: ConstraintScope
    # As declared; foreign key columns pair positionally with ``to_columns``.
    columns: Tuple[str, ...]
    to_columns: Tuple[str, ...] = ()
    # Foreign key target: the resolved relation, and the target's relation
    # name, which identifies a target that cannot be resolved.
    to: Optional[_RelationKey] = None
    to_name: Optional[str] = None

    @property
    def type(self) -> str:
        return self.constraint.type

    @property
    def column_keys(self) -> FrozenSet[str]:
        return frozenset(_column_key(column) for column in self.columns)

    @property
    def column_pairs(self) -> Tuple[Tuple[str, str], ...]:
        """Sorted ``(column, to_column)`` keys, kept together so sorting never
        breaks the pairing."""
        if len(self.columns) != len(self.to_columns):
            return ()
        return tuple(
            sorted(
                zip(
                    map(_column_key, self.columns),
                    map(_column_key, self.to_columns),
                    strict=True,
                )
            )
        )


def _normalize_constraint(
    constraint: DBTConstraint,
    scope: ConstraintScope,
    columns: Sequence[str],
    resolver: _RelationResolver,
) -> _NormalizedConstraint:
    to = constraint.to
    to_columns = constraint.to_columns or []
    if (
        constraint.type == DBTConstraintType.FOREIGN_KEY
        and not to
        and constraint.expression
    ):
        match = _FK_EXPRESSION_RE.match(constraint.expression)
        if match:
            to = match.group(1)
            to_columns = [
                _unquote_identifier(c) for c in match.group(2).split(",") if c.strip()
            ]
    to_key, to_name = resolver.resolve(to)
    return _NormalizedConstraint(
        constraint=constraint,
        scope=scope,
        columns=tuple(columns),
        to_columns=tuple(to_columns),
        to=to_key,
        to_name=to_name,
    )


@dataclass(frozen=True)
class _ContractAssertion:
    urn: str
    mcps: List[MetadataChangeProposalWrapper]
    # None for the schema assertion, which is not a constraint.
    enforced_by: Optional[ConstraintEnforcement] = None
    # Whether the assertion carries a user-authored title.
    titled: bool = False


@dataclass(frozen=True)
class _PendingContract:
    entity_urn: str
    # Used when the dataset has no contract yet.
    contract_urn: str
    schema_assertion_urn: str
    data_quality_assertion_urns: List[str]


@dataclass(frozen=True)
class _ExistingContract:
    urn: str
    properties: DataContractPropertiesClass
    status: Optional[StatusClass]


def _make_data_contract_urn(entity_urn: str) -> str:
    # Same GUID as DataContract.urn so YAML-authored and ingested contracts
    # land on one entity per dataset.
    return f"urn:li:dataContract:{mce_builder.datahub_guid({'entity': entity_urn})}"


def _test_column_set(test_info: DBTTest) -> Optional[FrozenSet[str]]:
    if test_info.column_name:
        return frozenset({_column_key(test_info.column_name)})
    combo = (test_info.kw_args or {}).get("combination_of_columns")
    if isinstance(combo, list) and combo:
        return frozenset(_column_key(str(column)) for column in combo)
    kw_column = (test_info.kw_args or {}).get("column_name")
    if kw_column:
        return frozenset({_column_key(str(kw_column))})
    return None


def _foreign_key_matches_test(
    test_node: "DBTNode",
    constraint: "_NormalizedConstraint",
    resolver: _RelationResolver,
) -> bool:
    test_info = test_node.test_info
    # A target that cannot be resolved (or a foreign key without one) is not
    # assumed to match.
    if test_info is None or constraint.to is None:
        return False
    kw_args = test_info.kw_args or {}
    test_to, _ = resolver.resolve(kw_args.get("to"))
    if test_to != constraint.to:
        return False
    # A relationships test checks one column, so it proves a single-column
    # foreign key only, and only for the paired referenced column.
    test_columns = _test_column_set(test_info)
    if test_columns and test_columns != constraint.column_keys:
        return False
    test_field = kw_args.get("field")
    to_keys = {to_column for _, to_column in constraint.column_pairs}
    if test_field and to_keys and _column_key(str(test_field)) not in to_keys:
        return False
    return True


@dataclass
class DBTColumn:
    name: str
    comment: str
    description: str
    index: int
    data_type: str

    meta: Dict[str, Any] = field(default_factory=dict)
    tags: List[str] = field(default_factory=list)
    constraints: List[DBTConstraint] = field(default_factory=list)

    datahub_data_type: Optional[SchemaFieldDataType] = None


# Semantic model constants and types
SEMANTIC_MODEL_UNKNOWN_DATA_TYPE = "UNKNOWN"

# dbt defaults applied at parse time so the flattened-column representation
# stays byte-identical to the pre-dataclass `.get(key, default)` behavior: they
# are rendered into the `data_type` and description strings that
# `convert_semantic_model_fields_to_columns` produces.
#
# They are display filler, not dbt values, so the first-class entities must not
# repeat them. The two type sentinels are inert there - `is_key`,
# `is_join_source` and `is_time` all compare against real dbt type names, which
# "unknown" and "categorical" are not - but an agg of "unknown" would otherwise
# reach `aggregationFunction` and render into a metric expression as
# `unknown(orders.revenue)`. `DBTSemanticMeasure.aggregation` keeps it out.
SEMANTIC_ENTITY_TYPE_UNKNOWN = "unknown"
SEMANTIC_DIMENSION_TYPE_CATEGORICAL = "categorical"
SEMANTIC_MEASURE_AGG_UNKNOWN = "unknown"

# Entity types that identify a row, and so are valid join targets.
SEMANTIC_KEY_ENTITY_TYPES = frozenset({"primary", "unique", "natural"})
# Entity types that reference another semantic model: valid join sources.
SEMANTIC_JOIN_SOURCE_ENTITY_TYPES = frozenset({"foreign", "unique", "natural"})

SEMANTIC_DIMENSION_TYPE_TIME = "time"


@dataclass
class DBTSemanticEntity:
    name: str
    type: Optional[str]
    description: Optional[str]
    expr: Optional[str]

    @property
    def is_key(self) -> bool:
        return (self.type or "").lower() in SEMANTIC_KEY_ENTITY_TYPES

    @property
    def is_join_source(self) -> bool:
        return (self.type or "").lower() in SEMANTIC_JOIN_SOURCE_ENTITY_TYPES


@dataclass
class DBTSemanticDimension:
    name: str
    type: Optional[str]
    description: Optional[str]
    expr: Optional[str]
    # Parsed but not emitted anywhere yet: semanticFieldAnnotation carries only
    # `dimension.isTime`, with no field for the grain. Kept because it is the
    # obvious consumer the moment the aspect grows one, and because losing it
    # to a malformed `type_params` is worth reporting either way.
    time_granularity: Optional[str] = None

    @property
    def is_time(self) -> bool:
        return (self.type or "").lower() == SEMANTIC_DIMENSION_TYPE_TIME


@dataclass
class DBTSemanticMeasure:
    name: str
    agg: Optional[str]
    description: Optional[str]
    expr: Optional[str]
    create_metric: bool = False

    @property
    def aggregation(self) -> Optional[str]:
        """The declared aggregation, or None when dbt did not declare one.

        `agg` carries the legacy display default, so read it through here
        wherever an absent aggregation has to stay absent.

        The isinstance guard is not redundant with the annotation: a manifest
        can put anything here, and the raw value is left uncoerced so the
        `measure:<agg>` column string stays byte-identical. The parse reports
        such a value; this keeps it from reaching `.strip()`.
        """
        agg = self.agg.strip().lower() if isinstance(self.agg, str) else ""
        return agg if agg and agg != SEMANTIC_MEASURE_AGG_UNKNOWN else None


@dataclass
class DBTSemanticModelDefinition:
    entities: List[DBTSemanticEntity] = field(default_factory=list)
    dimensions: List[DBTSemanticDimension] = field(default_factory=list)
    measures: List[DBTSemanticMeasure] = field(default_factory=list)
    # dbt allows declaring `primary_entity` on the semantic model instead of
    # listing an entity of type `primary`; MetricFlow joins on it either way.
    primary_entity: Optional[str] = None

    def has_no_fields(self) -> bool:
        """True when nothing here can become a schema field.

        `primary_entity` is deliberately not counted: it names an entity rather
        than declaring one, so a model carrying only that has no column to emit.
        """
        return not (self.entities or self.dimensions or self.measures)


@dataclass
class DBTSemanticModelParse:
    """The outcome of parsing one raw semantic model node."""

    definition: DBTSemanticModelDefinition
    # Parts of the raw node that could not be read, for the ingestion report.
    # Empty for every well-formed manifest. Held here rather than on the
    # definition because it describes the parse, not the model: the caller
    # reports it once, against the node key it alone knows, and nothing
    # downstream of extraction has any use for it.
    discarded: List[str] = field(default_factory=list)


def _first_present(raw: Mapping[str, Any], *keys: str) -> Any:
    """Read the first key that is present and non-None.

    The dbt manifest uses snake_case (`type_params`, `create_metric`) while the
    dbt Cloud Discovery API returns camelCase (`typeParams`, `createMetric`).
    """
    for key in keys:
        value = raw.get(key)
        if value is not None:
            return value
    return None


def _optional_str(value: Any) -> Optional[str]:
    """Keep a non-string manifest value out of a typed Optional[str] field."""
    return value if isinstance(value, str) else None


def _name_or_blank(
    raw: Mapping[str, Any], section: str, index: int, discarded: List[str]
) -> str:
    name = raw.get("name")
    if isinstance(name, str) and name.strip():
        return name
    discarded.append(f"{section}[{index}] has no usable name")
    return ""


def _iter_mappings(
    value: Any, section: str, discarded: List[str]
) -> List[Tuple[int, Mapping[str, Any]]]:
    """Read a list-of-objects manifest section, recording anything unusable.

    A wrong shape here would otherwise raise and cost the whole node; silently
    returning an empty list would drop every field of that kind with nothing to
    explain it.

    Pairs each item with its index in the *original* list, so a message about
    one entry points at the entry the author actually wrote.
    """
    if value is None:
        return []
    if not isinstance(value, list):
        discarded.append(f"{section} is {type(value).__name__}, expected a list")
        return []
    items: List[Tuple[int, Mapping[str, Any]]] = []
    for index, item in enumerate(value):
        if isinstance(item, Mapping):
            items.append((index, item))
        else:
            discarded.append(
                f"{section}[{index}] is {type(item).__name__}, expected an object"
            )
    return items


def _agg_or_default(
    raw_measure: Mapping[str, Any], index: int, discarded: List[str]
) -> Any:
    """Read a measure's `agg`, reporting a value that is not a string.

    Returned uncoerced so the `measure:<agg>` column string is unchanged;
    `DBTSemanticMeasure.aggregation` is what keeps a non-string out of the
    first-class entities.
    """
    # An explicit `"agg": null` is an absent aggregation, not a malformed one:
    # `.get` with a default would return None for it and report a shape problem
    # the author does not have.
    agg = raw_measure.get("agg")
    if agg is None:
        return SEMANTIC_MEASURE_AGG_UNKNOWN
    if not isinstance(agg, str):
        discarded.append(
            f"measures[{index}] has a non-string agg, so it is emitted "
            "without an aggregation function"
        )
    return agg


def parse_semantic_model(raw: Mapping[str, Any]) -> DBTSemanticModelParse:
    """Parse a raw semantic model node into a typed definition.

    Accepts either a manifest.json `semantic_models` entry or a dbt Cloud
    Discovery API `semanticModels` node. Tolerates a malformed entry per field
    rather than losing the whole model.
    """
    discarded: List[str] = []
    entities = [
        DBTSemanticEntity(
            name=_name_or_blank(raw_entity, "entities", index, discarded),
            # Defaulted here, not at use, to preserve the flattened column's
            # `data_type` strings exactly (see the constants above).
            type=raw_entity.get("type", SEMANTIC_ENTITY_TYPE_UNKNOWN),
            description=raw_entity.get("description", ""),
            expr=_optional_str(raw_entity.get("expr")),
        )
        for index, raw_entity in _iter_mappings(
            raw.get("entities"), "entities", discarded
        )
    ]

    dimensions: List[DBTSemanticDimension] = []
    for index, raw_dimension in _iter_mappings(
        raw.get("dimensions"), "dimensions", discarded
    ):
        type_params = _first_present(raw_dimension, "type_params", "typeParams")
        if type_params is None:
            type_params = {}
        elif not isinstance(type_params, Mapping):
            # Present but not an object, so the time granularity inside it is
            # unreadable. Reported like every other malformed shape rather than
            # silently costing the dimension its granularity.
            discarded.append(
                f"dimensions[{index}] has a non-object type_params, "
                "so its time granularity was dropped"
            )
            type_params = {}
        dimensions.append(
            DBTSemanticDimension(
                name=_name_or_blank(raw_dimension, "dimensions", index, discarded),
                type=raw_dimension.get("type", SEMANTIC_DIMENSION_TYPE_CATEGORICAL),
                description=raw_dimension.get("description", ""),
                expr=_optional_str(raw_dimension.get("expr")),
                time_granularity=_optional_str(
                    _first_present(type_params, "time_granularity", "timeGranularity")
                ),
            )
        )

    measures = [
        DBTSemanticMeasure(
            name=_name_or_blank(raw_measure, "measures", index, discarded),
            agg=_agg_or_default(raw_measure, index, discarded),
            description=raw_measure.get("description", ""),
            expr=_optional_str(raw_measure.get("expr")),
            create_metric=bool(
                _first_present(raw_measure, "create_metric", "createMetric")
            ),
        )
        for index, raw_measure in _iter_mappings(
            raw.get("measures"), "measures", discarded
        )
    ]

    return DBTSemanticModelParse(
        definition=DBTSemanticModelDefinition(
            entities=entities,
            dimensions=dimensions,
            measures=measures,
            primary_entity=_optional_str(
                _first_present(raw, "primary_entity", "primaryEntity")
            ),
        ),
        discarded=discarded,
    )


def convert_semantic_model_fields_to_columns(
    definition: DBTSemanticModelDefinition,
) -> List[DBTColumn]:
    """Convert semantic model fields to DBTColumn objects for schema display."""
    columns: List[DBTColumn] = []
    index = 0

    # An unnamed entry cannot become a schema field; it is already recorded in
    # the parse's `discarded` list and reported by the caller.
    for entity in (e for e in definition.entities if e.name):
        columns.append(
            DBTColumn(
                name=entity.name,
                comment="",
                description=entity.description or f"Entity ({entity.type})",
                index=index,
                data_type=f"entity:{entity.type}",
            )
        )
        index += 1

    for dimension in (d for d in definition.dimensions if d.name):
        columns.append(
            DBTColumn(
                name=dimension.name,
                comment="",
                description=dimension.description or f"Dimension ({dimension.type})",
                index=index,
                data_type=f"dimension:{dimension.type}",
            )
        )
        index += 1

    for measure in (m for m in definition.measures if m.name):
        columns.append(
            DBTColumn(
                name=measure.name,
                comment="",
                description=measure.description or f"Measure ({measure.agg})",
                index=index,
                data_type=f"measure:{measure.agg}",
            )
        )
        index += 1

    return columns


@dataclass(frozen=True)
class DBTColumnLineageInfo:
    """Column-level lineage info. Frozen to allow use in sets for deduplication.

    CLL from semantic views is identified by the dataset's subtype (Semantic View).
    """

    upstream_dbt_name: str
    upstream_col: str
    downstream_col: str


def _build_table_mapping(
    compiled_sql: str,
    upstream_nodes: List[str],
    all_nodes_map: Dict[str, Any],
) -> Dict[str, str]:
    """Build mapping of table references (including aliases) to dbt source node names."""
    table_to_dbt_name: Dict[str, str] = {}
    for upstream_dbt_name in upstream_nodes:
        if upstream_dbt_name in all_nodes_map:
            upstream_node = all_nodes_map[upstream_dbt_name]
            table_name = upstream_node.name.upper()
            if table_name in table_to_dbt_name:
                logger.warning(
                    f"Semantic view table name collision: '{table_name}' maps to both "
                    f"'{table_to_dbt_name[table_name]}' and '{upstream_dbt_name}'. "
                    f"Using '{upstream_dbt_name}'."
                )
            table_to_dbt_name[table_name] = upstream_dbt_name

    # Parse TABLES section to extract alias mappings
    tables_section = _SV_TABLES_SECTION_RE.search(compiled_sql)
    if tables_section:
        tables_content = tables_section.group(1)
        alias_matches = _SV_ALIAS_RE.findall(tables_content)
        for alias, table_name in alias_matches:
            alias_upper = alias.upper()
            table_upper = table_name.upper()
            if table_upper in table_to_dbt_name:
                table_to_dbt_name[alias_upper] = table_to_dbt_name[table_upper]

    return table_to_dbt_name


def _parse_derived_metrics(
    compiled_sql: str,
    cll_info: Set["DBTColumnLineageInfo"],
) -> None:
    """Parse derived metrics computed from other metrics."""
    metric_to_sources: Dict[str, List[Tuple[str, str]]] = {}
    for cll in cll_info:
        if cll.downstream_col not in metric_to_sources:
            metric_to_sources[cll.downstream_col] = []
        metric_to_sources[cll.downstream_col].append(
            (cll.upstream_dbt_name, cll.upstream_col)
        )

    for match in _SV_DERIVED_METRIC_RE.finditer(compiled_sql):
        output_metric = match.group(1).strip('"').lower()
        expression = match.group(2)

        refs = _SV_TABLE_METRIC_REF_RE.findall(expression)
        for _table_ref, metric_name in refs:
            metric_name_lower = metric_name.strip('"').lower()
            if metric_name_lower in metric_to_sources:
                for upstream_dbt_name, source_col in metric_to_sources[
                    metric_name_lower
                ]:
                    _add_cll_entry(
                        cll_info, upstream_dbt_name, source_col, output_metric
                    )


def parse_semantic_view_cll(
    compiled_sql: str,
    upstream_nodes: List[str],
    all_nodes_map: Dict[str, Any],
) -> List[DBTColumnLineageInfo]:
    """
    Parse semantic view DDL to extract column-level lineage.

    Extracts mappings from DIMENSIONS, FACTS, and METRICS sections.
    Returns list of DBTColumnLineageInfo mapping upstream columns to downstream columns.
    """
    if not compiled_sql:
        return []

    cll_info: Set[DBTColumnLineageInfo] = set()

    table_to_dbt_name = _build_table_mapping(
        compiled_sql, upstream_nodes, all_nodes_map
    )
    if not table_to_dbt_name:
        return []

    # Parse METRICS first (more specific pattern)
    for match in _SV_METRIC_RE.finditer(compiled_sql):
        table_ref = match.group(1).strip('"').upper()
        output_column = match.group(2).strip('"').lower()
        source_column = match.group(3).strip('"').lower()

        if table_ref in table_to_dbt_name:
            _add_cll_entry(
                cll_info,
                table_to_dbt_name[table_ref],
                source_column,
                output_column,
            )

    # Parse DIMENSIONS/FACTS (simpler 1:1 mapping with AS keyword)
    for match in _SV_DIMENSION_RE.finditer(compiled_sql):
        table_ref = match.group(1).strip('"').upper()
        source_column = match.group(2).strip('"').lower()
        output_column = match.group(3).strip('"').lower()

        if table_ref in table_to_dbt_name:
            _add_cll_entry(
                cll_info,
                table_to_dbt_name[table_ref],
                source_column,
                output_column,
            )

    _parse_derived_metrics(compiled_sql, cll_info)

    return list(cll_info)


@dataclass
class DBTModelPerformance:
    # This is specifically for model/snapshot builds.

    run_id: str
    status: str
    start_time: datetime
    end_time: datetime
    message: Optional[str] = None
    # True when start/end were not reported by dbt and were filled in (from
    # run_results generated_at, or ingestion time on dbt Cloud). Such records
    # only feed contract run events; they are not emitted as process runs.
    timing_inferred: bool = False
    # False when the invocation could not have executed the model's DDL
    # (e.g. ``dbt compile``), so it says nothing about contracts.
    built_relation: bool = True

    def is_success(self) -> bool:
        return self.status == "success"


@dataclass
class DBTContract:
    """Represents DBT model contract configuration."""

    enforced: bool
    checksum: Optional[str] = None


@dataclass
class DBTNode:
    """
    The DBTNode is generated by joining data from the manifest and catalog files.
    It can contain source/model/seed/test nodes, and models can have a variety of
    materialization types.
    """

    database: Optional[str]
    schema: Optional[str]
    name: str  # name, identifier
    alias: Optional[str]  # alias if present
    comment: str
    description: str
    language: Optional[str]
    raw_code: Optional[str]

    dbt_adapter: Optional[str]
    dbt_name: str  # dbt unique identifier
    dbt_file_path: Optional[str]
    dbt_package_name: Optional[str]  # this is pretty much always present

    node_type: str  # source, model, snapshot, seed, test (dbt's resource_type)
    max_loaded_at: Optional[datetime]
    materialization: Optional[str]  # table, view, ephemeral, incremental, snapshot
    # see https://docs.getdbt.com/reference/artifacts/manifest-json
    catalog_type: Optional[str]
    missing_from_catalog: (
        bool  # indicates if the node was missing from the catalog.json
    )

    # meta.owner, which dbt lets be a list.
    owner: Optional[Union[str, List[str]]]

    # Populated only for node_type == "semantic_model". The flattened `columns`
    # below are derived from it; this keeps the structure (entity kinds,
    # aggregations, time granularities) that flattening throws away.
    semantic_model_def: Optional[DBTSemanticModelDefinition] = None
    # A source's warehouse table name, when it differs from its name.
    identifier: Optional[str] = None
    # The latest version of a versioned model, from the manifest.
    latest_version: Optional[str] = None

    columns: List[DBTColumn] = field(default_factory=list)
    upstream_nodes: List[str] = field(default_factory=list)  # list of upstream dbt_name
    upstream_cll: List[DBTColumnLineageInfo] = field(default_factory=list)
    raw_sql_parsing_result: Optional[SqlParsingResult] = (
        None  # only set for nodes that don't depend on ephemeral models
    )
    cll_debug_info: Optional[SqlParsingDebugInfo] = None

    meta: Dict[str, Any] = field(default_factory=dict)
    query_tag: Dict[str, Any] = field(default_factory=dict)

    tags: List[str] = field(default_factory=list)
    compiled_code: Optional[str] = None

    test_info: Optional["DBTTest"] = None  # only populated if node_type == 'test'
    test_results: List["DBTTestResult"] = field(default_factory=list)
    freshness_info: Optional["DBTFreshnessInfo"] = (
        None  # only populated for sources with freshness
    )

    model_performances: List["DBTModelPerformance"] = field(default_factory=list)

    # Stats from catalog.json (e.g., num_rows, num_bytes from BigQuery/Snowflake)
    row_count: Optional[int] = None
    size_in_bytes: Optional[int] = None

    convert_urns_to_lowercase: bool = False

    contract: Optional[DBTContract] = None
    model_constraints: List[DBTConstraint] = field(default_factory=list)

    # Columns as declared in the manifest's contract section (not catalog-
    # merged). When None, contract-related code paths fall back to ``columns``.
    contract_columns: Optional[List["DBTColumn"]] = None

    @staticmethod
    def _join_parts(parts: List[Optional[str]]) -> str:
        joined = ".".join([part for part in parts if part])
        assert joined
        return joined

    def get_db_fqn(self) -> str:
        if self.is_semantic_model():
            # A semantic model is a logical structure defined in YAML - it is never
            # materialized, so it has no warehouse address of its own. The database and
            # schema we hold for it are borrowed from the model it sits on, which makes
            # this name collide with that model's whenever the two share a name (dbt's
            # own documented convention) and churn whenever the model moves. Key it by
            # dbt's unique id instead, as we already do for exposures.
            return self.dbt_name

        # Database might be None, but schema and name should always be present.
        return self.relation_fqn(self.database, self.schema, self.name)

    @staticmethod
    def relation_fqn(database: Optional[str], schema: Optional[str], name: str) -> str:
        return DBTNode._join_parts([database, schema, name]).replace('"', "")

    def _target_platform_schema(self, target_platform: str) -> Optional[str]:
        if is_dremio_platform(target_platform) and self.schema == DBT_DREMIO_NO_SCHEMA:
            return None
        return self.schema

    def get_target_platform_fqn(self, target_platform: str) -> str:
        """The name the target platform's own source gives this node's dataset.

        The Dremio source names every dataset ``dremio.<path>``, lowercased, and
        dbt-dremio's ``no_schema`` placeholder is not part of that path.
        """
        if self.is_semantic_model() or not is_dremio_platform(target_platform):
            return self.get_db_fqn()
        return dremio_dataset_name(
            [
                self.database,
                self._target_platform_schema(target_platform),
                self.name,
            ]
        ).replace('"', "")

    def get_urn(
        self,
        target_platform: str,
        env: str,
        # If target_platform = dbt, this is the dbt platform instance.
        # Otherwise, it's the target platform instance.
        data_platform_instance: Optional[str],
    ) -> str:
        db_fqn = self.get_target_platform_fqn(target_platform)
        if self.convert_urns_to_lowercase:
            db_fqn = db_fqn.lower()
        return mce_builder.make_dataset_urn_with_platform_instance(
            platform=target_platform,
            name=db_fqn,
            platform_instance=data_platform_instance,
            env=env,
        )

    def is_ephemeral_model(self) -> bool:
        return self.materialization == "ephemeral"

    def is_semantic_model(self) -> bool:
        return self.node_type == DBT_NODE_TYPE_SEMANTIC_MODEL

    def _fake_ephemeral_parts(self, target_platform: str) -> List[Optional[str]]:
        assert self.is_ephemeral_model()

        schema = self._target_platform_schema(target_platform)
        if schema and is_dremio_platform(target_platform):
            # A nested Dremio folder is a dotted schema, but detach_ctes keeps only
            # 3 parts of the swapped-in name. Fold the folders into one part: the
            # name is a placeholder that only has to match its own URN.
            schema = schema.replace(".", "_")
        return [self.database, schema, f"__datahub__dbt__ephemeral__{self.name}"]

    def get_fake_ephemeral_table_name(self, target_platform: str) -> str:
        """The table name an ephemeral model's CTE is swapped for in compiled SQL."""
        db_fqn = self._join_parts(self._fake_ephemeral_parts(target_platform))
        return db_fqn.lower().replace('"', "")

    def get_fake_ephemeral_dataset_name(self, target_platform: str) -> str:
        """The placeholder dataset name the schema resolver gives
        get_fake_ephemeral_table_name."""
        if is_dremio_platform(target_platform):
            return dremio_dataset_name(
                self._fake_ephemeral_parts(target_platform)
            ).replace('"', "")
        return self.get_fake_ephemeral_table_name(target_platform)

    def get_urn_for_upstream_lineage(
        self,
        dbt_platform_instance: Optional[str],
        target_platform: str,
        target_platform_instance: Optional[str],
        env: str,
        skip_sources_in_lineage: bool,
    ) -> str:
        """
        Get the urn to use when referencing this node in a dbt node's upstream lineage.

        If the node does not exist in the target platform (ephemeral, test, semantic
        model), we should point at the dbt node.
        If the node is a source node, and skip_sources_in_lineage is not enabled, we should also point at the dbt node.
        Otherwise, the node is materialized in the target platform, and so lineage should
        point there.
        """
        # TODO: This logic shouldn't live in the DBTNode class. It should be moved to the source.

        platform_value = DBT_PLATFORM
        platform_instance_value = dbt_platform_instance

        if not self.exists_in_target_platform:
            pass  # leave it pointing at dbt
        elif self.node_type == "source" and not skip_sources_in_lineage:
            pass  # leave it as dbt
        else:
            # upstream urns point to the target platform
            platform_value = target_platform
            platform_instance_value = target_platform_instance

        return self.get_urn(
            target_platform=platform_value,
            env=env,
            data_platform_instance=platform_instance_value,
        )

    @property
    def exists_in_target_platform(self):
        # Semantic models are logical, not physical: they are defined in the dbt project
        # and never materialized, so there is no warehouse entity to emit or point at.
        return not (
            self.is_ephemeral_model()
            or self.node_type == "test"
            or self.is_semantic_model()
        )

    def set_columns(self, schema_fields: List[SchemaField]) -> None:
        """Update the column list."""

        self.columns = [
            DBTColumn(
                name=schema_field.fieldPath,
                comment="",
                description="",
                index=i,
                data_type=schema_field.nativeDataType,
                datahub_data_type=schema_field.type,
            )
            for i, schema_field in enumerate(schema_fields)
        ]


DBT_EXPOSURE_TYPES: Tuple[str, ...] = (
    "dashboard",
    "notebook",
    "ml",
    "application",
    "analysis",
)

DBT_EXPOSURE_MATURITY: Tuple[str, ...] = ("high", "medium", "low")


@dataclass
class DBTExposure:
    """
    Represents a dbt exposure - a downstream consumer of dbt models.
    Exposures can be dashboards, notebooks, ML models, applications, or analysis tools.
    See https://docs.getdbt.com/docs/build/exposures
    """

    name: str
    unique_id: str  # e.g., "exposure.my_project.my_dashboard"
    type: Literal["dashboard", "notebook", "ml", "application", "analysis"]
    owner_name: Optional[str] = None
    owner_email: Optional[str] = None
    description: Optional[str] = None
    url: Optional[str] = None
    maturity: Optional[Literal["high", "medium", "low"]] = None
    depends_on: List[str] = field(
        default_factory=list
    )  # list of upstream dbt node unique_ids
    tags: List[str] = field(default_factory=list)
    meta: Dict[str, Any] = field(default_factory=dict)
    dbt_package_name: Optional[str] = None
    dbt_file_path: Optional[str] = None

    def get_urn(
        self,
        platform_instance: Optional[str],
    ) -> str:
        """Generate a Dashboard URN for this exposure."""
        return DashboardUrn.create_from_ids(
            platform=DBT_PLATFORM,
            name=self.unique_id,
            platform_instance=platform_instance,
        ).urn()


# dbt metric types. `simple` is also the fallback when `type` is absent.
METRIC_TYPE_SIMPLE = "simple"
METRIC_TYPE_RATIO = "ratio"
METRIC_TYPE_DERIVED = "derived"
METRIC_TYPE_CONVERSION = "conversion"

# Metric types whose type_params reference other metrics rather than measures.
METRIC_TYPES_WITH_METRIC_INPUTS = frozenset(
    {METRIC_TYPE_RATIO, METRIC_TYPE_DERIVED, METRIC_TYPE_CONVERSION}
)


def parse_dbt_metric_filter(value: Any) -> Optional[str]:
    """Flatten a dbt metric filter into a single SQL predicate.

    dbt >= 1.7 emits ``{"where_filters": [{"where_sql_template": "..."}]}``;
    dbt 1.6 emitted a bare string. dbt Cloud's Discovery API returns the same
    object shape.
    """
    if isinstance(value, str):
        return value or None
    if isinstance(value, dict):
        where_filters = value.get("where_filters")
        if isinstance(where_filters, list):
            templates = [
                where_filter["where_sql_template"]
                for where_filter in where_filters
                if isinstance(where_filter, dict)
                and isinstance(where_filter.get("where_sql_template"), str)
            ]
            if len(templates) > 1:
                # AND binds tighter than OR, so joining `a OR b` to `c OR d`
                # bare gives `a OR (b AND c) OR d` - a different predicate
                # than dbt's, which applies each where_filter in turn. A lone
                # template needs no grouping, since nothing is joined to it.
                return " AND ".join(f"({template})" for template in templates)
            if templates:
                return templates[0]
    return None


@dataclass(frozen=True)
class DBTMetricInput:
    """A measure or metric reference inside a dbt metric's `type_params`.

    dbt >= 1.7 uses ``{"name": ..., "filter": ..., "alias": ...}``; dbt 1.6
    sometimes uses a bare string.
    """

    name: str
    # The predicate dbt applies to this input alone, distinct from the metric's
    # own `filter`. Not emitted as a field of its own - metricInfo has none -
    # but read so a filtered input does not get an unfiltered expression.
    filter: Optional[str] = None


@dataclass
class DBTMetric:
    """A dbt metric from the manifest's top-level `metrics` block.

    Separate from ``semantic_models``: a metric aggregates a measure declared
    on a semantic model, or derives from other metrics.
    See https://docs.getdbt.com/docs/build/metrics-overview
    """

    name: str
    unique_id: str  # e.g. "metric.my_project.revenue"
    label: Optional[str] = None
    description: Optional[str] = None
    type: str = METRIC_TYPE_SIMPLE
    # type_params.measure + type_params.input_measures
    measures: List[DBTMetricInput] = field(default_factory=list)
    # type_params.metrics + metric-valued numerator/denominator
    input_metrics: List[DBTMetricInput] = field(default_factory=list)
    # A ratio's two sides, kept whole. `input_metrics` above is deduplicated by
    # name for derivedFrom edges, which collapses a ratio whose sides name the
    # same metric with different filters - and the filter is then the only
    # thing telling them apart.
    numerator: Optional[DBTMetricInput] = None
    denominator: Optional[DBTMetricInput] = None
    expr: Optional[str] = None
    filter: Optional[str] = None
    # A cumulative metric accumulates over one of these. Rendered into the
    # expression as a trailing SQL comment, since metricInfo has no field for
    # them and without one a 7-day running total is indistinguishable from the
    # plain aggregation it is built on.
    window: Optional[str] = None
    grain_to_date: Optional[str] = None
    tags: List[str] = field(default_factory=list)
    depends_on: List[str] = field(default_factory=list)
    # config.meta, falling back to the top-level meta; input to meta_mapping.
    meta: Dict[str, Any] = field(default_factory=dict)
    # meta.owner, as dbt nodes read it; used when no add_owner rule matches.
    owner: Optional[Union[str, List[str]]] = None
    # meta.owner was set but was neither a string nor a list of strings, so it
    # was dropped. The emitter reports it only when owner extraction is on and
    # no add_owner rule matched, the case where meta.owner would be used.
    owner_unusable: bool = False

    @property
    def display_name(self) -> str:
        return self.label or self.name

    @property
    def references_metrics(self) -> bool:
        return self.type in METRIC_TYPES_WITH_METRIC_INPUTS


@dataclass
class DBTMetricsParse:
    """The outcome of parsing a manifest's `metrics` block."""

    metrics: List[DBTMetric] = field(default_factory=list)
    # Entries that could not be read, as (unique id, cause). Held rather than
    # reported at parse time so the caller can report them only on a run that
    # would have emitted them.
    unreadable: List[Tuple[str, Exception]] = field(default_factory=list)


def _metric_input(value: Any) -> Optional[DBTMetricInput]:
    """Coerce a dbt measure/metric reference into a DBTMetricInput.

    dbt >= 1.7 emits ``{"name": ..., "alias": ...}``; dbt 1.6 sometimes emits a
    bare string. Anything else (including a null) yields None.
    """
    if isinstance(value, str):
        return DBTMetricInput(name=value) if value else None
    if isinstance(value, dict):
        name = value.get("name")
        if isinstance(name, str) and name:
            return DBTMetricInput(
                name=name, filter=parse_dbt_metric_filter(value.get("filter"))
            )
    return None


def _metric_inputs(values: Any) -> List[DBTMetricInput]:
    if not isinstance(values, list):
        return []
    return [parsed for parsed in (_metric_input(value) for value in values) if parsed]


def _dedupe_metric_inputs(inputs: List[DBTMetricInput]) -> List[DBTMetricInput]:
    seen: Set[str] = set()
    deduped: List[DBTMetricInput] = []
    for item in inputs:
        if item.name in seen:
            continue
        seen.add(item.name)
        deduped.append(item)
    return deduped


def _metric_window(value: Any) -> Optional[str]:
    """Flatten a cumulative metric's window into `"<count> <granularity>"`.

    dbt >= 1.7 emits ``{"count": 7, "granularity": "day"}``; earlier versions
    emitted a bare string.
    """
    if isinstance(value, str):
        return value or None
    if isinstance(value, dict):
        count = value.get("count")
        granularity = value.get("granularity")
        if isinstance(count, int) and isinstance(granularity, str):
            return f"{count} {granularity}"
    return None


def _optional_str_value(value: Any) -> Optional[str]:
    """Keep a non-string manifest value out of the typed model."""
    return value if isinstance(value, str) else None


def _parse_metric(key: str, metric_node: Dict[str, Any], tag_prefix: str) -> DBTMetric:
    type_params = metric_node.get("type_params")
    if type_params is None:
        type_params = {}
    elif not isinstance(type_params, dict):
        # Not a parse crash, so the per-entry guard would never engage - and
        # everything a metric is computed from lives in here, so the metric
        # would be published with neither an expression nor an upstream. Raised
        # so it is dropped and reported like any other unreadable entry.
        raise ValueError(
            f"type_params is {type(type_params).__name__}, expected an object"
        )

    # Rendered into a subTypes aspect, so a non-string would fail at
    # serialization; fall back to the same default as an absent type.
    metric_type = _optional_str_value(metric_node.get("type")) or METRIC_TYPE_SIMPLE

    measures = _metric_inputs(type_params.get("input_measures"))
    single_measure = _metric_input(type_params.get("measure"))
    if single_measure:
        measures.append(single_measure)

    input_metrics = _metric_inputs(type_params.get("metrics"))
    # A ratio's numerator/denominator name metrics in modern dbt but named
    # measures in early 1.6. Collect both; the emitter resolves against the
    # known metric names first and falls back to measures.
    numerator = _metric_input(type_params.get("numerator"))
    denominator = _metric_input(type_params.get("denominator"))
    for ratio_input in (numerator, denominator):
        if ratio_input:
            input_metrics.append(ratio_input)

    # dbt 1.9 moved conversion/cumulative inputs into their own blocks.
    for nested_key, measure_keys in (
        ("conversion_type_params", ("base_measure", "conversion_measure")),
        ("cumulative_type_params", ("measure",)),
    ):
        nested = type_params.get(nested_key)
        if not isinstance(nested, dict):
            continue
        for measure_key in measure_keys:
            nested_measure = _metric_input(nested.get(measure_key))
            if nested_measure:
                measures.append(nested_measure)

    depends_on = metric_node.get("depends_on")
    depends_on_nodes = (
        depends_on.get("nodes", []) if isinstance(depends_on, dict) else []
    )

    tags = [tag_prefix + tag for tag in metric_node.get("tags") or []]

    config = metric_node.get("config")
    config_meta = config.get("meta") if isinstance(config, dict) else None
    config_meta = config_meta if isinstance(config_meta, dict) else {}
    top_level_meta = metric_node.get("meta")
    top_level_meta = top_level_meta if isinstance(top_level_meta, dict) else {}
    # The two lookups go in opposite directions on purpose. meta follows
    # semantic models (dbt >= 1.10 nests it under config); owner follows dbt
    # nodes (dbt_core reads the top-level meta first).
    meta = config_meta or top_level_meta
    raw_owner = top_level_meta.get("owner")
    if raw_owner is None:
        raw_owner = config_meta.get("owner")
    owner = _metric_owner(raw_owner)

    # dbt 1.9 moved these into their own block; earlier versions put them
    # directly on type_params.
    cumulative = type_params.get("cumulative_type_params")
    cumulative = cumulative if isinstance(cumulative, dict) else {}

    return DBTMetric(
        # Coerced like expr and grain_to_date below: a manifest can hold
        # anything, `name` becomes a urn id and `label` becomes metricInfo.name,
        # and a non-string reaching either fails at serialization in the sink,
        # outside every guard this source has. A non-string name is dropped to
        # "" and skipped by the emitter, like an absent one.
        name=_optional_str_value(metric_node.get("name")) or "",
        unique_id=key,
        label=_optional_str_value(metric_node.get("label")),
        description=_optional_str_value(metric_node.get("description")),
        type=metric_type,
        measures=_dedupe_metric_inputs(measures),
        input_metrics=_dedupe_metric_inputs(input_metrics),
        numerator=numerator,
        denominator=denominator,
        # Coerced: the emitter calls .strip() on it, and a manifest can hold
        # anything. Same guard as a measure's `agg`.
        expr=_optional_str_value(type_params.get("expr")),
        filter=parse_dbt_metric_filter(metric_node.get("filter")),
        window=_metric_window(type_params.get("window") or cumulative.get("window")),
        grain_to_date=_optional_str_value(
            type_params.get("grain_to_date") or cumulative.get("grain_to_date")
        ),
        tags=tags,
        depends_on=depends_on_nodes,
        meta=meta,
        owner=owner,
        # An empty owner is treated as absent, as dbt nodes treat it.
        owner_unusable=raw_owner not in (None, "", []) and owner is None,
    )


def _metric_owner(value: Any) -> Optional[Union[str, List[str]]]:
    """A metric's meta.owner, if it has a shape the owner path can use.

    Anything else (a mapping, a number, a list holding one) would fail when
    turned into a user urn, which would skip the whole metric.
    """
    if isinstance(value, str) and value:
        return value
    if isinstance(value, list) and value and all(isinstance(v, str) for v in value):
        return value
    return None


def extract_dbt_metrics(
    manifest_metrics: Dict[str, Dict[str, Any]], tag_prefix: str
) -> DBTMetricsParse:
    """Extract dbt metrics from the manifest.json metrics section (dbt 1.6+).

    Unreadable entries are returned rather than reported here: metrics are
    parsed on every run but only used when semanticModel/metric emission is
    on, and a warning about skipping a metric that was never going to be
    emitted is noise for everyone else. The caller reports them at the point
    of use.
    """
    metrics: List[DBTMetric] = []
    unreadable: List[Tuple[str, Exception]] = []
    for key, metric_node in manifest_metrics.items():
        # Per entry: one unreadable metric must not cost the project every
        # other one.
        try:
            parsed = _parse_metric(key, metric_node, tag_prefix)
        except Exception as e:
            # Logged unconditionally, so a dropped metric is never invisible
            # even on a run that does not reach the report.
            logger.warning(f"Could not read dbt metric {key}: {e}", exc_info=True)
            unreadable.append((key, e))
            continue
        metrics.append(parsed)
    return DBTMetricsParse(metrics=metrics, unreadable=unreadable)


def make_meta_action_processor(config: "DBTCommonConfig") -> OperationProcessor:
    """The meta_mapping processor shared by dbt nodes, tests and metrics."""
    return OperationProcessor(
        config.meta_mapping,
        config.tag_prefix,
        "SOURCE_CONTROL",
        config.strip_user_ids_from_email,
        match_nested_props=True,
    )


def compile_owner_extraction_pattern(
    config: "DBTCommonConfig",
) -> Optional[Pattern[str]]:
    if not config.owner_extraction_pattern:
        return None
    return re.compile(config.owner_extraction_pattern)


def build_meta_mapped_aspects(
    meta_aspects: Dict[str, Any],
    *,
    owner: Optional[Union[str, List[str]]],
    tags: List[str],
    config: "DBTCommonConfig",
    compiled_owner_extraction_pattern: Optional[Pattern[str]],
) -> List[_Aspect]:
    """Owners, tags and meta_mapping aspects of a dbt node or metric.

    `meta_aspects` is what the meta_mapping processor returned for its meta;
    `owner` and `tags` are its meta.owner and dbt tags.
    """
    meta_owner_aspect = meta_aspects.get(Constants.ADD_OWNER_OPERATION)
    assert meta_owner_aspect is None or isinstance(meta_owner_aspect, OwnershipClass)
    meta_tag_aspect = meta_aspects.get(Constants.ADD_TAG_OPERATION)
    assert meta_tag_aspect is None or isinstance(meta_tag_aspect, GlobalTagsClass)

    aspects: List[_Aspect] = []
    if config.enable_owner_extraction:
        owners = aggregate_owners(
            owner,
            meta_owner_aspect,
            config=config,
            compiled_owner_extraction_pattern=compiled_owner_extraction_pattern,
        )
        if owners:
            aspects.append(OwnershipClass(owners=owners))
    tag_names = _aggregate_tag_names(
        tags, meta_tag_aspect, enable_meta_mapping=config.enable_meta_mapping
    )
    if tag_names:
        aspects.append(mce_builder.make_global_tag_aspect_with_tag_list(tag_names))
    aspects.extend(
        _meta_mapped_passthrough_aspects(
            meta_aspects, enable_meta_mapping=config.enable_meta_mapping
        )
    )
    return aspects


def _meta_mapped_passthrough_aspects(
    meta_aspects: Dict[str, Any], *, enable_meta_mapping: bool
) -> List[_Aspect]:
    """The meta_mapping aspects emitted as built.

    The enable_meta_mapping guard is kept even though callers only fill
    `meta_aspects` when it is on: it is the last line against a mapped aspect
    leaking out when mapping is off. Domains have never been gated by it.
    """
    aspects: List[_Aspect] = []
    if meta_aspects.get(Constants.ADD_TERM_OPERATION) and enable_meta_mapping:
        aspects.append(meta_aspects[Constants.ADD_TERM_OPERATION])
    if meta_aspects.get(Constants.ADD_DOMAIN_OPERATION):
        aspects.append(meta_aspects[Constants.ADD_DOMAIN_OPERATION])
    for operation in (
        Constants.ADD_DOC_LINK_OPERATION,
        Constants.ADD_STRUCTURED_PROPERTY_OPERATION,
    ):
        if meta_aspects.get(operation) and enable_meta_mapping:
            aspects.append(meta_aspects[operation])
    return aspects


def aggregate_owners(
    owner: Optional[Union[str, List[str]]],
    meta_owner_aspect: Optional[OwnershipClass],
    *,
    config: "DBTCommonConfig",
    compiled_owner_extraction_pattern: Optional[Pattern[str]],
) -> List[OwnerClass]:
    """Owners of a dbt node or metric: mapped owners win over meta.owner."""
    owner_list: List[OwnerClass] = []
    if meta_owner_aspect and config.enable_meta_mapping:
        # we disregard owners generated from node.owner because that is also coming from the meta section
        owner_list = meta_owner_aspect.owners
    elif owner:
        owners = owner if isinstance(owner, list) else [owner]

        for owner_name in owners:
            if compiled_owner_extraction_pattern:
                match = re.match(compiled_owner_extraction_pattern, owner_name)
                if match:
                    owner_name = match.group("owner")
                    logger.debug(
                        f"Owner after applying owner extraction pattern:'{config.owner_extraction_pattern}' is '{owner_name}'."
                    )
            if config.strip_user_ids_from_email:
                owner_name = owner_name.split("@")[0]
                logger.debug(f"Owner (after stripping email):{owner_name}")

            owner_list.append(
                OwnerClass(
                    owner=mce_builder.make_user_urn(owner_name),
                    type=OwnershipTypeClass.DATAOWNER,
                )
            )

    return sorted(owner_list, key=lambda x: x.owner)


def _aggregate_tag_names(
    tags: List[str],
    meta_tag_aspect: Optional[GlobalTagsClass],
    *,
    enable_meta_mapping: bool,
) -> List[str]:
    """Tags of a dbt node or metric: its own dbt tags plus mapped ones."""
    tags_list: List[str] = list(tags)
    if meta_tag_aspect and enable_meta_mapping:
        tags_list += [
            TagUrn.from_string(tag_association.tag).name
            for tag_association in meta_tag_aspect.tags
        ]
    return sorted(tags_list)


@dataclass(frozen=True)
class DBTProject:
    """One dbt project, the unit that is loaded and emitted independently.

    Under a globbed manifest_path a run has many of these; dbt Cloud and a
    single manifest_path have exactly one.
    """

    nodes: List[DBTNode]
    exposures: List[DBTExposure]
    metrics: DBTMetricsParse
    # dbt-side platform instance for every urn this project emits. Under a
    # glob it is the manifest's project_name, so two projects can never share
    # a dbt urn, an assertion guid or a semanticModel urn.
    platform_instance: Optional[str]
    # manifest metadata.project_name. None for dbt Cloud, which infers it.
    project_name: Optional[str]
    manifest_path: Optional[str]
    # Provenance written into customProperties of every node of this project.
    artifact_props: Dict[str, str]
    catalog_generated_at: Optional[datetime]
    manifest_generated_at: Optional[str]


def _query_id_prefix(platform_instance: Optional[str]) -> str:
    """A query-id-safe prefix that stays distinct per dbt project name.

    dbt project names may contain non-ASCII letters, which sanitizing would fold
    together, so a sanitized name also carries a short hash of the original.
    """
    instance = platform_instance or ""
    sanitized = _QUERY_URN_SANITIZE_PATTERN.sub("_", instance)
    if sanitized == instance:
        return instance
    digest = hashlib.sha256(instance.encode()).hexdigest()[:8]
    return f"{sanitized}_{digest}"


def get_custom_properties(node: DBTNode) -> Dict[str, str]:
    # initialize custom properties to node's meta props
    # (dbt-native node properties)
    custom_properties = node.meta

    # additional node attributes to extract to custom properties
    node_attributes = {
        "node_type": node.node_type,
        "materialization": node.materialization,
        "dbt_file_path": node.dbt_file_path,
        "catalog_type": node.catalog_type,
        "language": node.language,
        "dbt_unique_id": node.dbt_name,
        "dbt_package_name": node.dbt_package_name,
    }

    for attribute, node_attribute_value in node_attributes.items():
        if node_attribute_value is not None:
            custom_properties[attribute] = node_attribute_value

    custom_properties = {key: str(value) for key, value in custom_properties.items()}

    return custom_properties


def _get_dbt_cte_names(name: str, adapter: str) -> List[str]:
    # Match the dbt CTE naming scheme:
    # The default is defined here https://github.com/dbt-labs/dbt-core/blob/4122f6c308c88be4a24c1ea490802239a4c1abb8/core/dbt/adapters/base/relation.py#L222
    # However, since this PR https://github.com/dbt-labs/dbt-core/pull/2712, it's also possible
    # for adapters to override this default. Only a handful actually do though:
    # https://github.com/search?type=code&q=add_ephemeral_prefix+path:/%5Edbt%5C/adapters%5C//

    # Regardless, we need to keep the original name to work with older dbt versions.
    default_cte_name = f"__dbt__cte__{name}"

    adapter_cte_names = {
        "hive": f"tmp__dbt__cte__{name}",
        "oracle": f"dbt__cte__{name}__",
        "netezza": f"dbt__cte__{name}",
        "exasol": f"dbt__CTE__{name}",
        "db2": f"DBT_CTE__{name}",  # ibm db2
    }

    cte_names = [default_cte_name]
    if adapter in adapter_cte_names:
        cte_names.append(adapter_cte_names[adapter])

    return cte_names


def get_upstreams(
    upstreams: List[str],
    all_nodes: Dict[str, DBTNode],
    target_platform: str,
    target_platform_instance: Optional[str],
    environment: str,
    platform_instance: Optional[str],
    skip_sources_in_lineage: bool,
) -> List[str]:
    upstream_urns = []

    for upstream in sorted(upstreams):
        if upstream not in all_nodes:
            logger.debug(
                f"Upstream node - {upstream} not found in all manifest entities."
            )
            continue

        upstream_manifest_node = all_nodes[upstream]

        # This logic creates lineages among dbt nodes.
        urn = upstream_manifest_node.get_urn_for_upstream_lineage(
            dbt_platform_instance=platform_instance,
            target_platform=target_platform,
            target_platform_instance=target_platform_instance,
            env=environment,
            skip_sources_in_lineage=skip_sources_in_lineage,
        )
        upstream_urns.append(urn)

    return upstream_urns


def get_upstreams_for_test(
    test_node: DBTNode,
    all_nodes_map: Dict[str, DBTNode],
    platform_instance: Optional[str],
    environment: str,
) -> Dict[str, str]:
    upstreams = {}

    for upstream in test_node.upstream_nodes:
        if upstream not in all_nodes_map:
            logger.debug(
                f"Upstream node of test {upstream} not found in all manifest entities."
            )
            continue

        upstream_manifest_node = all_nodes_map[upstream]

        upstreams[upstream] = upstream_manifest_node.get_urn(
            target_platform=DBT_PLATFORM,
            data_platform_instance=platform_instance,
            env=environment,
        )

    return upstreams


def make_mapping_upstream_lineage(
    upstream_urn: str,
    downstream_urn: str,
    node: DBTNode,
    convert_column_urns_to_lowercase: bool,
    skip_sources_in_lineage: bool,
) -> UpstreamLineageClass:
    cll = []
    if not (node.node_type == "source" and skip_sources_in_lineage):
        # If `skip_sources_in_lineage` is enabled, we want to generate table lineage (for siblings)
        # but not CLL. That's because CLL will make it look like the warehouse node has downstream
        # column lineage, but it's really just empty.
        for column in node.columns or []:
            field_name = column.name
            if convert_column_urns_to_lowercase:
                field_name = field_name.lower()

            cll.append(
                FineGrainedLineage(
                    upstreamType=FineGrainedLineageUpstreamType.FIELD_SET,
                    upstreams=[
                        mce_builder.make_schema_field_urn(upstream_urn, field_name)
                    ],
                    downstreamType=FineGrainedLineageDownstreamType.FIELD,
                    downstreams=[
                        mce_builder.make_schema_field_urn(downstream_urn, field_name)
                    ],
                )
            )

    # dbt has no per-edge event time. Omit auditStamp so the schema default
    # (time 0 / unknown actor) stays stable across runs. A wall clock here
    # makes an unchanged graph look modified.
    return UpstreamLineageClass(
        upstreams=[
            UpstreamClass(
                dataset=upstream_urn,
                type=DatasetLineageTypeClass.COPY,
            )
        ],
        fineGrainedLineages=cll or None,
    )


def get_column_type(
    report: DBTSourceReport,
    dataset_name: str,
    column_type: Optional[str],
    dbt_adapter: str,
) -> SchemaFieldDataType:
    """
    Maps known DBT types to datahub types
    """

    TypeClass = resolve_sql_type(column_type, dbt_adapter)

    # if still not found, report a warning
    if TypeClass is None:
        if column_type:
            report.info(
                title="Unable to map column types to DataHub types",
                message="Got an unexpected column type. The column's parsed field type will not be populated.",
                context=f"{dataset_name} - {column_type}",
                log=False,
            )
        TypeClass = NullTypeClass()

    return SchemaFieldDataType(type=TypeClass)


@platform_name("dbt")
@config_class(DBTCommonConfig)
@support_status(SupportStatus.GA)
@capability(
    SourceCapability.DELETION_DETECTION, "Enabled by default via stateful ingestion"
)
@capability(SourceCapability.LINEAGE_COARSE, "Enabled by default")
@capability(
    SourceCapability.LINEAGE_FINE,
    "Enabled by default, configure using `include_column_lineage`",
)
class DBTSourceBase(StatefulIngestionSourceBase):
    _report_class: Type[DBTSourceReport] = DBTSourceReport

    def __init__(self, config: DBTCommonConfig, ctx: PipelineContext):
        super().__init__(config, ctx)
        self.platform: str = "dbt"

        self.config = config
        self.report: DBTSourceReport = self._report_class()
        self.stale_entity_removal_handler = StaleEntityRemovalHandler(
            state_provider=self.state_provider,
            report=self.report,
            config=config,
            state_type_class=GenericCheckpointState,
            pipeline_name=ctx.pipeline_name,
            run_id=ctx.run_id,
            platform=self.platform,
        )

        self.compiled_owner_extraction_pattern = compile_owner_extraction_pattern(
            self.config
        )
        # Query entity timestamps, cached per manifest generated_at string (ensures
        # reproducible output). The None key holds the shared now() fallback.
        self._query_timestamp_cache: Dict[Optional[str], int] = {}
        # Resolved once by _emit_semantic_model_entities; the report field of
        # the same meaning is descriptive only.
        self._emit_semantic_models: Optional[bool] = None
        # Cache for upstream existence checks (skip_missing_upstreams_in_lineage)
        self._upstream_exists_cache: Dict[str, bool] = {}
        # The project whose entities are being emitted, set by the loop in
        # get_workunits_internal. None outside that loop.
        self._current_project: Optional[DBTProject] = None
        # Cache of container urn -> parent container urn, for target-platform
        # browse paths. Sibling tables share ancestors, so without this every
        # table in a schema re-reads that schema's and database's container.
        self._container_parent_cache: Dict[str, Optional[str]] = {}

    def _node_context(self, node: DBTNode) -> str:
        return f"{node.dbt_name} ({node.dbt_file_path})"

    def _record_node_failure(
        self,
        node: DBTNode,
        exc: Exception,
        *,
        title: str,
        message: str,
        kind: Literal["cll", "emission"],
        level: Literal["warning", "failure"] = "warning",
    ) -> None:
        self.report.record_node_failure(
            self._node_context(node),
            exc,
            title=title,
            message=message,
            kind=kind,
            level=level,
        )

    def get_workunit_processors(self) -> List[Optional[MetadataWorkUnitProcessor]]:
        processors = super().get_workunit_processors()
        processors.append(
            partial(auto_stale_entity_removal, self.stale_entity_removal_handler)
        )
        return processors

    @cached_property
    def _previous_urns(self) -> Optional[Set[str]]:
        handler = self.stale_entity_removal_handler
        if handler.is_checkpointing_enabled():
            previous = self.state_provider.get_last_checkpoint(
                handler.job_id, handler.state_type_class
            )
            if previous is not None:
                return set(previous.state.urns)
        return None

    @cached_property
    def _previous_schema_fields(self) -> Dict[str, List[str]]:
        fields: Dict[str, List[str]] = {}
        for urn in self._previous_urns or ():
            if not urn.startswith("urn:li:schemaField:"):
                continue
            try:
                parent = SchemaFieldUrn.from_string(urn).parent
            except InvalidUrnError:
                # A malformed entry in an old checkpoint must not stop the run
                # from recording the node failure it is handling.
                logger.debug(f"Skipping malformed schema field urn {urn}")
                continue
            fields.setdefault(parent, []).append(urn)
        return fields

    def _keep_previous_node_urns(self, urns: Iterable[str]) -> bool:
        previous_urns = self._previous_urns
        stateful_config = self.config.stateful_ingestion
        if not previous_urns or (stateful_config and stateful_config.ignore_new_state):
            return False
        kept_urns = previous_urns.intersection(urns)
        for urn in sorted(kept_urns):
            self.stale_entity_removal_handler.add_entity_to_state("", urn)
        return bool(kept_urns)

    def _keep_previous_dbt_dataset(self, urn: str) -> bool:
        # Match AutoLowercaseUrnsProcessor: only an explicit recipe setting
        # lowercases the entire dataset name, including the instance prefix.
        if recipe_convert_urns_to_lowercase(self.ctx.pipeline_config):
            urn = lowercase_dataset_urn(urn)
        if self._previous_urns is None:
            return True
        if not self._keep_previous_node_urns([urn]):
            return False
        self._keep_previous_node_urns(self._previous_schema_fields.get(urn, ()))
        return True

    def get_excluded_workunit_processors(self):
        from datahub.ingestion.workunit_processors.auto_incremental_lineage import (
            AutoIncrementalLineageProcessor,
        )

        # dbt converts lineage to incremental patches internally (see dbt_common.py
        # around the convert_upstream_lineage_to_patch call). Applying the generic
        # AutoIncrementalLineageProcessor on top of that causes double-processing.
        return [AutoIncrementalLineageProcessor, AutoStaleEntityRemovalProcessor]

    def _get_query_timestamp(self) -> int:
        """Timestamp for Query entities, taken from the current project's manifest.

        Per-project rather than per-run: under a globbed manifest_path each project has
        its own manifest.json with its own generated_at, and report.manifest_info is
        deliberately unset there. Reading only that report field made every glob run
        fall back to now(), churning each query's created/lastModified on every
        ingest - the same aspect churn that moved manifest_path off customProperties.

        The report field remains the fallback for projects without a manifest
        timestamp (dbt Cloud), so the single-project path is unchanged.
        """
        generated_at = self._project.manifest_generated_at
        if generated_at is None:
            manifest_info = getattr(self.report, "manifest_info", None)
            if isinstance(manifest_info, dict):
                generated_at = manifest_info.get("generated_at")
        key = generated_at if generated_at and generated_at != "unknown" else None

        if key not in self._query_timestamp_cache:
            timestamp: Optional[int] = None
            if key is not None:
                try:
                    timestamp = datetime_to_ts_millis(dateutil.parser.parse(key))
                except (ValueError, TypeError) as e:
                    logger.warning(f"Failed to parse manifest timestamp '{key}': {e}")
            if timestamp is None:
                # One fallback for the whole run, shared by every node that needs
                # it, so queries stay mutually consistent within a run.
                if None not in self._query_timestamp_cache:
                    self._query_timestamp_cache[None] = datetime_to_ts_millis(
                        datetime.now()
                    )
                    self.report.query_timestamps_fallback_used = True
                timestamp = self._query_timestamp_cache[None]
            self._query_timestamp_cache[key] = timestamp

        return self._query_timestamp_cache[key]

    def _upstream_exists_in_datahub(self, urn: str) -> bool:
        """Check whether an upstream URN exists in DataHub, with per-run caching.

        Fails open: if the existence check itself fails (transient GMS error, timeout,
        etc.) the edge is kept to avoid silent lineage loss.
        """
        if urn not in self._upstream_exists_cache:
            assert self.ctx.graph  # caller ensures graph is available
            try:
                self._upstream_exists_cache[urn] = self.ctx.graph.exists(urn)
            except Exception as e:
                self.report.warning(
                    title="Upstream existence check failed",
                    message="Could not verify upstream existence; keeping the lineage edge to avoid silent lineage loss.",
                    context=urn,
                    exc=e,
                    log=False,
                )
                self._upstream_exists_cache[urn] = True  # fail open
            if not self._upstream_exists_cache[urn]:
                self.report.lineage_upstreams_skipped_missing += 1
        return self._upstream_exists_cache[urn]

    @cached_property
    def _meta_action_processor(self) -> OperationProcessor:
        return make_meta_action_processor(self.config)

    @cached_property
    def _column_meta_action_processor(self) -> OperationProcessor:
        # Constructed once per run (its args are run-constant) rather than
        # per-node, and shared across the schema and structured-property paths.
        return OperationProcessor(
            self.config.column_meta_mapping,
            self.config.tag_prefix,
            "SOURCE_CONTROL",
            self.config.strip_user_ids_from_email,
            match_nested_props=True,
        )

    def _extract_column_meta_aspects(self, node: DBTNode) -> Dict[str, Dict[str, Any]]:
        """Process each column's meta exactly once, returning meta_aspects keyed
        by post-lowercasing field_name (matching get_schema_metadata's fieldPath)
        so downstream callers don't re-run the processor on column.meta."""
        if not (self.config.enable_meta_mapping and self.config.column_meta_mapping):
            return {}
        result: Dict[str, Dict[str, Any]] = {}
        for column in node.columns:
            if not column.meta:
                continue
            field_name = column.name
            if self.config.convert_column_urns_to_lowercase:
                field_name = field_name.lower()
            try:
                result[field_name] = self._column_meta_action_processor.process(
                    column.meta
                )
            except Exception as e:
                self.report.warning(
                    title="Failed to process column meta_mapping",
                    message="Column metadata derived from meta_mapping will be missing for this column.",
                    context=f"{node.dbt_name}.{column.name}",
                    exc=e,
                )
        return result

    def create_test_entity_mcps(
        self,
        test_nodes: List[DBTNode],
        all_nodes_map: Dict[str, DBTNode],
    ) -> Iterable[MetadataChangeProposalWrapper]:
        action_processor = self._meta_action_processor

        # Resolved once per test: both the note prefetch and the emission loop need them.
        upstreams_by_test: Dict[str, Dict[str, str]] = {}
        upstream_errors: Dict[str, Exception] = {}
        for node in test_nodes:
            try:
                upstreams_by_test[node.dbt_name] = get_upstreams_for_test(
                    test_node=node,
                    all_nodes_map=all_nodes_map,
                    platform_instance=self._dbt_platform_instance,
                    environment=self.config.env,
                )
            except Exception as e:
                upstream_errors[node.dbt_name] = e

        existing_notes = (
            self._prefetch_assertion_notes(test_nodes, upstreams_by_test)
            if self.config.entities_enabled.can_emit_test_definitions
            and self._project_supports_test_descriptions()
            and self._can_emit_assertion_notes(test_nodes)
            else None
        )

        for node in sorted(test_nodes, key=lambda n: n.dbt_name):
            try:
                if node.dbt_name in upstream_errors:
                    raise upstream_errors[node.dbt_name]
                upstreams = upstreams_by_test[node.dbt_name]

                results_to_emit = select_test_results_to_emit(
                    node.test_results,
                    latest_only=self.config.only_emit_latest_test_result,
                )
                if (
                    self.config.entities_enabled.can_emit_test_results
                    and self.config.only_emit_latest_test_result
                ):
                    self._report_superseded_non_passing_results(node, results_to_emit)
                # In case a dbt test depends on multiple tables, we create separate assertions for each.
                for upstream_node_name, upstream_urn in upstreams.items():
                    assertion_urn = self._make_test_assertion_urn(
                        node, upstream_node_name, len(upstreams)
                    )

                    custom_props = {
                        "dbt_unique_id": node.dbt_name,
                        "dbt_test_upstream_unique_id": upstream_node_name,
                        **self._project.artifact_props,
                    }

                    if self.config.entities_enabled.can_emit_test_definitions:
                        yield MetadataChangeProposalWrapper(
                            entityUrn=assertion_urn,
                            aspect=self._make_data_platform_instance_aspect(),
                        )

                        yield make_assertion_from_test(
                            custom_props,
                            node,
                            assertion_urn,
                            upstream_urn,
                            upstream_unique_ids=list(upstreams.keys()),
                        )

                        # Notes are skipped for the run when the server cannot store
                        # them or the existing notes could not be read, so a user's
                        # note is never overwritten.
                        if existing_notes is not None:
                            note_mcp = make_assertion_note_from_test(
                                node,
                                assertion_urn,
                                existing_note=existing_notes.get(assertion_urn),
                            )
                            if note_mcp:
                                yield note_mcp

                        # This is ownership metadata on the dbt test node itself, not ownership
                        # inherited from the upstream dataset under test.
                        ownership_mcp = self._create_test_assertion_ownership_mcp(
                            node, assertion_urn, action_processor
                        )
                        if ownership_mcp:
                            yield ownership_mcp

                    for test_result in results_to_emit:
                        if self.config.entities_enabled.can_emit_test_results:
                            yield make_assertion_result_from_test(
                                node,
                                test_result,
                                assertion_urn,
                                upstream_urn,
                                test_warnings_are_errors=self.config.test_warnings_are_errors,
                            )
                        else:
                            logger.debug(
                                f"Skipping test result {node.name} ({test_result.invocation_id}) emission since it is turned off."
                            )
            except Exception as e:
                protected = self._keep_previous_test_assertions(
                    node.dbt_name, node.upstream_nodes, self._dbt_platform_instance
                )
                self._record_node_failure(
                    node,
                    e,
                    title="Failed to emit test-assertion metadata",
                    message="Failed to emit test assertion metadata for this node; some or all of its workunits may be missing.",
                    kind="emission",
                    level="warning" if protected else "failure",
                )

    def _keep_previous_test_assertions(
        self, name: str, upstreams: object, platform_instance: Optional[str]
    ) -> bool:
        # A single resolved upstream uses the original test GUID. With multiple
        # resolved upstreams, each assertion also includes its upstream's dbt ID.
        if not isinstance(upstreams, list) or not all(
            isinstance(upstream, str) and upstream for upstream in upstreams
        ):
            return False
        return (
            self._keep_previous_node_urns(
                [
                    self._make_dbt_assertion_urn(name, platform_instance),
                    *(
                        self._make_dbt_assertion_urn(name, platform_instance, upstream)
                        for upstream in upstreams
                    ),
                ]
            )
            or self._previous_urns is None
        )

    def _make_test_assertion_urn(
        self, node: DBTNode, upstream_node_name: str, num_upstreams: int
    ) -> str:
        return self._make_dbt_assertion_urn(
            node.dbt_name,
            self._dbt_platform_instance,
            upstream_node_name if num_upstreams > 1 else None,
        )

    def _make_dbt_assertion_urn(
        self,
        name: str,
        platform_instance: Optional[str],
        upstream: Optional[str] = None,
    ) -> str:
        return mce_builder.make_assertion_urn(
            mce_builder.datahub_guid(
                {
                    k: v
                    for k, v in {
                        "platform": DBT_PLATFORM,
                        "name": name,
                        "instance": platform_instance,
                        # Ideally we'd include the env unconditionally. However, we started out
                        # not including env in the guid, so we need to maintain backwards compatibility
                        # with existing PROD assertions.
                        **(
                            {"env": self.config.env}
                            if self.config.env != mce_builder.DEFAULT_ENV
                            and self.config.include_env_in_assertion_guid
                            else {}
                        ),
                        "on_dbt_upstream": upstream,
                    }.items()
                    if v is not None
                }
            )
        )

    def _note_written_by_ingestion(
        self, note: AssertionNoteClass, system_metadata: Optional[SystemMetadataClass]
    ) -> bool:
        """Whether this pipeline positively wrote the stored note, so it may update or clear it.

        Requires the system actor and the stored pipeline name to match this run's.
        UI edits carry the editing user, and a note from any other writer (or one
        written while no pipeline name was set) is treated as foreign.
        """
        return (
            note.lastModified.actor == mce_builder.SYSTEM_ACTOR
            and self._written_by_this_pipeline(system_metadata)
        )

    def _project_supports_test_descriptions(self) -> bool:
        """False when the manifest's dbt version predates test `description:` (1.9).

        Such a project cannot have test descriptions, so the note reads are skipped.
        dbt Cloud does not record the dbt version in the project's artifact props,
        so there (and for any unparseable version) this returns True.
        """
        dbt_version = self._project.artifact_props.get("manifest_version")
        if not dbt_version:
            return True
        try:
            release = packaging_version.parse(dbt_version).release
        except packaging_version.InvalidVersion:
            return True
        return release[:2] >= _DBT_TEST_DESCRIPTION_MIN_VERSION

    def _can_emit_assertion_notes(self, test_nodes: List[DBTNode]) -> bool:
        """Whether assertion notes can be emitted for this run.

        Notes need a graph, both to check the server has the assertionNote aspect
        (older servers reject it, which can fail neighbouring records in a batch)
        and to read existing notes so user edits are not overwritten.

        This does not depend on any test having a description: notes this pipeline
        wrote earlier must still be read so they can be cleared once their
        descriptions are removed.
        """
        has_descriptions = any(node.description for node in test_nodes)
        graph = self.ctx.graph
        if graph is None:
            if has_descriptions:
                self.report.info(
                    title="dbt test descriptions not written as assertion notes",
                    message="No DataHub graph is available to check server support "
                    "and existing notes, so dbt test descriptions are not written as "
                    "assertion notes.",
                )
            return False
        try:
            supported = graph.server_config.supports_feature(
                ServiceFeature.ASSERTION_NOTE_ASPECT
            )
        except Exception as e:
            # Only worth surfacing when there are descriptions to write; otherwise the
            # skipped run can at most delay clearing a stale note.
            if has_descriptions:
                self.report.warning(
                    title="Could not check server support for assertion notes",
                    message="Skipping assertion notes from dbt test descriptions for this run.",
                    exc=e,
                )
            else:
                logger.debug(
                    "Could not check server support for assertion notes", exc_info=e
                )
            return False
        if not supported and has_descriptions:
            self.report.info(
                title="dbt test descriptions not written as assertion notes",
                message="The DataHub server does not support assertion notes, so dbt "
                "test descriptions are not written as assertion notes.",
            )
        return supported

    def _prefetch_assertion_notes(
        self,
        test_nodes: List[DBTNode],
        upstreams_by_test: Dict[str, Dict[str, str]],
    ) -> Optional[Dict[str, ExistingAssertionNote]]:
        """Batch-read the stored notes of every test assertion.

        Returns None when the read fails, and the caller then skips notes for the
        run instead of risking a user's note.
        """
        graph = self.ctx.graph
        assert graph is not None

        urns: List[str] = []
        for node in test_nodes:
            upstreams = upstreams_by_test.get(node.dbt_name)
            if upstreams is None:
                # The emission loop reports this node's failure.
                continue
            urns.extend(
                self._make_test_assertion_urn(node, upstream_node_name, len(upstreams))
                for upstream_node_name in upstreams
            )

        result: Dict[str, ExistingAssertionNote] = {}
        try:
            for chunk in more_itertools.chunked(
                urns, _ASSERTION_NOTE_PREFETCH_CHUNK_SIZE
            ):
                entities = graph.get_entities(
                    entity_name="assertion",
                    urns=list(chunk),
                    aspects=[AssertionNoteClass.ASPECT_NAME],
                    with_system_metadata=True,
                )
                self.report.num_assertion_note_prefetch_batches += 1
                for urn, aspects in entities.items():
                    note = _get_prefetched_aspect(aspects, AssertionNoteClass)
                    if note is None:
                        continue
                    result[urn] = ExistingAssertionNote(
                        note=note,
                        written_by_ingestion=self._note_written_by_ingestion(
                            note,
                            _get_prefetched_system_metadata(
                                aspects, AssertionNoteClass
                            ),
                        ),
                    )
        except Exception as e:
            self.report.warning(
                title="Failed to read existing assertion notes",
                message="Could not batch-read existing assertion notes; skipping "
                "assertion notes from dbt test descriptions for this run. Test "
                "definitions and results are not affected.",
                exc=e,
            )
            return None

        return result

    def _report_superseded_non_passing_results(
        self, node: DBTNode, results_to_emit: List[DBTTestResult]
    ) -> None:
        # Without a record of what earlier ingestions already emitted we cannot tell
        # a superseded failure that was ingested before from one that never was, so
        # surface it rather than dropping it silently.
        for test_result in node.test_results:
            if test_result in results_to_emit or is_passing_test_result(
                test_result, self.config.test_warnings_are_errors
            ):
                continue
            self.report.num_superseded_test_failures_not_emitted += 1
            self.report.warning(
                title="Superseded dbt test failures not emitted",
                message="A newer result exists for these dbt tests, so older non-passing "
                "results from other runs were not emitted. Set "
                "`only_emit_latest_test_result: false` to emit every result.",
                context=f"{node.dbt_name} ({test_result.invocation_id}: {test_result.status})",
                log=False,
            )

    def create_freshness_assertion_mcps(
        self,
        source_nodes: List[DBTNode],
    ) -> Iterable[MetadataChangeProposalWrapper]:
        """Create assertions for dbt freshness tests on source nodes."""
        for node in sorted(source_nodes, key=lambda n: n.dbt_name):
            # Only process source nodes that have freshness info
            if node.node_type != "source" or not node.freshness_info:
                continue

            assertion_urn = None
            try:
                assertion_urn = self._make_dbt_assertion_urn(
                    f"{node.dbt_name}_freshness", self._dbt_platform_instance
                )
                upstream_urn = self._target_platform_urn(node)

                custom_props = {
                    "dbt_unique_id": node.dbt_name,
                    **self._project.artifact_props,
                }

                if self.config.entities_enabled.can_emit_test_definitions:
                    assertion_mcp = make_assertion_from_freshness(
                        custom_props,
                        node,
                        assertion_urn,
                        upstream_urn,
                    )

                    yield MetadataChangeProposalWrapper(
                        entityUrn=assertion_urn,
                        aspect=self._make_data_platform_instance_aspect(),
                    )
                    yield assertion_mcp

                if self.config.entities_enabled.can_emit_test_results:
                    yield make_assertion_result_from_freshness(
                        node,
                        assertion_urn,
                        upstream_urn,
                        test_warnings_are_errors=self.config.test_warnings_are_errors,
                    )
                else:
                    logger.debug(
                        f"Skipping freshness result for {node.name} emission since it is turned off."
                    )
            except Exception as e:
                protected = assertion_urn is not None and (
                    self._keep_previous_node_urns([assertion_urn])
                    or self._previous_urns is None
                )
                self._record_node_failure(
                    node,
                    e,
                    title="Failed to emit freshness-assertion metadata",
                    message="Failed to emit freshness assertion metadata for this node; some or all of its workunits may be missing.",
                    kind="emission",
                    level="warning" if protected else "failure",
                )

    def _create_test_assertion_ownership_mcp(
        self,
        node: DBTNode,
        assertion_urn: str,
        action_processor: OperationProcessor,
    ) -> Optional[MetadataChangeProposalWrapper]:
        if not self.config.enable_owner_extraction:
            return None

        meta_aspects: Dict[str, Any] = {}
        if self.config.enable_meta_mapping and node.meta:
            meta_aspects = action_processor.process(node.meta)

        aggregated_owners = self._aggregate_owners(
            node, meta_aspects.get(Constants.ADD_OWNER_OPERATION)
        )
        if not aggregated_owners:
            return None

        return MetadataChangeProposalWrapper(
            entityUrn=assertion_urn,
            aspect=OwnershipClass(owners=aggregated_owners),
        )

    def _is_multi_project(self) -> bool:
        """Whether one run emits several projects, each under its own instance."""
        return False

    @property
    def _project(self) -> DBTProject:
        """The project being emitted, or a single-project view of the config.

        Loop-scoped rather than threaded through every emit method, which holds
        because emit is a sequential generator.
        """
        if self._current_project is not None:
            return self._current_project
        if self._is_multi_project():
            # The config carries no instance in multi-project mode, so a fallback
            # would mint urns without the project's instance.
            raise RuntimeError("no dbt project is being emitted")
        return DBTProject(
            nodes=[],
            exposures=[],
            metrics=DBTMetricsParse(),
            platform_instance=self.config.platform_instance,
            project_name=None,
            manifest_path=None,
            artifact_props={},
            catalog_generated_at=None,
            manifest_generated_at=None,
        )

    @property
    def _dbt_platform_instance(self) -> Optional[str]:
        return self._project.platform_instance

    def _dbt_platform_urn(self, node: DBTNode) -> str:
        """The node's dbt dataset urn, under the current project's dbt instance."""
        return node.get_urn(DBT_PLATFORM, self.config.env, self._dbt_platform_instance)

    def _target_platform_urn(self, node: DBTNode) -> str:
        """The node's warehouse dataset urn, under the warehouse's own instance.

        Never pair the target platform with the dbt instance: that names a
        warehouse dataset that does not exist.
        """
        return node.get_urn(
            self.config.target_platform,
            self.config.env,
            self.config.target_platform_instance,
        )

    @abstractmethod
    def load_projects(self) -> Iterator[DBTProject]:
        """Yield each dbt project to emit, one at a time."""
        raise NotImplementedError()

    def create_exposure_mcps(
        self,
        exposures: List[DBTExposure],
        all_nodes_map: Dict[str, DBTNode],
    ) -> Iterable[MetadataChangeProposalWrapper]:
        """Generate MCPs for dbt exposures as Dashboard entities with upstream lineage."""
        for exposure in sorted(exposures, key=lambda e: e.unique_id):
            exposure_urn = None
            try:
                exposure_urn = exposure.get_urn(
                    platform_instance=self._dbt_platform_instance,
                )

                # Build custom properties
                custom_properties: Dict[str, str] = {
                    "dbt_unique_id": exposure.unique_id,
                    "exposure_type": exposure.type,
                }
                if exposure.maturity:
                    custom_properties["maturity"] = exposure.maturity
                if exposure.dbt_package_name:
                    custom_properties["dbt_package_name"] = exposure.dbt_package_name
                if exposure.dbt_file_path:
                    custom_properties["dbt_file_path"] = exposure.dbt_file_path
                # Add meta properties
                for key, value in exposure.meta.items():
                    custom_properties[str(key)] = str(value)

                # Generate upstream lineage from depends_on
                upstream_urns: List[str] = []
                for upstream_dbt_name in exposure.depends_on:
                    upstream_node = all_nodes_map.get(upstream_dbt_name)
                    if upstream_node:
                        upstream_urn = self._dbt_platform_urn(upstream_node)
                        upstream_urns.append(upstream_urn)
                    else:
                        logger.warning(
                            f"Exposure {exposure.unique_id} depends on {upstream_dbt_name} which was not found in nodes"
                        )

                yield MetadataChangeProposalWrapper(
                    entityUrn=exposure_urn,
                    aspect=self._make_data_platform_instance_aspect(),
                )

                # dbt exposures have no created or modified time. Leave the
                # schema default (time 0 / unknown actor) so an unchanged
                # exposure does not allocate a new dashboardInfo version. A
                # wall clock is not a real modification time.
                yield MetadataChangeProposalWrapper(
                    entityUrn=exposure_urn,
                    aspect=DashboardInfoClass(
                        title=exposure.name,
                        description=exposure.description or "",
                        customProperties=custom_properties,
                        externalUrl=exposure.url,
                        lastModified=ChangeAuditStampsClass(),
                        datasets=upstream_urns if upstream_urns else None,
                    ),
                )

                # Status aspect
                yield MetadataChangeProposalWrapper(
                    entityUrn=exposure_urn,
                    aspect=StatusClass(removed=False),
                )

                # SubTypes aspect - use exposure type as subtype
                subtype_mapping = {
                    "dashboard": "Dashboard",
                    "notebook": "Notebook",
                    "analysis": "Analysis",
                    "ml": "ML Model",
                    "application": "Application",
                }
                subtype = subtype_mapping.get(
                    exposure.type.lower(), exposure.type.title()
                )
                yield MetadataChangeProposalWrapper(
                    entityUrn=exposure_urn,
                    aspect=SubTypesClass(typeNames=[subtype]),
                )

                # Ownership aspect - respects enable_owner_extraction config like other dbt assets
                if self.config.enable_owner_extraction and (
                    exposure.owner_email or exposure.owner_name
                ):
                    owner_value = exposure.owner_email or exposure.owner_name
                    if owner_value:
                        # Apply strip_user_ids_from_email consistently with other dbt assets
                        if self.config.strip_user_ids_from_email and "@" in owner_value:
                            owner_value = owner_value.split("@")[0]
                            logger.debug(
                                f"Owner (after stripping email): {owner_value}"
                            )
                        elif not exposure.owner_email:
                            # Fallback to name-based URN when email not available
                            owner_value = owner_value.replace(" ", "_").lower()
                            logger.debug(
                                f"Exposure {exposure.unique_id} uses owner_name '{exposure.owner_name}' "
                                f"without email - URN may not match existing users"
                            )

                        owner_urn = mce_builder.make_user_urn(owner_value)
                        yield MetadataChangeProposalWrapper(
                            entityUrn=exposure_urn,
                            aspect=OwnershipClass(
                                owners=[
                                    OwnerClass(
                                        owner=owner_urn,
                                        type=OwnershipTypeClass.DATAOWNER,
                                    )
                                ]
                            ),
                        )

                # Tags aspect
                if exposure.tags:
                    tag_associations = [
                        TagAssociationClass(tag=mce_builder.make_tag_urn(tag))
                        for tag in exposure.tags
                    ]
                    yield MetadataChangeProposalWrapper(
                        entityUrn=exposure_urn,
                        aspect=GlobalTagsClass(tags=tag_associations),
                    )
            except Exception as e:
                protected = exposure_urn is not None and (
                    self._keep_previous_node_urns([exposure_urn])
                    or self._previous_urns is None
                )
                context = f"{exposure.unique_id} ({exposure.dbt_file_path})"
                self.report.record_node_failure(
                    context,
                    e,
                    title="Failed to emit exposure metadata",
                    message="Failed to emit metadata for this exposure; some or all of its workunits may be missing.",
                    kind="emission",
                    level="warning" if protected else "failure",
                )

    def _make_data_platform_instance_aspect(self) -> DataPlatformInstanceClass:
        return DataPlatformInstanceClass(
            platform=mce_builder.make_data_platform_urn(DBT_PLATFORM),
            instance=(
                mce_builder.make_dataplatform_instance_urn(
                    mce_builder.make_data_platform_urn(DBT_PLATFORM),
                    self._dbt_platform_instance,
                )
                if self._dbt_platform_instance
                else None
            ),
        )

    def get_workunits_internal(
        self,
    ) -> Iterable[Union[MetadataWorkUnit, MetadataChangeProposalWrapper]]:
        if self.config.write_semantics == "PATCH":
            self.ctx.require_graph("Using dbt with write_semantics=PATCH")
        if self.config.skip_missing_upstreams_in_lineage:
            self.ctx.require_graph(
                "Using dbt with skip_missing_upstreams_in_lineage=True"
            )
        stateful = self.config.stateful_ingestion
        if (
            self.config.ingest_contracts
            and self.config.entities_enabled.can_emit_node_type("model")
            and not self.config.replace_existing_contracts_with_dbt
            and stateful is not None
            and stateful.remove_stale_metadata
            and self.state_provider.is_stateful_ingestion_configured()
        ):
            # Without a graph no contract is written, so earlier contracts
            # would drop out of the checkpoint and be soft-deleted.
            self.ctx.require_graph(
                "Using dbt with ingest_contracts and stale metadata removal"
            )

        if (
            not self.config.entities_enabled.can_emit_semantic_models
            and self.config.emit_semantic_model_entities
        ):
            # Only when the recipe asked outright. An unset flag auto-enables
            # on a capable server, so warning unconditionally would fire on
            # every run of any recipe that turned semantic models off -
            # including projects that have none.
            self.report.warning(
                title="emit_semantic_model_entities has no effect",
                message="`entities_enabled.semantic_models` is not set to "
                "YES, so no semanticModel or metric entities will be emitted "
                "and no dataset will be annotated.",
            )

        for project in self.load_projects():
            self._current_project = project
            try:
                yield from self._emit_project(project)
            finally:
                self._current_project = None

    def _emit_project(
        self, project: DBTProject
    ) -> Iterable[Union[MetadataWorkUnit, MetadataChangeProposalWrapper]]:
        all_nodes = project.nodes
        if self.config.convert_urns_to_lowercase:
            for node in all_nodes:
                node.convert_urns_to_lowercase = True

        all_nodes_map = {node.dbt_name: node for node in all_nodes}

        # We need to run this before filtering nodes, because the info generated
        # for a filtered node may be used by an unfiltered node.
        # NOTE: This method mutates the DBTNode objects directly.
        self._infer_schemas_and_update_cll(all_nodes_map)

        # Use map values to get nodes with CLL mutations applied
        all_nodes = list(all_nodes_map.values())

        nodes = self._filter_nodes(all_nodes)
        nodes = self._drop_duplicate_sources(nodes)

        non_test_nodes = [
            dataset_node for dataset_node in nodes if dataset_node.node_type != "test"
        ]
        test_nodes = [test_node for test_node in nodes if test_node.node_type == "test"]

        logger.info(f"Creating dbt metadata for {len(nodes)} nodes")
        yield from self.create_dbt_platform_mcps(non_test_nodes, all_nodes_map)

        logger.info(f"Updating {self.config.target_platform} metadata")
        yield from self.create_target_platform_mcps(non_test_nodes)

        yield from self.create_test_entity_mcps(test_nodes, all_nodes_map)

        yield from self.create_freshness_assertion_mcps(non_test_nodes)

        yield from self.create_contract_mcps(non_test_nodes, test_nodes, all_nodes_map)

        exposures = project.exposures
        if self.config.entities_enabled.can_emit_exposures and exposures:
            self.report.num_exposures_emitted += len(exposures)
            for e in exposures:
                self.report.num_exposures_by_type[e.type] += 1
            logger.info(
                f"Creating dbt exposure metadata for {len(exposures)} exposures"
            )
            yield from self.create_exposure_mcps(exposures, all_nodes_map)

        # Layered on top of the datasets emitted above, never instead of them:
        # see _create_semantic_model_workunits.
        if self.config.entities_enabled.can_emit_semantic_models:
            semantic_model_nodes = [
                node for node in non_test_nodes if node.is_semantic_model()
            ]
            parsed_metrics = project.metrics
            # Resolving the gate probes the server, so only do it once there is
            # something for it to gate.
            if (
                semantic_model_nodes
                or parsed_metrics.metrics
                or parsed_metrics.unreadable
            ) and self._emit_semantic_model_entities():
                yield from self._create_semantic_model_workunits(
                    project, semantic_model_nodes
                )

    def _emit_semantic_model_entities(self) -> bool:
        """Resolve the tri-state semantic-model decision once, then cache it.

        The shared gate owns all three states, so the raw recipe value goes in
        untouched: `None` follows the server, `True` requests emission and is
        refused with a reason when the server cannot accept it, `False` forces
        the old dataset-only behavior.
        """
        if self._emit_semantic_models is not None:
            return self._emit_semantic_models

        decision = resolve_and_report_emission(
            self.ctx.graph,
            self.config.emit_semantic_model_entities,
            self.report,
            setting_name="emit_semantic_model_entities",
            fallback_description="semantic model emission resolved to off and "
            "dbt semantic models are ingested as datasets with their usual subtype",
        )
        self._emit_semantic_models = decision.enabled
        return decision.enabled

    def _resolve_semantic_model_project_name(
        self, project_name: Optional[str], semantic_model_nodes: List[DBTNode]
    ) -> Optional[str]:
        """Resolve the project name that becomes part of every new urn.

        Returns None when it cannot be determined, which callers must treat as
        "do not emit": minting entity identity under a generic placeholder
        would need a hard delete to correct later.
        """
        if self.config.semantic_model_project_name:
            return self.config.semantic_model_project_name
        if project_name:
            return project_name

        # dbt Cloud has no manifest metadata, but the Discovery API returns
        # packageName for semantic models, which is the project name for
        # first-party (non-package) models.
        packages = Counter(
            node.dbt_package_name
            for node in semantic_model_nodes
            if node.dbt_package_name
        )
        if len(packages) > 1:
            # An installed package shipping more semantic models than the root
            # project would otherwise become the urn identity, and that
            # identity would churn as the mix changes.
            self.report.warning(
                title="Ambiguous dbt project name",
                message="Semantic models come from more than one dbt package, "
                "so the project name was inferred from the most common one. Set "
                "`semantic_model_project_name` to pin it, since it is part of "
                "the semanticModel and metric urns and must stay stable.",
                context=f"packages={sorted(packages)}",
            )
        if packages:
            return packages.most_common(1)[0][0]

        self.report.failure(
            title="Could not determine the dbt project name",
            message="No semanticModel or metric entities were emitted, and no "
            "dataset was annotated. The project name is part of those urns, so "
            "it cannot be defaulted - entities minted under a placeholder name "
            "would need a hard delete to correct. Set "
            "`semantic_model_project_name` in the recipe.",
            context=f"{len(semantic_model_nodes)} semantic models",
        )
        return None

    def _create_semantic_model_workunits(
        self,
        project: DBTProject,
        semantic_model_nodes: List[DBTNode],
    ) -> Iterable[MetadataWorkUnit]:
        """Emit the semanticModel/metric layer over the datasets already emitted.

        The dataset urns, and every aspect the dbt path writes for them
        (datasetProperties with dbt provenance, schemaMetadata, subTypes, tags,
        owners, upstreamLineage - all of it through write_semantics), are left
        exactly as they were. This adds only what no other path writes: the
        project's semanticModel, its metrics, and per-dataset
        semanticModelProperties plus schemaField-anchored
        semanticFieldAnnotation aspects.
        """
        parsed_metrics = project.metrics
        for unique_id, cause in parsed_metrics.unreadable:
            # Reported here rather than at parse time: this is the first point
            # at which the metric would actually have been emitted.
            self.report.warning(
                title="Could not read a dbt metric",
                message="Skipping this metric; the manifest entry did not have "
                "the expected shape. Every other metric is still ingested.",
                context=unique_id,
                exc=cause,
            )

        logger.info(
            f"Creating dbt semantic model metadata for "
            f"{len(semantic_model_nodes)} semantic models and "
            f"{len(parsed_metrics.metrics)} metrics"
        )
        # Imported here rather than at module level: dbt_semantic_model imports
        # DBTNode, DBTCommonConfig and DBTSourceReport from this module, so a
        # top-level import would cycle.
        from datahub.ingestion.source.dbt.dbt_semantic_model import (
            DbtSemanticModelMapper,
        )

        project_name = self._resolve_semantic_model_project_name(
            project.project_name, semantic_model_nodes
        )
        if project_name is None:
            # Reported as a failure, which makes this terminal by design: the
            # project name is urn identity, so guessing one would mint entities
            # under an address that changes on the next run. Nothing already
            # emitted is affected - the datasets went out above.
            return

        mapper = DbtSemanticModelMapper(
            config=self.config,
            report=self.report,
            project_name=project_name,
            platform_instance=project.platform_instance,
            meta_processor=self._meta_action_processor,
            compiled_owner_extraction_pattern=self.compiled_owner_extraction_pattern,
            merge_with_server_aspects=(
                self._merge_with_server_aspects
                if self.config.write_semantics == "PATCH"
                else None
            ),
            keep_previous_urns=lambda urns: (
                self._keep_previous_node_urns(urns) or self._previous_urns is None
            ),
        )
        yield from mapper.emit(
            semantic_model_nodes=semantic_model_nodes,
            metric_definitions=parsed_metrics.metrics,
        )

    def _is_allowed_node(self, node: DBTNode) -> bool:
        """
        Check whether a node should be processed, using multi-layer rules. Checks for materialized nodes might need to be restricted in the future to some cases
        """
        if not self.config.node_name_pattern.allowed(node.dbt_name):
            return False

        if not self._is_allowed_materialized_node(node):
            return False

        return True

    def _is_allowed_materialized_node(self, node: DBTNode) -> bool:
        """Filter nodes based on their materialized database location for catalog consistency"""

        if node.is_semantic_model():
            # Semantic models have no materialized location; the database/schema we hold
            # for them belong to the model they sit on. Use node_name_pattern to filter
            # them instead.
            return True

        # Database level filtering
        if not node.database:
            return True
        if not self.config.materialized_node_pattern.database_pattern.allowed(
            node.database
        ):
            return False

        # Schema level filtering: {database}.{schema}
        if not node.schema:
            return True
        if not self.config.materialized_node_pattern.schema_pattern.allowed(
            node._join_parts([node.database, node.schema])
        ):
            return False

        # Table level filtering: {database}.{schema}.{table}
        if not node.name:
            return True
        if not self.config.materialized_node_pattern.table_pattern.allowed(
            node.get_db_fqn()
        ):
            return False

        return True

    def _filter_nodes(self, all_nodes: List[DBTNode]) -> List[DBTNode]:
        nodes: List[DBTNode] = []
        for node in all_nodes:
            key = node.dbt_name

            if not self._is_allowed_node(node):
                self.report.nodes_filtered.append(key)
                continue

            nodes.append(node)

        return nodes

    def _drop_duplicate_sources(self, original_nodes: List[DBTNode]) -> List[DBTNode]:
        """Detect and correct cases where a model and source have the same name.

        In these cases, we don't want to generate both because they'll have the same
        urn and hence overwrite each other. Instead, we drop the source and update
        references to it to point at the model.

        The risk here is that the source might have documentation that'd be lost,
        which is why we maintain optionality with a config flag.
        """
        if not self.config.drop_duplicate_sources:
            return original_nodes

        # Pass 1 - find all model names in the warehouse.
        warehouse_model_names: Dict[str, str] = {}  # warehouse name -> model unique id
        for node in original_nodes:
            if node.node_type == "model" and node.exists_in_target_platform:
                warehouse_model_names[
                    node.get_target_platform_fqn(self.config.target_platform)
                ] = node.dbt_name

        # Pass 2 - identify + drop duplicate sources.
        source_references_to_update: Dict[
            str, str
        ] = {}  # source unique id -> model unique id
        nodes: List[DBTNode] = []
        for node in original_nodes:
            if (
                node.node_type == "source"
                and node.exists_in_target_platform
                and (
                    model_name := warehouse_model_names.get(
                        node.get_target_platform_fqn(self.config.target_platform)
                    )
                )
            ):
                self.report.warning(
                    title="Duplicate model and source names detected",
                    message="We found a dbt model and dbt source with the same name. To ensure reliable lineage generation, the source node was ignored. "
                    "If you associated documentation/tags/other metadata with the source, it will be lost. "
                    "To avoid this, you should remove the source node from your dbt project and replace any `source(<source_name>)` calls with `ref(<model_name>)`.",
                    context=f"{node.dbt_name} (called {node.get_db_fqn()} in {self.config.target_platform}) duplicates {model_name}",
                )
                self.report.duplicate_sources_dropped += 1
                source_references_to_update[node.dbt_name] = model_name
            else:
                nodes.append(node)

        # Pass 3 - update references to the dropped sources.
        for node in nodes:
            for i, current_upstream in enumerate(node.upstream_nodes):
                if current_upstream in source_references_to_update:
                    node.upstream_nodes[i] = source_references_to_update[
                        current_upstream
                    ]
                    self.report.duplicate_sources_references_updated += 1

        return nodes

    @staticmethod
    def _to_schema_info(schema_fields: List[SchemaField]) -> SchemaInfo:
        # Build the bare-name -> type map the SQL parser matches on, reducing v2
        # fieldPaths to bare names. Mirrors `_convert_schema_field_list_to_info`.
        schema_info: SchemaInfo = {}
        for column in schema_fields:
            simple_field_path = get_simple_field_path_from_v2_field_path(
                column.fieldPath
            )
            # Skip columns nested within structs -- CLL can't target them yet, and
            # their dotted paths would otherwise pollute the schema info.
            if "." in simple_field_path:
                continue
            schema_info[simple_field_path] = column.nativeDataType
        return schema_info

    @staticmethod
    def _restore_downstream_column_casing(
        sql_result: SqlParsingResult, schema_fields: List[SchemaField]
    ) -> None:
        # dbt compiled code is a bare SELECT, so the SQL parser has no output table
        # to resolve casing against and, for case-insensitive dialects (e.g. BigQuery),
        # emits lowercased downstream columns. Map them back to the node's known
        # schema so fine-grained lineage points at fields that actually exist.
        casing_by_lower: Dict[str, Optional[str]] = {}
        for column_name in DBTSourceBase._to_schema_info(schema_fields):
            key = column_name.lower()
            # None marks names that differ only by case; those are left untouched.
            casing_by_lower[key] = (
                None
                if key in casing_by_lower and casing_by_lower[key] != column_name
                else column_name
            )

        for column_lineage in sql_result.column_lineage or []:
            restored = casing_by_lower.get(column_lineage.downstream.column.lower())
            if restored:
                column_lineage.downstream.column = restored

    def _determine_cll_required_nodes(
        self, all_nodes_map: Dict[str, DBTNode]
    ) -> Tuple[Set[str], Set[str]]:
        # Based on the filter patterns, we only need to do schema inference and CLL
        # for a subset of nodes.
        # If a node depends on an ephemeral model, the ephemeral model should also be in the CLL list.
        # Invariant: If it's in the CLL list, it will also be in the schema list.
        # Invariant: The upstream of any node in the CLL list will be in the schema list.
        schema_nodes: Set[str] = set()
        cll_nodes: Set[str] = set()

        def add_node_to_cll_list(dbt_name: str) -> None:
            if dbt_name in cll_nodes:
                return
            for upstream in all_nodes_map[dbt_name].upstream_nodes:
                schema_nodes.add(upstream)

                upstream_node = all_nodes_map.get(upstream)
                if upstream_node and upstream_node.is_ephemeral_model():
                    add_node_to_cll_list(upstream)

            cll_nodes.add(dbt_name)
            schema_nodes.add(dbt_name)

        for dbt_name, dbt_node in all_nodes_map.items():
            if self._is_allowed_node(dbt_node):
                add_node_to_cll_list(dbt_name)

        return schema_nodes, cll_nodes

    def _infer_schemas_and_update_cll(  # noqa: C901
        self, all_nodes_map: Dict[str, DBTNode]
    ) -> None:
        """Annotate the DBTNode objects with schema information and column-level lineage.

        Note that this mutates the DBTNode objects directly.

        This method does the following:
        1. Iterate over the dbt nodes in topological order.
        2. For each node, either load the schema from the graph or from the dbt catalog info.
           We also add this schema to the schema resolver.
        3. Run sql parser to infer the schema + generate column lineage.
        4. Write the schema and column lineage back to the DBTNode object.
        5. If we haven't already added the node's schema to the schema resolver, do that.
        """

        if self.config.entities_enabled.is_only_test_results():
            # If we're not emitting any other entities, so there's no need to infer schemas.
            return
        if not self.config.infer_dbt_schemas:
            if self.config.include_column_lineage:
                raise ConfigurationError(
                    "`infer_dbt_schemas` must be enabled to use `include_column_lineage`"
                )
            return

        graph: Optional[DataHubGraph] = self.ctx.graph

        resolver_class: Type[SchemaResolver]
        if is_dremio_platform(self.config.target_platform):
            resolver_class = DbtDremioSchemaResolver
        elif self.config.include_database_name:
            resolver_class = SchemaResolver
        else:
            resolver_class = _TwoTierSchemaResolver
        schema_resolver = resolver_class(
            platform=self.config.target_platform,
            platform_instance=self.config.target_platform_instance,
            env=self.config.env,
        )

        target_platform_urn_to_dbt_name: Dict[str, str] = {}

        # Iterate over the dbt nodes in topological order.
        # This ensures that we process upstream nodes before downstream nodes.
        all_node_order = topological_sort(
            list(all_nodes_map.keys()),
            edges=list(
                (upstream, node.dbt_name)
                for node in all_nodes_map.values()
                for upstream in node.upstream_nodes
                if upstream in all_nodes_map
            ),
        )
        schema_required_nodes, cll_required_nodes = self._determine_cll_required_nodes(
            all_nodes_map
        )

        for dbt_name in all_node_order:
            if dbt_name not in schema_required_nodes:
                logger.debug(
                    f"Skipping {dbt_name} because it is filtered out by patterns"
                )
                continue

            node = all_nodes_map[dbt_name]
            try:
                logger.debug(f"Processing CLL/schemas for {self._node_context(node)}")

                target_node_urn = None
                should_fetch_target_node_schema = False
                if node.exists_in_target_platform:
                    target_node_urn = self._target_platform_urn(node)
                    should_fetch_target_node_schema = True
                elif node.is_ephemeral_model():
                    # For ephemeral nodes, we "pretend" that they exist in the target platform
                    # for schema resolution purposes.
                    target_node_urn = (
                        mce_builder.make_dataset_urn_with_platform_instance(
                            platform=self.config.target_platform,
                            name=node.get_fake_ephemeral_dataset_name(
                                self.config.target_platform
                            ),
                            platform_instance=self.config.target_platform_instance,
                            env=self.config.env,
                        )
                    )
                if target_node_urn:
                    target_platform_urn_to_dbt_name[target_node_urn] = node.dbt_name

                # Our schema resolver preference is:
                # 1. graph
                # 2. dbt catalog
                # 3. inferred
                # Exception: if convert_column_urns_to_lowercase is enabled, swap 1 and 2.
                # Cases 1 and 2 are handled here, and case 3 is handled after schema inference has occurred.
                schema_fields: Optional[List[SchemaField]] = None

                # Fetch the schema from the graph.
                if target_node_urn and should_fetch_target_node_schema and graph:
                    schema_metadata = graph.get_aspect(target_node_urn, SchemaMetadata)
                    if schema_metadata:
                        schema_fields = schema_metadata.fields

                # Otherwise, load the schema from the dbt catalog.
                # Note that this might get the casing wrong relative to DataHub, but
                # has a more up-to-date column list.
                if node.columns and (
                    not schema_fields or self.config.convert_column_urns_to_lowercase
                ):
                    schema_fields = [
                        SchemaField(
                            fieldPath=(
                                column.name.lower()
                                if self.config.convert_column_urns_to_lowercase
                                else column.name
                            ),
                            type=column.datahub_data_type
                            or SchemaFieldDataType(type=NullTypeClass()),
                            nativeDataType=column.data_type,
                        )
                        for column in node.columns
                    ]

                # Add the node to the schema resolver, so that we can get column
                # casing to match the upstream platform.
                added_to_schema_resolver = False
                if target_node_urn and schema_fields:
                    schema_resolver.add_raw_schema_info(
                        target_node_urn, self._to_schema_info(schema_fields)
                    )
                    added_to_schema_resolver = True

                # Run sql parser to infer the schema + generate column lineage.
                sql_result = None
                depends_on_ephemeral_models = False
                if node.materialization == "semantic_view":
                    # CLL parsing uses custom regex (only Snowflake semantic views supported)
                    if node.dbt_adapter is None or node.dbt_adapter != "snowflake":
                        self.report.warning(
                            title="Semantic View CLL Unsupported Adapter",
                            message="Column-level lineage for semantic views is only supported for Snowflake",
                            context=f"{node.dbt_name}: adapter={node.dbt_adapter}",
                        )
                    elif node.compiled_code:
                        try:
                            cll_info = parse_semantic_view_cll(
                                compiled_sql=node.compiled_code,
                                upstream_nodes=node.upstream_nodes,
                                all_nodes_map=all_nodes_map,
                            )
                            node.upstream_cll.extend(cll_info)

                            if not cll_info:
                                self.report.warning(
                                    title="Semantic View CLL Empty",
                                    message="CLL parser returned 0 entries - DDL may contain unsupported syntax",
                                    context=node.dbt_name,
                                )
                        except Exception as e:
                            self.report.warning(
                                title="Semantic View CLL Parsing Failed",
                                message="Failed to parse column-level lineage",
                                context=node.dbt_name,
                                exc=e,
                            )
                    else:
                        self.report.warning(
                            title="Semantic View Missing compiled_code",
                            message="No compiled_code available, CLL extraction skipped",
                            context=node.dbt_name,
                        )
                elif node.node_type in {"source", "test", "seed"}:
                    # For sources, we generate CLL as a 1:1 mapping.
                    # We don't support CLL for tests (assertions) or seeds.
                    pass
                elif node.dbt_name not in cll_required_nodes:
                    logger.debug(
                        f"Not generating CLL for {node.dbt_name} because we don't need it."
                    )
                elif node.language != "sql":
                    logger.debug(
                        f"Not generating CLL for {node.dbt_name} because it is not a SQL model."
                    )
                    self.report.sql_parser_skipped_non_sql_model.append(node.dbt_name)
                elif node.compiled_code:
                    # Add CTE stops based on the upstreams list.
                    cte_mapping = {
                        cte_name: upstream_node.get_fake_ephemeral_table_name(
                            self.config.target_platform
                        )
                        for upstream_node in [
                            all_nodes_map[upstream_node_name]
                            for upstream_node_name in node.upstream_nodes
                            if upstream_node_name in all_nodes_map
                        ]
                        if upstream_node.is_ephemeral_model()
                        for cte_name in _get_dbt_cte_names(
                            upstream_node.name,
                            upstream_node.dbt_adapter or schema_resolver.platform,
                        )
                    }
                    if cte_mapping:
                        depends_on_ephemeral_models = True

                    sql_result = self._parse_cll(node, cte_mapping, schema_resolver)
                    # Restore against the names the schema aspect will emit: the
                    # catalog's columns when it has them, else the graph's. The
                    # emitted schema is lowercased in lowercase mode, so skip it.
                    if not self.config.convert_column_urns_to_lowercase:
                        emitted_fields = (
                            [
                                SchemaField(
                                    fieldPath=column.name,
                                    type=column.datahub_data_type
                                    or SchemaFieldDataType(type=NullTypeClass()),
                                    nativeDataType=column.data_type,
                                )
                                for column in node.columns
                            ]
                            if node.columns
                            else schema_fields
                        )
                        if emitted_fields:
                            self._restore_downstream_column_casing(
                                sql_result, emitted_fields
                            )
                else:
                    self.report.sql_parser_skipped_missing_code.append(node.dbt_name)
                    if self.config.include_column_lineage:
                        self.report.warning(
                            title="Missing compiled code, skipping column lineage",
                            message="Column-level lineage requires compiled SQL, which is not present "
                            "in the manifest for this node. Manifests written by `dbt test` or "
                            "`dbt source freshness` do not include compiled model SQL; generate "
                            "the manifest with `dbt compile`, `dbt build`, or `dbt docs generate` "
                            "and point the ingestion at that manifest instead.",
                            context=node.dbt_name,
                        )

                # Save the column lineage.
                if self.config.include_column_lineage and sql_result:
                    # We save the raw info here. We use this for supporting `prefer_sql_parser_lineage`.
                    if not depends_on_ephemeral_models:
                        node.raw_sql_parsing_result = sql_result

                    # We use this for error reporting. However, we only want to report errors
                    # after node filters are applied.
                    node.cll_debug_info = sql_result.debug_info

                    if sql_result.column_lineage:
                        node.upstream_cll = [
                            DBTColumnLineageInfo(
                                upstream_dbt_name=target_platform_urn_to_dbt_name[
                                    upstream_column.table
                                ],
                                upstream_col=upstream_column.column,
                                downstream_col=column_lineage_info.downstream.column,
                            )
                            for column_lineage_info in sql_result.column_lineage
                            for upstream_column in column_lineage_info.upstreams
                            # Only include the CLL if the table in in the upstream list.
                            # TODO: Add some telemetry around this - how frequently does it filter stuff out?
                            if target_platform_urn_to_dbt_name.get(
                                upstream_column.table
                            )
                            in node.upstream_nodes
                            and upstream_column.column
                            and column_lineage_info.downstream.column
                        ]

                # If we didn't fetch the schema from the graph, use the inferred schema.
                inferred_schema_fields = None
                if sql_result:
                    inferred_schema_fields = infer_output_schema(sql_result)

                # Conditionally add the inferred schema to the schema resolver.
                if (
                    not added_to_schema_resolver
                    and target_node_urn
                    and inferred_schema_fields
                ):
                    schema_resolver.add_raw_schema_info(
                        target_node_urn, self._to_schema_info(inferred_schema_fields)
                    )

                # When updating the node's columns, our order of preference is:
                # 1. Schema from the dbt catalog
                # 2. Inferred schema
                # 3. Schema fetched from the graph
                if node.columns:
                    self.report.nodes_with_catalog_columns += 1
                    pass  # we already have columns from the dbt catalog
                elif inferred_schema_fields:
                    logger.debug(
                        f"Using {len(inferred_schema_fields)} inferred columns for {node.dbt_name}"
                    )
                    self.report.nodes_with_inferred_columns += 1
                    node.set_columns(inferred_schema_fields)
                elif schema_fields:
                    logger.debug(
                        f"Using {len(schema_fields)} graph columns for {node.dbt_name}"
                    )
                    self.report.nodes_with_graph_columns += 1
                    node.set_columns(schema_fields)
                else:
                    logger.debug(f"No columns found for {node.dbt_name}")
                    self.report.nodes_with_no_columns += 1
            except Exception as e:
                self._record_node_failure(
                    node,
                    e,
                    title="Failed to infer schema/lineage for model",
                    message="Failed to infer schema or column-level lineage for this model; it will keep whatever columns/lineage it already had.",
                    kind="cll",
                )

    def _parse_cll(
        self,
        node: DBTNode,
        cte_mapping: Dict[str, str],
        schema_resolver: SchemaResolver,
    ) -> SqlParsingResult:
        assert node.compiled_code is not None

        # Use the dbt adapter as the SQL dialect (e.g. "trino", "snowflake").
        # schema_resolver.platform is the storage platform (e.g. "glue") which
        # is used for URN construction, not SQL parsing.
        sql_dialect: str = node.dbt_adapter or schema_resolver.platform

        try:
            picked_statement = parse_statements_and_pick(
                node.compiled_code,
                platform=sql_dialect,
            )
        except Exception as e:
            logger.debug(
                f"Failed to parse compiled code. {node.dbt_name} will not have column lineage."
            )
            self.report.sql_parser_parse_failures += 1
            self.report.sql_parser_parse_failures_list.append(node.dbt_name)
            return SqlParsingResult.make_from_error(e)

        try:
            preprocessed_sql = detach_ctes(
                picked_statement,
                platform=sql_dialect,
                cte_mapping=cte_mapping,
            )
        except Exception as e:
            self.report.sql_parser_detach_ctes_failures += 1
            self.report.sql_parser_detach_ctes_failures_list.append(node.dbt_name)
            logger.debug(
                f"Failed to detach CTEs from compiled code. {node.dbt_name} will not have column lineage."
            )
            return SqlParsingResult.make_from_error(e)

        # sqlglot_lineage already catches Exception internally (returning a
        # degraded SqlParsingResult) and special-cases the native Rust-tokenizer
        # PanicException, so no wrapper is needed here. Any other failure in this
        # method's surrounding code (CTE mapping, post-processing, etc.) is still
        # caught one level up by the per-node try/except in
        # _infer_schemas_and_update_cll.
        sql_result = sqlglot_lineage(
            preprocessed_sql,
            schema_resolver=schema_resolver,
            override_dialect=sql_dialect,
        )
        if sql_result.debug_info.table_error:
            self.report.sql_parser_table_errors += 1
            logger.info(
                f"Failed to generate any CLL lineage for {node.dbt_name}: {sql_result.debug_info.error}"
            )
        elif sql_result.debug_info.column_error:
            self.report.sql_parser_column_errors += 1
            logger.info(
                f"Failed to generate CLL for {node.dbt_name}: {sql_result.debug_info.column_error}"
            )
        else:
            self.report.sql_parser_successes += 1
        return sql_result

    def create_dbt_platform_mcps(
        self,
        dbt_nodes: List[DBTNode],
        all_nodes_map: Dict[str, DBTNode],
    ) -> Iterable[MetadataWorkUnit]:
        """Create MCPs for the dbt platform."""

        action_processor = self._meta_action_processor

        action_processor_tag = OperationProcessor(
            self.config.query_tag_mapping,
            self.config.tag_prefix,
            "SOURCE_CONTROL",
            self.config.strip_user_ids_from_email,
        )
        for node in sorted(dbt_nodes, key=lambda n: n.dbt_name):
            node_datahub_urn = None
            try:
                node_datahub_urn = self._dbt_platform_urn(node)

                meta_aspects: Dict[str, Any] = {}
                if self.config.enable_meta_mapping and node.meta:
                    meta_aspects = action_processor.process(node.meta)

                if self.config.enable_query_tag_mapping and node.query_tag:
                    self.extract_query_tag_aspects(
                        action_processor_tag, meta_aspects, node
                    )  # mutates meta_aspects

                # Process column.meta once and reuse across schema + structured props.
                column_meta_aspects = self._extract_column_meta_aspects(node)

                aspects = self._generate_base_dbt_aspects(
                    node,
                    DBT_PLATFORM,
                    meta_aspects,
                    column_meta_aspects=column_meta_aspects,
                )

                # Upstream lineage.
                upstream_lineage_class = self._create_lineage_aspect_for_dbt_node(
                    node, all_nodes_map
                )
                if upstream_lineage_class:
                    aspects.append(upstream_lineage_class)

                # View properties.
                view_prop_aspect = self._create_view_properties_aspect(node)
                if view_prop_aspect:
                    aspects.append(view_prop_aspect)

                if self.config.entities_enabled.can_emit_node_type(node.node_type):
                    # Subtype.
                    sub_type_wu = self._create_subType_wu(node, node_datahub_urn)
                    if sub_type_wu:
                        yield sub_type_wu

                    # DataPlatformInstance aspect.
                    yield MetadataChangeProposalWrapper(
                        entityUrn=node_datahub_urn,
                        aspect=self._make_data_platform_instance_aspect(),
                    ).as_workunit()

                    # Domains and structured properties are emitted before siblings, the
                    # rest after. The target-platform path emits siblings first instead.
                    other_aspects, standalone_aspects = more_itertools.partition(
                        lambda aspect: isinstance(
                            aspect, (DomainsClass, StructuredPropertiesClass)
                        ),
                        aspects,
                    )

                    for aspect in standalone_aspects:
                        yield MetadataChangeProposalWrapper(
                            entityUrn=node_datahub_urn,
                            aspect=aspect,
                        ).as_workunit()

                    # Emit sibling aspect for dbt entity (dbt is authoritative source for sibling relationships)
                    if self._should_create_sibling_relationships(node):
                        # Get the target platform URN
                        target_platform_urn = self._target_platform_urn(node)

                        yield MetadataChangeProposalWrapper(
                            entityUrn=node_datahub_urn,
                            aspect=SiblingsClass(
                                siblings=[target_platform_urn],
                                primary=self.config.dbt_is_primary_sibling,
                            ),
                        ).as_workunit()

                    dataset_aspects = list(other_aspects)
                    if self.config.write_semantics == "PATCH":
                        self._merge_with_server_aspects(
                            node_datahub_urn, dataset_aspects
                        )

                    for aspect in dataset_aspects:
                        yield MetadataChangeProposalWrapper(
                            entityUrn=node_datahub_urn, aspect=aspect
                        ).as_workunit()
                else:
                    logger.debug(
                        f"Skipping emission of node {node_datahub_urn} because node_type {node.node_type} is disabled"
                    )

                # Column structured properties must be emitted as standalone MCPs
                # because they attach to schemaField URNs, not the dataset URN.
                if (
                    self.config.enable_meta_mapping
                    and self.config.entities_enabled.can_emit_node_type(node.node_type)
                ):
                    yield from auto_workunit(
                        self._create_column_structured_property_mcps(
                            node,
                            node_datahub_urn,
                            column_meta_aspects=column_meta_aspects,
                        )
                    )

                # Model performance.
                if self.config.entities_enabled.can_emit_model_performance:
                    yield from auto_workunit(
                        self._create_dataprocess_instance_mcps(
                            node, upstream_lineage_class
                        )
                    )

                # Dataset profile (stats from catalog.json).
                if (
                    self.config.entities_enabled.can_emit_node_type(node.node_type)
                    and self.config.entities_enabled.can_emit_catalog_stats
                ):
                    if node.row_count is not None or node.size_in_bytes is not None:
                        # Use this node's own project's catalog generated_at timestamp
                        # if available, else fallback to now (UTC).
                        profile_timestamp = (
                            self._project.catalog_generated_at
                            or datetime.now(tz=timezone.utc)
                        )
                        dataset_profile = DatasetProfileClass(
                            timestampMillis=int(profile_timestamp.timestamp() * 1000),
                            rowCount=node.row_count,
                            columnCount=len(node.columns) if node.columns else None,
                            sizeInBytes=node.size_in_bytes,
                            # Set partitionSpec to match UI's GraphQL filter for latestFullTableProfile
                            partitionSpec=PartitionSpecClass(
                                partition="FULL_TABLE_SNAPSHOT",
                                type=PartitionTypeClass.FULL_TABLE,
                            ),
                        )
                        yield MetadataChangeProposalWrapper(
                            entityUrn=node_datahub_urn,
                            aspect=dataset_profile,
                        ).as_workunit()
                        self.report.catalog_stats_extracted += 1
                    else:
                        self.report.catalog_stats_skipped_no_data += 1
            except Exception as e:
                protected = node_datahub_urn is not None and (
                    self._keep_previous_dbt_dataset(node_datahub_urn)
                )
                self._record_node_failure(
                    node,
                    e,
                    title="Failed to emit dbt-platform metadata",
                    message="Failed to emit dbt-platform metadata for this node; some or all of its workunits may be missing.",
                    kind="emission",
                    level="warning" if protected else "failure",
                )

    def _create_dataprocess_instance_mcps(
        self,
        node: DBTNode,
        upstream_lineage_class: Optional[UpstreamLineageClass],
    ) -> Iterable[MetadataChangeProposalWrapper]:
        if not node.model_performances:
            return

        node_datahub_urn = self._dbt_platform_urn(node)

        for model_performance in node.model_performances:
            if model_performance.timing_inferred:
                continue
            data_process_instance = DataProcessInstance(
                # Parts of the urn.
                # platform_instance is already captured as part of the node urn.
                id=f"{model_performance.run_id}_{node_datahub_urn}",
                orchestrator=DBT_PLATFORM,
                cluster=None,
                # Part of relationships.
                template_urn=DatasetUrn.from_string(node_datahub_urn),
                inlets=[
                    DatasetUrn.from_string(upstream.dataset)
                    for upstream in (
                        upstream_lineage_class.upstreams
                        if upstream_lineage_class
                        else []
                    )
                ],
                outlets=[DatasetUrn.from_string(node_datahub_urn)],
                # Part of properties.
                properties={
                    "dbt_name": node.dbt_name,
                    "dbt_urn": node_datahub_urn,
                },
                url=self.get_external_url(node),
            )

            yield from data_process_instance.generate_mcp(
                materialize_iolets=False,
                created_ts_millis=datetime_to_ts_millis(model_performance.start_time),
            )

            yield from data_process_instance.start_event_mcp(
                start_timestamp_millis=datetime_to_ts_millis(
                    model_performance.start_time
                ),
            )
            yield from data_process_instance.end_event_mcp(
                end_timestamp_millis=datetime_to_ts_millis(model_performance.end_time),
                start_timestamp_millis=datetime_to_ts_millis(
                    model_performance.start_time
                ),
                result=(
                    InstanceRunResult.SUCCESS
                    if model_performance.is_success()
                    else InstanceRunResult.FAILURE
                ),
                result_type=model_performance.status,
            )

    def _create_query_entity_mcps(
        self,
        node: DBTNode,
        node_datahub_urn: str,
    ) -> Iterable[MetadataChangeProposalWrapper]:
        """Create Query entities from meta.queries field in dbt models."""
        # Check if query emission is enabled via entities_enabled.queries
        if self.config.entities_enabled.queries == EmitDirective.NO:
            return

        if not node.meta:
            return

        queries = node.meta.get("queries")
        if queries is None:
            return

        if not isinstance(queries, list):
            logger.warning(
                f"Invalid meta.queries in {node.dbt_name}: expected list, got {type(queries).__name__}"
            )
            self.report.warning(
                message="Invalid meta.queries: expected list",
                context=f"{node.dbt_name}: got {type(queries).__name__}",
                log=False,
            )
            return

        # Ephemeral models don't exist in target platform, so queries can't be linked
        if node.is_ephemeral_model():
            logger.warning(
                f"Queries on ephemeral model {node.dbt_name} skipped: "
                "ephemeral models don't exist in target platform"
            )
            return

        # Limit queries to prevent metadata explosion (0 = unlimited)
        max_queries = self.config.max_queries_per_model
        if max_queries > 0 and len(queries) > max_queries:
            logger.warning(
                f"Too many queries in {node.dbt_name}: {len(queries)} exceeds limit of "
                f"{max_queries}, only processing first {max_queries}"
            )
            queries = queries[:max_queries]

        # Timestamp from the current project's manifest, cached for reproducibility
        query_timestamp = self._get_query_timestamp()

        seen_urns: Dict[str, str] = {}

        for idx, query_def in enumerate(queries):
            try:
                query = DBTQueryDefinition.model_validate(query_def)
            except pydantic.ValidationError as e:
                error_msg = "; ".join(
                    f"{err['loc'][0]}: {err['msg']}" if err.get("loc") else err["msg"]
                    for err in e.errors()
                )
                logger.warning(f"Invalid query at {node.dbt_name}[{idx}]: {error_msg}")
                self.report.num_queries_failed += 1
                self.report.queries_failed_list.append(
                    f"{node.dbt_name}[{idx}]: {error_msg}"
                )
                continue

            query_name = query.name
            query_sql = query.sql
            sql_truncated = False
            if len(query_sql) > _DBT_MAX_SQL_LENGTH:
                logger.warning(
                    f"Query '{query_name}' in {node.dbt_name}: SQL exceeds 1MB, truncating"
                )
                query_sql = f"{query_sql[:_DBT_MAX_SQL_LENGTH]}..."
                sql_truncated = True

            query_id = _QUERY_URN_SANITIZE_PATTERN.sub(
                "_", f"{node.dbt_name}_{query_name}"
            )
            if self._is_multi_project():
                # Query urns carry no platform instance, so two projects installing
                # the same package model would otherwise share one. Single-project
                # ids stay unprefixed to keep existing urns stable.
                query_id = f"{_query_id_prefix(self._dbt_platform_instance)}_{query_id}"
            query_urn_str = QueryUrn(query_id).urn()

            # Skip duplicates (can occur when different names sanitize to same URN)
            if query_urn_str in seen_urns:
                logger.warning(
                    f"Query '{query_name}' in {node.dbt_name} skipped: URN collision with '{seen_urns[query_urn_str]}'"
                )
                self.report.warning(
                    message="Query skipped due to URN collision",
                    context=f"{node.dbt_name}: query={query_name}, collides_with={seen_urns[query_urn_str]}",
                    log=False,
                )
                self.report.num_queries_failed += 1
                self.report.queries_failed_list.append(
                    f"{node.dbt_name}.{query_name}: URN collision"
                )
                continue
            seen_urns[query_urn_str] = query_name

            # Build custom properties
            # Note: Tags/terms stored as CSV strings because Query entities don't
            # currently support native GlobalTags/GlossaryTerms aspects.
            custom_properties: Dict[str, str] = {}
            if tags_csv := DBTQueryDefinition._list_to_csv(query.tags):
                custom_properties["tags"] = tags_csv
            if terms_csv := DBTQueryDefinition._list_to_csv(query.terms):
                custom_properties["terms"] = terms_csv
            if sql_truncated:
                custom_properties["sql_truncated"] = "true"

            yield MetadataChangeProposalWrapper(
                entityUrn=query_urn_str,
                aspect=QueryPropertiesClass(
                    statement=QueryStatementClass(
                        value=query_sql, language=QueryLanguageClass.SQL
                    ),
                    source=QuerySourceClass.MANUAL,  # User-defined, not auto-discovered
                    name=query_name,
                    description=query.description,
                    created=AuditStampClass(
                        time=query_timestamp, actor=_DBT_EXECUTOR_ACTOR
                    ),
                    lastModified=AuditStampClass(
                        time=query_timestamp, actor=_DBT_EXECUTOR_ACTOR
                    ),
                    origin=node_datahub_urn,
                    customProperties=custom_properties or None,
                ),
            )

            # Links query to dataset so it appears in the Queries tab
            yield MetadataChangeProposalWrapper(
                entityUrn=query_urn_str,
                aspect=QuerySubjectsClass(
                    subjects=[QuerySubjectClass(entity=node_datahub_urn)]
                ),
            )

            self.report.num_queries_emitted += 1

    def create_target_platform_mcps(
        self,
        dbt_nodes: List[DBTNode],
    ) -> Iterable[MetadataWorkUnit]:
        """Create MCPs for the target (e.g. Snowflake, BigQuery) platform."""

        prefetched_target_platform_aspects: Optional[
            Dict[str, _TargetPlatformAspects]
        ] = None
        sibling_containers: Dict[SiblingContainerKey, str] = {}
        if (
            self.config.target_platform_instance
            and self.config.emit_target_platform_instance_aspects
        ):
            target_nodes = [
                (
                    node,
                    self._target_platform_urn(node),
                )
                for node in dbt_nodes
                if node.exists_in_target_platform
                and self.config.entities_enabled.can_emit_node_type(node.node_type)
            ]
            prefetched_target_platform_aspects = self._prefetch_target_platform_aspects(
                [urn for _node, urn in target_nodes]
            )
            if prefetched_target_platform_aspects:
                sibling_containers = self._learn_sibling_containers(
                    target_nodes, prefetched_target_platform_aspects
                )

        for node in sorted(dbt_nodes, key=lambda n: n.dbt_name):
            try:
                node_datahub_urn = self._target_platform_urn(node)

                # Check if node exists in target platform first - needed for all emissions
                # (queries need a target dataset to link to, other aspects need the dataset to exist)
                if not node.exists_in_target_platform:
                    continue

                # Emit Query entities independently of node type setting.
                # This allows queries=YES/ONLY to work even when models=NO.
                # (https://github.com/datahub-project/datahub/issues/15150)
                if self.config.entities_enabled.can_emit_queries:
                    yield from auto_workunit(
                        self._create_query_entity_mcps(node, node_datahub_urn)
                    )

                # Check if we should emit other aspects (sibling, lineage) for this node type
                if not self.config.entities_enabled.can_emit_node_type(node.node_type):
                    logger.debug(
                        f"Skipping emission of node {node_datahub_urn} because node_type {node.node_type} is disabled"
                    )
                    continue

                # Emit sibling patch for target platform entity BEFORE any other aspects.
                # This ensures the hook can detect explicit primary settings when processing later aspects.
                if self._should_create_sibling_relationships(node):
                    # Get the dbt platform URN
                    dbt_platform_urn = self._dbt_platform_urn(node)

                    # Create patch for target platform entity (make it primary when dbt_is_primary_sibling=False)
                    target_patch = DatasetPatchBuilder(node_datahub_urn)
                    target_patch.add_sibling(
                        dbt_platform_urn, primary=not self.config.dbt_is_primary_sibling
                    )

                    yield from auto_workunit(
                        MetadataWorkUnit(
                            id=MetadataWorkUnit.generate_workunit_id(mcp),
                            mcp_raw=mcp,
                            is_primary_source=False,  # Not authoritative over warehouse metadata
                        )
                        for mcp in target_patch.build()
                    )

                # Deliberately NOT gated by _should_create_sibling_relationships:
                # lineage emission below also auto-creates target entities, so
                # these aspects are needed whenever the target URN is referenced,
                # not only when this source emits the sibling patch itself.
                yield from self._create_target_platform_instance_workunits(
                    node,
                    node_datahub_urn,
                    prefetched_target_platform_aspects,
                    sibling_containers,
                )

                # This code block is run when we are generating entities of platform type.
                # We will not link the platform not to the dbt node for type "source" because
                # in this case the platform table existed first.
                if node.node_type != "source":
                    upstream_dbt_urn = self._dbt_platform_urn(node)

                    upstreams_lineage_class = make_mapping_upstream_lineage(
                        upstream_urn=upstream_dbt_urn,
                        downstream_urn=node_datahub_urn,
                        node=node,
                        convert_column_urns_to_lowercase=self.config.convert_column_urns_to_lowercase,
                        skip_sources_in_lineage=self.config.skip_sources_in_lineage,
                    )

                    if self.config.incremental_lineage:
                        # We only generate incremental lineage for non-dbt nodes.
                        wu = convert_upstream_lineage_to_patch(
                            urn=node_datahub_urn,
                            aspect=upstreams_lineage_class,
                            system_metadata=None,
                        )
                        wu.is_primary_source = False
                        yield wu
                    else:
                        yield MetadataChangeProposalWrapper(
                            entityUrn=node_datahub_urn,
                            aspect=upstreams_lineage_class,
                        ).as_workunit(is_primary_source=False)
            except Exception as e:
                self._record_node_failure(
                    node,
                    e,
                    title="Failed to emit target-platform metadata",
                    message="Failed to emit target-platform metadata for this node; some or all of its workunits may be missing.",
                    kind="emission",
                )

    def _written_by_this_pipeline(
        self, system_metadata: Optional[SystemMetadataClass]
    ) -> bool:
        """Whether this ingestion pipeline wrote the aspect the metadata belongs to.

        The warehouse connector runs under a different pipeline name, so this
        separates our own earlier output from genuine warehouse evidence.
        Without it, a container this source wrote onto a stub is read back next
        run as proof of where the warehouse keeps that schema - so if the
        warehouse's container urn later changes, the real tables move and the
        stubs keep voting for the old one, which stale removal may soft-delete.

        Degrades safely: when `pipeline_name` is unset both sides are None and
        indistinguishable, so this returns False and behaviour matches a run
        without the check - never a false positive that suppresses real evidence.

        Known limitation: only this pipeline's writes are recognised. Where two
        dbt projects run as separate pipelines and both reference a table the
        warehouse does not ingest, each reads the other's container as warehouse
        evidence. Telling those apart would mean knowing which pipelines are dbt,
        which nothing in the aspect records.
        """
        if system_metadata is None:
            return False
        pipeline_name = self.ctx.pipeline_name
        if not pipeline_name:
            return False
        return system_metadata.pipelineName == pipeline_name

    def _prefetch_target_platform_aspects(
        self, urns: List[str]
    ) -> Optional[Dict[str, _TargetPlatformAspects]]:
        """Batch-read the aspects needed to decide each target entity's browse path/display name.

        A prefetch entry missing for a urn is read by the caller as "this
        entity has no browsePathsV2/container/datasetProperties yet" - i.e. a
        stub the warehouse connector has not ingested. That is only a safe
        conclusion from a genuinely empty result. A failed read looks
        identical to an empty one, so on any read failure this returns None
        rather than a partial dict, and the caller skips target-platform
        browse path/display name emission entirely for the run instead of
        risking overwriting warehouse-owned entities it simply failed to see.
        """
        graph = self.ctx.graph
        if graph is None:
            return None
        if not urns:
            return {}

        result: Dict[str, _TargetPlatformAspects] = {}
        try:
            for chunk in more_itertools.chunked(
                urns, _TARGET_PLATFORM_PREFETCH_CHUNK_SIZE
            ):
                entities = graph.get_entities(
                    entity_name="dataset",
                    urns=list(chunk),
                    aspects=_TARGET_PLATFORM_PREFETCH_ASPECT_NAMES,
                    with_system_metadata=True,
                )
                self.report.num_target_platform_aspect_prefetch_batches += 1
                for urn, aspects in entities.items():
                    result[urn] = _TargetPlatformAspects(
                        browse_path=_get_prefetched_aspect(aspects, BrowsePathsV2Class),
                        container=_get_prefetched_aspect(aspects, ContainerClass),
                        properties=_get_prefetched_aspect(
                            aspects, DatasetPropertiesClass
                        ),
                        browse_path_written_here=self._written_by_this_pipeline(
                            _get_prefetched_system_metadata(aspects, BrowsePathsV2Class)
                        ),
                        container_written_here=self._written_by_this_pipeline(
                            _get_prefetched_system_metadata(aspects, ContainerClass)
                        ),
                    )
        except Exception as e:
            self.report.warning(
                title="Failed to prefetch target-platform aspects",
                message="Could not batch-read existing aspects for target-platform "
                "entities; skipping browsePathsV2 and display-name emission for "
                "this run.",
                exc=e,
            )
            return None

        return result

    def _sibling_container_key(self, node: DBTNode) -> SiblingContainerKey:
        """Group nodes by the warehouse location they share.

        Folded the same way ``DBTNode.get_urn`` folds the dataset name, so a
        source declared ``Analytics`` and a model declared ``analytics`` land on
        one key rather than missing each other's evidence.
        """
        if not self.config.convert_urns_to_lowercase:
            return (node.database, node.schema)
        return (
            node.database.lower() if node.database else node.database,
            node.schema.lower() if node.schema else node.schema,
        )

    def _learn_sibling_containers(
        self,
        target_nodes: List[Tuple[DBTNode, str]],
        prefetched_aspects: Dict[str, _TargetPlatformAspects],
    ) -> Dict[SiblingContainerKey, str]:
        """Map each manifest (database, schema) to the container the warehouse uses for it.

        Learned by observation rather than derivation. A node the warehouse
        connector has ingested carries the real container urn, and every other
        manifest node with the same database and schema belongs in that same
        container. Reconstructing the container key instead would mean
        reproducing another platform's key layout and identifier casing, and a
        near-miss there is what put dbt-only entities in a second Browse folder
        in the first place (datahub-project/datahub#18539).

        Only the warehouse's own writes count. A container this source wrote on
        an earlier run is skipped, so its output never becomes evidence about
        where the warehouse keeps a schema.

        A key whose nodes disagree is dropped rather than resolved. Picking one
        would make the result depend on manifest order, and a disagreement means
        the premise - that everything in a (database, schema) shares a container
        - does not hold there.
        """
        candidates: Dict[SiblingContainerKey, Set[str]] = {}
        for node, node_urn in target_nodes:
            aspects = prefetched_aspects.get(node_urn)
            if aspects is None or aspects.container is None:
                continue
            if aspects.container_written_here:
                continue
            candidates.setdefault(self._sibling_container_key(node), set()).add(
                aspects.container.container
            )

        learned: Dict[SiblingContainerKey, str] = {}
        for key, container_urns in candidates.items():
            if len(container_urns) > 1:
                self.report.num_target_container_conflicts += 1
                self.report.warning(
                    title="Ambiguous target-platform container",
                    message="Tables the dbt manifest places in one database and "
                    "schema are in different containers in the warehouse, so there "
                    "is no single folder to file this schema's dbt-only entities "
                    "in; leaving them under the platform instance.",
                    context=f"{key}: {sorted(container_urns)}",
                )
                continue
            learned[key] = next(iter(container_urns))
        return learned

    def _inherited_container_urn(
        self,
        node: DBTNode,
        sibling_containers: Dict[SiblingContainerKey, str],
    ) -> Optional[str]:
        """The container of an ingested neighbour in the same database and schema.

        Only an exact match counts; nothing is derived and nothing is invented.
        Falling back to a neighbouring schema's database container is deliberately
        not done: that writes a container shallower than the key it is learned
        under, so the next run reads it back as this schema's container.
        """
        return sibling_containers.get(self._sibling_container_key(node))

    def _create_target_platform_instance_workunits(
        self,
        node: DBTNode,
        node_datahub_urn: str,
        prefetched_aspects: Optional[Dict[str, _TargetPlatformAspects]],
        sibling_containers: Dict[SiblingContainerKey, str],
    ) -> Iterable[MetadataWorkUnit]:
        """Emit dataPlatformInstance (and, when safe, browsePathsV2) for a target entity.

        Only active when target_platform_instance is configured. The
        dataPlatformInstance value is identical to what the warehouse connector
        writes for the same entity, so the upsert is a no-op for entities the
        warehouse connector owns and a fix for sibling-only "stub" entities.
        Stubs also get a display name, which nothing else sets for them.
        """
        if not self.config.target_platform_instance:
            return
        if not self.config.emit_target_platform_instance_aspects:
            return

        platform_urn = mce_builder.make_data_platform_urn(self.config.target_platform)
        instance_urn = mce_builder.make_dataplatform_instance_urn(
            platform_urn, self.config.target_platform_instance
        )
        yield MetadataChangeProposalWrapper(
            entityUrn=node_datahub_urn,
            aspect=DataPlatformInstanceClass(
                platform=platform_urn,
                instance=instance_urn,
            ),
        ).as_workunit(is_primary_source=False)

        if prefetched_aspects is None:
            # No graph connection, or the batched prefetch failed outright -
            # skip the browse path / display name portion rather than risk
            # treating a failed read as "this entity has no container".
            return
        entity_aspects = prefetched_aspects.get(
            node_datahub_urn, _TargetPlatformAspects()
        )

        existing_browse_path = entity_aspects.browse_path
        existing_entries: List[BrowsePathEntryClass] = (
            list(existing_browse_path.path)
            if existing_browse_path is not None and existing_browse_path.path
            else []
        )
        if (
            self._is_container_based_path(existing_entries)
            and not entity_aspects.browse_path_written_here
        ):
            # The warehouse connector owns this entity's browse path, which means
            # it ingested the entity and owns its properties too. Nothing to add,
            # and no need to walk the container chain to find that out.
            #
            # A path this source wrote is container-based too, but it is not
            # evidence of warehouse ownership, and returning here would freeze
            # the entity: it could never follow the warehouse to a new container,
            # nor pick up a display name if that option were enabled afterwards.
            return

        effective_container = entity_aspects.container
        inherited_container_urn: Optional[str] = None
        if effective_container is None or entity_aspects.container_written_here:
            # The warehouse connector never ingested this table, so it has no
            # container of its own. If it ingested a neighbour from the same
            # schema, that neighbour's container is this table's folder too.
            inherited_container_urn = self._inherited_container_urn(
                node, sibling_containers
            )
            if inherited_container_urn is not None:
                effective_container = ContainerClass(container=inherited_container_urn)
            # A container of ours that is no longer corroborated is left in place.
            # Withdrawing it would mean moving the entity's browse path back to the
            # instance root while the Container aspect still made it a member of the
            # old folder - visible in its contents and matched by container-scoped
            # filters - and these writes are not primary, so stale removal would not
            # reconcile the two. Better to leave last run's placement whole than to
            # split it.

        container_entries = self._resolve_container_browse_path_entries(
            node_datahub_urn, effective_container
        )
        if container_entries is None:
            return

        if inherited_container_urn is not None:
            # Browse path alone would only place it in the folder's tree; the
            # Container aspect is what actually makes it a member, so it shows
            # in the container's contents and in container-scoped filters.
            self.report.num_target_containers_inherited += 1
            yield MetadataChangeProposalWrapper(
                entityUrn=node_datahub_urn,
                aspect=ContainerClass(container=inherited_container_urn),
            ).as_workunit(is_primary_source=False)

        path = [
            BrowsePathEntryClass(id=instance_urn, urn=instance_urn)
        ] + container_entries
        if path != existing_entries:
            self.report.num_target_browse_paths_written += 1
            yield MetadataChangeProposalWrapper(
                entityUrn=node_datahub_urn,
                aspect=BrowsePathsV2Class(path=path),
            ).as_workunit(is_primary_source=False)

        if (
            entity_aspects.container is None or entity_aspects.container_written_here
        ) and self.config.emit_target_platform_display_name:
            # No container of its own means the warehouse connector has not
            # ingested this entity, so nothing has written datasetProperties for
            # it either and the UI falls back to the urn's name - the full dotted
            # path rather than the table name. An inherited container places the
            # entity in a folder but still leaves it unnamed, so this is keyed on
            # the entity's own container, not on the resolved path.
            yield from self._create_target_display_name_workunits(
                node,
                node_datahub_urn,
                entity_aspects.properties,
            )

    def _create_target_display_name_workunits(
        self,
        node: DBTNode,
        node_datahub_urn: str,
        existing_properties: Optional[DatasetPropertiesClass],
    ) -> Iterable[MetadataWorkUnit]:
        """Set datasetProperties.name on a target entity the warehouse has not ingested.

        node.name is the warehouse-side table name (identifier and alias already
        applied) and is the last segment of the entity's urn, so it matches what
        the warehouse connector would write for the same table.

        An existing name is never replaced: the patch only fills a gap. That also
        keeps re-runs quiet, since the name written by an earlier run is read back
        (from the prefetch) here rather than proposed again.
        """
        if existing_properties is not None and existing_properties.name:
            return

        self.report.num_target_display_names_set += 1
        patch = DatasetPatchBuilder(node_datahub_urn)
        patch.set_display_name(node.name)
        for mcp in patch.build():
            yield MetadataWorkUnit(
                id=MetadataWorkUnit.generate_workunit_id(mcp),
                mcp_raw=mcp,
                is_primary_source=False,
            )

    def _resolve_container_browse_path_entries(
        self,
        node_datahub_urn: str,
        own_container: Optional[ContainerClass],
    ) -> Optional[List[BrowsePathEntryClass]]:
        """Rebuild the container portion of a target entity's browse path, root first.

        Mirrors the server-side walk in BrowsePathV2Utils.aggregateParentContainers
        so the path we write is identical to the one the warehouse connector
        produces for the same entity. The container URNs cannot be derived from the
        dbt manifest: each target platform has its own container key scheme and
        identifier casing rules, and a guessed plain-name segment lands in a second
        Browse folder next to the real container-backed one.

        ``own_container`` is the entity's own Container aspect, already read as
        part of the batched prefetch. Only its ancestors - shared across sibling
        tables in the same schema/database - are read here individually, memoized
        in ``_container_parent_cache`` for the run.

        Returns None when the graph is unavailable or an ancestor read fails (the
        caller then skips the write), and an empty list when the entity has no
        container yet - the warehouse connector has not ingested it, so there is
        no real folder to nest it under and it stays directly beneath the
        platform instance.
        """
        graph = self.ctx.graph
        if graph is None:
            return None
        if own_container is None:
            return []

        container_urns: List[str] = []
        seen = {node_datahub_urn}
        parent: Optional[str] = own_container.container
        try:
            while parent is not None:
                if parent in seen:
                    # Defensive: a corrupt cyclic chain would otherwise never end.
                    break
                seen.add(parent)
                container_urns.insert(0, parent)
                current = parent
                if current in self._container_parent_cache:
                    parent = self._container_parent_cache[current]
                else:
                    container = graph.get_aspect(current, ContainerClass)
                    parent = container.container if container is not None else None
                    self._container_parent_cache[current] = parent
        except Exception as e:
            self.report.warning(
                title="Failed to resolve target container path",
                message="Could not read the container hierarchy of the target-platform "
                "entity; skipping browsePathsV2 emission for this entity.",
                context=node_datahub_urn,
                exc=e,
            )
            return None

        return [BrowsePathEntryClass(id=urn, urn=urn) for urn in container_urns]

    @staticmethod
    def _is_container_based_path(entries: List[BrowsePathEntryClass]) -> bool:
        """Whether a browse path was written by the connector that owns the entity.

        Container-based paths carry a container urn on every entry below the root,
        and only the warehouse connector produces them. Everything else is built
        from plain names - a server-generated default, or the database/schema guess
        this source wrote before it resolved real containers
        (datahub-project/datahub#18539) - and is ours to replace.
        """
        return len(entries) > 1 and all(entry.urn is not None for entry in entries[1:])

    def extract_query_tag_aspects(
        self,
        action_processor_tag: OperationProcessor,
        meta_aspects: Dict[str, Any],
        node: DBTNode,
    ) -> None:
        query_tag_aspects = action_processor_tag.process(node.query_tag)
        if "add_tag" in query_tag_aspects:
            if "add_tag" in meta_aspects:
                meta_aspects["add_tag"].tags.extend(query_tag_aspects["add_tag"].tags)
            else:
                meta_aspects["add_tag"] = query_tag_aspects["add_tag"]

    def _merge_with_server_aspects(self, urn: str, aspects: List[Any]) -> None:
        """Merge Ownership, GlobalTags and GlossaryTerms with the server's, in place."""
        for aspect in aspects:
            if isinstance(aspect, OwnershipClass):
                aspect.owners = self.get_transformed_owners_by_source_type(
                    aspect.owners, urn, str(OwnershipSourceTypeClass.SOURCE_CONTROL)
                )
            elif isinstance(aspect, GlobalTagsClass):
                aspect.tags = self.get_transformed_tags_by_prefix(
                    aspect.tags, urn, tag_prefix=self.config.tag_prefix
                )
            elif isinstance(aspect, GlossaryTermsClass):
                aspect.terms = self.get_transformed_terms(aspect.terms, urn)

    def _create_dataset_properties_aspect(
        self, node: DBTNode
    ) -> DatasetPropertiesClass:
        description = node.description

        custom_props = {
            **get_custom_properties(node),
            **self._project.artifact_props,
        }
        dbt_properties = DatasetPropertiesClass(
            description=description,
            customProperties=custom_props,
            tags=node.tags,
            name=node.name,
        )
        dbt_properties.externalUrl = self.get_external_url(node)

        return dbt_properties

    @abstractmethod
    def get_external_url(self, node: DBTNode) -> Optional[str]:
        pass

    @staticmethod
    def _truncate_code(code: str, max_length: int) -> str:
        if len(code) > max_length:
            return code[:max_length] + "..."
        return code

    def _create_view_properties_aspect(
        self, node: DBTNode
    ) -> Optional[ViewPropertiesClass]:
        if node.language != "sql" or not node.raw_code:
            return None

        compiled_code = None
        if self.config.include_compiled_code and node.compiled_code:
            compiled_code = try_format_query(
                node.compiled_code,
                platform=node.dbt_adapter or self.config.target_platform,
            )
            compiled_code = self._truncate_code(compiled_code, _DBT_MAX_SQL_LENGTH)

        materialized = node.materialization not in _UNMATERIALIZED_MATERIALIZATIONS
        view_properties = ViewPropertiesClass(
            materialized=materialized,
            viewLanguage="SQL",
            viewLogic=node.raw_code,
            formattedViewLogic=compiled_code,
        )
        return view_properties

    def _generate_base_dbt_aspects(
        self,
        node: DBTNode,
        platform: str,
        meta_aspects: Dict[str, Any],
        column_meta_aspects: Optional[Dict[str, Dict[str, Any]]] = None,
    ) -> List[Any]:
        """
        Some common aspects that get generated for dbt nodes.
        """

        # create an empty list of aspects and keep adding to it. Initializing with Any to avoid a
        # large union of aspect types.
        aspects: List[Any] = []

        # add dataset properties aspect
        dbt_properties = self._create_dataset_properties_aspect(node)
        aspects.append(dbt_properties)

        # add status aspect
        status = StatusClass(removed=False)
        aspects.append(status)
        aspects.extend(
            build_meta_mapped_aspects(
                meta_aspects,
                owner=node.owner,
                tags=node.tags,
                config=self.config,
                compiled_owner_extraction_pattern=self.compiled_owner_extraction_pattern,
            )
        )

        # add schema metadata aspect
        schema_metadata = self.get_schema_metadata(
            self.report, node, platform, column_meta_aspects=column_meta_aspects
        )
        aspects.append(schema_metadata)

        return aspects

    def get_schema_metadata(
        self,
        report: DBTSourceReport,
        node: DBTNode,
        platform: str,
        column_meta_aspects: Optional[Dict[str, Dict[str, Any]]] = None,
    ) -> SchemaMetadata:
        # Fall back to computing inline for direct callers/tests that don't
        # thread the shared dict through.
        if column_meta_aspects is None:
            column_meta_aspects = self._extract_column_meta_aspects(node)

        canonical_schema: List[SchemaField] = []
        for column in node.columns:
            description = None

            if (
                column.comment
                and column.description
                and column.comment != column.description
            ):
                description = f"{platform} comment: {column.comment}\n\ndbt model description: {column.description}"
            elif column.comment:
                description = column.comment
            elif column.description:
                description = column.description

            field_name = column.name
            if self.config.convert_column_urns_to_lowercase:
                field_name = field_name.lower()

            meta_aspects = column_meta_aspects.get(field_name, {})

            if meta_aspects.get(Constants.ADD_OWNER_OPERATION):
                logger.warning("The add_owner operation is not supported for columns.")

            meta_tags: Optional[GlobalTagsClass] = meta_aspects.get(
                Constants.ADD_TAG_OPERATION
            )
            globalTags = None
            if meta_tags or column.tags:
                # Merge tags from meta mapping and column tags.
                globalTags = GlobalTagsClass(
                    tags=(meta_tags.tags if meta_tags else [])
                    + [
                        TagAssociationClass(mce_builder.make_tag_urn(tag))
                        for tag in column.tags
                    ]
                )

            glossaryTerms = None
            if meta_aspects.get(Constants.ADD_TERM_OPERATION):
                glossaryTerms = meta_aspects.get(Constants.ADD_TERM_OPERATION)

            field = SchemaField(
                fieldPath=field_name,
                nativeDataType=column.data_type,
                type=column.datahub_data_type
                or get_column_type(
                    report, node.dbt_name, column.data_type, node.dbt_adapter or ""
                ),
                description=description,
                nullable=False,  # TODO: actually autodetect this
                recursive=False,
                globalTags=globalTags,
                glossaryTerms=glossaryTerms,
            )

            canonical_schema.append(field)

        last_modified = None
        if node.max_loaded_at is not None:
            actor = mce_builder.make_user_urn("dbt_executor")
            last_modified = AuditStamp(
                time=datetime_to_ts_millis(node.max_loaded_at),
                actor=actor,
            )

        return SchemaMetadata(
            schemaName=node.dbt_name,
            platform=mce_builder.make_data_platform_urn(platform),
            version=0,
            hash="",
            platformSchema=MySqlDDL(tableSchema=""),
            lastModified=last_modified,
            fields=canonical_schema,
        )

    def _create_column_structured_property_mcps(
        self,
        node: DBTNode,
        dataset_urn: str,
        column_meta_aspects: Optional[Dict[str, Dict[str, Any]]] = None,
    ) -> Iterable[MetadataChangeProposalWrapper]:
        """Emit a StructuredProperties MCP for each column with a matching
        column_meta_mapping `add_structured_property` rule. The aspect attaches
        to the column's schemaField URN, not the dataset URN.

        Assigns values only; assumes the property definition exists (GMS's
        StructuredPropertiesValidator enforces existence/type/cardinality at write
        time). We don't pre-validate, as that would require a graph and break
        graph-less dbt ingestion."""
        if not self.config.column_meta_mapping:
            return
        if column_meta_aspects is None:
            column_meta_aspects = self._extract_column_meta_aspects(node)

        for field_name, meta_aspects in column_meta_aspects.items():
            sp_aspect = meta_aspects.get(Constants.ADD_STRUCTURED_PROPERTY_OPERATION)
            if not sp_aspect:
                continue
            yield MetadataChangeProposalWrapper(
                entityUrn=mce_builder.make_schema_field_urn(dataset_urn, field_name),
                aspect=sp_aspect,
            )

    def _aggregate_owners(
        self, node: DBTNode, meta_owner_aspects: Any
    ) -> List[OwnerClass]:
        return aggregate_owners(
            node.owner,
            meta_owner_aspects,
            config=self.config,
            compiled_owner_extraction_pattern=self.compiled_owner_extraction_pattern,
        )

    def _create_subType_wu(
        self, node: DBTNode, node_datahub_urn: str
    ) -> Optional[MetadataWorkUnit]:
        if not node.node_type:
            return None

        if node.materialization == "semantic_view":
            subtypes: List[str] = [DatasetSubTypes.SEMANTIC_VIEW]
        elif node.is_semantic_model():
            subtypes = [DatasetSubTypes.SEMANTIC_MODEL]
        else:
            subtypes = [node.node_type.capitalize()]

        return MetadataChangeProposalWrapper(
            entityUrn=node_datahub_urn,
            aspect=SubTypesClass(typeNames=subtypes),
        ).as_workunit()

    def _create_lineage_aspect_for_dbt_node(
        self,
        node: DBTNode,
        all_nodes_map: Dict[str, DBTNode],
    ) -> Optional[UpstreamLineageClass]:
        """
        This method creates lineage amongst dbt nodes. A dbt node can be linked to other dbt nodes or a platform node.
        """

        node_urn = self._dbt_platform_urn(node)

        # if a node is of type source in dbt, its upstream lineage should have the corresponding table/view
        # from the platform. This code block is executed when we are generating entities of type "dbt".
        if node.node_type == "source":
            return make_mapping_upstream_lineage(
                upstream_urn=self._target_platform_urn(node),
                downstream_urn=node_urn,
                node=node,
                convert_column_urns_to_lowercase=self.config.convert_column_urns_to_lowercase,
                skip_sources_in_lineage=self.config.skip_sources_in_lineage,
            )
        else:
            upstream_urns = get_upstreams(
                node.upstream_nodes,
                all_nodes_map,
                self.config.target_platform,
                self.config.target_platform_instance,
                self.config.env,
                self._dbt_platform_instance,
                skip_sources_in_lineage=self.config.skip_sources_in_lineage,
            )

            def _translate_dbt_name_to_upstream_urn(dbt_name: str) -> str:
                return all_nodes_map[dbt_name].get_urn_for_upstream_lineage(
                    dbt_platform_instance=self._dbt_platform_instance,
                    target_platform=self.config.target_platform,
                    target_platform_instance=self.config.target_platform_instance,
                    env=self.config.env,
                    skip_sources_in_lineage=self.config.skip_sources_in_lineage,
                )

            if node.cll_debug_info and node.cll_debug_info.error:
                self.report.warning(
                    "Error parsing SQL to generate column lineage",
                    context=node.dbt_name,
                    exc=node.cll_debug_info.error,
                    log=False,
                )

            cll = None
            if self.config.prefer_sql_parser_lineage and node.raw_sql_parsing_result:
                sql_parsing_result = node.raw_sql_parsing_result
                if sql_parsing_result and not sql_parsing_result.debug_info.table_error:
                    # If we have some table lineage from SQL parsing, use that.
                    upstream_urns = sql_parsing_result.in_tables

                    cll = []
                    for column_lineage in sql_parsing_result.column_lineage or []:
                        if not column_lineage.downstream.column:
                            continue
                        cll.append(
                            FineGrainedLineage(
                                upstreamType=FineGrainedLineageUpstreamType.FIELD_SET,
                                downstreamType=FineGrainedLineageDownstreamType.FIELD,
                                upstreams=[
                                    mce_builder.make_schema_field_urn(
                                        upstream.table, upstream.column
                                    )
                                    for upstream in column_lineage.upstreams
                                    if upstream.column
                                ],
                                downstreams=[
                                    mce_builder.make_schema_field_urn(
                                        node_urn, column_lineage.downstream.column
                                    )
                                ],
                                confidenceScore=sql_parsing_result.debug_info.confidence,
                            )
                        )

            else:
                if self.config.prefer_sql_parser_lineage:
                    if node.upstream_cll:
                        self.report.warning(
                            "SQL parser lineage is not available for this node, falling back to dbt-based column lineage.",
                            context=node.dbt_name,
                            log=False,
                        )
                    else:
                        # SQL parsing failed entirely, which is already reported above.
                        pass

                valid_cll_entries = [
                    entry
                    for entry in node.upstream_cll
                    if entry.upstream_col and entry.downstream_col
                ]
                cll = [
                    FineGrainedLineage(
                        upstreamType=FineGrainedLineageUpstreamType.FIELD_SET,
                        downstreamType=FineGrainedLineageDownstreamType.FIELD,
                        upstreams=[
                            mce_builder.make_schema_field_urn(
                                _translate_dbt_name_to_upstream_urn(
                                    upstream_column.upstream_dbt_name
                                ),
                                upstream_column.upstream_col,
                            )
                            for upstream_column in upstreams
                        ],
                        downstreams=[
                            mce_builder.make_schema_field_urn(node_urn, downstream)
                        ],
                        confidenceScore=(
                            node.cll_debug_info.confidence
                            if node.cll_debug_info
                            else None
                        ),
                    )
                    for downstream, upstreams in groupby_unsorted(
                        valid_cll_entries, lambda x: x.downstream_col
                    )
                ]

            if self.config.skip_missing_upstreams_in_lineage:
                upstream_urns = [
                    urn
                    for urn in upstream_urns
                    if self._upstream_exists_in_datahub(urn)
                ]
                # Also filter CLL: schemaField edges embed the parent dataset URN,
                # so a missing upstream with CLL still creates the ghost node via
                # graphService.addEdge(). Keep only entries whose upstream datasets
                # are all in the surviving set.
                if cll:
                    existing_upstream_set = set(upstream_urns)
                    filtered_cll = []
                    for entry in cll:
                        filtered_upstreams = [
                            sf_urn
                            for sf_urn in (entry.upstreams or [])
                            if Urn.from_string(sf_urn).entity_ids[0]
                            in existing_upstream_set
                        ]
                        if filtered_upstreams:
                            entry.upstreams = filtered_upstreams
                            filtered_cll.append(entry)
                    cll = filtered_cll

            if not upstream_urns:
                return None

            # Same as COPY lineage: dbt has no per-edge event time, so omit
            # auditStamp and keep the schema's stable unknown default.
            sibling_urn = self._target_platform_urn(node)
            return UpstreamLineageClass(
                upstreams=[
                    UpstreamClass(
                        dataset=upstream,
                        type=DatasetLineageTypeClass.TRANSFORMED,
                    )
                    for upstream in upstream_urns
                    if not (node.node_type == "model" and upstream == sibling_urn)
                ],
                fineGrainedLineages=(
                    (cll or None) if self.config.include_column_lineage else None
                ),
            )

    # Merges new owners with existing ones from the graph. Existing owners matching
    # source_type_filter are replaced; owners without a source are always preserved.
    def get_transformed_owners_by_source_type(
        self, owners: List[OwnerClass], entity_urn: str, source_type_filter: str
    ) -> List[OwnerClass]:
        transformed_owners: List[OwnerClass] = []
        if owners:
            transformed_owners += owners
        if self.ctx.graph:
            existing_ownership = self.ctx.graph.get_ownership(entity_urn)
            # Nothing to merge against on the first write, but the incoming
            # owners still go through the dedup below.
            if existing_ownership and existing_ownership.owners:
                new_owner_urns = {o.owner for o in owners} if owners else set()

                for existing_owner in existing_ownership.owners:
                    if existing_owner.owner in new_owner_urns:
                        continue
                    if (
                        not existing_owner.source
                        or existing_owner.source.type != source_type_filter
                    ):
                        transformed_owners.append(existing_owner)

        # typeUrn is part of the identity because every custom ownership type
        # shares type=CUSTOM. The source is too, since this method preserves
        # owners by source, so entries that differ only in provenance stay
        # distinct.
        deduped: Dict[Tuple[str, str, str, str], OwnerClass] = {}
        for owner in transformed_owners:
            source_type = (
                str(owner.source.type) if owner.source and owner.source.type else ""
            )
            deduped.setdefault(
                (owner.owner, str(owner.type), str(owner.typeUrn), source_type), owner
            )
        return sorted(deduped.values(), key=self.owner_sort_key)

    def owner_sort_key(self, owner_class: OwnerClass) -> str:
        return str(owner_class)

    # This method attempts to read-modify and return the tags of a dataset.
    # From the existing tags it will remove the tags that have a prefix tags_prefix_filter and
    # then add all the new tags to that list.
    def get_transformed_tags_by_prefix(
        self,
        new_tags: List[TagAssociationClass],
        entity_urn: str,
        tag_prefix: str,
    ) -> List[TagAssociationClass]:
        tag_set = {new_tag.tag for new_tag in new_tags}

        if self.ctx.graph:
            existing_tags_class = self.ctx.graph.get_tags(entity_urn)
            if existing_tags_class and existing_tags_class.tags:
                for existing_tag in existing_tags_class.tags:
                    if tag_prefix and existing_tag.tag.startswith(
                        mce_builder.make_tag_urn(tag_prefix)
                    ):
                        continue
                    tag_set.add(existing_tag.tag)
        return [TagAssociationClass(tag) for tag in sorted(tag_set)]

    # This method attempts to read-modify and return the glossary terms of a dataset.
    # This will combine all new and existing terms and return the final deduped list.
    def get_transformed_terms(
        self, new_terms: List[GlossaryTermAssociation], entity_urn: str
    ) -> List[GlossaryTermAssociation]:
        term_id_set = {term.urn for term in new_terms}
        if self.ctx.graph:
            existing_terms_class = self.ctx.graph.get_glossary_terms(entity_urn)
            if existing_terms_class and existing_terms_class.terms:
                for existing_term in existing_terms_class.terms:
                    term_id_set.add(existing_term.urn)
        return [GlossaryTermAssociation(term_urn) for term_urn in sorted(term_id_set)]

    def _should_create_sibling_relationships(self, node: DBTNode) -> bool:
        """Whether to emit sibling relationships for a dbt node.

        When dbt_is_primary_sibling=False, always emits so the dbt source
        controls primary/secondary designation.

        When dbt_is_primary_sibling=True, emits for semantic views because
        the SiblingAssociationHook doesn't handle them (it only recognizes
        the "source" subtype on the dbt side, and the warehouse-side handler
        is unreliable for semantic views). Standard models and sources are
        left to the hook.
        """
        if not node.exists_in_target_platform:
            return False
        if self.config.dbt_is_primary_sibling is False:
            return True
        return node.materialization == "semantic_view"

    def _make_contract_assertion_urn(
        self,
        node: DBTNode,
        identity: Dict[str, Any],
    ) -> str:
        """Stable URN for a contract-derived assertion.

        ``identity`` is hashed as structured data (column lists stay lists),
        so composite keys like ``(a_b, c)`` and ``(a, b_c)`` cannot collide.
        These URNs are new, so ``env`` is always included, unlike the legacy
        gate in ``_make_test_assertion_urn``.
        """
        guid_parts: Dict[str, Any] = {
            "platform": DBT_PLATFORM,
            "instance": self._dbt_platform_instance,
            "env": self.config.env,
            "dbt_unique_id": node.dbt_name,
            **identity,
        }
        return mce_builder.make_assertion_urn(
            mce_builder.datahub_guid(
                {k: v for k, v in guid_parts.items() if v is not None}
            )
        )

    def _create_schema_assertion_for_contract(
        self,
        node: DBTNode,
        entity_urn: str,
    ) -> _ContractAssertion:
        assert node.contract is not None
        # Keyed on the dataset, not the dbt unique id, so renaming a model
        # whose relation is unchanged keeps dbt's contract recognised as dbt's.
        assertion_urn = mce_builder.make_assertion_urn(
            mce_builder.datahub_guid(
                {"platform": DBT_PLATFORM, "contract": "schema", "entity": entity_urn}
            )
        )

        custom_properties = {
            "source": _CONTRACT_SCHEMA_SOURCE,
            _DBT_UNIQUE_ID_PROPERTY: node.dbt_name,
        }
        if node.contract.checksum:
            custom_properties["dbt_contract_checksum"] = node.contract.checksum

        assertion_info = make_contract_assertion_info(
            name=None,
            custom_properties=custom_properties,
            custom_assertion=make_custom_assertion_info(
                entity_urn=entity_urn,
                scope=DatasetAssertionScopeClass.DATASET_SCHEMA,
                operator=AssertionStdOperatorClass._NATIVE_,
                aggregation=AssertionStdAggregationClass._NATIVE_,
                native_type="dbt_contract_schema",
                logic=self._declared_schema_logic(node),
            ),
        )
        return _ContractAssertion(
            urn=assertion_urn,
            mcps=self._wrap_assertion_mcps(assertion_urn, assertion_info),
        )

    @staticmethod
    def _contract_columns(node: DBTNode) -> List[DBTColumn]:
        # Prefer the manifest's contract declaration so constraints survive
        # even when the catalog is missing the column.
        return (
            node.contract_columns if node.contract_columns is not None else node.columns
        )

    def _declared_schema_logic(self, node: DBTNode) -> str:
        return "\n".join(
            f"{col.name}: {col.data_type or 'unknown'}"
            for col in self._contract_columns(node)
        )

    def _create_constraint_assertions(
        self,
        node: DBTNode,
        entity_urn: str,
        resolver: Optional[_RelationResolver] = None,
    ) -> List[_ContractAssertion]:
        """Expand column- and model-level dbt constraints into DataHub assertions.

        A ``primary_key`` expands into a uniqueness assertion plus one
        not-null assertion per column. Unsupported types are recorded on
        ``report.contract_constraints_skipped_unsupported`` and skipped.
        The same check declared twice (e.g. ``not_null`` and ``primary_key``
        on one column) is emitted once, with the strongest enforcement; on a
        tie, a titled assertion and then a ``primary_key`` declaration
        supplies its name and properties.
        """
        deduped: Dict[str, _ContractAssertion] = {}
        ranks: Dict[str, Tuple[int, bool, bool]] = {}
        for declared in self._declared_constraints(
            node, resolver or _RelationResolver([])
        ):
            for assertion in self._build_constraint_assertions(
                node, entity_urn, declared
            ):
                rank = (
                    _ENFORCEMENT_STRENGTH[assertion.enforced_by],
                    assertion.titled,
                    declared.type == DBTConstraintType.PRIMARY_KEY,
                )
                if assertion.urn not in ranks or rank > ranks[assertion.urn]:
                    deduped[assertion.urn] = assertion
                    ranks[assertion.urn] = rank
        return list(deduped.values())

    def _build_constraint_assertions(
        self,
        node: DBTNode,
        entity_urn: str,
        declared: _NormalizedConstraint,
    ) -> List[_ContractAssertion]:
        """Dispatch a single declared constraint to the builder for its type."""
        ctype = declared.type
        if ctype in _COLUMN_LIST_CONSTRAINTS and not declared.columns:
            self._record_unsupported_constraint(node, declared.constraint, "no columns")
            return []

        if ctype == DBTConstraintType.NOT_NULL:
            return [
                self._build_not_null_assertion(node, entity_urn, declared, column)
                for column in declared.columns
            ]
        if ctype == DBTConstraintType.UNIQUE:
            return [self._build_unique_assertion(node, entity_urn, declared)]
        if ctype == DBTConstraintType.PRIMARY_KEY:
            # Uniqueness over the column set plus a not-null per column, so the
            # two halves can be evaluated and reported independently.
            return [
                self._build_unique_assertion(node, entity_urn, declared),
                *(
                    self._build_not_null_assertion(node, entity_urn, declared, column)
                    for column in declared.columns
                ),
            ]
        if ctype in _NATIVE_CONSTRAINT_TYPES:
            # No DataHub std operator maps to these. FKs carry ``to`` /
            # ``to_columns`` (not ``expression``) on custom properties.
            return [self._build_native_constraint_assertion(node, entity_urn, declared)]

        self._record_unsupported_constraint(
            node, declared.constraint, f"unknown type '{ctype}'"
        )
        return []

    # Per https://docs.getdbt.com/reference/resource-properties/constraints.
    # Definable and DDL-enforced are distinct: an adapter can define a
    # constraint in metadata without validating it at write time. Unknown
    # adapters fall back to ``dbt_contract`` rather than claiming enforcement.
    _CONSTRAINT_DEFINABLE: Dict[str, FrozenSet[str]] = {
        "postgres": _ALL_STANDARD_CONSTRAINTS,
        "snowflake": _KEY_AND_NOT_NULL_CONSTRAINTS,
        "redshift": _KEY_AND_NOT_NULL_CONSTRAINTS,
        "fabric": _KEY_AND_NOT_NULL_CONSTRAINTS,
        "bigquery": _KEY_AND_NOT_NULL_CONSTRAINTS - {DBTConstraintType.UNIQUE.value},
        "databricks": _ALL_STANDARD_CONSTRAINTS - {DBTConstraintType.UNIQUE.value},
        "spark": _ALL_STANDARD_CONSTRAINTS,
        "athena": frozenset(),
    }
    # Adapters that create the table first and add constraints with ALTER, so
    # a failing constraint leaves the failing data in the table.
    _CONSTRAINTS_ADDED_AFTER_WRITE = frozenset({"databricks"})
    # Adapters whose primary key makes its columns NOT NULL in the warehouse.
    _PK_ENFORCES_NOT_NULL = frozenset({"postgres", "snowflake", "databricks"})
    _CONSTRAINT_DDL_ENFORCED: Dict[str, FrozenSet[str]] = {
        "postgres": _ALL_STANDARD_CONSTRAINTS,
        "snowflake": _NOT_NULL_ONLY,
        "redshift": _NOT_NULL_ONLY,
        "fabric": _NOT_NULL_ONLY,
        "bigquery": _NOT_NULL_ONLY,
        "databricks": frozenset(
            {DBTConstraintType.NOT_NULL.value, DBTConstraintType.CHECK.value}
        ),
        "spark": frozenset(),
        "athena": frozenset(),
    }

    def _enforced_by_for_constraint(
        self, node: DBTNode, constraint_type: str
    ) -> ConstraintEnforcement:
        # dbt adds a custom constraint's expression to the DDL as written on
        # every adapter; whether the warehouse enforces it depends on the text.
        if constraint_type == DBTConstraintType.CUSTOM.value:
            return ConstraintEnforcement.DBT_CONTRACT
        # dbt applies constraint DDL only to tables and incrementals.
        if node.materialization not in _CONSTRAINT_MATERIALIZATIONS:
            return ConstraintEnforcement.DBT_CONTRACT
        adapter = (node.dbt_adapter or "").lower()
        definable = self._CONSTRAINT_DEFINABLE.get(adapter)
        if definable is None:
            return ConstraintEnforcement.DBT_CONTRACT
        if constraint_type not in definable:
            return ConstraintEnforcement.UNSUPPORTED
        if constraint_type in self._CONSTRAINT_DDL_ENFORCED[adapter]:
            return ConstraintEnforcement.DATABASE
        return ConstraintEnforcement.DBT_CONTRACT

    def _constraint_custom_properties(
        self,
        node: DBTNode,
        constraint: DBTConstraint,
        scope: ConstraintScope,
        enforced_by: ConstraintEnforcement,
    ) -> Dict[str, str]:
        custom_props = {
            "source": f"dbt_{scope.value}_constraint",
            _DBT_UNIQUE_ID_PROPERTY: node.dbt_name,
            "constraint_type": constraint.type,
            "enforced_by": enforced_by.value,
        }
        if constraint.name:
            custom_props["constraint_name"] = constraint.name
        if constraint.warn_unenforced is not None:
            custom_props["warn_unenforced"] = str(constraint.warn_unenforced).lower()
        if constraint.warn_unsupported is not None:
            custom_props["warn_unsupported"] = str(constraint.warn_unsupported).lower()
        return custom_props

    def _contract_field_urn(self, entity_urn: str, column: str) -> str:
        # Same casing rule as the dataset's schema fields.
        if self.config.convert_column_urns_to_lowercase:
            column = column.lower()
        return mce_builder.make_schema_field_urn(entity_urn, column)

    def _build_not_null_assertion(
        self,
        node: DBTNode,
        entity_urn: str,
        declared: _NormalizedConstraint,
        column_name: str,
    ) -> _ContractAssertion:
        constraint = declared.constraint
        assertion_urn = self._make_contract_assertion_urn(
            node,
            {"check": "not_null", "columns": [_column_key(column_name)]},
        )
        # The not-null half of a primary key is labelled with the primary
        # key's enforcement: on adapters that only define PKs (e.g. BigQuery),
        # declaring one does not make its columns NOT NULL. Where a primary
        # key does enforce NOT NULL, it gets the not_null enforcement.
        enforcement_type = constraint.type
        if (
            enforcement_type == DBTConstraintType.PRIMARY_KEY
            and (node.dbt_adapter or "").lower() in self._PK_ENFORCES_NOT_NULL
        ):
            enforcement_type = DBTConstraintType.NOT_NULL.value
        enforced_by = self._enforced_by_for_constraint(node, enforcement_type)
        assertion_info = make_contract_assertion_info(
            # A named primary key titles only its unique half, so its not-null
            # halves don't all show the same title.
            name=(
                None
                if constraint.type == DBTConstraintType.PRIMARY_KEY
                else constraint.name
            ),
            custom_properties=self._constraint_custom_properties(
                node, constraint, declared.scope, enforced_by
            ),
            custom_assertion=make_custom_assertion_info(
                entity_urn=entity_urn,
                scope=DatasetAssertionScopeClass.DATASET_COLUMN,
                operator=AssertionStdOperatorClass.NOT_NULL,
                aggregation=AssertionStdAggregationClass.IDENTITY,
                fields=[self._contract_field_urn(entity_urn, column_name)],
                native_type="dbt_constraint_not_null",
            ),
        )
        return _ContractAssertion(
            urn=assertion_urn,
            mcps=self._wrap_assertion_mcps(assertion_urn, assertion_info),
            enforced_by=enforced_by,
            titled=assertion_info.description is not None,
        )

    def _build_unique_assertion(
        self,
        node: DBTNode,
        entity_urn: str,
        declared: _NormalizedConstraint,
    ) -> _ContractAssertion:
        """Uniqueness over one or more columns.

        Uses ``UNIQUE_PROPOTION`` [sic, the typo is in the DataHub schema]
        with parameter ``1.0``, the same encoding ``dbt_tests.py`` uses for
        native ``unique`` tests.
        """
        constraint = declared.constraint
        assertion_urn = self._make_contract_assertion_urn(
            node,
            {"check": "unique", "columns": sorted(declared.column_keys)},
        )
        enforced_by = self._enforced_by_for_constraint(node, constraint.type)
        custom_props = self._constraint_custom_properties(
            node, constraint, declared.scope, enforced_by
        )
        sorted_columns = sorted(declared.columns)
        custom_props["columns"] = ",".join(sorted_columns)
        assertion_info = make_contract_assertion_info(
            name=constraint.name,
            custom_properties=custom_props,
            custom_assertion=make_custom_assertion_info(
                entity_urn=entity_urn,
                scope=(
                    DatasetAssertionScopeClass.DATASET_COLUMN
                    if len(sorted_columns) == 1
                    else DatasetAssertionScopeClass.DATASET_ROWS
                ),
                operator=AssertionStdOperatorClass.EQUAL_TO,
                aggregation=AssertionStdAggregationClass.UNIQUE_PROPOTION,
                fields=[
                    self._contract_field_urn(entity_urn, col) for col in sorted_columns
                ],
                native_type="dbt_constraint_unique",
                parameters=AssertionStdParametersClass(
                    value=AssertionStdParameterClass(
                        value="1.0",
                        type=AssertionStdParameterTypeClass.NUMBER,
                    )
                ),
            ),
        )
        return _ContractAssertion(
            urn=assertion_urn,
            mcps=self._wrap_assertion_mcps(assertion_urn, assertion_info),
            enforced_by=enforced_by,
            titled=assertion_info.description is not None,
        )

    def _build_native_constraint_assertion(
        self,
        node: DBTNode,
        entity_urn: str,
        declared: _NormalizedConstraint,
    ) -> _ContractAssertion:
        constraint = declared.constraint
        # A named constraint is identified by its name, so its URN survives
        # changes to its expression or to how dbt renders ``to``.
        identity: Dict[str, Any] = {
            "constraint": constraint.type,
            "columns": sorted(declared.column_keys),
        }
        if constraint.name:
            identity["name"] = constraint.name
        elif declared.to_name:
            identity["to"] = list(declared.to) if declared.to else declared.to_name
            identity["to_columns"] = [list(pair) for pair in declared.column_pairs]
        else:
            identity["expression"] = constraint.expression
        assertion_urn = self._make_contract_assertion_urn(node, identity)
        enforced_by = self._enforced_by_for_constraint(node, constraint.type)
        custom_props = self._constraint_custom_properties(
            node, constraint, declared.scope, enforced_by
        )
        # Declared order, so foreign key columns line up with ``to_columns``.
        columns = list(declared.columns)
        native_parameters: Dict[str, str] = {}
        if constraint.expression:
            native_parameters["expression"] = constraint.expression
        if constraint.name:
            native_parameters["constraint_name"] = constraint.name
        if columns:
            native_parameters["columns"] = ",".join(columns)
        if constraint.to:
            native_parameters["to"] = constraint.to
        if constraint.to_columns:
            native_parameters["to_columns"] = ",".join(constraint.to_columns)
        custom_props.update(native_parameters)

        assertion_info = make_contract_assertion_info(
            name=constraint.name,
            custom_properties=custom_props,
            custom_assertion=make_custom_assertion_info(
                entity_urn=entity_urn,
                scope=(
                    DatasetAssertionScopeClass.DATASET_COLUMN
                    if columns
                    else DatasetAssertionScopeClass.DATASET_ROWS
                ),
                operator=AssertionStdOperatorClass._NATIVE_,
                aggregation=AssertionStdAggregationClass._NATIVE_,
                fields=[self._contract_field_urn(entity_urn, col) for col in columns],
                native_type=f"dbt_constraint_{constraint.type}",
                logic=constraint.expression,
                native_parameters=native_parameters or None,
            ),
        )
        return _ContractAssertion(
            urn=assertion_urn,
            mcps=self._wrap_assertion_mcps(assertion_urn, assertion_info),
            enforced_by=enforced_by,
            titled=assertion_info.description is not None,
        )

    def _wrap_assertion_mcps(
        self,
        assertion_urn: str,
        assertion_info: AssertionInfoClass,
    ) -> List[MetadataChangeProposalWrapper]:
        return [
            MetadataChangeProposalWrapper(
                entityUrn=assertion_urn,
                aspect=self._make_data_platform_instance_aspect(),
            ),
            MetadataChangeProposalWrapper(
                entityUrn=assertion_urn,
                aspect=assertion_info,
            ),
        ]

    def _record_unsupported_constraint(
        self,
        node: DBTNode,
        constraint: DBTConstraint,
        reason: str,
    ) -> None:
        entry = f"{node.dbt_name} [{constraint.type}]: {reason}"
        self.report.contract_constraints_skipped_unsupported.append(entry)
        self.report.info(
            title="Unsupported dbt contract constraint",
            message=(
                "A constraint type could not be emitted as a DataHub assertion "
                "and was skipped. The rest of the contract was emitted normally."
            ),
            context=entry,
            log=False,
        )

    @staticmethod
    def _index_contract_tests_by_upstream(
        test_nodes: List[DBTNode],
        tagged_tests: Set[str],
    ) -> Dict[str, List[DBTNode]]:
        """Index attachable tests by upstream ``dbt_name``.

        Includes tests tagged with ``contract_test_tag`` and tests whose type
        can match a declared constraint. Other tests are ignored here.
        """
        tests_by_upstream: Dict[str, List[DBTNode]] = {}
        for test_node in test_nodes:
            qname = (
                test_node.test_info.qualified_test_name if test_node.test_info else None
            )
            if (
                test_node.dbt_name not in tagged_tests
                and qname not in _AUTO_LINKABLE_TEST_NAMES
            ):
                continue
            for upstream in test_node.upstream_nodes:
                tests_by_upstream.setdefault(upstream, []).append(test_node)
        return tests_by_upstream

    def _declared_constraints(
        self, model_node: DBTNode, resolver: _RelationResolver
    ) -> List[_NormalizedConstraint]:
        """Column- and model-level constraints, normalized once for URNs,
        dedupe and test matching."""
        declared: List[_NormalizedConstraint] = []
        for column in self._contract_columns(model_node):
            for constraint in column.constraints:
                declared.append(
                    _normalize_constraint(
                        constraint, ConstraintScope.COLUMN, [column.name], resolver
                    )
                )
        for constraint in model_node.model_constraints:
            declared.append(
                _normalize_constraint(
                    constraint,
                    ConstraintScope.MODEL,
                    constraint.columns or [],
                    resolver,
                )
            )
        return declared

    def _should_attach_test_to_contract(
        self,
        test_node: DBTNode,
        model_node: DBTNode,
        declared: Sequence[_NormalizedConstraint],
        resolver: _RelationResolver,
        num_upstreams: int,
        tagged: bool,
    ) -> bool:
        # A multi-model test (e.g. relationships) belongs to the model it is
        # declared on, not to every model it reads; its column is that model's.
        attached_node = (
            test_node.test_info.attached_node if test_node.test_info else None
        )
        if attached_node is not None and attached_node != model_node.dbt_name:
            return False
        if tagged:
            # When the declaring model is unknown (dbt Cloud, singular tests),
            # only a test that reads this model alone is attached.
            return attached_node is not None or num_upstreams == 1
        return self._test_matches_model_constraint(test_node, declared, resolver)

    def _test_matches_model_constraint(
        self,
        test_node: DBTNode,
        declared: Sequence[_NormalizedConstraint],
        resolver: _RelationResolver,
    ) -> bool:
        test_info = test_node.test_info
        # A filtered test (``where:``, or dbt_expectations' ``row_condition``)
        # checks only some rows, so it does not prove an unfiltered constraint.
        if (
            not test_info
            or test_info.where
            or (test_info.kw_args or {}).get("row_condition")
        ):
            return False
        qname = test_info.qualified_test_name
        if qname == _RELATIONSHIPS_TEST_NAME:
            return any(
                constraint.type == DBTConstraintType.FOREIGN_KEY
                and _foreign_key_matches_test(test_node, constraint, resolver)
                for constraint in declared
            )
        test_columns = _test_column_set(test_info)
        if not test_columns:
            return False
        if qname in _NOT_NULL_TEST_NAMES:
            return any(
                constraint.type in _NOT_NULL_IMPLYING_CONSTRAINTS
                and test_columns <= constraint.column_keys
                for constraint in declared
            )
        if qname in _UNIQUE_TEST_NAMES:
            return any(
                constraint.type in _UNIQUE_IMPLYING_CONSTRAINTS
                and constraint.column_keys == test_columns
                for constraint in declared
            )
        return False

    def _emit_contract_run_events(
        self,
        node: DBTNode,
        entity_urn: str,
        schema_assertion_urn: str,
        constraint_assertions: Sequence[_ContractAssertion],
    ) -> Iterable[MetadataChangeProposalWrapper]:
        external_url = self.get_external_url(node)
        # A table build re-creates the table with the constraint DDL, so its
        # success proves DATABASE-enforced constraints. An incremental build
        # gets that DDL only when the table is (re)created, so it may not.
        # Where constraints are added after the data is written, a failed
        # build leaves the failing data behind, so a pass would go stale.
        ddl_constraint_urns = (
            [
                assertion.urn
                for assertion in constraint_assertions
                if assertion.enforced_by == ConstraintEnforcement.DATABASE
            ]
            if node.materialization == "table"
            and (node.dbt_adapter or "").lower()
            not in self._CONSTRAINTS_ADDED_AFTER_WRITE
            else []
        )
        for perf in node.model_performances:
            if not perf.built_relation:
                continue
            classification = classify_contract_model_run(perf.status, perf.message)
            if classification is None:
                continue
            timestamp = perf.end_time or perf.start_time
            if classification == ContractRunClassification.SUCCESS:
                for assertion_urn in [schema_assertion_urn, *ddl_constraint_urns]:
                    yield make_assertion_result_from_model(
                        assertion_urn=assertion_urn,
                        assertee_urn=entity_urn,
                        run_id=perf.run_id,
                        timestamp=timestamp,
                        result_type=AssertionResultTypeClass.SUCCESS,
                        native_results={"status": perf.status},
                        external_url=external_url,
                    )
            else:
                native_results = {"status": perf.status}
                if perf.message:
                    native_results["message"] = perf.message
                yield make_assertion_result_from_model(
                    assertion_urn=schema_assertion_urn,
                    assertee_urn=entity_urn,
                    run_id=perf.run_id,
                    timestamp=timestamp,
                    result_type=AssertionResultTypeClass.FAILURE,
                    native_results=native_results,
                    external_url=external_url,
                )

    def _find_existing_contracts(
        self, entity_urns: Sequence[str]
    ) -> Optional[Dict[str, List[_ExistingContract]]]:
        """Existing contracts per dataset; None if the lookup failed.

        Contracts are found through the dataset's incoming ``ContractFor``
        relationships, as the UI does, since a contract created there has a
        random URN. A failed lookup is reported as a failure, which also makes
        stale entity removal keep the previous state, so no contract is
        soft-deleted because this run could not read it.
        """
        graph = self.ctx.graph
        assert graph is not None
        try:
            contract_urns = {
                entity_urn: [
                    related.urn
                    for related in graph.get_related_entities(
                        entity_urn=entity_urn,
                        relationship_types=[_CONTRACT_FOR_RELATIONSHIP],
                        direction=RelationshipDirection.INCOMING,
                    )
                ]
                for entity_urn in entity_urns
            }
            aspects_by_urn: Dict[str, Dict[str, Tuple[Any, Any]]] = {}
            for chunk in more_itertools.chunked(
                sorted({urn for urns in contract_urns.values() for urn in urns}),
                _CONTRACT_PREFETCH_CHUNK_SIZE,
            ):
                aspects_by_urn.update(
                    graph.get_entities(
                        entity_name=_DATA_CONTRACT_ENTITY_TYPE,
                        urns=list(chunk),
                        aspects=[
                            DataContractPropertiesClass.ASPECT_NAME,
                            StatusClass.ASPECT_NAME,
                        ],
                    )
                )
        except Exception as e:
            self.report.failure(
                title="Failed to read existing Data Contracts",
                message="Could not read existing Data Contracts, so dbt Data "
                "Contracts were not updated in this run. Contract assertions are "
                "still emitted, and no contract is removed.",
                exc=e,
            )
            return None
        result: Dict[str, List[_ExistingContract]] = {}
        for entity_urn, urns in contract_urns.items():
            result[entity_urn] = []
            for urn in urns:
                aspects = aspects_by_urn.get(urn, {})
                properties = _get_prefetched_aspect(
                    aspects, DataContractPropertiesClass
                )
                # A contract without properties (e.g. hard-deleted while the
                # relationship index still links it) is ignored.
                if properties is not None:
                    result[entity_urn].append(
                        _ExistingContract(
                            urn=urn,
                            properties=properties,
                            status=_get_prefetched_aspect(aspects, StatusClass),
                        )
                    )
        return result

    @staticmethod
    def _is_dbt_contract(
        pending: _PendingContract, existing: _ExistingContract
    ) -> bool:
        """Whether a live contract is dbt's: it is at dbt's dataset-derived URN
        and still references the schema assertion.

        Content alone is not enough (a UI contract can list dbt's assertion),
        nor is the URN (YAML-authored contracts share it)."""
        if existing.urn != pending.contract_urn:
            return False
        assertion_urns = {
            *(entry.assertion for entry in existing.properties.schema or []),
            *(entry.assertion for entry in existing.properties.dataQuality or []),
        }
        return pending.schema_assertion_urn in assertion_urns

    @staticmethod
    def _create_data_contract_for_node(
        pending: _PendingContract, contract_urn: str
    ) -> List[MetadataChangeProposalWrapper]:
        properties = DataContractPropertiesClass(
            entity=pending.entity_urn,
            dataQuality=[
                DataQualityContractClass(assertion=urn)
                for urn in pending.data_quality_assertion_urns
            ],
        )
        return [
            MetadataChangeProposalWrapper(entityUrn=contract_urn, aspect=properties),
            MetadataChangeProposalWrapper(
                entityUrn=contract_urn,
                aspect=DataContractStatusClass(state=DataContractStateClass.ACTIVE),
            ),
        ]

    def _skip_existing_contracts(
        self, pending: _PendingContract, existing: Sequence[_ExistingContract]
    ) -> Iterable[MetadataWorkUnit]:
        self.report.num_contracts_skipped_existing += 1
        self.report.contracts_skipped_existing.append(pending.entity_urn)
        for contract in existing:
            # Re-emit the contract's own status as a non-primary workunit, so
            # stale entity removal neither tracks nor soft-deletes a contract
            # this source wrote earlier but no longer owns. A contract this
            # source wrote always has a status (auto status aspect), so one
            # without is left alone rather than given a new aspect.
            if contract.status is not None:
                yield MetadataChangeProposalWrapper(
                    entityUrn=contract.urn,
                    aspect=contract.status,
                ).as_workunit(is_primary_source=False)

    def _create_contract_assertions_for_node(
        self,
        node: DBTNode,
        contract_tests: List[DBTNode],
        test_upstreams: Dict[str, Dict[str, str]],
        tagged_tests: Set[str],
        resolver: _RelationResolver,
        emit_definitions: bool = True,
    ) -> Tuple[List[MetadataChangeProposalWrapper], _PendingContract]:
        """Contract assertions and run events for one model.

        As for dbt tests, definitions follow the model's emission setting and
        run events follow ``test_results``, so a ``test_results: Only`` recipe
        still reports runs against the same assertion URNs."""
        entity_urn = node.get_urn(
            target_platform=DBT_PLATFORM,
            env=self.config.env,
            data_platform_instance=self._dbt_platform_instance,
        )
        mcps: List[MetadataChangeProposalWrapper] = []

        # The test URN must match the one create_test_entity_mcps emits, which
        # depends on the *filtered* upstream set, not the raw manifest list.
        test_urns: List[str] = []
        if contract_tests:
            declared = self._declared_constraints(node, resolver)
            for test_node in contract_tests:
                filtered_upstreams = test_upstreams[test_node.dbt_name]
                if node.dbt_name not in filtered_upstreams:
                    continue
                if not self._should_attach_test_to_contract(
                    test_node,
                    node,
                    declared,
                    resolver,
                    len(filtered_upstreams),
                    test_node.dbt_name in tagged_tests,
                ):
                    continue
                test_urns.append(
                    self._make_test_assertion_urn(
                        test_node, node.dbt_name, len(filtered_upstreams)
                    )
                )

        schema_assertion = self._create_schema_assertion_for_contract(
            node=node, entity_urn=entity_urn
        )
        if emit_definitions:
            mcps.extend(schema_assertion.mcps)
        assertion_urns = [schema_assertion.urn]

        constraint_assertions: List[_ContractAssertion] = []
        if self.config.ingest_column_constraints_as_assertions:
            for assertion in self._create_constraint_assertions(
                node=node, entity_urn=entity_urn, resolver=resolver
            ):
                constraint_assertions.append(assertion)
                assertion_urns.append(assertion.urn)
                if emit_definitions:
                    mcps.extend(assertion.mcps)

        if self.config.entities_enabled.can_emit_test_results:
            mcps.extend(
                self._emit_contract_run_events(
                    node=node,
                    entity_urn=entity_urn,
                    schema_assertion_urn=schema_assertion.urn,
                    constraint_assertions=constraint_assertions,
                )
            )

        return mcps, _PendingContract(
            entity_urn=entity_urn,
            contract_urn=_make_data_contract_urn(entity_urn),
            schema_assertion_urn=schema_assertion.urn,
            data_quality_assertion_urns=assertion_urns + test_urns,
        )

    def create_contract_mcps(
        self,
        non_test_nodes: List[DBTNode],
        test_nodes: List[DBTNode],
        all_nodes_map: Dict[str, DBTNode],
    ) -> Iterable[Union[MetadataWorkUnit, MetadataChangeProposalWrapper]]:
        """Emit Data Contract entities for models with ``contract.enforced``.

        ``all_nodes_map`` must be the same pre-filter map passed to
        ``create_test_entity_mcps``, so the test assertion URNs referenced here
        match the URNs that path emits.

        All contracted CUSTOM assertions go in the contract's dataQuality
        section; the schema slot expects native DATA_SCHEMA assertions.

        dbt writes a dataset's contract only when it is dbt's (see
        ``_is_dbt_contract``) or ``replace_existing_contracts_with_dbt`` is set;
        otherwise the existing contract is left untouched.
        """
        if not self.config.ingest_contracts:
            return

        contract_tag = self.config.tag_prefix + self.config.contract_test_tag
        tagged_tests = {t.dbt_name for t in test_nodes if contract_tag in t.tags}
        contract_tests_by_upstream = (
            self._index_contract_tests_by_upstream(test_nodes, tagged_tests)
            if self.config.entities_enabled.can_emit_test_definitions
            else {}
        )
        resolver = _RelationResolver(
            all_nodes_map.values(),
            root_package=self._current_project.project_name
            if self._current_project
            else None,
        )
        # One test can be read by several contracted models; the test URN
        # depends on its filtered upstreams, so compute them once per test.
        test_upstreams: Dict[str, Dict[str, str]] = {}

        pending_contracts: List[_PendingContract] = []
        for node in non_test_nodes:
            if not node.contract or not node.contract.enforced:
                continue
            emit_definitions = self.config.entities_enabled.can_emit_node_type(
                node.node_type
            )
            if not emit_definitions and not (
                self.config.entities_enabled.can_emit_test_results
            ):
                continue
            contract_tests = (
                contract_tests_by_upstream.get(node.dbt_name, [])
                if emit_definitions
                else []
            )
            try:
                for test_node in contract_tests:
                    if test_node.dbt_name not in test_upstreams:
                        test_upstreams[test_node.dbt_name] = get_upstreams_for_test(
                            test_node=test_node,
                            all_nodes_map=all_nodes_map,
                            platform_instance=self._dbt_platform_instance,
                            environment=self.config.env,
                        )
                mcps, pending = self._create_contract_assertions_for_node(
                    node=node,
                    contract_tests=contract_tests,
                    test_upstreams=test_upstreams,
                    tagged_tests=tagged_tests,
                    resolver=resolver,
                    emit_definitions=emit_definitions,
                )
            except Exception as e:
                # The checkpoint has no node-to-URN map, and constraint assertion
                # URNs depend on details that may have failed to build. Adding
                # an ownership map is a separate checkpoint change.
                self._record_node_failure(
                    node,
                    e,
                    title="Failed to emit dbt contract assertions",
                    message="Failed to emit the Data Contract assertions for this "
                    "model; its contract may be missing or incomplete.",
                    kind="emission",
                    level="failure",
                )
                continue
            yield from mcps
            if emit_definitions:
                pending_contracts.append(pending)

        if not pending_contracts:
            return

        existing_contracts: Dict[str, List[_ExistingContract]] = {}
        if self.ctx.graph is not None:
            found = self._find_existing_contracts(
                [pending.entity_urn for pending in pending_contracts]
            )
            if found is None:
                return
            existing_contracts = found
        elif not self.config.replace_existing_contracts_with_dbt:
            self.report.warning(
                title="dbt Data Contracts not written",
                message="No DataHub graph is available (e.g. file sink), so "
                "existing Data Contracts cannot be checked and no Data Contract "
                "was written; contract assertions are still emitted. Configure "
                "datahub_api, or set replace_existing_contracts_with_dbt, to "
                "write Data Contracts.",
            )
            return

        for pending in pending_contracts:
            # Soft-deleted contracts do not count. With no live contract, dbt's
            # is written at the dataset-derived URN, reviving it if it was
            # soft-deleted there.
            live = [
                c
                for c in existing_contracts.get(pending.entity_urn, [])
                if not (c.status and c.status.removed)
            ]
            if not live:
                yield from self._create_data_contract_for_node(
                    pending, pending.contract_urn
                )
                self.report.num_contracts_emitted += 1
            elif len(live) > 1:
                self.report.warning(
                    title="Multiple Data Contracts on a dataset",
                    message="The dataset has more than one Data Contract, so "
                    "dbt left them untouched. Remove the extra contracts.",
                    context=pending.entity_urn,
                )
                yield from self._skip_existing_contracts(pending, live)
            elif self.config.replace_existing_contracts_with_dbt or (
                self._is_dbt_contract(pending, live[0])
            ):
                # Written to the existing URN so the dataset keeps one contract.
                yield from self._create_data_contract_for_node(pending, live[0].urn)
                self.report.num_contracts_emitted += 1
            else:
                yield from self._skip_existing_contracts(pending, live)

    def get_report(self):
        return self.report
