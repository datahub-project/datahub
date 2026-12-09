import logging
import threading
from contextlib import ExitStack
from dataclasses import dataclass
from typing import Callable, Dict, Generator, Iterable, List, Optional, Set, Tuple

from pydantic import BaseModel, ConfigDict
from typing_extensions import LiteralString

from datahub.emitter.mce_builder import make_schema_field_urn
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.mcp_builder import ContainerKey
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.graph.client import DataHubGraph
from datahub.ingestion.source.microstrategy.client import (
    MicroStrategyAPIError,
    MicroStrategyClient,
)
from datahub.ingestion.source.microstrategy.config import MicroStrategyConfig
from datahub.ingestion.source.microstrategy.constants import (
    MICROSTRATEGY_PLATFORM,
    MSTR_LOGICAL_VIEW_TABLE_TYPE,
    MSTR_METRIC_MODEL_CONSECUTIVE_FAILURE_LIMIT,
    MSTR_PROGRESS_LOG_INTERVAL_METRICS,
    MSTR_REASON_NO_GRAPH,
    MSTR_REASON_PRESENCE_CHECK_FAILED,
    MSTR_SEMANTIC_MODEL_BROWSE_FOLDER,
    MetricPresence,
)
from datahub.ingestion.source.microstrategy.lineage import (
    AttributeRelationship,
    MicroStrategyLineageExtractor,
    SqlViewLineage,
    TableContextResolver,
    WarehouseLineageContext,
    coerce_dicts,
    consolidation_attribute_ids,
    metric_attribute_ids_from_model,
    metric_consolidation_ids_from_model,
    metric_fact_ids_from_model,
    metric_metric_ids_from_model,
    model_expression_field_names,
    object_id,
    parse_attribute_relationships,
    physical_table_name,
)
from datahub.ingestion.source.microstrategy.models import (
    MicroStrategyObject,
    normalize_object_id,
)
from datahub.ingestion.source.microstrategy.parallel import ordered_parallel_map
from datahub.ingestion.source.microstrategy.report import MicroStrategyReport
from datahub.metadata.schema_classes import (
    BrowsePathEntryClass,
    BrowsePathsV2Class,
    ContainerClass,
    DialectClass,
    ERModelRelationshipCardinalityClass,
    FineGrainedLineageClass,
    FineGrainedLineageDownstreamTypeClass,
    FineGrainedLineageUpstreamTypeClass,
    MetricRelationshipsClass,
    SemanticFieldTypeClass,
    StatusClass,
)
from datahub.metadata.urns import DataPlatformInstanceUrn, MetricUrn, SemanticModelUrn
from datahub.sdk.dataset import UpstreamInputType
from datahub.sdk.metric import DialectExpressionInput, Metric
from datahub.sdk.semantic_model import (
    SemanticFieldInput,
    SemanticModel,
    SemanticModelDataset,
    SemanticModelRelationshipInput,
)
from datahub.utilities.urns.urn import guess_entity_type

# MicroStrategy's attribute-relationship API states cardinality parent-to-child
# (e.g. "one_to_many" == one parent value maps to many child values). The
# SemanticModelRelationshipInput this module emits runs the other direction
# (from=child table, to=parent table, matching a fact/child table joining up
# to a dimension/parent table), so the cardinality is inverted at the call site.
_PARENT_TO_CHILD_CARDINALITY: Dict[str, str] = {
    "one_to_one": ERModelRelationshipCardinalityClass.ONE_ONE,
    "one_to_many": ERModelRelationshipCardinalityClass.ONE_N,
    "many_to_one": ERModelRelationshipCardinalityClass.N_ONE,
    "many_to_many": ERModelRelationshipCardinalityClass.N_N,
}
_INVERT_CARDINALITY: Dict[str, str] = {
    ERModelRelationshipCardinalityClass.ONE_ONE: ERModelRelationshipCardinalityClass.ONE_ONE,
    ERModelRelationshipCardinalityClass.ONE_N: ERModelRelationshipCardinalityClass.N_ONE,
    ERModelRelationshipCardinalityClass.N_ONE: ERModelRelationshipCardinalityClass.ONE_N,
    ERModelRelationshipCardinalityClass.N_N: ERModelRelationshipCardinalityClass.N_N,
}

_SEMANTIC_MODEL_ID = "schema"

_METRIC_MODEL_FAILURE_MESSAGES: Dict[MetricPresence, str] = {
    MetricPresence.PRESENT: (
        "Kept this metric's previously ingested definition; its model could "
        "not be fetched."
    ),
    MetricPresence.ABSENT: (
        "Emitting this metric without an expression or upstream lineage; its "
        "model could not be fetched."
    ),
    MetricPresence.UNKNOWN: (
        "Skipped this metric so an existing definition is not overwritten; its "
        "model could not be fetched and DataHub could not be queried."
    ),
}

logger = logging.getLogger(__name__)


class _MetricModelRead(BaseModel):
    model_config = ConfigDict(frozen=True)

    model: Dict[str, object]
    live: bool


class _MetricFailureStreak(BaseModel):
    # Shared by every wave, so failures in a row trip the breaker across waves.
    consecutive: int = 0


class _AttributeRelationshipPair(BaseModel):
    model_config = ConfigDict(frozen=True)

    parent_attribute_id: str
    child_attribute_id: str


@dataclass(frozen=True)
class _BuiltMetric:
    metric: Metric
    # Counted once the metric is emitted, so a failure in between leaves the
    # report matching what was written.
    unresolved_upstream_fields: int


@dataclass
class _TableInfo:
    alias: str
    logical_table_id: Optional[str]
    warehouse_urns: List[str]
    fields: Dict[str, SemanticFieldInput]  # normalized object id -> field
    # Field path -> upstream warehouse schemaField urns.
    field_upstreams: Dict[str, List[str]]


def _optional_str(value: object) -> Optional[str]:
    if isinstance(value, str) and value:
        return value
    return None


def _dedupe_field_path(name: str, seen: Set[str]) -> str:
    cleaned = name.strip() or "unknown"
    if cleaned not in seen:
        seen.add(cleaned)
        return cleaned
    suffix = 2
    while f"{cleaned}_{suffix}" in seen:
        suffix += 1
    deduped = f"{cleaned}_{suffix}"
    seen.add(deduped)
    return deduped


class MicroStrategySemanticModelMapper:
    """Emits one SemanticModel per MicroStrategy project: Attributes and Facts
    are project-wide schema objects reusable across many reports/cubes, so the
    project (not any one report) is the natural unit of a semantic model --
    unlike this connector's other, per-report DatasetObject/mapper.py path."""

    def __init__(
        self,
        *,
        config: MicroStrategyConfig,
        report: MicroStrategyReport,
        client: MicroStrategyClient,
        lineage: MicroStrategyLineageExtractor,
        cached_metric_model: Optional[
            Callable[[str, str], Optional[Dict[str, object]]]
        ] = None,
        graph: Optional[DataHubGraph] = None,
        search_metrics: Optional[Callable[[str], List[MicroStrategyObject]]] = None,
    ) -> None:
        self.config = config
        self.report = report
        self.client = client
        self.lineage = lineage
        # A model that failed earlier is retried here, so the failure is
        # reported against the metric.
        self.cached_metric_model = cached_metric_model
        self.graph = graph
        # Shares the source's per-project metric search when it has one.
        self.search_metrics = search_metrics or client.search_metrics
        # Normalized metric id -> urn of each metric this pass emitted or
        # confirmed present in DataHub (metrics out of scope are not here), and
        # whether the pass read the whole metric scope.
        self.metric_urns: Dict[str, str] = {}
        self.metrics_complete = False
        # A metric whose model failed and whose presence in DataHub is unknown
        # may still be linked; rewriting links without it would drop that link.
        self._metric_presence_unknown = False

    def emit(
        self,
        *,
        project_id: str,
        project_name: str,
        model_tables: List[Dict[str, object]],
        table_context_resolver: TableContextResolver,
        project_container_key: ContainerKey,
        referenced_object_ids: Optional[Set[str]] = None,
    ) -> Iterable[MetadataWorkUnit]:
        model_urn = str(
            SemanticModelUrn(
                platform=MICROSTRATEGY_PLATFORM,
                path=project_id,
                id=_SEMANTIC_MODEL_ID,
            )
        )

        tables, fact_table_aliases, attribute_table_aliases = self._build_table_index(
            model_tables, table_context_resolver
        )
        if not tables:
            self.report.warning(
                title="MicroStrategy Semantic Model Has No Usable Tables",
                message=(
                    "Skipping semantic-model emission for this project; no "
                    "logical table exposed a usable attribute or fact."
                ),
                context=f"project_id={project_id}",
            )
            # No metric is emitted, so stale removal drops earlier ones and
            # links to them must be cleared.
            self.metrics_complete = True
            return

        datasets, alias_to_dataset = self._logical_datasets(
            project_id, model_urn, tables, project_container_key
        )
        relationships = self._relationships(project_id, tables, attribute_table_aliases)

        model = SemanticModel(
            platform=MICROSTRATEGY_PLATFORM,
            path=project_id,
            id=_SEMANTIC_MODEL_ID,
            platform_instance=self.config.platform_instance,
            name=project_name,
            datasets=datasets,
            relationships=relationships or None,
            extra_aspects=self._browse_path_aspects(project_container_key),
        )

        yield from model.as_workunits()
        for dataset in datasets:
            yield from dataset.as_workunits()
        yield from self._metrics(
            project_id=project_id,
            model_urn=model_urn,
            fact_table_aliases=fact_table_aliases,
            attribute_table_aliases=attribute_table_aliases,
            alias_to_dataset=alias_to_dataset,
            object_field_urns=self._object_field_urns(tables, alias_to_dataset),
            referenced_object_ids=referenced_object_ids,
        )

        self.report.report_semantic_model_emitted()
        self.report.report_semantic_model_datasets_emitted(len(datasets))
        self.report.report_semantic_model_relationships_emitted(len(relationships))

    def _container_aspects(
        self, project_container_key: ContainerKey
    ) -> List[ContainerClass]:
        return [ContainerClass(container=project_container_key.as_urn())]

    def _browse_path_aspects(
        self, project_container_key: ContainerKey
    ) -> List[BrowsePathsV2Class]:
        # The semanticModel entity does not accept a container aspect (it is
        # absent from the entity registry, so GMS rejects the whole write
        # batch carrying the model with a 422), which also means the server
        # cannot derive the model's browse path from a parent container the
        # way it does for the logical datasets. Emit browsePathsV2 directly
        # instead, in the shape the SDK builds for a ContainerKey parent: the
        # platform instance first (when configured), then the container
        # chain, each entry keyed by its urn.
        path_reversed = [project_container_key.as_urn()]
        parent_key = project_container_key.parent_key()
        while parent_key is not None:
            path_reversed.append(parent_key.as_urn())
            parent_key = parent_key.parent_key()
        if project_container_key.instance is not None:
            path_reversed.append(
                DataPlatformInstanceUrn(
                    project_container_key.platform, project_container_key.instance
                ).urn()
            )
        return [
            BrowsePathsV2Class(
                path=[
                    BrowsePathEntryClass(id=entry, urn=entry)
                    for entry in reversed(path_reversed)
                ]
            )
        ]

    def _logical_dataset_browse_path(
        self, project_container_key: ContainerKey
    ) -> BrowsePathsV2Class:
        # Browsed in a folder of their own rather than straight in the project,
        # where they would sit among the report folders. A plain id, not the
        # semanticModel urn: the UI cannot name that entity in a breadcrumb.
        (model_path,) = self._browse_path_aspects(project_container_key)
        return BrowsePathsV2Class(
            path=[
                *model_path.path,
                BrowsePathEntryClass(id=MSTR_SEMANTIC_MODEL_BROWSE_FOLDER),
            ]
        )

    # ------------------------------------------------------------------
    # Tables -> logical datasets
    # ------------------------------------------------------------------

    def _build_table_index(
        self,
        model_tables: List[Dict[str, object]],
        table_context_resolver: TableContextResolver,
    ) -> Tuple[List[_TableInfo], Dict[str, Set[str]], Dict[str, Set[str]]]:
        tables: List[_TableInfo] = []
        fact_table_aliases: Dict[str, Set[str]] = {}
        attribute_table_aliases: Dict[str, Set[str]] = {}

        for table in model_tables:
            physical_table = table.get("physicalTable")
            if not isinstance(physical_table, dict):
                continue
            table_context = table_context_resolver(table)
            warehouse_name = (
                physical_table_name(physical_table, table_context)
                if table_context is not None
                else None
            )
            physical_alias = warehouse_name or self._table_alias(physical_table)
            if not physical_alias:
                continue
            # The logical table (this `table` entry's own "information" block,
            # distinct from physicalTable's) is what the attribute-hierarchy
            # API's relationshipTable refers to, and it is what distinguishes
            # two logical tables role-playing the same physical table (e.g.
            # "Order Date"/"Ship Date" both mapping to one shared date-lookup
            # table) -- the physical name alone can't tell them apart.
            logical_information = table.get("information")
            logical_table_id = (
                object_id(logical_information)
                if isinstance(logical_information, dict)
                else None
            )
            alias = self._dataset_alias(logical_information, physical_alias)

            fields: Dict[str, SemanticFieldInput] = {}
            field_columns: Dict[str, List[str]] = {}
            seen_field_paths: Set[str] = set()
            for fact in coerce_dicts(table.get("facts")):
                fact_id = object_id(fact.get("information"))
                field = self._fact_field(fact)
                if fact_id is None or field is None:
                    continue
                normalized = normalize_object_id(fact_id)
                field.field_path = _dedupe_field_path(
                    field.field_path, seen_field_paths
                )
                fields[normalized] = field
                field_columns[field.field_path] = model_expression_field_names(fact)
                fact_table_aliases.setdefault(normalized, set()).add(alias)
            for attribute in coerce_dicts(table.get("attributes")):
                attribute_id = object_id(attribute.get("information"))
                field = self._attribute_field(attribute)
                if attribute_id is None or field is None:
                    continue
                normalized = normalize_object_id(attribute_id)
                field.field_path = _dedupe_field_path(
                    field.field_path, seen_field_paths
                )
                fields[normalized] = field
                field_columns[field.field_path] = sorted(
                    {
                        column
                        for form in coerce_dicts(attribute.get("forms"))
                        for column in model_expression_field_names(form)
                    }
                )
                attribute_table_aliases.setdefault(normalized, set()).add(alias)

            if not fields:
                continue
            lineage = self._warehouse_lineage(
                physical_table, table_context, warehouse_name, alias, field_columns
            )
            tables.append(
                _TableInfo(
                    alias=alias,
                    logical_table_id=(
                        normalize_object_id(logical_table_id)
                        if logical_table_id
                        else None
                    ),
                    warehouse_urns=lineage.upstream_urns,
                    fields=fields,
                    field_upstreams=lineage.field_upstreams,
                )
            )

        return tables, fact_table_aliases, attribute_table_aliases

    @staticmethod
    def _table_alias(physical_table: Dict[str, object]) -> Optional[str]:
        # Used when no warehouse name resolved: MicroStrategy's own logical
        # table identity still gives the table a stable, reasonably-unique alias.
        raw = physical_table.get("tableName")
        if not isinstance(raw, str) or not raw:
            information = physical_table.get("information")
            if isinstance(information, dict):
                raw = information.get("name")
        if not isinstance(raw, str) or not raw:
            return None
        namespace = physical_table.get("namespace")
        return f"{namespace}.{raw}" if isinstance(namespace, str) and namespace else raw

    def _warehouse_lineage(
        self,
        physical_table: Dict[str, object],
        table_context: Optional[WarehouseLineageContext],
        warehouse_name: Optional[str],
        alias: str,
        field_columns: Dict[str, List[str]],
    ) -> SqlViewLineage:
        if table_context is None:
            return SqlViewLineage()
        if warehouse_name:
            upstream_urn = self.lineage.warehouse_dataset_urn(
                table_context, warehouse_name
            )
            field_upstreams: Dict[str, List[str]] = {}
            for field_path, columns in field_columns.items():
                urns = self.lineage.warehouse_field_urns(
                    columns, upstream_urn, table_context, self.graph
                )
                if urns is None:
                    # Writing table-only lineage here would replace the field
                    # lineage DataHub already holds, so this run leaves it.
                    return SqlViewLineage()
                if urns:
                    field_upstreams[field_path] = urns
            return SqlViewLineage(
                upstream_urns=[upstream_urn], field_upstreams=field_upstreams
            )
        # The fallback alias is only a logical identity; a warehouse URN built
        # from it would be a guess that never joins.
        if physical_table.get("type") != MSTR_LOGICAL_VIEW_TABLE_TYPE:
            self.report.report_semantic_model_table_without_warehouse_name()
            return SqlViewLineage()
        sql = physical_table.get("sqlStatement")
        if not isinstance(sql, str) or not sql.strip():
            self.report.report_semantic_model_table_without_warehouse_name()
            return SqlViewLineage()
        # Fact and attribute expressions name the view's output columns, so the
        # parse traces those columns and each field takes the union of its own.
        view_columns = sorted(
            {column for columns in field_columns.values() for column in columns}
        )
        view_lineage = self.lineage.warehouse_lineage_from_sql(
            sql,
            table_context,
            view_columns,
            self.graph,
            label=f"logical view {alias}",
            logical_view=True,
        )
        if view_lineage.lookup_failed:
            # As for a physical table: leave the field lineage DataHub holds.
            return SqlViewLineage()
        view_field_upstreams: Dict[str, List[str]] = {}
        for field_path, columns in field_columns.items():
            column_urns = {
                urn
                for column in columns
                for urn in view_lineage.field_upstreams.get(column, [])
            }
            if column_urns:
                view_field_upstreams[field_path] = sorted(column_urns)
        return SqlViewLineage(
            upstream_urns=view_lineage.upstream_urns,
            field_upstreams=view_field_upstreams,
        )

    @staticmethod
    def _dataset_alias(
        logical_information: object,
        physical_alias: str,
    ) -> str:
        # Prefer the logical table's own name as this dataset's identity: in
        # the common (non-role-playing) case it matches the physical table
        # name anyway, and when a physical table is role-played by more than
        # one logical table, the logical names are what differ (e.g. "Order
        # Date" vs "Ship Date" both backed by one date-lookup table) -- using
        # the physical name here would collapse those into one dataset.
        if isinstance(logical_information, dict):
            name = logical_information.get("name")
            if isinstance(name, str) and name:
                return name
        return physical_alias

    @staticmethod
    def _fact_field(fact: Dict[str, object]) -> Optional[SemanticFieldInput]:
        information = fact.get("information")
        if not isinstance(information, dict):
            return None
        name = information.get("name")
        if not isinstance(name, str) or not name:
            return None
        # A fact's own data type isn't part of /api/model/tables' response;
        # it is a raw, pre-aggregation numeric value by definition (the
        # aggregated business measure is the Metric layered on top).
        return SemanticFieldInput(
            field_path=name,
            type="number",
            semantic_type=SemanticFieldTypeClass.MEASURE,
            description=_optional_str(information.get("description")),
        )

    @classmethod
    def _attribute_field(
        cls, attribute: Dict[str, object]
    ) -> Optional[SemanticFieldInput]:
        information = attribute.get("information")
        if not isinstance(information, dict):
            return None
        name = information.get("name")
        if not isinstance(name, str) or not name:
            return None
        return SemanticFieldInput(
            field_path=name,
            type="string",
            semantic_type=SemanticFieldTypeClass.DIMENSION,
            description=_optional_str(information.get("description")),
            is_time_dimension=cls._is_temporal_attribute(attribute, name),
        )

    @staticmethod
    def _is_temporal_attribute(attribute: Dict[str, object], name: str) -> bool:
        # Best-effort: no single field reliably marks an attribute as a date/time
        # dimension across MicroStrategy versions, so this checks form category
        # first (more reliable when present) and falls back to a name-token
        # heuristic, matching this connector's existing _is_temporal in mapper.py.
        for form in coerce_dicts(attribute.get("forms")):
            category = str(
                form.get("baseFormCategory") or form.get("category") or ""
            ).lower()
            if any(token in category for token in ("date", "time")):
                return True
        lowered = name.lower()
        return any(
            token in lowered
            for token in ("date", "time", "year", "quarter", "month", "day", "week")
        )

    def _logical_dataset_name(self, project_id: str, alias: str) -> str:
        return f"{project_id}.{alias}"

    def _logical_datasets(
        self,
        project_id: str,
        model_urn: str,
        tables: List[_TableInfo],
        project_container_key: ContainerKey,
    ) -> Tuple[List[SemanticModelDataset], Dict[str, SemanticModelDataset]]:
        datasets: List[SemanticModelDataset] = []
        alias_to_dataset: Dict[str, SemanticModelDataset] = {}
        for table_info in tables:
            dataset = SemanticModelDataset(
                platform=MICROSTRATEGY_PLATFORM,
                name=self._logical_dataset_name(project_id, table_info.alias),
                semantic_model=model_urn,
                alias=table_info.alias,
                schema=list(table_info.fields.values()),
                platform_instance=self.config.platform_instance,
                env=self.config.env,
                extra_aspects=[
                    *self._container_aspects(project_container_key),
                    self._logical_dataset_browse_path(project_container_key),
                ],
            )
            # Without a display name the UI shows the urn's dotted name
            # (instance.project id.alias) instead of the logical table's.
            dataset.set_display_name(table_info.alias)
            if table_info.warehouse_urns:
                dataset.set_upstreams(
                    self._upstream_lineage(str(dataset.urn), table_info)
                )
            datasets.append(dataset)
            alias_to_dataset[table_info.alias] = dataset
        return datasets, alias_to_dataset

    def _upstream_lineage(
        self, dataset_urn: str, table_info: _TableInfo
    ) -> List[UpstreamInputType]:
        fine_grained_lineages = [
            FineGrainedLineageClass(
                upstreamType=FineGrainedLineageUpstreamTypeClass.FIELD_SET,
                upstreams=upstreams,
                downstreamType=FineGrainedLineageDownstreamTypeClass.FIELD,
                downstreams=[make_schema_field_urn(dataset_urn, field_path)],
            )
            for field_path, upstreams in sorted(table_info.field_upstreams.items())
        ]
        if fine_grained_lineages:
            self.report.report_semantic_model_column_lineage_fields(
                len(fine_grained_lineages)
            )
        return [*table_info.warehouse_urns, *fine_grained_lineages]

    @staticmethod
    def _object_field_urns(
        tables: List[_TableInfo],
        alias_to_dataset: Dict[str, SemanticModelDataset],
    ) -> Dict[str, List[str]]:
        # Fact or attribute id -> its field on every logical dataset it is on.
        field_urns: Dict[str, List[str]] = {}
        for table_info in tables:
            dataset = alias_to_dataset.get(table_info.alias)
            if dataset is None:
                continue
            for field_object_id, field in table_info.fields.items():
                field_urns.setdefault(field_object_id, []).append(
                    make_schema_field_urn(str(dataset.urn), field.field_path)
                )
        return field_urns

    # ------------------------------------------------------------------
    # Attribute hierarchy -> relationships
    # ------------------------------------------------------------------

    def _relationships(
        self,
        project_id: str,
        tables: List[_TableInfo],
        attribute_table_aliases: Dict[str, Set[str]],
    ) -> List[SemanticModelRelationshipInput]:
        table_alias_by_logical_id = {
            info.logical_table_id: info.alias
            for info in tables
            if info.logical_table_id
        }
        table_info_by_alias = {info.alias: info for info in tables}

        # Fetching hierarchy relationships costs one API call per attribute --
        # scope it to attributes actually shared across more than one table
        # (the only case that can produce a cross-table relationship at all).
        shared_attribute_ids = sorted(
            attribute_id
            for attribute_id, aliases in attribute_table_aliases.items()
            if len(aliases) >= 2
        )

        relationships: List[SemanticModelRelationshipInput] = []
        seen_pairs: Set[_AttributeRelationshipPair] = set()
        with ordered_parallel_map(
            lambda attr_id: self.client.get_attribute_relationships(
                project_id, attr_id
            ),
            shared_attribute_ids,
            max_workers=self.config.max_workers,
        ) as outcomes:
            for outcome in outcomes:
                attribute_id = outcome.item
                try:
                    response = outcome.unwrap()
                except MicroStrategyAPIError as error:
                    self.report.report_semantic_model_attribute_relationship_api_failure()
                    self.report.warning(
                        title="MicroStrategy Attribute Relationship Unavailable",
                        message=(
                            "Skipping this attribute's hierarchy relationships for "
                            "the semantic model."
                        ),
                        context=f"project_id={project_id}, attribute_id={attribute_id}",
                        exc=error,
                    )
                    continue

                for relationship in parse_attribute_relationships(response):
                    pair = _AttributeRelationshipPair(
                        parent_attribute_id=relationship.parent_attribute_id,
                        child_attribute_id=relationship.child_attribute_id,
                    )
                    if pair in seen_pairs:
                        continue
                    built = self._relationship_input(
                        project_id,
                        relationship,
                        table_alias_by_logical_id,
                        attribute_table_aliases,
                        table_info_by_alias,
                    )
                    if built is None:
                        continue
                    seen_pairs.add(pair)
                    relationships.append(built)
        return relationships

    def _relationship_input(
        self,
        project_id: str,
        relationship: AttributeRelationship,
        table_alias_by_logical_id: Dict[str, str],
        attribute_table_aliases: Dict[str, Set[str]],
        table_info_by_alias: Dict[str, _TableInfo],
    ) -> Optional[SemanticModelRelationshipInput]:
        parent_aliases = attribute_table_aliases.get(
            relationship.parent_attribute_id, set()
        )
        child_aliases = attribute_table_aliases.get(
            relationship.child_attribute_id, set()
        )
        parent_alias = (
            table_alias_by_logical_id.get(relationship.relationship_table_id)
            if relationship.relationship_table_id
            else None
        )
        if parent_alias is None or parent_alias not in parent_aliases:
            if len(parent_aliases) != 1:
                return None
            parent_alias = next(iter(parent_aliases))

        # A relationship is only meaningful across two DIFFERENT logical
        # datasets; a hierarchy encoded entirely within one lookup table's
        # columns (the common case) has nothing to join.
        candidate_child_aliases = sorted(child_aliases - {parent_alias})
        if not candidate_child_aliases:
            return None
        if len(candidate_child_aliases) > 1:
            self.report.warning(
                title="Ambiguous MicroStrategy Attribute Relationship",
                message=(
                    "The child attribute appears on multiple other tables; "
                    "using the first (sorted) as a best-effort choice."
                ),
                context=(
                    f"project_id={project_id}, "
                    f"child_attribute_id={relationship.child_attribute_id}, "
                    f"candidates={candidate_child_aliases}"
                ),
            )
        child_alias = candidate_child_aliases[0]

        parent_field = table_info_by_alias[parent_alias].fields.get(
            relationship.parent_attribute_id
        )
        child_field = table_info_by_alias[child_alias].fields.get(
            relationship.child_attribute_id
        )
        if parent_field is None or child_field is None:
            return None

        cardinality = None
        if relationship.relationship_type:
            parent_to_child = _PARENT_TO_CHILD_CARDINALITY.get(
                relationship.relationship_type.lower()
            )
            if parent_to_child is None:
                self.report.warning(
                    title="Unrecognized MicroStrategy Relationship Type",
                    message="This relationship will be emitted without a cardinality.",
                    context=(
                        f"project_id={project_id}, "
                        f"relationship_type={relationship.relationship_type}"
                    ),
                )
            else:
                cardinality = _INVERT_CARDINALITY[parent_to_child]

        return SemanticModelRelationshipInput(
            from_alias=child_alias,
            from_columns=[child_field.field_path],
            to_alias=parent_alias,
            to_columns=[parent_field.field_path],
            name=f"{child_alias}_to_{parent_alias}",
            cardinality=cardinality,
        )

    # ------------------------------------------------------------------
    # Metrics
    # ------------------------------------------------------------------

    def _metrics(
        self,
        *,
        project_id: str,
        model_urn: str,
        fact_table_aliases: Dict[str, Set[str]],
        attribute_table_aliases: Dict[str, Set[str]],
        alias_to_dataset: Dict[str, SemanticModelDataset],
        object_field_urns: Dict[str, List[str]],
        referenced_object_ids: Optional[Set[str]],
    ) -> Iterable[MetadataWorkUnit]:
        metric_objects = self._search_metrics(project_id)
        if metric_objects is None:
            return
        by_id = {
            normalize_object_id(metric_object.id): metric_object
            for metric_object in metric_objects
        }
        scoped = referenced_object_ids is not None
        # A reference scope reads the metrics the datasets use, then in each
        # further wave the catalog metrics the previous wave is built from:
        # a pool cannot take new items once its input is exhausted.
        queued = (
            set(by_id)
            if referenced_object_ids is None
            else set(by_id) & referenced_object_ids
        )
        wave = [
            metric_object
            for metric_object in metric_objects
            if normalize_object_id(metric_object.id) in queued
        ]
        consolidation_cache: Dict[str, List[str]] = {}
        streak = _MetricFailureStreak()
        while wave:
            built_from = yield from self._read_metric_wave(
                project_id=project_id,
                metric_objects=wave,
                model_urn=model_urn,
                fact_table_aliases=fact_table_aliases,
                attribute_table_aliases=attribute_table_aliases,
                alias_to_dataset=alias_to_dataset,
                object_field_urns=object_field_urns,
                consolidation_cache=consolidation_cache,
                streak=streak,
                scoped=scoped,
            )
            if built_from is None:
                return
            next_ids = [
                metric_id
                for metric_id in dict.fromkeys(built_from)
                if metric_id in by_id and metric_id not in queued
            ]
            queued.update(next_ids)
            wave = [by_id[metric_id] for metric_id in next_ids]
        if scoped:
            self.report.report_semantic_model_metrics_out_of_scope(
                len(by_id) - len(queued)
            )
        self.metrics_complete = not self._metric_presence_unknown

    def _read_metric_wave(
        self,
        *,
        project_id: str,
        metric_objects: List[MicroStrategyObject],
        model_urn: str,
        fact_table_aliases: Dict[str, Set[str]],
        attribute_table_aliases: Dict[str, Set[str]],
        alias_to_dataset: Dict[str, SemanticModelDataset],
        object_field_urns: Dict[str, List[str]],
        consolidation_cache: Dict[str, List[str]],
        streak: _MetricFailureStreak,
        scoped: bool,
    ) -> Generator[MetadataWorkUnit, None, Optional[List[str]]]:
        # Returns the ids the wave's metrics are built from; None once the
        # breaker tripped, so the caller reads no further wave.
        built_from: List[str] = []
        # Set when the breaker trips, so a worker mid-read stops at its next
        # request or retry wait instead of holding up the pool's shutdown.
        stopped = threading.Event()

        def fetch_metric(metric_object: MicroStrategyObject) -> _MetricModelRead:
            cached = self._cached_model(project_id, metric_object.id)
            if cached is not None:
                return _MetricModelRead(model=cached, live=False)
            return _MetricModelRead(
                model=self.client.get_metric_model(
                    project_id, metric_object.id, stop=stopped
                ),
                live=True,
            )

        failed = 0
        with ExitStack() as stack:
            # One pending read per worker bounds the reads past a tripped breaker.
            outcomes = stack.enter_context(
                ordered_parallel_map(
                    fetch_metric,
                    metric_objects,
                    max_workers=self.config.max_workers,
                    max_pending=self.config.max_workers,
                )
            )
            # Runs before the pool joins its workers, so a read that ends early,
            # e.g. on lost auth, wakes a worker waiting to retry.
            stack.callback(stopped.set)
            for read, outcome in enumerate(outcomes):
                metric_object = outcome.item
                if read and read % MSTR_PROGRESS_LOG_INTERVAL_METRICS == 0:
                    logger.info(
                        "Semantic model metrics: %d/%d read, %d failed (project=%s)",
                        read,
                        len(metric_objects),
                        failed,
                        project_id,
                    )
                try:
                    model_read = outcome.unwrap()
                    model = model_read.model
                    # Cache hits must not reset the streak, or live failures
                    # interleaved with them would never trip the stop.
                    if model_read.live:
                        streak.consecutive = 0
                except MicroStrategyAPIError as error:
                    failed += 1
                    streak.consecutive += 1
                    metric_urn = self._metric_urn(
                        project_id, normalize_object_id(metric_object.id)
                    )
                    presence = self._metric_presence(metric_urn)
                    yield from self._on_metric_model_failure(
                        project_id=project_id,
                        metric_id=metric_object.id,
                        metric_urn=metric_urn,
                        presence=presence,
                        error=error,
                    )
                    if (
                        streak.consecutive
                        >= MSTR_METRIC_MODEL_CONSECUTIVE_FAILURE_LIMIT
                    ):
                        stopped.set()
                        self.report.failure(
                            title="MicroStrategy Metric Models Unavailable",
                            message=(
                                "Stopped reading metric models after repeated "
                                "consecutive failures; the remaining metrics were "
                                "not emitted. Stale-entity removal is skipped for "
                                "this run."
                            ),
                            context=(
                                f"project_id={project_id}, "
                                f"consecutive_failures={streak.consecutive}, "
                                f"metrics_not_read={len(metric_objects) - read - 1}"
                            ),
                        )
                        return None
                    if scoped and presence == MetricPresence.PRESENT:
                        built_from.extend(self._previous_built_from(metric_urn))
                    if presence == MetricPresence.PRESENT:
                        self.metric_urns[normalize_object_id(metric_object.id)] = (
                            metric_urn
                        )
                    elif presence == MetricPresence.UNKNOWN:
                        self._metric_presence_unknown = True
                    # UNKNOWN fails the run, so stale removal keeps what it misses.
                    if presence != MetricPresence.ABSENT:
                        continue
                    model = {}

                built = self._build_metric(
                    project_id=project_id,
                    model_urn=model_urn,
                    metric_object=metric_object,
                    model=model,
                    fact_table_aliases=fact_table_aliases,
                    attribute_table_aliases=attribute_table_aliases,
                    alias_to_dataset=alias_to_dataset,
                    object_field_urns=object_field_urns,
                    consolidation_cache=consolidation_cache,
                )
                yield from built.metric.as_workunits()
                self.metric_urns[normalize_object_id(metric_object.id)] = str(
                    built.metric.urn
                )
                self.report.report_semantic_model_metrics_emitted(1)
                if built.unresolved_upstream_fields:
                    self.report.report_semantic_model_metric_upstream_fields_unresolved(
                        built.unresolved_upstream_fields
                    )
                built_from.extend(
                    normalize_object_id(metric_id)
                    for metric_id in metric_metric_ids_from_model(model)
                )
        return built_from

    def _search_metrics(self, project_id: str) -> Optional[List[MicroStrategyObject]]:
        try:
            return list(self.search_metrics(project_id))
        except MicroStrategyAPIError as error:
            # A warning would let stale removal delete every metric.
            self.report.report_semantic_model_metric_search_api_failure()
            self.report.failure(
                title="MicroStrategy Metric Search Unavailable",
                message=(
                    "Skipping metric emission for the semantic model; project "
                    "metrics could not be enumerated. Stale-entity removal is "
                    "skipped for this run so previously ingested metrics are kept."
                ),
                context=f"project_id={project_id}",
                exc=error,
            )
            return None

    def _metric_urn(self, project_id: str, metric_id: str) -> str:
        return str(
            MetricUrn(
                platform=MICROSTRATEGY_PLATFORM,
                path=project_id,
                id=metric_id,
            )
        )

    def _on_metric_model_failure(
        self,
        *,
        project_id: str,
        metric_id: str,
        metric_urn: str,
        presence: MetricPresence,
        error: MicroStrategyAPIError,
    ) -> Iterable[MetadataWorkUnit]:
        self.report.report_metric_expression_api_failure()
        self.report.report_failed_metric_model(metric_id)
        reason_suffix = (
            f", reason={self._unknown_presence_reason()}"
            if presence == MetricPresence.UNKNOWN
            else ""
        )
        # A warning, not a failure: these 500s repeat every run, so failing the
        # run would skip stale removal permanently.
        self.report.warning(
            title="MicroStrategy Metric Model Unavailable",
            message=_METRIC_MODEL_FAILURE_MESSAGES[presence],
            context=f"project_id={project_id}, metric_id={metric_id}{reason_suffix}",
            exc=error,
            log=False,
        )
        if presence == MetricPresence.PRESENT:
            # A Status write marks the metric as seen for stale removal without
            # overwriting its expression and upstreams.
            self.report.report_metric_kept_after_model_failure()
            yield MetadataChangeProposalWrapper(
                entityUrn=metric_urn, aspect=StatusClass(removed=False)
            ).as_workunit()
        elif presence == MetricPresence.UNKNOWN:
            self.report.report_metric_skipped_after_model_failure()

    def _build_metric(
        self,
        *,
        project_id: str,
        model_urn: str,
        metric_object: MicroStrategyObject,
        model: Dict[str, object],
        fact_table_aliases: Dict[str, Set[str]],
        attribute_table_aliases: Dict[str, Set[str]],
        alias_to_dataset: Dict[str, SemanticModelDataset],
        object_field_urns: Dict[str, List[str]],
        consolidation_cache: Dict[str, List[str]],
    ) -> _BuiltMetric:
        fact_ids = metric_fact_ids_from_model(model)
        attribute_ids = [
            *metric_attribute_ids_from_model(model),
            *(
                attribute_id
                for consolidation_id in metric_consolidation_ids_from_model(model)
                for attribute_id in self._resolve_consolidation(
                    project_id, consolidation_id, consolidation_cache
                )
            ),
        ]
        upstream_aliases: Set[str] = set()
        for fact_id in fact_ids:
            upstream_aliases |= fact_table_aliases.get(fact_id, set())
        for attribute_id in attribute_ids:
            upstream_aliases |= attribute_table_aliases.get(attribute_id, set())

        model_expression = model.get("expression")
        expression_text = _optional_str(
            model_expression.get("text") if isinstance(model_expression, dict) else None
        )
        metric = Metric(
            platform=MICROSTRATEGY_PLATFORM,
            path=project_id,
            id=normalize_object_id(metric_object.id),
            semantic_model=model_urn,
            platform_instance=self.config.platform_instance,
            name=metric_object.name,
            description=metric_object.description,
            expression=(
                DialectExpressionInput(
                    expression=expression_text, dialect=DialectClass.OTHER
                )
                if expression_text
                else None
            ),
            upstream_datasets=sorted(
                str(alias_to_dataset[alias].urn)
                for alias in upstream_aliases
                if alias in alias_to_dataset
            ),
            derived_from=[
                self._metric_urn(project_id, referenced_metric_id)
                for referenced_metric_id in metric_metric_ids_from_model(model)
            ],
        )
        upstream_ids = {*fact_ids, *attribute_ids}
        # Written even when empty so a re-ingest clears stale column edges.
        metric.set_upstream_fields(
            sorted(
                {
                    field_urn
                    for upstream_id in upstream_ids
                    for field_urn in object_field_urns.get(upstream_id, [])
                }
            )
        )
        return _BuiltMetric(
            metric=metric,
            # A fact or attribute that no logical table exposes has no field to
            # point at, and no dataset upstream either.
            unresolved_upstream_fields=sum(
                1
                for upstream_id in upstream_ids
                if upstream_id not in object_field_urns
            ),
        )

    def _cached_model(
        self, project_id: str, metric_id: str
    ) -> Optional[Dict[str, object]]:
        # Last pass to need a model, so a live fetch is not written back.
        if self.cached_metric_model is None:
            return None
        return self.cached_metric_model(project_id, metric_id)

    def _unknown_presence_reason(self) -> str:
        return (
            MSTR_REASON_NO_GRAPH
            if self.graph is None
            else MSTR_REASON_PRESENCE_CHECK_FAILED
        )

    def _metric_presence(self, metric_urn: str) -> MetricPresence:
        if self.graph is None:
            self._report_presence_unavailable(
                metric_urn,
                message=(
                    "There is no DataHub connection, so metrics whose model "
                    "cannot be fetched are skipped. Stale-entity removal is "
                    "skipped for this run."
                ),
            )
            return MetricPresence.UNKNOWN
        try:
            exists = self.graph.exists(metric_urn)
        except Exception as error:
            self._report_presence_unavailable(
                metric_urn,
                message=(
                    "DataHub could not be queried, so metrics whose model "
                    "cannot be fetched are skipped. Stale-entity removal is "
                    "skipped for this run."
                ),
                error=error,
            )
            return MetricPresence.UNKNOWN
        return MetricPresence.PRESENT if exists else MetricPresence.ABSENT

    def _previous_built_from(self, metric_urn: str) -> List[str]:
        # A kept metric whose model cannot be read keeps the metrics it was
        # built from in scope, or they would be soft-deleted.
        if self.graph is None:
            return []
        try:
            relationships = self.graph.get_aspect(metric_urn, MetricRelationshipsClass)
            return [
                normalize_object_id(MetricUrn.from_string(edge.destinationUrn).id)
                for edge in (relationships.derivedFrom or [] if relationships else [])
                if guess_entity_type(edge.destinationUrn) == MetricUrn.ENTITY_TYPE
            ]
        except Exception as error:
            self._report_presence_unavailable(
                metric_urn,
                message=(
                    "DataHub could not be queried for the metrics a kept metric is "
                    "built from, so they may be left out. Stale-entity removal is "
                    "skipped for this run."
                ),
                error=error,
            )
            return []

    def _report_presence_unavailable(
        self,
        metric_urn: str,
        message: LiteralString,
        error: Optional[Exception] = None,
    ) -> None:
        if error is None and not self._stale_removal_enabled():
            return
        # A failure makes stale removal skip the run; without it the metrics
        # skipped here would be soft-deleted. Reported once per run.
        if self.report.report_metric_presence_check_failure():
            self.report.failure(
                title="Failed to check MicroStrategy metrics in DataHub",
                message=message,
                context=metric_urn,
                exc=error,
            )

    def _stale_removal_enabled(self) -> bool:
        stateful = self.config.stateful_ingestion
        return bool(stateful and stateful.enabled and stateful.remove_stale_metadata)

    def _resolve_consolidation(
        self,
        project_id: str,
        consolidation_id: str,
        cache: Dict[str, List[str]],
    ) -> List[str]:
        if consolidation_id in cache:
            return cache[consolidation_id]
        try:
            model = self.client.get_consolidation_model(project_id, consolidation_id)
        except MicroStrategyAPIError as error:
            self.report.report_semantic_model_consolidation_api_failure()
            self.report.warning(
                title="MicroStrategy Consolidation Unavailable",
                message=(
                    "Skipping this consolidation's attribute lineage for the "
                    "semantic model."
                ),
                context=f"project_id={project_id}, consolidation_id={consolidation_id}",
                exc=error,
            )
            cache[consolidation_id] = []
            return []
        attribute_ids = consolidation_attribute_ids(model)
        cache[consolidation_id] = attribute_ids
        return attribute_ids
