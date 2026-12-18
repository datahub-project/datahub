import contextlib
import hashlib
import logging
from dataclasses import dataclass, field, replace
from typing import (
    Callable,
    Dict,
    FrozenSet,
    Iterable,
    Iterator,
    List,
    MutableMapping,
    Optional,
    Sequence,
    Set,
    Tuple,
    TypeVar,
)

import sqlglot
from pydantic import BaseModel, ConfigDict, Field, model_validator
from sqlglot import exp

import datahub.emitter.mce_builder as builder
from datahub.configuration.common import ConfigurationError
from datahub.configuration.env_vars import SchemaResolverVersion
from datahub.emitter.mce_builder import (
    DEFAULT_ENV,
    make_dataset_urn_with_platform_instance,
)
from datahub.ingestion.graph.client import DataHubGraph
from datahub.ingestion.source.microstrategy.config import (
    ConnectionPlatformConfig,
    MicroStrategyConfig,
)
from datahub.ingestion.source.microstrategy.constants import (
    MSTR_CACHE_MEMORY_ENTRIES,
    MSTR_CREATE_TABLE_NAME_RE,
    MSTR_DEFAULT_QUALIFIED_NAME_PARTS,
    MSTR_DUMMY_TABLE_PLATFORMS,
    MSTR_ENGINE_COMMENTARY_RE,
    MSTR_HEX_OBJECT_ID_RE,
    MSTR_LINEAGE_IRRELEVANT_STATEMENT_RE,
    MSTR_LINEAGE_STOP_WORDS,
    MSTR_LOGICAL_VIEW_TABLE_TYPE,
    MSTR_METRIC_REFERENCE_RE,
    MSTR_NAME_TOKEN_RE,
    MSTR_NON_ALNUM_RE,
    MSTR_PARSE_LABEL_HASH_CHARS,
    MSTR_PARSE_LABEL_PREFIX,
    MSTR_PLATFORM_QUALIFIED_NAME_PARTS,
    MSTR_SCHEMA_QUALIFIED_PLATFORMS,
    MSTR_SELECT_STATEMENT_RE,
    MSTR_SOURCE_TYPE_TO_DATAHUB_PLATFORM,
    MSTR_SQL_EXPRESSION_KEYWORDS,
    MSTR_SQL_IDENTIFIER_RE,
    MSTR_SQL_QUOTED_TEXT_RE,
    MSTR_SQL_VIEW_OUTPUT_SENTINEL,
    MSTR_THREE_PART_NAME_PLATFORMS,
    MSTR_WHITESPACE_RE,
)
from datahub.ingestion.source.microstrategy.models import (
    ColumnSet,
    DashboardDefinition,
    DatasetObject,
    Datasource,
    DatasourceConnection,
    DatasourceReference,
    ModelTableDatasourceRef,
    Visualization,
    normalize_object_id,
)
from datahub.ingestion.source.microstrategy.report import MicroStrategyReport
from datahub.ingestion.source.microstrategy.spill_cache import (
    SpillCache,
    SpillConnection,
)
from datahub.metadata.schema_classes import SchemaMetadataClass
from datahub.metadata.urns import DatasetUrn
from datahub.sql_parsing._models import _TableName
from datahub.sql_parsing.schema_resolver import (
    CasingEntry,
    CasingRule,
    SchemaInfo,
    SchemaResolver,
    SchemaResolverReport,
)
from datahub.sql_parsing.schema_resolver_provider import make_schema_resolver
from datahub.sql_parsing.split_statements import split_statements
from datahub.sql_parsing.sql_parsing_common import get_dialect_str
from datahub.sql_parsing.sqlglot_lineage import (
    column_refs_to_schema_field_urns,
    create_lineage_from_sql_statements,
)
from datahub.utilities.sentinels import Unset
from datahub.utilities.str_enum import StrEnum
from datahub.utilities.urns.urn import lowercased_urn

logger = logging.getLogger(__name__)

LineageKey = TypeVar("LineageKey")

_MISSING_SQL_PARSING_DEPENDENCIES = (
    "The SQL parsing dependencies are not installed, so MicroStrategy SQL views "
    "cannot be parsed for warehouse lineage. Install them with "
    "`pip install 'acryl-datahub[microstrategy]'`."
)


@dataclass(frozen=True)
class WarehouseLineageContext:
    platform: str
    env: str
    platform_instance: Optional[str] = None
    database: Optional[str] = None
    schema: Optional[str] = None
    convert_urns_to_lowercase: bool = True
    # The connection lookup failed, so database and schema may be missing.
    connection_unavailable: bool = False
    convert_column_urns_to_lowercase: Optional[bool] = None

    @property
    def lowercase_columns(self) -> bool:
        if self.convert_column_urns_to_lowercase is None:
            return self.convert_urns_to_lowercase
        return self.convert_column_urns_to_lowercase


TableContextResolver = Callable[[Dict[str, object]], Optional[WarehouseLineageContext]]


class ProjectWarehouseContexts(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    supported: FrozenSet[WarehouseLineageContext]
    # A datasource with no platform makes the project mixed, so its tables must
    # not inherit another datasource's platform.
    has_unsupported: bool

    @property
    def single(self) -> Optional[WarehouseLineageContext]:
        if self.has_unsupported or len(self.supported) != 1:
            return None
        return next(iter(self.supported))

    @property
    def has_several(self) -> bool:
        return len(self.supported) + int(self.has_unsupported) > 1


def project_warehouse_contexts(
    datasource_contexts: Iterable[Optional[WarehouseLineageContext]],
) -> ProjectWarehouseContexts:
    contexts = list(datasource_contexts)
    # A failed connection lookup must not make an otherwise identical warehouse
    # count twice; the merged context stays flagged if any lookup failed. Unset
    # column casing and the same explicit value are one warehouse.
    first_by_warehouse: Dict[WarehouseLineageContext, WarehouseLineageContext] = {}
    unavailable_by_warehouse: Dict[WarehouseLineageContext, bool] = {}
    for context in contexts:
        if context is None:
            continue
        warehouse = replace(
            context,
            connection_unavailable=False,
            convert_column_urns_to_lowercase=context.lowercase_columns,
        )
        first_by_warehouse.setdefault(warehouse, context)
        unavailable_by_warehouse[warehouse] = (
            unavailable_by_warehouse.get(warehouse, False)
            or context.connection_unavailable
        )
    return ProjectWarehouseContexts(
        supported=frozenset(
            replace(
                first_by_warehouse[warehouse],
                connection_unavailable=unavailable_by_warehouse[warehouse],
            )
            for warehouse in first_by_warehouse
        ),
        has_unsupported=any(context is None for context in contexts),
    )


@dataclass(frozen=True)
class ModelFieldLineage:
    upstream_dataset_urn: str
    upstream_field_urns: List[str]


@dataclass(frozen=True)
class SqlViewLineage:
    # Table-level upstream dataset urns and, keyed by dataset field path, the
    # upstream warehouse schemaField urns feeding that field.
    upstream_urns: List[str] = field(default_factory=list)
    field_upstreams: Dict[str, List[str]] = field(default_factory=dict)
    # An upstream table's schema could not be read, so the edges above may be
    # missing columns DataHub already holds.
    lookup_failed: bool = False


class _SqlViewParseStatus(StrEnum):
    NO_STATEMENTS = "no_statements"
    FAILED = "failed"
    PARSED = "parsed"


class _ParsedSqlView(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    status: _SqlViewParseStatus
    upstream_urns: List[str] = Field(default_factory=list)
    column_upstreams: Dict[str, List[str]] = Field(default_factory=dict)
    # Upstream tables whose schema lookup raised while parsing. A view with any
    # is not cached, so the next parse retries the lookup.
    failed_lookup_urns: List[str] = Field(default_factory=list)

    @model_validator(mode="after")
    def _upstreams_only_when_parsed(self) -> "_ParsedSqlView":
        if self.status != _SqlViewParseStatus.PARSED and (
            self.upstream_urns or self.column_upstreams
        ):
            raise ValueError("Upstreams are only valid for a parsed SQL view")
        return self


class _WarehouseKey(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    platform: str
    platform_instance: Optional[str]
    env: str


class _WarehouseSchema(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    lookup_failed: bool = False
    # Lowercased field path -> real field path; None when DataHub has no schema.
    field_by_name: Optional[Dict[str, str]] = None


_NO_STATEMENTS = _ParsedSqlView(status=_SqlViewParseStatus.NO_STATEMENTS)
_PARSE_FAILED = _ParsedSqlView(status=_SqlViewParseStatus.FAILED)


class _EvictingSchemaResolver(SchemaResolver):
    # SchemaResolver caches a batch lookup that raised as "no schema" for good.
    # Tracking those urns lets the caller evict them so a later parse retries.
    def __init__(
        self,
        *,
        platform: str,
        platform_instance: Optional[str] = None,
        env: str = DEFAULT_ENV,
        graph: Optional[DataHubGraph] = None,
        report: Optional[SchemaResolverReport] = None,
        keep_platform_instance_case: bool = False,
        version: SchemaResolverVersion = "v1",
    ) -> None:
        super().__init__(
            platform=platform,
            platform_instance=platform_instance,
            env=env,
            graph=graph,
            report=report,
            keep_platform_instance_case=keep_platform_instance_case,
            version=version,
        )
        self._failed_lookup_urns: Set[str] = set()
        # Keys whose v2 casing search failed, searched again after eviction.
        self._failed_search_keys: Set[str] = set()
        self._in_definitive_lookup = False

    @contextlib.contextmanager
    def _definitive_lookup(self) -> Iterator[None]:
        # Inside these lookups a None entry means DataHub answered "no schema".
        self._in_definitive_lookup = True
        try:
            yield
        finally:
            self._in_definitive_lookup = False

    def add_schema_metadata_from_fetch(
        self, urn: str, schema_metadata: Optional[SchemaMetadataClass]
    ) -> None:
        with self._definitive_lookup():
            super().add_schema_metadata_from_fetch(urn, schema_metadata)

    def _resolve_schema_info(self, urn: str) -> Optional[SchemaInfo]:
        with self._definitive_lookup():
            return super()._resolve_schema_info(urn)

    def _search_key(self, key: str) -> bool:
        # A successful search's None means "stored without a schema", not a failed
        # lookup. A failed one caches nothing, so record its key; shadow is left
        # alone, since v1 answered there.
        with self._definitive_lookup():
            found = super()._search_key(key)
        if not found and self._version == "v2":
            self._failed_search_keys.add(key)
        return found

    def _resolve_table_v2(
        self, table: _TableName
    ) -> Tuple[str, Optional[SchemaInfo], CasingRule, bool]:
        urn, schema_info, rule, first_lookup = super()._resolve_table_v2(table)
        if lowercased_urn(self.get_urn_for_table(table)) in self._failed_search_keys:
            self._failed_lookup_urns.add(urn)
        return urn, schema_info, rule, first_lookup

    def _save_to_cache(
        self,
        urn: str,
        schema_info: Optional[SchemaInfo],
        original_field_paths: Optional[Dict[str, str]] = None,
    ) -> None:
        if schema_info is None and not self._in_definitive_lookup:
            self._failed_lookup_urns.add(urn)
        super()._save_to_cache(urn, schema_info, original_field_paths)

    def evict_failed_lookups(self) -> List[str]:
        failed = sorted(self._failed_lookup_urns)
        self._failed_lookup_urns.clear()
        for urn in failed:
            with contextlib.suppress(KeyError):
                del self._schema_cache[urn]
        casings = self._casings
        for key in self._failed_search_keys:
            entry = casings.get(key) if casings is not None else None
            if casings is not None and entry is not None:
                casings[key] = CasingEntry(urns=entry["urns"], searched=False)
        self._failed_search_keys.clear()
        return failed


@dataclass(frozen=True)
class ColumnSetBinding:
    """Per-column-group dataset attribution for a compound-grid visualization.
    Keys are column-set keys (falling back to names when a key is absent)."""

    dataset_id_by_column_set: Dict[str, str]
    unbound_column_sets: List[str]

    @property
    def dataset_ids(self) -> List[str]:
        return sorted(set(self.dataset_id_by_column_set.values()))


@dataclass
class ModelLineageIndex:
    fact_upstreams: Dict[str, List[ModelFieldLineage]]
    attribute_upstreams: Dict[str, List[ModelFieldLineage]]
    attribute_form_upstreams: Dict[Tuple[str, str], List[ModelFieldLineage]]
    # Every table each fact or attribute is on, including tables with no
    # resolvable warehouse, so a field shared with one of those is not unique.
    fact_tables: Dict[str, Set[str]] = field(default_factory=dict)
    attribute_tables: Dict[str, Set[str]] = field(default_factory=dict)
    attribute_form_tables: Dict[Tuple[str, str], Set[str]] = field(default_factory=dict)

    def fact_field_urns(
        self, fact_ids: Iterable[str], unambiguous_only: bool = False
    ) -> List[str]:
        # Uniqueness is per fact: a metric whose facts each map to one table
        # still has lineage even when those tables differ.
        return _dedupe_sorted(
            field_urn
            for fact_id in fact_ids
            for field_urn in _field_urns(
                self.fact_upstreams.get(normalize_object_id(fact_id), []),
                unambiguous_only,
                self.fact_tables.get(normalize_object_id(fact_id), set()),
            )
        )

    def attribute_field_urns(
        self,
        attribute_id: str,
        form_name: Optional[str] = None,
        unambiguous_only: bool = False,
    ) -> List[str]:
        normalized_attribute_id = normalize_object_id(attribute_id)
        if form_name:
            form_key = (normalized_attribute_id, _normalize_lineage_key(form_name))
            form_lineages = self.attribute_form_upstreams.get(form_key, [])
            if form_lineages:
                # A form is unique by the tables that carry that form, not by
                # every table its attribute is on.
                return _field_urns(
                    form_lineages,
                    unambiguous_only,
                    self.attribute_form_tables.get(form_key, set()),
                )
        return _field_urns(
            self.attribute_upstreams.get(normalized_attribute_id, []),
            unambiguous_only,
            self.attribute_tables.get(normalized_attribute_id, set()),
        )


def _field_urns(
    lineages: Sequence[ModelFieldLineage],
    unambiguous_only: bool,
    tables: Set[str],
) -> List[str]:
    # An attribute or fact mapped in several tables says nothing about which one
    # a report read, so without the report SQL only a single table is trusted.
    if unambiguous_only and (
        len({lineage.upstream_dataset_urn for lineage in lineages} | tables) > 1
    ):
        return []
    return _dedupe_sorted(
        field_urn for lineage in lineages for field_urn in lineage.upstream_field_urns
    )


class MicroStrategyLineageExtractor:
    def __init__(
        self,
        config: MicroStrategyConfig,
        report: MicroStrategyReport,
        spill_connection: SpillConnection,
    ):
        self.config = config
        self.report = report
        # upstream dataset urn -> {lower(fieldPath): fieldPath}, or None when the
        # warehouse dataset has no schema in the graph. Cached so each upstream is
        # fetched at most once per run.
        self._warehouse_field_cache: Dict[str, Optional[Dict[str, str]]] = {}
        # Same report SQL is parsed once per project.
        self._parsed_sql_views: SpillCache[_ParsedSqlView] = SpillCache(
            spill_connection, "parsed_sql_views", MSTR_CACHE_MEMORY_ENTRIES
        )
        # One resolver per warehouse, so each table schema is fetched once per project.
        self._schema_resolvers: Dict[_WarehouseKey, _EvictingSchemaResolver] = {}

    def reset_project_caches(self) -> None:
        self._parsed_sql_views.reset()
        self._close_schema_resolvers()

    def close(self) -> None:
        self._parsed_sql_views.close()
        self._close_schema_resolvers()

    def _close_schema_resolvers(self) -> None:
        for resolver in self._schema_resolvers.values():
            resolver.close()
        self._schema_resolvers.clear()

    def _schema_resolver(
        self, context: "WarehouseLineageContext", graph: DataHubGraph
    ) -> _EvictingSchemaResolver:
        key = _WarehouseKey(
            platform=context.platform,
            platform_instance=context.platform_instance,
            env=context.env,
        )
        resolver = self._schema_resolvers.get(key)
        if resolver is None:
            built = make_schema_resolver(
                platform=context.platform,
                platform_instance=context.platform_instance,
                env=context.env,
                graph=graph,
                report=self.report.schema_resolver,
                resolver_cls=_EvictingSchemaResolver,
            )
            assert isinstance(built, _EvictingSchemaResolver)
            resolver = built
            self._schema_resolvers[key] = resolver
        return resolver

    def dataset_urn(
        self,
        project_id: str,
        parent_id: str,
        dataset: DatasetObject,
    ) -> str:
        return self._make_dataset_urn(
            self.dataset_qualified_name(project_id, parent_id, dataset)
        )

    def report_dataset_urn(self, project_id: str, dataset: DatasetObject) -> str:
        return self._make_dataset_urn(
            self.report_dataset_qualified_name(project_id, dataset)
        )

    def dataset_qualified_name(
        self,
        project_id: str,
        parent_id: str,
        dataset: DatasetObject,
    ) -> str:
        if self.config.per_report:
            return self.report_dataset_qualified_name(project_id, dataset)
        return f"{project_id}.{parent_id}.{dataset.id}".lower()

    @staticmethod
    def report_dataset_qualified_name(project_id: str, dataset: DatasetObject) -> str:
        return f"{project_id}.{dataset.id}".lower()

    def report_dataset_urn_for_id(self, project_id: str, dataset_id: str) -> str:
        return self._make_dataset_urn(f"{project_id}.{dataset_id}".lower())

    def _make_dataset_urn(self, name: str) -> str:
        return make_dataset_urn_with_platform_instance(
            platform=self.config.platform,
            platform_instance=self.config.platform_instance,
            env=self.config.env,
            name=name,
        )

    def visualization_inputs(
        self,
        project_id: str,
        dashboard: DashboardDefinition,
        visualization: Visualization,
    ) -> List[str]:
        dataset_by_id = {dataset.id: dataset for dataset in dashboard.datasets}
        # Visualization payloads and the dashboard can differ in GUID case.
        dataset_id_by_normalized = {
            normalize_object_id(dataset.id): dataset.id
            for dataset in dashboard.datasets
        }
        bound_ids = {
            dataset_id_by_normalized[normalize_object_id(dataset_id)]
            for dataset_id in visualization.datasets
            if normalize_object_id(dataset_id) in dataset_id_by_normalized
        }

        # A compound grid reads one dataset per column group, while the earlier
        # binding tiers (explicit dataset ids, dataset-scoped derived objects)
        # can prove only some of them — live: 1 of 3. Union rather than tier:
        # every id here carries positive evidence, and stopping at the first
        # non-empty tier is exactly what hid the other groups' columns.
        if visualization.column_sets:
            binding = bind_visualization_column_sets(dashboard, visualization)
            if binding.unbound_column_sets:
                self.report.report_column_sets_unbound(len(binding.unbound_column_sets))
            column_set_ids = {
                dataset_id
                for dataset_id in binding.dataset_ids
                if dataset_id in dataset_by_id
            }
            if column_set_ids - bound_ids:
                self.report.report_visualization_bound_by_column_sets()
            bound_ids |= column_set_ids

        if bound_ids:
            return sorted(
                self.dataset_urn(project_id, dashboard.id, dataset_by_id[dataset_id])
                for dataset_id in bound_ids
            )
        if visualization.datasets:
            # The definition names its datasets but none is on the dashboard;
            # guessing another one would be wrong lineage.
            return []

        if len(dashboard.datasets) == 1:
            return [self.dataset_urn(project_id, dashboard.id, dashboard.datasets[0])]

        inferred = self._infer_visualization_dataset_inputs(
            project_id, dashboard, visualization
        )
        if inferred:
            return inferred

        return []

    def dashboard_dataset_urns(
        self,
        project_id: str,
        dashboard: DashboardDefinition,
    ) -> List[str]:
        seen: Set[str] = set()
        urns: List[str] = []
        for dataset in dashboard.datasets:
            urn = self.dataset_urn(project_id, dashboard.id, dataset)
            if urn not in seen:
                urns.append(urn)
                seen.add(urn)
        return urns

    def unresolved_visualization_datasets(
        self, dashboard: DashboardDefinition
    ) -> Dict[str, List[str]]:
        dataset_ids = {
            normalize_object_id(dataset.id) for dataset in dashboard.datasets
        }
        unresolved: Dict[str, List[str]] = {}
        for visualization in dashboard.visualizations:
            missing = [
                dataset_id
                for dataset_id in visualization.datasets
                if normalize_object_id(dataset_id) not in dataset_ids
            ]
            if missing:
                unresolved[visualization.key] = sorted(missing)
        return unresolved

    def warehouse_lineage_from_sql(
        self,
        sql: str,
        context: WarehouseLineageContext,
        dataset_field_paths: Iterable[str],
        graph: Optional[DataHubGraph] = None,
        label: Optional[str] = None,
        logical_view: bool = False,
    ) -> "SqlViewLineage":
        """Table- and column-level warehouse lineage from a SQL view, in one parse.

        MicroStrategy SQL views are multi-pass scripts: statements (often CREATE
        VOLATILE/TEMP TABLE ... AS select) concatenated without semicolons, ending
        in a SELECT. A single ``create_lineage_from_sql_statements`` call resolves
        lineage through those intermediates to the real base tables; its
        ``in_tables`` are the table-level upstreams. The dialect does not mark the
        intermediates as temporary, so we pass an ``is_temp_table`` predicate (any
        table the script creates). When dataset field paths are supplied and the
        script ends in a SELECT, that SELECT is wrapped as a sentinel CTAS so its
        projection becomes a concrete downstream we can read column lineage from,
        and each output column is matched back to a dataset field
        (case-insensitively; best effort).
        """
        field_path_by_name = {path.lower(): path for path in dataset_field_paths}
        if not sql.strip():
            return SqlViewLineage()

        parsed = self._parse_sql_view_cached(
            sql, context, bool(field_path_by_name), graph, label
        )
        if parsed.status == _SqlViewParseStatus.NO_STATEMENTS:
            return SqlViewLineage()
        if logical_view:
            self.report.report_logical_view_parsed()
        else:
            self.report.report_sql_view_parsed()
        lookup_failed = bool(parsed.failed_lookup_urns)
        if parsed.status == _SqlViewParseStatus.FAILED:
            return SqlViewLineage(lookup_failed=lookup_failed)

        field_upstreams: Dict[str, List[str]] = {}
        for column, upstream_urns in parsed.column_upstreams.items():
            field_path = field_path_by_name.get(column)
            if field_path is None:
                continue
            field_upstreams.setdefault(field_path, []).extend(upstream_urns)

        return SqlViewLineage(
            upstream_urns=list(parsed.upstream_urns),
            field_upstreams={
                field_path: _dedupe_sorted(urns)
                for field_path, urns in field_upstreams.items()
            },
            lookup_failed=lookup_failed,
        )

    def _parse_sql_view_cached(
        self,
        sql: str,
        context: WarehouseLineageContext,
        want_field_columns: bool,
        graph: Optional[DataHubGraph],
        label: Optional[str],
    ) -> _ParsedSqlView:
        cache_key = hashlib.sha256(
            "\0".join(
                [repr(context), str(want_field_columns), str(graph is not None), sql]
            ).encode("utf-8")
        ).hexdigest()
        label = (
            label or MSTR_PARSE_LABEL_PREFIX + cache_key[:MSTR_PARSE_LABEL_HASH_CHARS]
        )
        cached = self._parsed_sql_views.get(cache_key)
        if not isinstance(cached, Unset):
            self._report_cache_hit(cached, label, sql, context)
            return cached
        parsed = self._parse_sql_view(sql, context, want_field_columns, graph, label)
        if not parsed.failed_lookup_urns:
            self._parsed_sql_views.put(cache_key, parsed)
        return parsed

    def _report_cache_hit(
        self,
        cached: _ParsedSqlView,
        label: str,
        sql: str,
        context: WarehouseLineageContext,
    ) -> None:
        if cached.status == _SqlViewParseStatus.NO_STATEMENTS:
            return
        if cached.status == _SqlViewParseStatus.PARSED:
            self.report.report_sql_parse_cache_hit()
            return
        self.report.report_sql_parse_failure_cache_hit()
        self.report.warning(
            title="Failed to parse MicroStrategy SQL view",
            message=(
                "A MicroStrategy SQL view could not be parsed; warehouse lineage "
                "for this dataset was skipped."
            ),
            context=_sql_parse_context(f"{label} (cached failure)", sql, context),
            log=False,
        )

    def _parse_sql_view(
        self,
        sql: str,
        context: WarehouseLineageContext,
        want_field_columns: bool,
        graph: Optional[DataHubGraph],
        label: str,
    ) -> _ParsedSqlView:
        statements = _sql_statements(sql, context.platform)
        if not statements:
            return _NO_STATEMENTS

        created_tables = _created_table_leaf_names(statements)
        # Column lineage needs the final SELECT wrapped as a sentinel CTAS.
        want_columns = want_field_columns and bool(
            MSTR_SELECT_STATEMENT_RE.match(statements[-1])
        )
        queries = list(statements)
        if want_columns:
            queries[-1] = (
                f"CREATE TABLE {MSTR_SQL_VIEW_OUTPUT_SENTINEL} AS\n{queries[-1]}"
            )

        schema_resolver = self._schema_resolver(context, graph) if graph else None
        default_db, default_schema = _sql_defaults_for_platform(context)
        self.report.report_sql_parse_executed(len(statements))
        try:
            result = create_lineage_from_sql_statements(
                queries=queries,
                default_db=default_db,
                default_schema=default_schema,
                platform=context.platform,
                platform_instance=context.platform_instance,
                env=context.env,
                graph=graph,
                is_temp_table=lambda name: _leaf_identifier(name) in created_tables,
                schema_resolver=schema_resolver,
            )
        except ImportError as error:
            raise ConfigurationError(_MISSING_SQL_PARSING_DEPENDENCIES) from error
        except Exception as error:
            self._report_sql_parse_failure(
                sql=sql, context=context, error=error, label=label
            )
            return _failed_parse(self._evict_failed_lookups(schema_resolver, label))

        failed_lookups = self._evict_failed_lookups(schema_resolver, label)
        if result.debug_info.error is not None:
            self._report_sql_parse_failure(
                sql=sql, context=context, error=result.debug_info.error, label=label
            )
            return _failed_parse(failed_lookups)

        table_upstreams, dropped = self._joinable_upstreams(
            result.in_tables, context, label
        )
        column_upstreams: Dict[str, List[str]] = {}
        if want_columns:
            skipped = set(failed_lookups) | dropped
            for column_lineage in result.column_lineage or []:
                # Without the upstream schema the column casing is a guess.
                upstream_urns = column_refs_to_schema_field_urns(
                    ref for ref in column_lineage.upstreams if ref.table not in skipped
                )
                if upstream_urns:
                    column_upstreams.setdefault(
                        column_lineage.downstream.column.lower(), []
                    ).extend(upstream_urns)

        return _ParsedSqlView(
            status=_SqlViewParseStatus.PARSED,
            upstream_urns=_dedupe_sorted(table_upstreams),
            column_upstreams=column_upstreams,
            failed_lookup_urns=failed_lookups,
        )

    def _joinable_upstreams(
        self, in_tables: List[str], context: WarehouseLineageContext, label: str
    ) -> Tuple[List[str], Set[str]]:
        kept: List[str] = []
        unqualified: List[str] = []
        dropped: Set[str] = set()
        # Lowercased: the SQL parser lowercases the instance with the table name.
        instance_prefix = (
            f"{context.platform_instance}.".lower() if context.platform_instance else ""
        )
        min_parts = _min_name_parts(context.platform)
        for urn in in_tables:
            name = DatasetUrn.from_string(urn).name
            if instance_prefix and name.lower().startswith(instance_prefix):
                name = name[len(instance_prefix) :]
            if context.platform in MSTR_DUMMY_TABLE_PLATFORMS.get(
                _leaf_identifier(name), frozenset()
            ):
                dropped.add(urn)
            elif len(name.split(".")) < min_parts:
                unqualified.append(urn)
                dropped.add(urn)
            else:
                kept.append(urn)
        if unqualified:
            self.report.report_sql_upstreams_skipped_unqualified(len(unqualified))
            self.report.warning(
                title="Unqualified Warehouse Table Skipped",
                message=(
                    "A SQL view names a table without the database or schema its "
                    "platform needs, and its datasource gives no default, so no "
                    "upstream is emitted for it."
                ),
                context=f"{label}: {len(unqualified)} tables, e.g. {unqualified[0]}",
                log=False,
            )
        return kept, dropped

    def _evict_failed_lookups(
        self, schema_resolver: Optional[_EvictingSchemaResolver], label: str
    ) -> List[str]:
        if schema_resolver is None:
            return []
        failed = schema_resolver.evict_failed_lookups()
        if failed:
            self.report.report_warehouse_schema_lookup_failures(len(failed))
            self.report.warning(
                title="Failed to fetch upstream schemas from DataHub",
                message=(
                    "Column lineage from upstream tables whose schema could not be "
                    "fetched was skipped for this SQL view. The lookup is retried "
                    "the next time the view is parsed."
                ),
                context=f"{label}: {len(failed)} schema lookups, e.g. {failed[0]}",
                log=False,
            )
        return failed

    def _report_sql_parse_failure(
        self,
        sql: str,
        context: WarehouseLineageContext,
        error: BaseException,
        label: str,
    ) -> None:
        detail = _sql_parse_context(label, sql, context)
        self.report.report_sql_parse_failure(
            f"{detail}, error={type(error).__name__}: {str(error)[:160]}"
        )
        self.report.warning(
            title="Failed to parse MicroStrategy SQL view",
            message=(
                "A MicroStrategy SQL view could not be parsed; warehouse lineage "
                "for this dataset was skipped."
            ),
            context=detail,
        )
        logger.debug(
            "Failed to parse MicroStrategy SQL view (%s): %s",
            error,
            sql.strip()[:200],
        )

    def model_lineage_index_from_tables(
        self,
        model_tables: List[Dict[str, object]],
        table_context_resolver: TableContextResolver,
        graph: Optional[DataHubGraph] = None,
    ) -> ModelLineageIndex:
        fact_upstreams: Dict[str, List[ModelFieldLineage]] = {}
        attribute_upstreams: Dict[str, List[ModelFieldLineage]] = {}
        attribute_form_upstreams: Dict[Tuple[str, str], List[ModelFieldLineage]] = {}
        fact_tables: Dict[str, Set[str]] = {}
        attribute_tables: Dict[str, Set[str]] = {}
        attribute_form_tables: Dict[Tuple[str, str], Set[str]] = {}

        for index, table in enumerate(model_tables):
            if not isinstance(table, dict):
                continue
            physical_table = table.get("physicalTable")
            table_context = (
                table_context_resolver(table)
                if isinstance(physical_table, dict)
                else None
            )
            physical_table_name = (
                _physical_table_name(physical_table, table_context)
                if isinstance(physical_table, dict) and table_context is not None
                else None
            )
            if table_context is not None and not physical_table_name:
                self.report.report_model_table_without_schema_skipped()
            upstream_dataset_urn = (
                self.warehouse_dataset_urn(table_context, physical_table_name)
                if table_context is not None and physical_table_name
                else None
            )
            # A table with no warehouse URN still holds its fields, so it is
            # counted under its own key.
            table_key = upstream_dataset_urn or f"unresolved-table-{index}"
            for fact in _coerce_dicts(table.get("facts")):
                fact_id = _object_id(fact.get("information"))
                if fact_id:
                    fact_tables.setdefault(normalize_object_id(fact_id), set()).add(
                        table_key
                    )
            for attribute in _coerce_dicts(table.get("attributes")):
                attribute_id = _object_id(attribute.get("information"))
                if attribute_id:
                    normalized_attribute_id = normalize_object_id(attribute_id)
                    attribute_tables.setdefault(normalized_attribute_id, set()).add(
                        table_key
                    )
                    for form in _coerce_dicts(attribute.get("forms")):
                        form_name = _form_name(form)
                        if form_name:
                            attribute_form_tables.setdefault(
                                (normalized_attribute_id, form_name), set()
                            ).add(table_key)
            if table_context is None or upstream_dataset_urn is None:
                continue

            for fact in _coerce_dicts(table.get("facts")):
                fact_id = _object_id(fact.get("information"))
                if not fact_id:
                    continue
                field_urns = self._upstream_field_urns(
                    _model_expression_field_names(fact),
                    upstream_dataset_urn,
                    table_context.lowercase_columns,
                    graph,
                )
                if field_urns:
                    _append_lineage(
                        fact_upstreams,
                        normalize_object_id(fact_id),
                        ModelFieldLineage(upstream_dataset_urn, field_urns),
                    )

            for attribute in _coerce_dicts(table.get("attributes")):
                attribute_id = _object_id(attribute.get("information"))
                if not attribute_id:
                    continue
                attribute_lineages: List[ModelFieldLineage] = []
                for form in _coerce_dicts(attribute.get("forms")):
                    field_urns = self._upstream_field_urns(
                        _model_expression_field_names(form),
                        upstream_dataset_urn,
                        table_context.lowercase_columns,
                        graph,
                    )
                    if not field_urns:
                        continue
                    lineage = ModelFieldLineage(upstream_dataset_urn, field_urns)
                    attribute_lineages.append(lineage)
                    form_name = _form_name(form)
                    if form_name:
                        _append_lineage(
                            attribute_form_upstreams,
                            (normalize_object_id(attribute_id), form_name),
                            lineage,
                        )
                for lineage in attribute_lineages:
                    _append_lineage(
                        attribute_upstreams,
                        normalize_object_id(attribute_id),
                        lineage,
                    )

        return ModelLineageIndex(
            fact_upstreams=fact_upstreams,
            attribute_upstreams=attribute_upstreams,
            attribute_form_upstreams=attribute_form_upstreams,
            fact_tables=fact_tables,
            attribute_tables=attribute_tables,
            attribute_form_tables=attribute_form_tables,
        )

    def warehouse_dataset_urn(
        self,
        context: WarehouseLineageContext,
        table_name: str,
    ) -> str:
        qualified_name = _qualify_for_platform(
            table_name, context.platform, context.database, context.schema
        )
        return make_dataset_urn_with_platform_instance(
            platform=context.platform,
            platform_instance=context.platform_instance,
            env=context.env,
            name=qualified_name.lower()
            if context.convert_urns_to_lowercase
            else qualified_name,
        )

    def warehouse_field_urns(
        self,
        field_names: List[str],
        upstream_dataset_urn: str,
        context: WarehouseLineageContext,
        graph: Optional[DataHubGraph],
    ) -> Optional[List[str]]:
        # None when DataHub's schema for the table could not be read, so the
        # caller can tell a failed lookup from a field with no columns.
        if self._warehouse_schema(upstream_dataset_urn, graph).lookup_failed:
            return None
        return self._upstream_field_urns(
            field_names, upstream_dataset_urn, context.lowercase_columns, graph
        )

    def _upstream_field_urns(
        self,
        field_names: List[str],
        upstream_dataset_urn: str,
        convert_to_lowercase: bool,
        graph: Optional[DataHubGraph],
    ) -> List[str]:
        # Prefer the warehouse dataset's real column casing from the graph so
        # schemaField urns byte-match regardless of the case MicroStrategy reports;
        # fall back to the casing heuristic when DataHub has no schema for it.
        schema = self._warehouse_schema(upstream_dataset_urn, graph)
        if schema.lookup_failed:
            return []
        urns: List[str] = []
        for field_name in field_names:
            resolved = None
            if schema.field_by_name is not None:
                resolved = schema.field_by_name.get(field_name.lower())
            if resolved is None:
                resolved = field_name.lower() if convert_to_lowercase else field_name
            urns.append(builder.make_schema_field_urn(upstream_dataset_urn, resolved))
        return urns

    def _warehouse_schema(
        self,
        upstream_dataset_urn: str,
        graph: Optional[DataHubGraph],
    ) -> _WarehouseSchema:
        if graph is None:
            return _WarehouseSchema()
        if upstream_dataset_urn in self._warehouse_field_cache:
            return _WarehouseSchema(
                field_by_name=self._warehouse_field_cache[upstream_dataset_urn]
            )

        field_map: Optional[Dict[str, str]] = None
        try:
            schema = graph.get_schema_metadata(upstream_dataset_urn)
        except Exception as error:
            # Not cached, so the next use of this table retries the lookup.
            self.report.report_warehouse_schema_lookup_failures(1)
            self.report.warning(
                title="Failed to fetch warehouse schema from DataHub",
                message=(
                    "Column lineage from this upstream table was skipped; the "
                    "lookup is retried the next time the table is used."
                ),
                context=upstream_dataset_urn,
                exc=error,
                log=False,
            )
            return _WarehouseSchema(lookup_failed=True)
        if schema is not None:
            # Later fields win on case-insensitive collisions, which is rare and
            # harmless since either casing anchors to the same column.
            field_map = {
                field.fieldPath.lower(): field.fieldPath for field in schema.fields
            }
        self._warehouse_field_cache[upstream_dataset_urn] = field_map
        return _WarehouseSchema(field_by_name=field_map)

    def _infer_visualization_dataset_inputs(
        self,
        project_id: str,
        dashboard: DashboardDefinition,
        visualization: Visualization,
    ) -> List[str]:
        if not visualization.object_ids:
            return []

        visualization_object_ids = set(visualization.object_ids)
        visualization_tokens = _lineage_name_tokens(visualization.name)
        inputs: List[str] = []
        for dataset in dashboard.datasets:
            overlap = visualization_object_ids.intersection(dataset.object_ids)
            if not overlap:
                continue
            dataset_tokens = _lineage_name_tokens(dataset.name)
            if visualization_tokens.intersection(dataset_tokens):
                inputs.append(self.dataset_urn(project_id, dashboard.id, dataset))

        unique_inputs = sorted(set(inputs))
        # Dashboards built from many cubes sharing one object catalog (e.g. one cube per
        # time period) make every dataset "match" every visualization. An inference that
        # excludes nothing carries no signal, so treat it as unresolved rather than emit an
        # all-to-all fan-out. Two-dataset dashboards are exempt (a combined viz is plausible);
        # dashboard-level fallback remains via `emit_dashboard_dataset_edges`.
        if len(dashboard.datasets) > 2 and len(unique_inputs) == len(
            dashboard.datasets
        ):
            self.report.report_unresolved_visualization()
            self.report.report_visualization_suppressed_ambiguous()
            logger.debug(
                "Visualization %s matched all %d datasets of dashboard %s; "
                "treating the binding as unresolved",
                visualization.key,
                len(dashboard.datasets),
                dashboard.id,
            )
            return []
        return unique_inputs


def _sql_parse_context(label: str, sql: str, context: WarehouseLineageContext) -> str:
    return f"{label}, platform={context.platform}, sql_prefix={sql.strip()[:80]!r}"


def _failed_parse(failed_lookups: List[str]) -> _ParsedSqlView:
    if not failed_lookups:
        return _PARSE_FAILED
    return _ParsedSqlView(
        status=_SqlViewParseStatus.FAILED, failed_lookup_urns=failed_lookups
    )


def _sql_statements(sql: str, platform: str) -> List[str]:
    statements = split_statements(
        MSTR_ENGINE_COMMENTARY_RE.sub("", sql),
        dialect=get_dialect_str(platform),
    )
    return [
        statement
        for statement in statements
        if statement.strip() and not _is_lineage_irrelevant_statement(statement)
    ]


def datahub_platform_for_datasource(
    datasource: DatasourceReference,
) -> Optional[str]:
    return datahub_platform_for_source_type(
        datasource.database_type,
        datasource.datasource_type,
        datasource.dbms_name,
    )


def datahub_platform_for_connection(
    connection: DatasourceConnection,
) -> Optional[str]:
    return datahub_platform_for_source_type(
        connection.database_type,
        connection.driver_type,
    )


def datahub_platform_for_source_type(*values: Optional[str]) -> Optional[str]:
    for value in values:
        normalized = _normalize_source_type(value)
        if not normalized:
            continue
        platform = MSTR_SOURCE_TYPE_TO_DATAHUB_PLATFORM.get(normalized)
        if platform:
            return platform
    return None


DatasourcePlatformMapping = Optional[Dict[str, ConnectionPlatformConfig]]


def _detail_for_names(
    mapping: DatasourcePlatformMapping,
    *names: Optional[str],
) -> Optional[ConnectionPlatformConfig]:
    if not mapping:
        return None
    for name in names:
        if name and name in mapping:
            return mapping[name]
    return None


def _details_for_names(
    mapping: DatasourcePlatformMapping, *names: Optional[str]
) -> List[ConnectionPlatformConfig]:
    details: List[ConnectionPlatformConfig] = []
    for name in names:
        detail = _detail_for_names(mapping, name)
        if detail is not None:
            details.append(detail)
    return details


def datasource_for_model_table(
    table: Dict[str, object],
    datasources: List[Datasource],
) -> Optional[Datasource]:
    reference = ModelTableDatasourceRef.from_table(table)
    if reference is None:
        return None
    return matching_datasource(reference.id, reference.name, datasources)


def matching_datasource(
    datasource_id: Optional[str],
    name: Optional[str],
    datasources: List[Datasource],
) -> Optional[Datasource]:
    # Exact id first, else exact name; an ambiguous match resolves to nothing.
    if datasource_id:
        wanted = normalize_object_id(datasource_id)
        by_id = [d for d in datasources if normalize_object_id(d.id) == wanted]
        if by_id:
            return by_id[0] if len(by_id) == 1 else None
    if name:
        by_name = [d for d in datasources if d.name == name]
        return by_name[0] if len(by_name) == 1 else None
    return None


def _schema_with_default(
    platform: str,
    database: Optional[str],
    named_schema: Optional[str],
    default_schema: Optional[str],
) -> Optional[str]:
    if named_schema:
        return named_schema
    if platform == "teradata" and database:
        # Teradata has one namespace, which _schema_slot_default reads from
        # the schema before the database: a default schema there would replace
        # the resolved database (named or a mapping default) instead of
        # filling a gap.
        return None
    return default_schema


def warehouse_context_from_datasource(
    datasource: DatasourceReference,
    env: str,
    mapping: DatasourcePlatformMapping = None,
) -> Optional[WarehouseLineageContext]:
    details = _details_for_names(mapping, datasource.connection_name, datasource.name)
    detail = details[0] if details else None
    platform = (
        detail.platform if detail and detail.platform else None
    ) or datahub_platform_for_datasource(datasource)
    if not platform:
        return None
    # The connection-keyed entry wins, but a datasource-keyed entry can still
    # supply defaults the connection entry leaves unset.
    database = datasource.database_name or next(
        (d.default_database for d in details if d.default_database), None
    )
    return WarehouseLineageContext(
        platform=platform,
        env=(detail.env if detail and detail.env else env),
        platform_instance=detail.platform_instance if detail else None,
        database=database,
        schema=_schema_with_default(
            platform,
            database,
            datasource.schema_name,
            next((d.default_schema for d in details if d.default_schema), None),
        ),
        convert_urns_to_lowercase=(
            detail.convert_urns_to_lowercase if detail else True
        ),
        convert_column_urns_to_lowercase=(
            detail.convert_column_urns_to_lowercase if detail else None
        ),
    )


def warehouse_context_from_mapping(
    detail: ConnectionPlatformConfig, env: str
) -> Optional[WarehouseLineageContext]:
    platform = detail.platform
    if not platform or not platform.strip():
        return None
    return WarehouseLineageContext(
        platform=platform,
        env=detail.env or env,
        platform_instance=detail.platform_instance,
        database=detail.default_database,
        schema=_schema_with_default(
            platform, detail.default_database, None, detail.default_schema
        ),
        convert_urns_to_lowercase=detail.convert_urns_to_lowercase,
        convert_column_urns_to_lowercase=detail.convert_column_urns_to_lowercase,
    )


def warehouse_context_with_connection(
    context: WarehouseLineageContext,
    connection: DatasourceConnection,
    datasource: DatasourceReference,
    mapping: DatasourcePlatformMapping = None,
) -> WarehouseLineageContext:
    detail = _detail_for_names(mapping, connection.name)
    # Names MicroStrategy gives win; then the connection-keyed defaults, which
    # are more specific than the datasource-keyed ones already in the context.
    platform = (
        (detail.platform if detail and detail.platform else None)
        or datahub_platform_for_connection(connection)
        or context.platform
    )
    database = (
        connection.database_name
        or datasource.database_name
        or (detail.default_database if detail else None)
        or context.database
    )
    schema = _schema_with_default(
        platform,
        database,
        connection.schema_name or datasource.schema_name,
        (detail.default_schema if detail else None) or context.schema,
    )
    return WarehouseLineageContext(
        platform=platform,
        env=(detail.env if detail and detail.env else context.env),
        platform_instance=(
            detail.platform_instance if detail else context.platform_instance
        ),
        database=database,
        schema=schema,
        convert_urns_to_lowercase=(
            detail.convert_urns_to_lowercase
            if detail
            else context.convert_urns_to_lowercase
        ),
        convert_column_urns_to_lowercase=(
            detail.convert_column_urns_to_lowercase
            if detail
            else context.convert_column_urns_to_lowercase
        ),
    )


def sql_statement_from_sql_view_entry(entry: Dict[str, object]) -> str:
    for key in ("sqlStatement", "sql", "statement"):
        value = entry.get(key)
        if isinstance(value, str):
            return value
    return ""


def sql_view_dataset_key(entry: Dict[str, object]) -> Optional[str]:
    for key in ("id", "objectId", "datasetId", "dataSetId"):
        value = entry.get(key)
        if value:
            return str(value)
    return None


def sql_view_dataset_name(entry: Dict[str, object]) -> Optional[str]:
    for key in ("name", "title"):
        value = entry.get(key)
        if value:
            return str(value)
    return None


def qualify_table_name(
    table_name: str,
    database: Optional[str] = None,
    schema: Optional[str] = None,
    name_parts: int = MSTR_DEFAULT_QUALIFIED_NAME_PARTS,
) -> str:
    parts = [part for part in table_name.split(".") if part]
    if name_parts <= 2:
        # 2-part platforms (e.g. MySQL) qualify as database.table; they have no
        # schema layer, so the schema/tablePrefix is never part of the native urn.
        if len(parts) == 1 and database:
            return f"{database}.{parts[0]}"
        return ".".join(parts)
    if len(parts) == 1:
        if database and schema:
            return f"{database}.{schema}.{parts[0]}"
        if schema:
            return f"{schema}.{parts[0]}"
    if len(parts) == 2 and database:
        return f"{database}.{parts[0]}.{parts[1]}"
    return table_name


def metric_fact_ids_from_model(model: Dict[str, object]) -> List[str]:
    return _expression_target_ids(model, "fact")


def metric_metric_ids_from_model(model: Dict[str, object]) -> List[str]:
    return _expression_target_ids(model, "metric")


def metric_attribute_ids_from_model(model: Dict[str, object]) -> List[str]:
    return _expression_target_ids(model, "attribute")


def metric_consolidation_ids_from_model(model: Dict[str, object]) -> List[str]:
    return _expression_target_ids(model, "consolidation")


def _expression_target_ids(model: Dict[str, object], subtype: str) -> List[str]:
    object_ids: Set[str] = set()
    for target in _expression_targets(model):
        target_subtype = str(
            target.get("subType") or target.get("subtype") or ""
        ).lower()
        if target_subtype == subtype:
            object_id = _object_id(target)
            if object_id:
                object_ids.add(normalize_object_id(object_id))
    return sorted(object_ids)


def _is_lineage_irrelevant_statement(statement: str) -> bool:
    return bool(MSTR_LINEAGE_IRRELEVANT_STATEMENT_RE.match(statement))


def _lineage_name_tokens(name: str) -> Set[str]:
    return {
        token
        for token in MSTR_NAME_TOKEN_RE.findall(name.upper())
        if len(token) > 1 and token not in MSTR_LINEAGE_STOP_WORDS
    }


def _normalize_source_type(value: Optional[str]) -> Optional[str]:
    if not value:
        return None
    return MSTR_NON_ALNUM_RE.sub("_", value.strip().lower()).strip("_")


def _platform_name_parts(platform: str) -> int:
    return MSTR_PLATFORM_QUALIFIED_NAME_PARTS.get(
        platform, MSTR_DEFAULT_QUALIFIED_NAME_PARTS
    )


def _schema_slot_default(
    platform: str, database: Optional[str], schema: Optional[str]
) -> Optional[str]:
    # Teradata's one namespace often arrives as the database (DATABASE= in the
    # connection string, or default_database); Athena's database is the
    # catalog, which its native names never carry.
    if platform == "teradata":
        return schema or database
    return schema


def _sql_defaults_for_platform(
    context: WarehouseLineageContext,
) -> Tuple[Optional[str], Optional[str]]:
    # Same rule as _qualify_for_platform: on these platforms the table's
    # database is what MicroStrategy calls its schema. The parser fills the
    # schema slot of a bare table name and leaves a schema.table name alone.
    if context.platform in MSTR_SCHEMA_QUALIFIED_PLATFORMS:
        return None, _schema_slot_default(
            context.platform, context.database, context.schema
        )
    if _platform_name_parts(context.platform) <= 2:
        # MySQL-style database.table names have no schema layer, so the
        # database fills the parser's schema slot, as on the model path.
        return None, context.database
    return context.database, context.schema


def _qualify_for_platform(
    table_name: str,
    platform: str,
    database: Optional[str],
    schema: Optional[str],
) -> str:
    if platform in MSTR_SCHEMA_QUALIFIED_PLATFORMS:
        return qualify_table_name(
            table_name,
            database=_schema_slot_default(platform, database, schema),
            name_parts=2,
        )
    return qualify_table_name(
        table_name,
        database=database,
        schema=schema,
        name_parts=_platform_name_parts(platform),
    )


def _min_name_parts(platform: str) -> int:
    return 3 if platform in MSTR_THREE_PART_NAME_PLATFORMS else 2


def qualifies_bare_table_names(context: WarehouseLineageContext) -> bool:
    """Whether a table name with no database or schema of its own gets a
    joinable name from this context's defaults."""
    name = _qualify_for_platform(
        "t", context.platform, context.database, context.schema
    )
    return len(name.split(".")) >= _min_name_parts(context.platform)


def _physical_table_name(
    physical_table: Dict[str, object],
    context: WarehouseLineageContext,
) -> Optional[str]:
    # A logical view's information.name is its MicroStrategy name, not a
    # warehouse table; its upstreams come from its SQL instead.
    if physical_table.get("type") == MSTR_LOGICAL_VIEW_TABLE_TYPE:
        return None
    table_name = _clean_identifier_part(physical_table.get("tableName"))
    if not table_name:
        information = physical_table.get("information")
        if isinstance(information, dict):
            table_name = _clean_identifier_part(information.get("name"))
    if not table_name:
        return None
    # qualify_table_name collapses an empty part ("sales..orders"), which would
    # hide that the name is missing one, so it is checked on the raw name.
    if not all(part.strip() for part in table_name.split(".")):
        return None
    # MicroStrategy's table "namespace" is a logical namespace (e.g.
    # "SALES_DM_1" with a dedup suffix), not the warehouse database, so only
    # the warehouse context supplies one.
    name = _qualify_for_platform(
        table_name,
        context.platform,
        context.database,
        _clean_identifier_part(physical_table.get("tablePrefix")) or context.schema,
    )
    # A name missing a part the platform's native URNs carry (no database on
    # Snowflake, no schema anywhere) would never join. Oracle's are
    # schema.table, so it needs no database. An empty part (".orders",
    # "db..orders") is a missing one too.
    parts = name.split(".")
    if not all(parts) or len(parts) < _min_name_parts(context.platform):
        return None
    return name


def _model_expression_field_names(item: Dict[str, object]) -> List[str]:
    expression = item.get("expression")
    text = ""
    if isinstance(expression, dict):
        text = str(expression.get("text") or "")
    return extract_field_names_from_expression(text)


def extract_field_names_from_expression(expression: str) -> List[str]:
    if not expression.strip():
        return []
    # Quoted text is a literal or an ApplySimple SQL template (its columns are
    # passed as the later arguments), and a name followed by "(" is a function
    # such as ApplySimple or ToNumber, so neither is a column.
    unquoted = MSTR_SQL_QUOTED_TEXT_RE.sub(" ", expression)
    identifiers = [
        match.group(0)
        for match in MSTR_SQL_IDENTIFIER_RE.finditer(unquoted)
        if match.group(0).lower() not in MSTR_SQL_EXPRESSION_KEYWORDS
        and not unquoted[match.end() :].lstrip().startswith("(")
    ]
    return _dedupe_sorted(identifiers)


def _expression_targets(model: Dict[str, object]) -> List[Dict[str, object]]:
    expression = model.get("expression")
    if not isinstance(expression, dict):
        return []
    targets: List[Dict[str, object]] = []
    tokens = expression.get("tokens")
    if not isinstance(tokens, list):
        return targets
    for token in tokens:
        if not isinstance(token, dict):
            continue
        target = token.get("target")
        if isinstance(target, dict):
            targets.append(target)
            continue
        value = token.get("value")
        if isinstance(value, dict):
            targets.append(value)
            continue
        # Some MicroStrategy versions inline the object reference directly on
        # the token instead of nesting it under target/value.
        if token.get("objectId") or token.get("id"):
            targets.append(token)
    return targets


def consolidation_attribute_ids(consolidation_model: Dict[str, object]) -> List[str]:
    """Attribute ids a consolidation's elements are built over.

    Walks each element's expression tree generically (elements_object/
    object_reference/operator nodes all nest arbitrarily) rather than
    modeling the tree shape explicitly, matching _expression_targets' "be
    liberal about where the reference lives" approach.
    """
    object_ids: Set[str] = set()

    def visit(node: object) -> None:
        if isinstance(node, dict):
            attribute = node.get("attribute")
            if isinstance(attribute, dict):
                object_id = _object_id(attribute)
                if object_id:
                    object_ids.add(normalize_object_id(object_id))
            for value in node.values():
                visit(value)
        elif isinstance(node, list):
            for item in node:
                visit(item)

    for element in _coerce_dicts(consolidation_model.get("elements")):
        expression = element.get("expression")
        if isinstance(expression, dict):
            visit(expression.get("tree"))
    return sorted(object_ids)


@dataclass(frozen=True)
class AttributeRelationship:
    parent_attribute_id: str
    child_attribute_id: str
    relationship_table_id: Optional[str]
    relationship_type: Optional[str]


def parse_attribute_relationships(
    response: Dict[str, object],
) -> List[AttributeRelationship]:
    relationships: List[AttributeRelationship] = []
    for entry in _coerce_dicts(response.get("relationships")):
        parent = entry.get("parent")
        child = entry.get("child")
        parent_id = _object_id(parent) if isinstance(parent, dict) else None
        child_id = _object_id(child) if isinstance(child, dict) else None
        if not parent_id or not child_id:
            continue
        table = entry.get("relationshipTable")
        table_id = _object_id(table) if isinstance(table, dict) else None
        relationship_type = entry.get("relationshipType")
        relationships.append(
            AttributeRelationship(
                parent_attribute_id=normalize_object_id(parent_id),
                child_attribute_id=normalize_object_id(child_id),
                relationship_table_id=(
                    normalize_object_id(table_id) if table_id else None
                ),
                relationship_type=(
                    str(relationship_type) if relationship_type else None
                ),
            )
        )
    return relationships


def _form_name(form: Dict[str, object]) -> Optional[str]:
    for key in ("name", "title", "id"):
        value = form.get(key)
        if value:
            return _normalize_lineage_key(str(value))
    form_category = form.get("formCategory")
    if isinstance(form_category, dict):
        value = form_category.get("name")
        if value:
            return _normalize_lineage_key(str(value))
    return None


def unique_derived_object_owners(model_document: Dict[str, object]) -> Dict[str, str]:
    """Map each derived-object id to the single dataset that defines it. Only an entry's
    own id and its ``embeddedObjects`` ids count — ids merely referenced from expression
    trees may be shared-catalog objects and would mis-attribute ownership. Ids seen in more
    than one dataset carry no signal and are dropped. Keys are upper-cased object ids."""
    owners: Dict[str, str] = {}
    shared: Set[str] = set()
    for dataset in _coerce_dicts(model_document.get("datasets")):
        information = dataset.get("information")
        dataset_id = _object_id(information) if isinstance(information, dict) else None
        if not dataset_id:
            continue
        derived_ids: Set[str] = set()
        for derived_entry in _coerce_dicts(
            dataset.get("derivedMetrics")
        ) + _coerce_dicts(dataset.get("derivedAttributes")):
            entry_information = derived_entry.get("information")
            if isinstance(entry_information, dict):
                _add_hex_object_id(entry_information.get("objectId"), derived_ids)
                _add_hex_object_id(entry_information.get("id"), derived_ids)
            for embedded in _coerce_dicts(derived_entry.get("embeddedObjects")):
                _add_hex_object_id(embedded.get("id"), derived_ids)
                _add_hex_object_id(embedded.get("objectId"), derived_ids)
        derived_ids.discard(normalize_object_id(dataset_id))
        for derived_id in derived_ids:
            if derived_id in owners and owners[derived_id] != dataset_id:
                shared.add(derived_id)
            else:
                owners[derived_id] = dataset_id
    for derived_id in shared:
        owners.pop(derived_id, None)
    return owners


def bind_visualization_column_sets(
    dashboard: DashboardDefinition,
    visualization: Visualization,
) -> ColumnSetBinding:
    """Bind each column group of a compound-grid visualization to the dossier
    dataset backing it.

    In multi-cube compound grids, pages are often named by time window and
    datasets by subject and window, while column groups are named by subject.
    Object ids discriminate the subject but not the window (the same metric
    lives in every window's cube), and group names don't reliably
    substring-match dataset names, so binding combines a page-name filter,
    name-token overlap and non-derived member-id containment. A group with no
    unique match stays unbound.

    Column sets whose identifier is empty (no key, no name) or collides with a
    sibling's cannot be stored or looked up unambiguously, so they are reported
    as unbound rather than bound to a guess.
    """
    column_sets = list(visualization.column_sets)
    if not column_sets:
        return ColumnSetBinding({}, [])
    if not dashboard.datasets:
        return ColumnSetBinding(
            {},
            [
                column_set.identifier or f"<unnamed column set {index}>"
                for index, column_set in enumerate(column_sets)
            ],
        )

    identifier_counts: Dict[str, int] = {}
    for column_set in column_sets:
        identifier_counts[column_set.identifier] = (
            identifier_counts.get(column_set.identifier, 0) + 1
        )

    page_candidates = _page_filtered_datasets(dashboard, visualization)
    catalog_ids_by_dataset = {
        dataset.id: dataset.normalized_object_ids() for dataset in page_candidates
    }

    bindings: Dict[str, str] = {}
    unbound: List[ColumnSet] = []
    unbindable: List[ColumnSet] = []
    for column_set in column_sets:
        if not column_set.identifier or identifier_counts[column_set.identifier] > 1:
            unbindable.append(column_set)
            continue
        tokens = _lineage_name_tokens(column_set.name or "")
        name_matches = [
            dataset
            for dataset in page_candidates
            if tokens and tokens.intersection(_lineage_name_tokens(dataset.name))
        ]
        member_ids = _column_set_member_ids(column_set)
        id_matches = [
            dataset
            for dataset in page_candidates
            if member_ids and member_ids <= catalog_ids_by_dataset[dataset.id]
        ]
        # When member ids are known they must agree with a name match, so a
        # shared generic token ("SALES") cannot bind on its own; they also
        # rescue groups whose name matches nothing.
        if member_ids:
            candidates = (
                [dataset for dataset in name_matches if dataset in id_matches]
                if name_matches
                else id_matches
            )
        else:
            candidates = name_matches
        if len(candidates) == 1:
            bindings[column_set.identifier] = candidates[0].id
        else:
            unbound.append(column_set)

    return ColumnSetBinding(
        dataset_id_by_column_set=bindings,
        unbound_column_sets=[
            column_set.identifier or f"<unnamed column set {index}>"
            for index, column_set in enumerate(unbound + unbindable)
        ],
    )


def _page_filtered_datasets(
    dashboard: DashboardDefinition,
    visualization: Visualization,
) -> List[DatasetObject]:
    page = _normalize_lineage_key(visualization.page_name or "")
    if page:
        matches = [
            dataset
            for dataset in dashboard.datasets
            if page in _normalize_lineage_key(dataset.name)
        ]
        if matches:
            return matches
    return list(dashboard.datasets)


def _column_set_member_ids(column_set: ColumnSet) -> Set[str]:
    """Normalized ids of the group's non-derived metric members. Derived
    members are excluded: their ids are visualization-local and can never
    appear in a dataset's catalog."""
    return {
        normalize_object_id(metric.id)
        for metric in column_set.metrics
        if metric.id and not metric.derived
    }


def metric_formula_references(expression_text: str) -> List[str]:
    """Sibling-object names a metric formula references as `{Name}` (Modeling
    API text) or `[Name]` (Strategy Web editor syntax) tokens."""
    return _dedupe_sorted(
        reference.strip()
        for braced, bracketed in MSTR_METRIC_REFERENCE_RE.findall(expression_text)
        for reference in (braced or bracketed,)
        if reference.strip()
    )


def bind_visualizations_by_derived_objects(
    dashboard: DashboardDefinition,
    owner_by_derived_id: Dict[str, str],
) -> int:
    """Set ``visualization.datasets`` from dataset-scoped derived-object ids, ignoring ids
    in any dataset's shared object catalog (they cannot discriminate). Returns the count bound."""
    # Modeling documents and dossier definitions can differ in GUID case.
    dataset_id_by_normalized = {
        normalize_object_id(dataset.id): dataset.id for dataset in dashboard.datasets
    }
    shared_catalog_ids = {
        normalize_object_id(object_id)
        for dataset in dashboard.datasets
        for object_id in dataset.object_ids
    }
    bound = 0
    for visualization in dashboard.visualizations:
        if visualization.datasets or not visualization.object_ids:
            continue
        owners: Set[str] = set()
        for object_id in visualization.object_ids:
            normalized = normalize_object_id(object_id)
            if (
                normalized in owner_by_derived_id
                and normalized not in shared_catalog_ids
            ):
                owners.add(owner_by_derived_id[normalized])
        owners = {
            dataset_id_by_normalized[normalize_object_id(owner)]
            for owner in owners
            if normalize_object_id(owner) in dataset_id_by_normalized
        }
        if owners:
            visualization.datasets = sorted(owners)
            bound += 1
    return bound


def _add_hex_object_id(value: object, out: Set[str]) -> None:
    if isinstance(value, str) and MSTR_HEX_OBJECT_ID_RE.fullmatch(value):
        out.add(normalize_object_id(value))


def _object_id(value: object) -> Optional[str]:
    if not isinstance(value, dict):
        return None
    for key in ("objectId", "id"):
        candidate = value.get(key)
        if candidate:
            return str(candidate)
    return None


def _coerce_dicts(value: object) -> List[Dict[str, object]]:
    if not isinstance(value, list):
        return []
    return [item for item in value if isinstance(item, dict)]


def _append_lineage(
    target: MutableMapping[LineageKey, List[ModelFieldLineage]],
    key: LineageKey,
    lineage: ModelFieldLineage,
) -> None:
    target.setdefault(key, []).append(lineage)


def _normalize_lineage_key(value: str) -> str:
    return MSTR_WHITESPACE_RE.sub(" ", value).strip().lower()


def _clean_identifier_part(value: object) -> Optional[str]:
    if value is None:
        return None
    cleaned = str(value).strip().strip(".")
    return cleaned or None


def _dedupe_sorted(values: Iterable[str]) -> List[str]:
    return sorted(set(values))


def _leaf_identifier(name: str) -> str:
    return name.split(".")[-1].strip('"[]').lower()


def _created_table_leaf_names(statements: List[str]) -> Set[str]:
    names: Set[str] = set()
    for statement in statements:
        match = MSTR_CREATE_TABLE_NAME_RE.match(statement)
        if match:
            names.add(_leaf_identifier(match.group(1)))
    return names


class SqlSourceTable(BaseModel):
    model_config = ConfigDict(frozen=True)

    # Lowercased and unquoted; a part the SQL leaves implicit is None.
    catalog: Optional[str] = None
    schema_name: Optional[str]
    name: str


def sql_source_tables(sql: str, platform: str) -> Optional[Set[SqlSourceTable]]:
    """Tables an engine-generated SQL view reads in `platform`'s dialect,
    without the intermediate tables it creates. None when a statement does not
    parse, so a dialect that cannot read the SQL never narrows the choice."""
    read: Set[SqlSourceTable] = set()
    # Matched on the whole name, so a created temp table never hides a real
    # table of the same leaf name in another schema or database.
    created: Set[SqlSourceTable] = set()
    try:
        dialect = get_dialect_str(platform)
        statements = list(_sql_statements(sql, platform))
        trees = [
            sqlglot.parse_one(statement, dialect=dialect) for statement in statements
        ]
    except (sqlglot.errors.SqlglotError, ValueError):
        # Includes a platform sqlglot has no dialect for.
        return None
    for tree in trees:
        if tree is None:
            return None
        targets = {
            id(node.this if isinstance(node.this, exp.Table) else node.this.this)
            for node in tree.find_all(exp.Create, exp.Insert)
            if isinstance(node.this, (exp.Table, exp.Schema))
        }
        # SELECT ... INTO creates its target, like CREATE TABLE ... AS SELECT.
        into_targets = {
            id(node.this)
            for node in tree.find_all(exp.Into)
            if isinstance(node.this, exp.Table)
        }
        cte_names = {cte.alias_or_name.lower() for cte in tree.find_all(exp.CTE)}
        for table in tree.find_all(exp.Table):
            name = table.name.lower()
            if not name:
                continue
            identity = SqlSourceTable(
                catalog=table.catalog.lower() or None,
                schema_name=table.db.lower() or None,
                name=name,
            )
            if id(table) in into_targets:
                created.add(identity)
                continue
            if id(table) in targets:
                if isinstance(tree, exp.Create):
                    created.add(identity)
                continue
            if not table.db and name in cte_names:
                continue
            read.add(identity)
    return read - created


def model_table_read_by_sql(
    table: Dict[str, object],
    sql_tables: Set[SqlSourceTable],
    database: Optional[str] = None,
) -> bool:
    physical = table.get("physicalTable")
    if not isinstance(physical, dict):
        return False
    name = _clean_identifier_part(physical.get("tableName"))
    if not name:
        return False
    prefix = _clean_identifier_part(physical.get("tablePrefix"))
    leaf = _leaf_identifier(name)
    schema = _leaf_identifier(prefix) if prefix else None
    catalog = database.lower() if database else None
    # A schema or database named on both sides must agree; otherwise the leaf
    # name decides.
    return any(
        sql_table.name == leaf
        and (schema is None or sql_table.schema_name in (None, schema))
        and (catalog is None or sql_table.catalog in (None, catalog))
        for sql_table in sql_tables
    )


# Public reuse surface for other MicroStrategy modules (the semantic-model
# mapper) that need the same object-id/table-name parsing this module already
# does for warehouse lineage, without duplicating it.
def object_id(value: object) -> Optional[str]:
    return _object_id(value)


def coerce_dicts(value: object) -> List[Dict[str, object]]:
    return _coerce_dicts(value)


def model_expression_field_names(item: Dict[str, object]) -> List[str]:
    return _model_expression_field_names(item)


def physical_table_name(
    physical_table: Dict[str, object], context: WarehouseLineageContext
) -> Optional[str]:
    return _physical_table_name(physical_table, context)
