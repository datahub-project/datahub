import copy
import functools
import json
import logging
import re
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, Iterable, List, Optional, Set, Tuple

import sqlglot
import sqlglot.errors
from sqlglot import expressions as sqlglot_exp

from datahub.emitter.mce_builder import (
    make_dataset_urn_with_platform_instance,
    make_schema_field_urn,
)
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.unity.config import UnityCatalogSourceConfig
from datahub.ingestion.source.unity.metric_view_spec import (
    SOURCE_ALIAS,
    SOURCE_KEY,
    MetricViewJoin,
    MetricViewSpec,
    capped_display_name,
    capped_synonyms,
)
from datahub.ingestion.source.unity.proxy_types import Table, TableReference
from datahub.ingestion.source.unity.report import UnityCatalogReport
from datahub.metadata.schema_classes import (
    BrowsePathEntryClass,
    BrowsePathsV2Class,
    ContainerClass,
    DatasetLineageTypeClass,
    DialectClass,
    ERModelRelationshipCardinalityClass,
    FineGrainedLineageClass,
    FineGrainedLineageDownstreamTypeClass,
    FineGrainedLineageUpstreamTypeClass,
    OwnerClass,
    SemanticFieldTypeClass,
    TagAssociationClass,
    UpstreamClass,
    UpstreamLineageClass,
)
from datahub.metadata.urns import (
    DatasetUrn,
    MetricUrn,
    SchemaFieldUrn,
    SemanticModelUrn,
)
from datahub.sdk.metric import Metric
from datahub.sdk.semantic_model import (
    AiContextInput,
    DialectExpressionInput,
    SemanticFieldInput,
    SemanticModel,
    SemanticModelDataset,
    SemanticModelRelationshipInput,
)
from datahub.utilities.urns.error import InvalidUrnError
from datahub.utilities.urns.urn import guess_entity_type

logger = logging.getLogger(__name__)

PLATFORM = "databricks"

MEASURE_REF_RE = re.compile(
    r"\bMEASURE\s*\(\s*([A-Za-z_][A-Za-z0-9_]*)\s*\)", re.IGNORECASE
)

_TIME_TYPE_PREFIXES = ("date", "timestamp")

_JOIN_KEY_DESCRIPTION = (
    "Join key of a metric view join; not a dimension of the metric view."
)

# YAML 1.1 join `cardinality`. `from` is the parent table and `to` the joined
# one, so Databricks' many_to_one is N_ONE.
_JOIN_CARDINALITIES = {
    "many_to_one": ERModelRelationshipCardinalityClass.N_ONE,
    "one_to_many": ERModelRelationshipCardinalityClass.ONE_N,
}
# Databricks documents many_to_one as the default when a join omits it.
_DEFAULT_JOIN_CARDINALITY = ERModelRelationshipCardinalityClass.N_ONE

_SQLGLOT_PARSE_ERRORS = (
    sqlglot.errors.SqlglotError,
    RecursionError,
    ValueError,
    AttributeError,
    TypeError,
)

SourceResolver = Callable[[str, Table], Optional[TableReference]]


@dataclass(frozen=True)
class MetricViewEntityContext:
    """Per-view metadata the source already resolves for its datasets."""

    schema_container_urn: str
    # Platform instance, metastore, catalog and schema entries, in that order.
    parent_browse_path: List[BrowsePathEntryClass]
    owners: Optional[List[OwnerClass]] = None
    tags: Optional[List[TagAssociationClass]] = None
    domain_urn: Optional[str] = None


@dataclass
class _LogicalTable:
    alias: str
    key: str
    parent_key: Optional[str]
    raw_source: Optional[str]
    ref: Optional[TableReference]
    join: Optional[MetricViewJoin] = None
    # Upstreams from Unity Catalog table lineage, used when `ref` cannot be read
    # from the YAML (a subquery or a 1-part name).
    lineage_fallback: List[TableReference] = field(default_factory=list)
    fields: Dict[str, SemanticFieldInput] = field(default_factory=dict)
    # Lowercased column name -> the field whose expression is just that column.
    # Maps a join key or a measure's input column onto the field exposing it.
    column_fields: Dict[str, str] = field(default_factory=dict)
    lineages: List[FineGrainedLineageClass] = field(default_factory=list)


@dataclass
class _ExpressionIssues:
    """Expression problems found while mapping one view, reported once per view."""

    unresolved_qualifiers: Set[str] = field(default_factory=set)
    # (field or measure name, parse error)
    parse_failures: List[Tuple[str, Exception]] = field(default_factory=list)

    def record(self, name: str, parsed: "_ParsedExpression") -> None:
        self.unresolved_qualifiers.update(parsed.unknown_tables)
        if parsed.parse_error is not None:
            self.parse_failures.append((name, parsed.parse_error))


@dataclass
class _ParsedExpression:
    # Keys of the logical tables the expression reads columns from.
    keys: Set[str] = field(default_factory=set)
    # (physical table, column) of each column read, for column-level lineage.
    columns: List[Tuple[TableReference, str]] = field(default_factory=list)
    # (logical table key, lowercased column) of each column read, to point a
    # measure's column lineage at the logical dataset field exposing it.
    key_columns: Set[Tuple[str, str]] = field(default_factory=set)
    # Qualifiers that name neither `source`, a join, nor a struct column of one.
    unknown_tables: Set[str] = field(default_factory=set)
    parse_error: Optional[Exception] = None


@dataclass(frozen=True)
class _ViewIds:
    """Identifiers of the entities one metric view maps to."""

    model_path: str
    model_urn: str
    # Metrics are keyed `<model path>.<view>`, so measures of different views
    # in one schema do not collide.
    metric_path: str


@dataclass(frozen=True)
class _JoinPairs:
    # (parent column, child column) per equality; None when the join cannot be
    # read as a relationship.
    pairs: Optional[List[Tuple[str, str]]]
    # Set when `on` is not valid SQL, as opposed to valid but not usable.
    parse_error: Optional[Exception] = None


@dataclass(frozen=True)
class _ViewRedirect:
    dataset_urns: List[str]
    # Lowercased dimension name -> schemaField URN on the logical dataset holding
    # it. Measures are metrics, not fields, so they have no entry.
    field_urns: Dict[str, str]


class UnityMetricViewSemanticModelMapper:
    """Maps a Unity Catalog metric view onto semanticModel, dataset and metric entities.

    Mirrors the Snowflake semantic view mapping:

    - one ``semanticModel`` per metric view, holding the YAML as its native
      definition and the ``joins`` as relationships;
    - one logical dataset (subtype ``Semantic Model Dataset``) for the ``source``
      table and one per ``joins`` entry, each with upstream lineage to the
      physical table it reads;
    - dimensions as annotated fields on the logical dataset their expression
      reads from;
    - one ``metric`` per measure, upstream of the logical datasets it reads, with
      ``MEASURE(name)`` references as ``derivedFrom`` edges.
    """

    def __init__(
        self,
        *,
        config: UnityCatalogSourceConfig,
        report: UnityCatalogReport,
        platform_instance: Optional[str],
        dataset_urn_builder: Callable[[TableReference], str],
        resolve_source: SourceResolver,
    ) -> None:
        self.config = config
        self.report = report
        self.platform_instance = platform_instance
        self._dataset_urn = dataset_urn_builder
        self._resolve_source = resolve_source
        # The metric view's own dataset URN, which this mode does not emit, ->
        # what lineage pointing at it should point at instead.
        self._redirects: Dict[str, _ViewRedirect] = {}
        # Report updates for the view being mapped, applied only once its
        # entities are built, so a view that fails is not reported as mapped
        # with gaps.
        self._pending_reports: List[Callable[[], None]] = []

    def register_logical_datasets(
        self, view_ref: TableReference, spec: MetricViewSpec
    ) -> None:
        """Point lineage to this view at its logical datasets, before it is mapped.

        Field-level redirects are only known once the view is mapped, so until
        then column lineage from the view is dropped rather than misplaced.
        """
        aliases = [SOURCE_ALIAS] + [join.name for join in spec.joins]
        self._redirects[self._dataset_urn(view_ref)] = _ViewRedirect(
            dataset_urns=[self._logical_dataset_urn(view_ref, a) for a in aliases],
            field_urns={},
        )

    def settle_unmapped_view(
        self, view_ref: TableReference, kept_urns: Optional[List[str]]
    ) -> None:
        """Point lineage to a view that was not mapped at what still exists.

        ``kept_urns`` are the URNs carried forward from the previous run, or
        None when stale removal is off and they cannot be known. Then the
        datasets registered from the view's YAML are kept, if it could be read.
        Lineage to the view is dropped when no logical dataset is known to
        exist: its own dataset URN is never emitted in this mode.
        """
        view_urn = self._dataset_urn(view_ref)
        if kept_urns is None:
            self._redirects.setdefault(
                view_urn, _ViewRedirect(dataset_urns=[], field_urns={})
            )
            return
        self._redirects[view_urn] = _ViewRedirect(
            dataset_urns=sorted(
                urn
                for urn in kept_urns
                if guess_entity_type(urn) == DatasetUrn.ENTITY_TYPE
            ),
            field_urns={},
        )

    def logical_dataset_urns(self, view_ref: TableReference) -> Optional[List[str]]:
        redirect = self._redirects.get(self._dataset_urn(view_ref))
        return redirect.dataset_urns if redirect else None

    def is_redirected(self, dataset_urn: str) -> bool:
        return dataset_urn in self._redirects

    def redirect_lineage(self, lineage: UpstreamLineageClass) -> UpstreamLineageClass:
        """Point upstreams on a semantic-model metric view at its logical datasets.

        Column lineage from a dimension moves to that dimension's field; column
        lineage from a measure is dropped, as a measure is not a dataset field.
        """
        if not any(self.is_redirected(u.dataset) for u in lineage.upstreams):
            return lineage

        upstreams: List[UpstreamClass] = []
        seen: Set[str] = set()
        for upstream in lineage.upstreams:
            redirect = self._redirects.get(upstream.dataset)
            for urn in redirect.dataset_urns if redirect else [upstream.dataset]:
                if urn in seen:
                    continue
                seen.add(urn)
                moved = copy.deepcopy(upstream)
                moved.dataset = urn
                upstreams.append(moved)

        fine_grained: List[FineGrainedLineageClass] = []
        for fgl in lineage.fineGrainedLineages or []:
            columns = [
                urn
                for urn in (self._redirect_field(u) for u in fgl.upstreams or [])
                if urn is not None
            ]
            if columns:
                moved_fgl = copy.deepcopy(fgl)
                moved_fgl.upstreams = columns
                fine_grained.append(moved_fgl)

        redirected = copy.deepcopy(lineage)
        redirected.upstreams = upstreams
        redirected.fineGrainedLineages = (
            fine_grained if lineage.fineGrainedLineages is not None else None
        )
        return redirected

    def _redirect_field(self, schema_field_urn: str) -> Optional[str]:
        parsed = SchemaFieldUrn.from_string(schema_field_urn)
        redirect = self._redirects.get(parsed.parent)
        if redirect is None:
            return schema_field_urn
        return redirect.field_urns.get(parsed.field_path.lower())

    def gen_workunits(
        self,
        table: Table,
        spec: MetricViewSpec,
        context: MetricViewEntityContext,
        table_lineage_upstreams: Optional[List[TableReference]] = None,
    ) -> Iterable[MetadataWorkUnit]:
        view_ref = table.ref
        ids = self._view_ids(view_ref)
        view_name = view_ref.qualified_table_name
        self._pending_reports = []

        logical_tables = self._logical_tables(table, spec)
        if spec.shape_issues:
            self._report_later(
                lambda: self._report_shape_issues(spec, view_name),
            )
        self._attach_lineage_fallback(
            logical_tables, table_lineage_upstreams, view_name
        )
        dataset_urns = {
            key: self._logical_dataset_urn(view_ref, lt.alias)
            for key, lt in logical_tables.items()
        }

        column_types = {c.name.lower(): c.type_text for c in table.columns}

        multi_alias_dimensions: List[str] = []
        expression_issues = _ExpressionIssues()
        for entry in spec.dimensions:
            self._add_dimension(
                entry,
                logical_tables=logical_tables,
                dataset_urns=dataset_urns,
                column_types=column_types,
                view_name=view_name,
                multi_alias_dimensions=multi_alias_dimensions,
                expression_issues=expression_issues,
            )
        # Taken before join keys are added as fields: a key can share a
        # dimension's name on another table, and must not take its properties
        # or its lineage redirect.
        dimension_homes: Dict[str, str] = {
            field_path: key
            for key, lt in logical_tables.items()
            for field_path in lt.fields
        }
        if multi_alias_dimensions:
            self._report_later(
                lambda: self._report_multi_alias_dimensions(
                    multi_alias_dimensions, view_name
                )
            )

        relationships = self._relationships(
            logical_tables, dataset_urns=dataset_urns, view_name=view_name
        )

        model_browse_path = context.parent_browse_path + [
            BrowsePathEntryClass(id=view_ref.table, urn=ids.model_urn)
        ]
        custom_properties = self._dataset_custom_properties(
            spec, logical_tables, dimension_homes=dimension_homes
        )
        datasets = [
            self._logical_dataset(
                lt,
                view_ref=view_ref,
                model_urn=ids.model_urn,
                context=context,
                browse_path=model_browse_path,
                custom_properties=custom_properties[key],
            )
            for key, lt in logical_tables.items()
        ]

        metrics = self._metrics(
            spec=spec,
            table=table,
            logical_tables=logical_tables,
            dataset_urns=dataset_urns,
            ids=ids,
            context=context,
            browse_path=model_browse_path,
            view_name=view_name,
            expression_issues=expression_issues,
        )
        self._report_later(
            lambda: self._report_expression_issues(view_name, expression_issues)
        )

        model = SemanticModel(
            platform=PLATFORM,
            path=ids.model_path,
            id=view_ref.table,
            platform_instance=self.platform_instance,
            name=view_ref.table,
            description=_description(spec.comment) or table.comment,
            created=table.created_at,
            last_modified=table.updated_at,
            native_definition=table.view_definition,
            datasets=datasets,
            relationships=relationships or None,
            owners=context.owners,
            tags=context.tags,
            domain=context.domain_urn,
            extra_aspects=[BrowsePathsV2Class(path=context.parent_browse_path)],
        )

        # Serialized before anything is reported or yielded: the SDK validates
        # the model here, and a view that fails must leave no trace.
        workunits: List[MetadataWorkUnit] = list(model.as_workunits())
        for dataset in datasets:
            workunits.extend(dataset.as_workunits())
        for metric in metrics:
            workunits.extend(metric.as_workunits())

        self._redirects[self._dataset_urn(view_ref)] = _ViewRedirect(
            dataset_urns=[str(ds.urn) for ds in datasets],
            field_urns={
                field_path.lower(): make_schema_field_urn(dataset_urns[key], field_path)
                for field_path, key in dimension_homes.items()
            },
        )
        for report_update in self._pending_reports:
            report_update()
        self._pending_reports = []
        self.report.semantic_models_emitted += 1
        self.report.semantic_model_datasets_emitted += len(datasets)
        self.report.metrics_emitted += len(metrics)
        yield from workunits

    def _report_later(self, report_update: Callable[[], None]) -> None:
        self._pending_reports.append(report_update)

    def _report_shape_issues(self, spec: MetricViewSpec, view_name: str) -> None:
        self.report.num_metric_view_joins_skipped += spec.skipped_joins
        self.report.warning(
            title="Metric view YAML entries skipped",
            message="Parts of the metric view's YAML could not be mapped, so "
            "they are missing from the semantic model.",
            context=f"{view_name}: {'; '.join(spec.shape_issues)}",
        )

    def _report_multi_alias_dimensions(
        self, dimensions: List[str], view_name: str
    ) -> None:
        self.report.num_metric_view_dimensions_on_source_multi_alias += len(dimensions)
        self.report.info(
            title="Metric view dimension reads several joined tables",
            message="A dimension whose expression reads columns from more than "
            "one of the metric view's tables was placed on the `source` logical "
            "dataset, the grain the metric view is computed at. Its column-level "
            "lineage still points at every column it reads.",
            context=f"{view_name}: {sorted(dimensions)}",
        )

    def view_urn_matcher(self, view_ref: TableReference) -> Callable[[str], bool]:
        """True for the URNs this mapper emits for one metric view.

        Covers its semanticModel, its metrics, its logical datasets and their
        fields, but not the view's own dataset, which belongs to the `Metric
        View` path.
        """
        ids = self._view_ids(view_ref)
        # Built the same way as the logical datasets, so platform_instance and
        # env are part of the comparison.
        probe = DatasetUrn.from_string(self._logical_dataset_urn(view_ref, "_"))
        # `<view>.` with the instance; matched as a prefix, since a join name
        # can itself contain dots.
        dataset_prefix = probe.name[: -len("_")]

        def is_logical_dataset(urn: str) -> bool:
            dataset = DatasetUrn.from_string(urn)
            return (
                dataset.platform == probe.platform
                and dataset.env == probe.env
                and dataset.name.startswith(dataset_prefix)
                and len(dataset.name) > len(dataset_prefix)
            )

        def matches(urn: str) -> bool:
            entity_type = guess_entity_type(urn)
            try:
                if entity_type == SemanticModelUrn.ENTITY_TYPE:
                    return urn == ids.model_urn
                if entity_type == MetricUrn.ENTITY_TYPE:
                    return MetricUrn.from_string(urn).path == ids.metric_path
                if entity_type == DatasetUrn.ENTITY_TYPE:
                    return is_logical_dataset(urn)
                # Fields carry the semantic annotations and AI context, and are
                # checkpointed like any other entity.
                if entity_type == SchemaFieldUrn.ENTITY_TYPE:
                    return is_logical_dataset(SchemaFieldUrn.from_string(urn).parent)
            except InvalidUrnError:
                return False
            return False

        return matches

    def _view_ids(self, view_ref: TableReference) -> _ViewIds:
        # The semanticModel key has no platform_instance field, so the instance is
        # part of the path, as the Snowflake source does.
        parts = [
            self.platform_instance,
            view_ref.metastore,
            view_ref.catalog,
            view_ref.schema,
        ]
        model_path = ".".join(part for part in parts if part)
        return _ViewIds(
            model_path=model_path,
            model_urn=str(
                SemanticModelUrn(platform=PLATFORM, path=model_path, id=view_ref.table)
            ),
            metric_path=f"{model_path}.{view_ref.table}",
        )

    def _logical_dataset_urn(self, view_ref: TableReference, alias: str) -> str:
        return make_dataset_urn_with_platform_instance(
            platform=PLATFORM,
            name=self._logical_dataset_name(view_ref, alias),
            platform_instance=self.platform_instance,
            env=self.config.env,
        )

    @staticmethod
    def _logical_dataset_name(view_ref: TableReference, alias: str) -> str:
        # The dataset URN adds platform_instance itself, so it is not part of the
        # name. Matches the naming of the view's own dataset URN.
        return f"{view_ref}.{alias}"

    def _logical_tables(
        self, table: Table, spec: MetricViewSpec
    ) -> Dict[str, _LogicalTable]:
        tables: Dict[str, _LogicalTable] = {
            SOURCE_KEY: _LogicalTable(
                alias=SOURCE_ALIAS,
                key=SOURCE_KEY,
                parent_key=None,
                raw_source=spec.source,
                ref=self._resolve_source(spec.source, table) if spec.source else None,
            )
        }
        for join in spec.joins:
            tables[join.key] = _LogicalTable(
                alias=join.name,
                key=join.key,
                parent_key=join.parent_key,
                raw_source=join.raw_source,
                ref=(
                    self._resolve_source(join.raw_source, table)
                    if join.raw_source
                    else None
                ),
                join=join,
            )
        return tables

    @staticmethod
    def _dataset_custom_properties(
        spec: MetricViewSpec,
        logical_tables: Dict[str, _LogicalTable],
        *,
        dimension_homes: Dict[str, str],
    ) -> Dict[str, Dict[str, str]]:
        """`metric_view.*` properties per logical table key.

        A semantic model has no custom properties, so the view-level ones and
        the measures' (measures are computed at the `source` grain) go on the
        `source` dataset, and each dimension's on the dataset holding it.
        """
        per_field = spec.custom_properties.per_field
        props: Dict[str, Dict[str, str]] = {key: {} for key in logical_tables}
        root = props[SOURCE_KEY]
        root.update(spec.custom_properties.spec_level)
        for entry in spec.measures:
            root.update(per_field.get(entry["name"].lower(), {}))
        for field_path, key in dimension_homes.items():
            props[key].update(per_field.get(field_path.lower(), {}))
        return props

    def _attach_lineage_fallback(
        self,
        logical_tables: Dict[str, _LogicalTable],
        table_lineage_upstreams: Optional[List[TableReference]],
        view_name: str,
    ) -> None:
        unresolved = [lt for lt in logical_tables.values() if lt.ref is None]
        if not unresolved:
            return
        resolved = {str(lt.ref) for lt in logical_tables.values() if lt.ref}
        remaining: Dict[str, TableReference] = {}
        for ref in table_lineage_upstreams or []:
            if str(ref) not in resolved:
                remaining.setdefault(str(ref), ref)
        # Table lineage lists the metric view's upstreams without saying which
        # join read them, so they are only attached when one table is unresolved.
        if len(unresolved) == 1 and remaining:
            unresolved[0].lineage_fallback = [remaining[k] for k in sorted(remaining)]
            return
        aliases = sorted(lt.alias for lt in unresolved)

        def report_missing_upstreams() -> None:
            self.report.num_metric_view_datasets_without_upstreams += len(aliases)
            self.report.warning(
                title="Metric view table has no upstream lineage",
                message="The YAML `source` of these metric view tables is a "
                "subquery or a name that is not 2- or 3-part, and Unity Catalog "
                "table lineage could not say which table each one reads, so their "
                "logical datasets have no upstream lineage.",
                context=f"{view_name}: {aliases}",
            )

        self._report_later(report_missing_upstreams)

    def _add_dimension(
        self,
        entry: Dict[str, Any],
        *,
        logical_tables: Dict[str, _LogicalTable],
        dataset_urns: Dict[str, str],
        column_types: Dict[str, str],
        view_name: str,
        multi_alias_dimensions: List[str],
        expression_issues: _ExpressionIssues,
    ) -> None:
        name: str = entry["name"]
        expr = entry.get("expr")
        expr_str = expr if isinstance(expr, str) else None

        parsed = _ParsedExpression()
        if expr_str:
            parsed = self._parse_expression(expr_str, logical_tables)
            expression_issues.record(name, parsed)
        referenced = parsed.keys
        if len(referenced) == 1:
            key = next(iter(referenced))
        else:
            key = SOURCE_KEY
            if len(referenced) > 1:
                multi_alias_dimensions.append(name)
        target = logical_tables[key]
        if name in target.fields:
            return

        native_type = column_types.get(name.lower(), "")
        target.fields[name] = SemanticFieldInput(
            field_path=name,
            type=native_type,
            semantic_type=SemanticFieldTypeClass.DIMENSION,
            description=_entry_description(entry),
            expression=(
                DialectExpressionInput(
                    expression=expr_str, dialect=DialectClass.DATABRICKS
                )
                if expr_str
                else None
            ),
            is_time_dimension=native_type.lower().startswith(_TIME_TYPE_PREFIXES),
            ai_context=_ai_context(entry),
        )
        column = _bare_column(expr_str, key) if expr_str else None
        if column is not None:
            target.column_fields.setdefault(column, name)

        if self.config.include_column_lineage:
            self._add_lineage(
                target,
                field_path=name,
                downstream_dataset_urn=dataset_urns[key],
                upstream_columns=parsed.columns,
            )

    def _add_lineage(
        self,
        target: _LogicalTable,
        *,
        field_path: str,
        downstream_dataset_urn: str,
        upstream_columns: List[Tuple[TableReference, str]],
    ) -> None:
        if not upstream_columns:
            return
        target.lineages.append(
            FineGrainedLineageClass(
                upstreamType=FineGrainedLineageUpstreamTypeClass.FIELD_SET,
                upstreams=[
                    make_schema_field_urn(self._dataset_urn(ref), column)
                    for ref, column in upstream_columns
                ],
                downstreamType=FineGrainedLineageDownstreamTypeClass.FIELD,
                downstreams=[make_schema_field_urn(downstream_dataset_urn, field_path)],
            )
        )

    def _report_expression_issues(
        self, view_name: str, issues: _ExpressionIssues
    ) -> None:
        if issues.unresolved_qualifiers:
            self.report.num_metric_view_unresolved_qualifiers += len(
                issues.unresolved_qualifiers
            )
            self.report.warning(
                title="Metric view expression references an unknown table",
                message="An expression qualifies a column with a name that is not "
                "`source` or one of the metric view's joins, so DataHub cannot tell "
                "which table the column belongs to, and gives it no column-level "
                "lineage. A struct field of an unqualified column reads the same "
                "way; qualify it with its table (for example "
                "`source.address.city`).",
                context=f"{view_name}: qualifiers="
                f"{sorted(issues.unresolved_qualifiers)!r}",
            )
        for name, error in issues.parse_failures:
            self.report.num_metric_views_expr_parse_failures += 1
            self.report.warning(
                title="Metric view expression could not be parsed",
                message="The expression is not valid SQL, so the tables it reads "
                "are unknown. It is treated as reading `source`.",
                context=f"{view_name}:{name}",
                exc=error,
            )

    def _parse_expression(
        self, expr: str, logical_tables: Dict[str, _LogicalTable]
    ) -> _ParsedExpression:
        """The logical tables and physical columns an expression reads.

        Unqualified columns read `source`. MEASURE(name) references are other
        measures, not columns. A column qualified with a table and then a field
        (`source.address.city`) is a struct field of that table's column.
        """
        try:
            tree = sqlglot.parse_one(
                MEASURE_REF_RE.sub("0", expr), dialect="databricks"
            )
        except _SQLGLOT_PARSE_ERRORS as e:
            return _ParsedExpression(parse_error=e)
        parsed = _ParsedExpression()
        if tree is None:
            return parsed
        seen: Set[Tuple[str, str]] = set()
        for column in tree.find_all(sqlglot_exp.Column):
            qualifier = _table_key((column.table or "").lower())
            parent = _table_key((column.db or "").lower())
            if qualifier in logical_tables:
                key, column_name = qualifier, column.name
            elif column.db and parent in logical_tables:
                key, column_name = parent, column.table
            else:
                parsed.unknown_tables.add(qualifier or parent)
                continue
            parsed.keys.add(key)
            # `COUNT(source.*)` reads the table, not a column named `*`. A
            # struct star (`source.address.*`) still reads its `address` column.
            if qualifier in logical_tables and isinstance(
                column.this, sqlglot_exp.Star
            ):
                continue
            parsed.key_columns.add((key, column_name.lower()))
            ref = logical_tables[key].ref
            # A `source` that is a subquery or an unresolved name has no table
            # to point column lineage at.
            if ref is not None and (str(ref), column_name) not in seen:
                seen.add((str(ref), column_name))
                parsed.columns.append((ref, column_name))
        return parsed

    def _relationships(
        self,
        logical_tables: Dict[str, _LogicalTable],
        *,
        dataset_urns: Dict[str, str],
        view_name: str,
    ) -> List[SemanticModelRelationshipInput]:
        relationships: List[SemanticModelRelationshipInput] = []
        skipped: List[str] = []
        unknown_cardinality: List[str] = []
        for child in logical_tables.values():
            if child.join is None or child.parent_key is None:
                continue
            parent = logical_tables[child.parent_key]
            join_pairs = self._join_column_pairs(parent, child)
            label = f"{parent.alias} -> {child.alias}"
            if join_pairs.parse_error is not None:
                self._report_later(
                    functools.partial(
                        self._report_join_parse_error,
                        view_name,
                        label,
                        join_pairs.parse_error,
                    )
                )
                continue
            pairs = join_pairs.pairs
            if not pairs:
                skipped.append(label)
                continue
            raw_cardinality = child.join.cardinality
            cardinality: Optional[str] = _DEFAULT_JOIN_CARDINALITY
            if raw_cardinality is not None:
                cardinality = _JOIN_CARDINALITIES.get(raw_cardinality.strip().lower())
                if cardinality is None:
                    unknown_cardinality.append(f"{label}: {raw_cardinality}")
            relationships.append(
                SemanticModelRelationshipInput(
                    from_alias=parent.alias,
                    from_columns=[
                        self._join_key_field(parent, parent_col, dataset_urns)
                        for parent_col, _ in pairs
                    ],
                    to_alias=child.alias,
                    to_columns=[
                        self._join_key_field(child, child_col, dataset_urns)
                        for _, child_col in pairs
                    ],
                    name=f"{parent.alias}_to_{child.alias}",
                    cardinality=cardinality,
                )
            )
        if unknown_cardinality:
            self._report_later(
                lambda: self._report_unknown_cardinality(view_name, unknown_cardinality)
            )
        if skipped:
            self._report_later(
                lambda: self._report_skipped_relationships(view_name, skipped)
            )
        return relationships

    def _report_join_parse_error(
        self, view_name: str, label: str, error: Exception
    ) -> None:
        self.report.num_metric_views_expr_parse_failures += 1
        self.report.warning(
            title="Metric view join condition could not be parsed",
            message="A join's `on` condition is not valid SQL, so the join "
            "was left out of the semantic model's relationships.",
            context=f"{view_name}: {label}",
            exc=error,
        )

    def _report_unknown_cardinality(
        self, view_name: str, unknown_cardinality: List[str]
    ) -> None:
        self.report.num_metric_view_unknown_join_cardinality += len(unknown_cardinality)
        self.report.warning(
            title="Unrecognized metric view join cardinality",
            message="A join's `cardinality` is not `many_to_one` or "
            "`one_to_many`, so its relationship is emitted without a "
            "cardinality.",
            context=f"{view_name}: {sorted(unknown_cardinality)}",
        )

    def _report_skipped_relationships(self, view_name: str, skipped: List[str]) -> None:
        self.report.num_metric_view_relationships_skipped += len(skipped)
        self.report.warning(
            title="Metric view join not emitted as a relationship",
            message="A join's `on` condition could not be read as equalities "
            "between columns qualified with the two tables' names (for example "
            "`source.customer_id = customer.id`), and it has no `using` list. "
            "Unqualified columns do not say which table they belong to, so the "
            "join was left out of the semantic model's relationships rather "
            "than guessed. Lineage is not affected.",
            context=f"{view_name}: {sorted(skipped)}",
        )

    @staticmethod
    def _join_column_pairs(parent: _LogicalTable, child: _LogicalTable) -> _JoinPairs:
        assert child.join is not None
        if child.join.using:
            return _JoinPairs(pairs=[(column, column) for column in child.join.using])

        on = child.join.on
        if on is None or not on.strip():
            return _JoinPairs(pairs=None)
        try:
            tree = sqlglot.parse_one(on, dialect="databricks")
        except _SQLGLOT_PARSE_ERRORS as e:
            return _JoinPairs(pairs=None, parse_error=e)
        if tree is None:
            return _JoinPairs(pairs=None)

        parent_qualifiers = {parent.key or SOURCE_ALIAS}
        child_qualifier = child.key
        pairs: List[Tuple[str, str]] = []
        for conjunct in tree.flatten() if isinstance(tree, sqlglot_exp.And) else [tree]:
            if not isinstance(conjunct, sqlglot_exp.EQ):
                return _JoinPairs(pairs=None)
            left, right = conjunct.left, conjunct.right
            if not (
                isinstance(left, sqlglot_exp.Column)
                and isinstance(right, sqlglot_exp.Column)
            ):
                return _JoinPairs(pairs=None)
            left_q, right_q = left.table.lower(), right.table.lower()
            if left_q in parent_qualifiers and right_q == child_qualifier:
                pairs.append((left.name, right.name))
            elif right_q in parent_qualifiers and left_q == child_qualifier:
                pairs.append((right.name, left.name))
            else:
                return _JoinPairs(pairs=None)
        return _JoinPairs(pairs=pairs)

    def _join_key_field(
        self,
        logical_table: _LogicalTable,
        column: str,
        dataset_urns: Dict[str, str],
    ) -> str:
        """Field path for a join key, adding the key as a field when no dimension covers it."""
        existing = logical_table.column_fields.get(column.lower())
        if existing is not None:
            return existing
        # A dimension may already carry the key's name while transforming
        # another column. Reuse it rather than overwrite it with the raw key.
        for field_path in logical_table.fields:
            if field_path.lower() == column.lower():
                return field_path

        # Join keys are columns of the logical table the YAML names in `on` /
        # `using`, but are rarely declared as fields. The relationship needs a
        # field on both sides, so add the key column itself. It is not a
        # dimension: the metric view cannot be grouped by an undeclared column.
        logical_table.fields[column] = SemanticFieldInput(
            field_path=column,
            type="",
            semantic_type=SemanticFieldTypeClass.OTHER,
            description=_JOIN_KEY_DESCRIPTION,
            expression=DialectExpressionInput(
                expression=f"{logical_table.alias}.{column}",
                dialect=DialectClass.DATABRICKS,
            ),
        )
        logical_table.column_fields[column.lower()] = column
        if self.config.include_column_lineage and logical_table.ref is not None:
            self._add_lineage(
                logical_table,
                field_path=column,
                downstream_dataset_urn=dataset_urns[logical_table.key],
                upstream_columns=[(logical_table.ref, column)],
            )
        return column

    def _logical_dataset(
        self,
        logical_table: _LogicalTable,
        *,
        view_ref: TableReference,
        model_urn: str,
        context: MetricViewEntityContext,
        browse_path: List[BrowsePathEntryClass],
        custom_properties: Dict[str, str],
    ) -> SemanticModelDataset:
        upstream_refs = (
            [logical_table.ref]
            if logical_table.ref is not None
            else logical_table.lineage_fallback
        )
        upstreams: Optional[UpstreamLineageClass] = None
        if upstream_refs:
            upstreams = UpstreamLineageClass(
                upstreams=[
                    UpstreamClass(
                        dataset=self._dataset_urn(ref),
                        type=DatasetLineageTypeClass.VIEW,
                    )
                    for ref in upstream_refs
                ],
                fineGrainedLineages=logical_table.lineages or None,
            )
        # A subquery `source` has no table to point lineage at, so keep its SQL as
        # the logical dataset's view definition instead. An unresolved table name
        # (e.g. a one-part `orders`) is not a query, so it is not kept.
        view_definition = (
            logical_table.raw_source
            if logical_table.ref is None
            and logical_table.raw_source
            and _is_query(logical_table.raw_source)
            else None
        )
        name = self._logical_dataset_name(view_ref, logical_table.alias)
        dataset = SemanticModelDataset(
            platform=PLATFORM,
            name=name,
            semantic_model=model_urn,
            alias=logical_table.alias,
            schema=list(logical_table.fields.values()),
            platform_instance=self.platform_instance,
            env=self.config.env,
            view_definition=view_definition,
            upstreams=upstreams,
            owners=context.owners,
            domain=context.domain_urn,
            extra_aspects=[
                ContainerClass(container=context.schema_container_urn),
                BrowsePathsV2Class(path=browse_path),
            ],
        )
        # SemanticModelDataset does not take custom properties in its constructor.
        if custom_properties:
            dataset.set_custom_properties(custom_properties)
        return dataset

    def _measure_fields(
        self,
        key_columns: Set[Tuple[str, str]],
        logical_tables: Dict[str, _LogicalTable],
        dataset_urns: Dict[str, str],
    ) -> Set[str]:
        """schemaField URNs of the logical-dataset fields a measure reads.

        A logical dataset only carries the view's dimensions and join keys, so a
        column that neither exposes has no field to point at. It is counted, not
        warned about: the measure's dataset upstream still covers it.
        """
        fields: Set[str] = set()
        without_field = 0
        for key, column in key_columns:
            field_path = logical_tables[key].column_fields.get(column)
            if field_path is None:
                without_field += 1
            else:
                fields.add(make_schema_field_urn(dataset_urns[key], field_path))
        if without_field:
            self._report_later(lambda: self._count_columns_without_field(without_field))
        return fields

    def _count_columns_without_field(self, count: int) -> None:
        self.report.num_metric_view_measure_columns_without_field += count

    def _metrics(
        self,
        *,
        spec: MetricViewSpec,
        table: Table,
        logical_tables: Dict[str, _LogicalTable],
        dataset_urns: Dict[str, str],
        ids: _ViewIds,
        context: MetricViewEntityContext,
        browse_path: List[BrowsePathEntryClass],
        view_name: str,
        expression_issues: _ExpressionIssues,
    ) -> List[Metric]:
        filter_str = (
            spec.filter.strip() if spec.filter and spec.filter.strip() else None
        )

        metrics: Dict[str, Metric] = {}
        references: Dict[str, List[str]] = {}
        for entry in spec.measures:
            name: str = entry["name"]
            key = name.lower()
            if key in metrics:
                continue
            expr = entry.get("expr")
            expr_str = expr if isinstance(expr, str) and expr.strip() else None
            measure_refs = MEASURE_REF_RE.findall(expr_str) if expr_str else []
            references[key] = measure_refs

            upstream_keys: Set[str] = set()
            # Unset, not [], when column lineage is off, as the logical datasets
            # leave fineGrainedLineages unset. metricUpstreams is written whole
            # either way, so DataHub ends up with no column edges in both cases.
            upstream_fields: Optional[Set[str]] = (
                set() if self.config.include_column_lineage else None
            )
            if expr_str:
                parsed = self._parse_expression(expr_str, logical_tables)
                upstream_keys = parsed.keys
                expression_issues.record(name, parsed)
                if self.config.include_column_lineage:
                    upstream_fields = self._measure_fields(
                        parsed.key_columns, logical_tables, dataset_urns
                    )
                # A measure such as COUNT(1) reads no column but still aggregates
                # the rows of `source`; one built only from other measures reads
                # through them via derivedFrom instead. An expression that does
                # not parse is assumed to read `source`, as its warning says.
                if parsed.parse_error is not None or (
                    not upstream_keys and not measure_refs
                ):
                    upstream_keys = {SOURCE_KEY}

            # The source counted truncations when it built the view's properties.
            display_name = capped_display_name(entry.get("display_name"), None)
            metrics[key] = Metric(
                platform=PLATFORM,
                path=ids.metric_path,
                id=name,
                semantic_model=ids.model_urn,
                platform_instance=self.platform_instance,
                name=display_name or name,
                description=_entry_description(entry),
                created=table.created_at,
                last_modified=table.updated_at,
                expression=(
                    DialectExpressionInput(
                        expression=_measure_expression(
                            expr_str, filter_str, entry.get("window")
                        ),
                        dialect=DialectClass.DATABRICKS,
                    )
                    if expr_str
                    else None
                ),
                upstream_datasets=sorted(dataset_urns[k] for k in upstream_keys),
                upstream_fields=(
                    sorted(upstream_fields) if upstream_fields is not None else None
                ),
                ai_context=_ai_context(entry),
                owners=context.owners,
                domain=context.domain_urn,
                extra_aspects=[BrowsePathsV2Class(path=browse_path)],
            )

        unresolved: Set[str] = set()
        for key, metric in metrics.items():
            derived_from: Dict[str, Metric] = {}
            for ref in references[key]:
                target = metrics.get(ref.lower())
                if target is None:
                    unresolved.add(ref)
                elif target is not metric:
                    derived_from[str(target.urn)] = target
            metric.set_derived_from(
                [derived_from[urn].urn for urn in sorted(derived_from)]
            )
        if unresolved:
            self._report_later(
                lambda: self._report_unresolved_measure_refs(view_name, unresolved)
            )
        return list(metrics.values())

    def _report_unresolved_measure_refs(
        self, view_name: str, unresolved: Set[str]
    ) -> None:
        self.report.num_metric_view_unresolved_measure_refs += len(unresolved)
        self.report.warning(
            title="Unresolved MEASURE() reference in metric view",
            message="A MEASURE() reference does not match any measure defined in "
            "the same metric view, so no derivedFrom edge was emitted for it.",
            context=f"{view_name}: refs={sorted(unresolved)!r}",
        )


def _table_key(qualifier: str) -> str:
    return SOURCE_KEY if qualifier in (SOURCE_KEY, SOURCE_ALIAS) else qualifier


def _is_query(sql: str) -> bool:
    try:
        tree = sqlglot.parse_one(sql, dialect="databricks")
    except _SQLGLOT_PARSE_ERRORS:
        return False
    return isinstance(tree, sqlglot_exp.Query)


def _description(comment: Optional[str]) -> Optional[str]:
    return comment if comment is not None and comment.strip() else None


def _bare_column(expr: str, table_key: str) -> Optional[str]:
    """Lowercased column name when `expr` is just a column of the given logical table.

    Parsed rather than compared as text, so quoting and qualifying the column
    (`order_date`, source.`order_date`) are the same column. A struct field
    (`source.address.city`) is not the column itself.
    """
    try:
        tree = sqlglot.parse_one(expr, dialect="databricks")
    except _SQLGLOT_PARSE_ERRORS:
        return None
    if not isinstance(tree, sqlglot_exp.Column) or tree.db:
        return None
    qualifier = _table_key((tree.table or "").lower())
    return tree.name.lower() if qualifier == table_key else None


def _entry_description(entry: Dict[str, Any]) -> Optional[str]:
    # v1.1 uses `comment`; older YAML uses `description`.
    raw = entry.get("comment") or entry.get("description")
    return raw if isinstance(raw, str) and raw.strip() else None


def _ai_context(entry: Dict[str, Any]) -> Optional[AiContextInput]:
    cleaned = [s.strip() for s in capped_synonyms(entry.get("synonyms"), None)]
    return AiContextInput(synonyms=cleaned) if cleaned else None


def _measure_expression(expr: str, view_filter: Optional[str], window: object) -> str:
    # The view-level filter and a measure's window change what the measure
    # computes, but neither is part of `expr`. They are recorded as trailing
    # comments, as the dbt source does for filters and cumulative windows,
    # rather than rewritten into SQL the source never declared.
    parts = [expr]
    if view_filter:
        parts.append(f"/* filter: {_comment_safe(view_filter)} */")
    if isinstance(window, list) and window:
        rendered = json.dumps(window, separators=(",", ":"), default=str)
        parts.append(f"/* window: {_comment_safe(rendered)} */")
    return " ".join(parts)


def _comment_safe(text: str) -> str:
    return text.replace("*/", "* /")
