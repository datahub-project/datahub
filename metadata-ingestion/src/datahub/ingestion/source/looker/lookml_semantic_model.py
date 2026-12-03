import itertools
from dataclasses import dataclass
from typing import Any, Dict, Iterable, List, Optional, Set, Tuple

import lkml

from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.looker.looker_common import (
    LookerExploreJoin,
    ViewField,
    ViewFieldType,
    gen_project_key,
)
from datahub.ingestion.source.looker.looker_constant import (
    LOOKML_AND_PATTERN,
    LOOKML_JOIN_EQUALITY_PATTERN,
    LOOKML_REFERENCE_PATTERN,
    LOOKML_TEMPLATE_MARKERS,
    METRIC_TAG_ALL,
    SQL_COLUMN_REFERENCE_PATTERN,
)
from datahub.ingestion.source.looker.lookml_config import (
    LookMLSourceConfig,
    LookMLSourceReport,
)
from datahub.metadata.schema_classes import (
    ContainerClass,
    DialectClass,
    ERModelRelationshipCardinalityClass,
    SemanticFieldTypeClass,
)
from datahub.metadata.urns import SemanticModelUrn
from datahub.sdk.metric import Metric
from datahub.sdk.semantic_model import (
    DialectExpressionInput,
    SemanticFieldInput,
    SemanticModel,
    SemanticModelDataset,
    SemanticModelRelationshipInput,
)

# Looker treats a join without `relationship:` as many_to_one.
_DEFAULT_RELATIONSHIP = "many_to_one"
_RELATIONSHIP_TO_CARDINALITY: Dict[str, str] = {
    "many_to_one": ERModelRelationshipCardinalityClass.N_ONE,
    "one_to_many": ERModelRelationshipCardinalityClass.ONE_N,
    "one_to_one": ERModelRelationshipCardinalityClass.ONE_ONE,
    "many_to_many": ERModelRelationshipCardinalityClass.N_N,
}
# Measure types that are one SQL aggregate over the measure's own `sql:`.
_AGGREGATE_TEMPLATES: Dict[str, str] = {
    "sum": "SUM({})",
    "average": "AVG({})",
    "min": "MIN({})",
    "max": "MAX({})",
    "count_distinct": "COUNT(DISTINCT {})",
}
_AGGREGATION_FUNCTIONS: Dict[str, str] = {
    "sum": "SUM",
    "average": "AVG",
    "min": "MIN",
    "max": "MAX",
    "count": "COUNT",
    "count_distinct": "COUNT_DISTINCT",
    "median": "MEDIAN",
}
# LookML type names mapped to names the SDK's SQL type resolver understands.
_DIMENSION_NATIVE_TYPES: Dict[str, str] = {
    "number": "number",
    "distance": "number",
    "duration": "number",
    "yesno": "boolean",
    "time": "timestamp",
    "date": "date",
}
_MEASURE_NON_NUMERIC_TYPES: Dict[str, str] = {
    "string": "string",
    "list": "string",
    "yesno": "boolean",
    "date": "date",
    "time": "timestamp",
}
_TIME_DIMENSION_TYPES = {"time", "date"}
# Rendered SQL is in the connection's dialect; only these have a named Dialect value.
_PLATFORM_DIALECTS: Dict[str, str] = {
    "snowflake": DialectClass.SNOWFLAKE,
    "databricks": DialectClass.DATABRICKS,
}
_MAX_REFERENCE_DEPTH = 5


@dataclass
class LookMLSemanticView:
    name: str
    urn: str
    platform: str
    fields: List[ViewField]

    def field(self, name: str) -> Optional[ViewField]:
        return next((f for f in self.fields if f.name == name), None)

    def primary_key(self) -> Optional[ViewField]:
        return next((f for f in self.fields if f.is_primary_key), None)


@dataclass
class _JoinColumns:
    from_alias: str
    from_columns: List[str]
    to_columns: List[str]


@dataclass(frozen=True)
class _MeasureExpressions:
    # semanticFieldAnnotation applies aggregationFunction on top of the field's
    # expression, so the field holds the pre-aggregation SQL and the Metric the
    # whole aggregate. LookML fallbacks are the same text in both places.
    field: DialectExpressionInput
    metric: DialectExpressionInput
    aggregation: Optional[str]


class LookMLSemanticModelMapper:
    def __init__(
        self, *, config: LookMLSourceConfig, report: LookMLSourceReport
    ) -> None:
        self.config = config
        self.report = report

    def emit(
        self,
        *,
        project_name: str,
        model_name: str,
        explore_dict: Dict[str, Any],
        explores_by_name: Dict[str, Dict[str, Any]],
        views: Dict[str, LookMLSemanticView],
    ) -> Iterable[MetadataWorkUnit]:
        context = f"{model_name}.{explore_dict['name']}"
        explore = self._resolve_extends(
            explore_dict, explores_by_name, context, {explore_dict["name"]}
        )
        explore_name: str = explore["name"]
        # `view_name:` renames the base view's alias; `from:` keeps the explore name.
        base_alias: str = explore.get("view_name") or explore_name
        alias_views: Dict[str, str] = {
            base_alias: explore.get("view_name") or explore.get("from") or explore_name
        }
        joins: List[LookerExploreJoin] = []
        for raw_join in explore.get("joins", []):
            join = LookerExploreJoin.from_lkml_join(raw_join)
            if join is None:
                continue
            joins.append(join)
            alias_views[join.name] = join.from_view or join.name

        if alias_views[base_alias] not in views:
            self.report.num_semantic_models_skipped += 1
            self.report.warning(
                title="LookML explore base view not found",
                message=(
                    "Skipping semantic-model emission for this explore; its base view "
                    "was not ingested by this recipe."
                ),
                context=f"{context} -> {alias_views[base_alias]}",
            )
            return

        resolved: Dict[str, LookMLSemanticView] = {}
        for alias, view_name in alias_views.items():
            view = views.get(view_name)
            if view is None:
                self.report.warning(
                    title="LookML explore joins a view that was not ingested",
                    message="This view is left out of the explore's semantic model.",
                    context=f"{context}.{alias} -> {view_name}",
                )
                continue
            resolved[alias] = view

        explore_measure_context = _explore_measure_context_clauses(explore)
        fields_by_alias: Dict[str, Dict[str, SemanticFieldInput]] = {
            alias: {
                f.name: self._semantic_field(
                    f, view, alias, explore_measure_context=explore_measure_context
                )
                for f in view.fields
                if not f.hidden
            }
            for alias, view in resolved.items()
        }
        relationships: List[SemanticModelRelationshipInput] = []
        for join in joins:
            if join.name not in resolved:
                continue
            relationship = self._relationship(
                join, base_alias, resolved, fields_by_alias, context
            )
            if relationship is not None:
                relationships.append(relationship)

        model_path = f"{project_name}.{model_name}"
        model_urn = str(
            SemanticModelUrn(
                platform=self.config.platform_name, path=model_path, id=explore_name
            )
        )
        platform_detail = self.config.view_platform_detail(project_name)
        container = [
            ContainerClass(
                container=gen_project_key(self.config, project_name).as_urn()
            )
        ]

        datasets: List[SemanticModelDataset] = []
        metrics: List[Metric] = []
        for alias, fields in fields_by_alias.items():
            if not fields:
                continue
            view = resolved[alias]
            dataset = SemanticModelDataset(
                platform=self.config.platform_name,
                name=f"{model_path}.{explore_name}.{alias}",
                semantic_model=model_urn,
                alias=alias,
                schema=list(fields.values()),
                platform_instance=platform_detail.platform_instance,
                env=platform_detail.env,
                # Logical fields keep the view's field names, so lineage is 1:1.
                upstreams={view.urn: {name: [name] for name in fields}},
                extra_aspects=container,
            )
            datasets.append(dataset)
            for field in view.fields:
                if (
                    field.field_type != ViewFieldType.MEASURE
                    or field.hidden
                    or not self._is_metric(field)
                ):
                    continue
                metrics.append(
                    Metric(
                        platform=self.config.platform_name,
                        path=f"{model_path}.{explore_name}.{alias}",
                        id=field.name,
                        semantic_model=model_urn,
                        platform_instance=platform_detail.platform_instance,
                        name=field.label or field.name,
                        description=field.description or None,
                        expression=self._measure_expressions(
                            field,
                            view,
                            alias,
                            explore_measure_context=explore_measure_context,
                        ).metric,
                        upstream_datasets=[str(dataset.urn)],
                    )
                )

        if not datasets:
            self.report.num_semantic_models_skipped += 1
            self.report.warning(
                title="LookML explore has no visible fields",
                message=(
                    "Skipping semantic-model emission for this explore; every field "
                    "of its views is hidden."
                ),
                context=context,
            )
            return

        native_definition = lkml.dump({"explores": [explore]})
        model = SemanticModel(
            platform=self.config.platform_name,
            path=model_path,
            id=explore_name,
            platform_instance=platform_detail.platform_instance,
            name=explore.get("label") or explore_name,
            description=explore.get("description"),
            native_definition=(
                native_definition[: self.config.max_file_snippet_length]
                if native_definition
                else None
            ),
            datasets=datasets,
            relationships=relationships or None,
            extra_aspects=container,
        )
        yield from model.as_workunits()
        for dataset in datasets:
            yield from dataset.as_workunits()
        for metric in metrics:
            yield from metric.as_workunits()

        self.report.semantic_models_emitted += 1
        self.report.semantic_model_datasets_emitted += len(datasets)
        self.report.metrics_emitted += len(metrics)

    def _resolve_extends(
        self,
        explore: Dict[str, Any],
        explores_by_name: Dict[str, Dict[str, Any]],
        context: str,
        seen: Set[str],
    ) -> Dict[str, Any]:
        merged: Dict[str, Any] = {}
        parents = itertools.chain.from_iterable(
            explore.get("extends", explore.get("extends__all", []))
        )
        for parent_name in parents:
            parent = explores_by_name.get(parent_name)
            if parent is None or parent_name in seen:
                self.report.warning(
                    title="LookML explore extends an unknown explore",
                    message=(
                        "The semantic model leaves out what this explore would inherit "
                        "from it."
                    ),
                    context=f"{context} -> {parent_name}",
                )
                continue
            merged = _merge_explores(
                merged,
                self._resolve_extends(
                    parent, explores_by_name, context, seen | {parent_name}
                ),
            )
        own = {k: v for k, v in explore.items() if k not in ("extends", "extends__all")}
        return _merge_explores(merged, own)

    def _is_metric(self, field: ViewField) -> bool:
        if self.config.metric_tag is None:
            return False
        return (
            self.config.metric_tag == METRIC_TAG_ALL
            or self.config.metric_tag in field.tags
        )

    def _semantic_field(
        self,
        field: ViewField,
        view: LookMLSemanticView,
        alias: str,
        *,
        explore_measure_context: Optional[Tuple[str, ...]] = None,
    ) -> SemanticFieldInput:
        is_measure = field.field_type == ViewFieldType.MEASURE
        aggregation: Optional[str] = None
        if is_measure:
            native_type = _MEASURE_NON_NUMERIC_TYPES.get(field.type, "number")
            measure = self._measure_expressions(
                field, view, alias, explore_measure_context=explore_measure_context
            )
            expression = measure.field
            aggregation = measure.aggregation
        else:
            native_type = _DIMENSION_NATIVE_TYPES.get(field.type, "string")
            expression = self._dimension_expression(field, view, alias)
        return SemanticFieldInput(
            field_path=field.name,
            type=native_type,
            semantic_type=(
                SemanticFieldTypeClass.MEASURE
                if is_measure
                else SemanticFieldTypeClass.DIMENSION
            ),
            description=field.description or field.label or None,
            is_part_of_key=field.is_primary_key,
            is_time_dimension=not is_measure and field.type in _TIME_DIMENSION_TYPES,
            aggregation_function=aggregation,
            expression=expression,
        )

    def _dimension_expression(
        self, field: ViewField, view: LookMLSemanticView, alias: str
    ) -> DialectExpressionInput:
        # Looker's default for a dimension without `sql:` is its own column.
        sql = field.sql or f"${{TABLE}}.{field.name}"
        resolved = self._resolve_sql(sql, view, alias, depth=0)
        if resolved is None:
            return DialectExpressionInput(expression=sql, dialect=DialectClass.OTHER)
        return self._sql(resolved, view)

    def _measure_expressions(
        self,
        field: ViewField,
        view: LookMLSemanticView,
        alias: str,
        *,
        explore_measure_context: Optional[Tuple[str, ...]] = None,
    ) -> _MeasureExpressions:
        # A filtered measure, or one under an Explore's sql_always_where/having,
        # rendered without that condition would be a different number under the
        # same name, so it keeps its LookML instead.
        def native_lookml() -> _MeasureExpressions:
            native = DialectExpressionInput(
                expression=_lookml_measure_text(field, explore_measure_context),
                dialect=DialectClass.OTHER,
            )
            return _MeasureExpressions(
                field=native,
                metric=native,
                aggregation=_AGGREGATION_FUNCTIONS.get(field.type),
            )

        if field.filters or explore_measure_context:
            return native_lookml()
        if field.type == "count":
            key = view.primary_key()
            if key is None:
                # `*` so the COUNT aggregation reads as COUNT(*).
                return self._aggregate("*", "COUNT({})", "COUNT", view)
            key_sql = self._resolve_sql(
                key.sql or f"${{TABLE}}.{key.name}", view, alias, depth=0
            )
            if key_sql is None:
                return native_lookml()
            # Looker counts distinct primary keys so join fan-out does not inflate it.
            return self._aggregate(
                key_sql, "COUNT(DISTINCT {})", "COUNT_DISTINCT", view
            )
        template = _AGGREGATE_TEMPLATES.get(field.type)
        if template is None or not field.sql:
            return native_lookml()
        inner = self._resolve_sql(field.sql, view, alias, depth=0)
        if inner is None:
            return native_lookml()
        return self._aggregate(
            inner, template, _AGGREGATION_FUNCTIONS[field.type], view
        )

    def _aggregate(
        self, inner: str, template: str, aggregation: str, view: LookMLSemanticView
    ) -> _MeasureExpressions:
        return _MeasureExpressions(
            field=self._sql(inner, view),
            metric=self._sql(template.format(inner), view),
            aggregation=aggregation,
        )

    @staticmethod
    def _sql(expression: str, view: LookMLSemanticView) -> DialectExpressionInput:
        return DialectExpressionInput(
            expression=expression,
            dialect=_PLATFORM_DIALECTS.get(view.platform, DialectClass.ANSI_SQL),
        )

    # Inlines ${TABLE} and same-view dimensions as Looker compiles them; None when
    # the SQL depends on another view, a measure or Liquid.
    def _resolve_sql(
        self, sql: str, view: LookMLSemanticView, alias: str, *, depth: int
    ) -> Optional[str]:
        if depth > _MAX_REFERENCE_DEPTH or any(
            marker in sql for marker in LOOKML_TEMPLATE_MARKERS
        ):
            return None
        is_single_reference = (
            LOOKML_REFERENCE_PATTERN.fullmatch(sql.strip()) is not None
        )
        substitutions: Dict[str, str] = {}
        for reference in set(LOOKML_REFERENCE_PATTERN.findall(sql)):
            if reference == "TABLE":
                substitutions[reference] = alias
                continue
            view_name, _, field_name = reference.rpartition(".")
            if view_name and view_name != view.name:
                return None
            dimension = view.field(field_name)
            if dimension is None or dimension.field_type == ViewFieldType.MEASURE:
                return None
            inner = self._resolve_sql(
                dimension.sql or f"${{TABLE}}.{dimension.name}",
                view,
                alias,
                depth=depth + 1,
            )
            if inner is None:
                return None
            needs_parens = (
                not is_single_reference
                and SQL_COLUMN_REFERENCE_PATTERN.match(inner) is None
            )
            substitutions[reference] = f"({inner})" if needs_parens else inner
        return LOOKML_REFERENCE_PATTERN.sub(
            lambda match: substitutions[match.group(1)], sql
        ).strip()

    def _relationship(
        self,
        join: LookerExploreJoin,
        base_alias: str,
        resolved: Dict[str, LookMLSemanticView],
        fields_by_alias: Dict[str, Dict[str, SemanticFieldInput]],
        context: str,
    ) -> Optional[SemanticModelRelationshipInput]:
        join_context = f"{context}.{join.name}: {join.sql_on or join.foreign_key}"
        columns = self._join_columns(join, base_alias, resolved)
        if columns is None:
            self.report.warning(
                title="LookML join not mapped to a relationship",
                message=(
                    "Only joins whose sql_on is ANDed equalities between two views, or "
                    "that use foreign_key, become relationships; the joined view is "
                    "still part of the semantic model."
                ),
                context=join_context,
            )
            return None
        if columns.from_alias not in resolved:
            self.report.warning(
                title="LookML join references a view not in the semantic model",
                message=(
                    "Skipping this join as a relationship; sql_on references an alias "
                    "whose view was not ingested."
                ),
                context=join_context,
            )
            return None
        join_fields = [
            (alias, name)
            for alias, names in (
                (columns.from_alias, columns.from_columns),
                (join.name, columns.to_columns),
            )
            for name in names
        ]
        if not all(
            _is_dimension(resolved[alias].field(name)) for alias, name in join_fields
        ):
            self.report.warning(
                title="LookML join references an unknown field",
                message=(
                    "Skipping this join as a relationship; a field in its condition "
                    "is not a dimension of the joined views."
                ),
                context=join_context,
            )
            return None
        # Join keys are often hidden; the relationship still needs them as fields.
        for alias, name in join_fields:
            field = resolved[alias].field(name)
            assert field is not None
            fields_by_alias[alias].setdefault(
                name,
                self._semantic_field(field, resolved[alias], alias),
            )
        relationship = (join.relationship or _DEFAULT_RELATIONSHIP).lower()
        return SemanticModelRelationshipInput(
            from_alias=columns.from_alias,
            from_columns=columns.from_columns,
            to_alias=join.name,
            to_columns=columns.to_columns,
            name=f"{columns.from_alias}_to_{join.name}",
            cardinality=_RELATIONSHIP_TO_CARDINALITY.get(relationship),
        )

    @staticmethod
    def _join_columns(
        join: LookerExploreJoin,
        base_alias: str,
        resolved: Dict[str, LookMLSemanticView],
    ) -> Optional[_JoinColumns]:
        if join.sql_on:
            pairs: List[Tuple[str, str, str]] = []
            for conjunct in LOOKML_AND_PATTERN.split(join.sql_on.strip()):
                match = LOOKML_JOIN_EQUALITY_PATTERN.match(conjunct.strip())
                if match is None:
                    return None
                left_alias, left_field, right_alias, right_field = match.groups()
                if right_alias == join.name and left_alias != join.name:
                    pairs.append((left_alias, left_field, right_field))
                elif left_alias == join.name and right_alias != join.name:
                    pairs.append((right_alias, right_field, left_field))
                else:
                    return None
            if len({from_alias for from_alias, _, _ in pairs}) != 1:
                return None
            return _JoinColumns(
                from_alias=pairs[0][0],
                from_columns=[from_field for _, from_field, _ in pairs],
                to_columns=[to_field for _, _, to_field in pairs],
            )
        if join.foreign_key:
            # foreign_key names a dimension of the base view (or `alias.field`)
            # matched against the joined view's primary key.
            from_alias, _, from_field = join.foreign_key.rpartition(".")
            key = resolved[join.name].primary_key()
            if key is None:
                return None
            return _JoinColumns(
                from_alias=from_alias or base_alias,
                from_columns=[from_field],
                to_columns=[key.name],
            )
        return None


def _is_dimension(field: Optional[ViewField]) -> bool:
    return field is not None and field.field_type != ViewFieldType.MEASURE


def _merge_explores(base: Dict[str, Any], override: Dict[str, Any]) -> Dict[str, Any]:
    merged = {**base, **override}
    joins = {join["name"]: join for join in base.get("joins", [])}
    joins.update({join["name"]: join for join in override.get("joins", [])})
    if joins:
        merged["joins"] = list(joins.values())
    return merged


def _explore_measure_context_clauses(
    explore: Dict[str, Any],
) -> Optional[Tuple[str, ...]]:
    # always_filter is a UI default and may be overridden; only sql_always_* affect values.
    clauses: List[str] = []
    for key in ("sql_always_where", "sql_always_having"):
        value = explore.get(key)
        if not value:
            continue
        sql = value.strip() if isinstance(value, str) else str(value)
        clauses.append(f"{key}: {sql} ;;")
    return tuple(clauses) if clauses else None


def _lookml_text(field: ViewField) -> str:
    lines = [f"type: {field.type}"]
    if field.sql:
        lines.append(f"sql: {field.sql} ;;")
    if field.filters:
        lines.append(field.filters)
    return "\n".join(lines)


def _lookml_measure_text(
    field: ViewField, explore_clauses: Optional[Tuple[str, ...]] = None
) -> str:
    text = _lookml_text(field)
    if not explore_clauses:
        return text
    return "\n".join((text, *explore_clauses))
