import logging
from collections import defaultdict
from dataclasses import dataclass, field, replace
from typing import Any, Callable, Dict, Iterable, List, Optional, Pattern, Set, Tuple

from datahub.emitter.mce_builder import (
    make_dataplatform_instance_urn,
)
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.errors import SdkUsageError
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.dbt.dbt_common import (
    DBT_PLATFORM,
    METRIC_TYPE_RATIO,
    METRIC_TYPE_SIMPLE,
    DBTCommonConfig,
    DBTMetric,
    DBTMetricInput,
    DBTNode,
    DBTSemanticDimension,
    DBTSemanticEntity,
    DBTSemanticMeasure,
    DBTSemanticModelDefinition,
    DBTSourceReport,
    build_meta_mapped_aspects,
)
from datahub.metadata.schema_classes import (
    AiContextClass,
    BrowsePathEntryClass,
    BrowsePathsV2Class,
    DataPlatformInstanceClass,
    DatasetPropertiesClass,
    DialectClass,
    ERModelRelationshipCardinalityClass,
    SchemaMetadataClass,
    SemanticFieldAnnotationClass,
    SemanticFieldTypeClass,
    SemanticModelPropertiesClass,
    StatusClass,
    SubTypesClass,
    _Aspect,
)
from datahub.metadata.urns import MetricUrn, SchemaFieldUrn, SemanticModelUrn
from datahub.sdk.entity import Entity
from datahub.sdk.metric import Metric
from datahub.sdk.semantic_model import (
    DialectExpressionInput,
    SemanticFieldInput,
    SemanticModel,
    SemanticModelDataset,
    SemanticModelRelationshipInput,
)
from datahub.utilities.mapping import Constants, OperationProcessor

logger = logging.getLogger(__name__)

# A dbt project's semantic layer is modelled as a single semanticModel whose
# `path` carries the project. A constant id keeps `id` free for any future
# sub-project scoping, matching MicroStrategy's _SEMANTIC_MODEL_ID.
SEMANTIC_MODEL_ID = "semantic_layer"

# MDX / TABLEAU / MAQL are BI-tool dialects and can never be a dbt adapter.
_TARGET_PLATFORM_TO_DIALECT: Dict[str, str] = {
    "snowflake": DialectClass.SNOWFLAKE,
    "databricks": DialectClass.DATABRICKS,
    "spark": DialectClass.DATABRICKS,
}

_SEMANTIC_MODEL_DEPENDS_ON_PREFIX = "semantic_model."
_METRIC_DEPENDS_ON_PREFIX = "metric."

# Everything this mapper is allowed to add to a dataset the ordinary dbt path
# already emitted, as an allow-list rather than a deny-list.
#
# That path owns datasetProperties (with the dbt provenance: dbt_unique_id,
# dbt_file_path, language), schemaMetadata, subTypes, status,
# dataPlatformInstance, tags, owners and upstreamLineage, and runs them through
# write_semantics so a PATCH run merges with server-side edits. Re-emitting any
# of them from here would be a plain UPSERT of a much thinner aspect and would
# silently undo all of that. The SDK's SemanticModelDataset builds most of them,
# so its MCPs are filtered down to these.
#
# Field-anchored aspects are named too, not matched on the schemaField urn
# prefix: the dbt path also writes schemaField-anchored aspects of its own
# (structuredProperties, from column_meta_mapping), so "anchored on a field"
# is not on its own a safe proxy for "nothing else writes this". If a future
# SDK version adds a field aspect, it is dropped here until it is named -
# which is the right way round, since dropping is recoverable and overwriting
# a dbt-written aspect is not.
_ADDITIVE_DATASET_ASPECTS = frozenset({SemanticModelPropertiesClass.ASPECT_NAME})
_ADDITIVE_FIELD_ASPECTS = frozenset(
    {SemanticFieldAnnotationClass.ASPECT_NAME, AiContextClass.ASPECT_NAME}
)

# What the SDK is known to build and this mapper deliberately drops, so that
# anything outside both sets is a new aspect nobody has decided about and is
# worth telling the operator we dropped.
_DBT_PATH_OWNED_DATASET_ASPECTS = frozenset(
    {
        DatasetPropertiesClass.ASPECT_NAME,
        SchemaMetadataClass.ASPECT_NAME,
        SubTypesClass.ASPECT_NAME,
        StatusClass.ASPECT_NAME,
        DataPlatformInstanceClass.ASPECT_NAME,
    }
)

_SCHEMA_FIELD_URN_PREFIX = f"urn:li:{SchemaFieldUrn.ENTITY_TYPE}:"


def _accumulation_note(metric_definition: DBTMetric) -> Optional[str]:
    """How a cumulative metric accumulates, for the expression comment.

    Without it a cumulative metric's expression is the aggregation it is built
    on - identical to the simple metric over the same measure, so a 7-day
    running total and a plain total read the same.
    """
    if metric_definition.window:
        return f"cumulative over {metric_definition.window}"
    if metric_definition.grain_to_date:
        return f"cumulative to date by {metric_definition.grain_to_date}"
    return None


def _input_note(
    metric_input: DBTMetricInput, label: Optional[str] = None, with_filter: bool = True
) -> Optional[str]:
    """What an expression leaves out about one input, for the expression comment.

    `revenue_last_month` in an `expr` is an alias that only the metric defines,
    and an offset or a filter on an input appears nowhere in the expression.
    None for an input that is just the metric it names.
    """
    label = label or metric_input.alias or metric_input.name
    details = []
    if metric_input.offset_window:
        details.append(f"offset_window {metric_input.offset_window}")
    if metric_input.offset_to_grain:
        details.append(f"offset_to_grain {metric_input.offset_to_grain}")
    if with_filter and metric_input.filter:
        details.append(f"filtered: {metric_input.filter}")
    if not details and metric_input.alias in (None, "", metric_input.name):
        return None
    return f"{label} = {', '.join([metric_input.name, *details])}"


def _join_notes(notes: Iterable[Optional[str]]) -> Optional[str]:
    return "; ".join(note for note in notes if note) or None


def _metric_subtype(metric_type: str) -> str:
    """Title-case dbt's metric type for display, e.g. "cumulative" -> Cumulative.

    metricInfo has no field for the metric type, and dropping it would make a
    ratio, a derived metric and a plain sum indistinguishable in search. dbt
    documents the set as conversion, cumulative, derived, ratio and simple; an
    unrecognized value is passed through title-cased rather than dropped, so a
    future dbt type still classifies something.
    """
    return metric_type.replace("_", " ").title()


@dataclass(frozen=True)
class _JoinTarget:
    """A resolved join target: the owning dataset's alias and its field path."""

    alias: str
    field_path: str


@dataclass
class _ResolvedMetricInputs:
    """A metric's inputs, split by what they turned out to reference."""

    metric_urns: List[str] = field(default_factory=list)
    measure_names: List[str] = field(default_factory=list)


@dataclass(frozen=True)
class _MetricComputation:
    """How a metric is computed, plus any predicate that constrains it.

    The predicate is held apart from the expression so a filter on the measure
    input and the metric's own filter can land in one `FILTER (WHERE ...)`
    clause; emitting a clause per filter would not be valid SQL.
    """

    expression: str
    measure_predicate: Optional[str] = None
    # Appended as a trailing SQL comment, after any FILTER clause.
    annotation: Optional[str] = None
    # False for a ratio or an author-written expr: SQL's FILTER clause attaches
    # to an aggregate call, so hanging one off `a / b` reads as constraining `b`
    # alone when dbt applies the filter to the whole metric.
    takes_filter_clause: bool = True


@dataclass(frozen=True)
class _MeasureLocation:
    """Where a measure lives, its column there, and how it aggregates."""

    dataset_urn: str
    field_path: str
    expression: Optional[str]


@dataclass
class _MeasureIndex:
    """Measure lookups a top-level metric needs, keyed by casefolded name.

    Two levels, because a measure name is unique only within its semantic
    model: `by_model` resolves a metric that names its owning model in
    `depends_on` (dbt always does for a metric built on a measure), and
    `by_name` is the project-wide fallback for anything that does not.
    """

    by_name: Dict[str, _MeasureLocation] = field(default_factory=dict)
    by_model: Dict[str, Dict[str, _MeasureLocation]] = field(default_factory=dict)
    dataset_urn_by_dbt_name: Dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class _AnnotatedFields:
    """The fields that were annotated, and the measures among them.

    `measures` is exactly the subset of the model's measures that became a
    measure field. Anything unnamed, or dropped as a duplicate of an entity or
    dimension, is absent - so building metrics from this list rather than from
    the raw definition keeps two things out: a metric whose urn id would be
    empty (`MetricUrn` rejects that with an `InvalidUrnError`, which is not an
    `SdkUsageError` and would abort the run), and a metric whose synthesized
    expression references a field path the dataset does not carry.
    """

    fields: Dict[str, SemanticFieldInput]
    measures: List[DBTSemanticMeasure]


@dataclass(frozen=True)
class _MeasureSource:
    """A semantic model's annotated measures (see `_AnnotatedFields`), for
    resolving metric lineage."""

    node: DBTNode
    dataset_urn: str
    alias: str
    measures: List[DBTSemanticMeasure]


@dataclass(frozen=True)
class _PreparedModel:
    """One dbt semantic model, resolved into everything emission needs."""

    node: DBTNode
    definition: DBTSemanticModelDefinition
    alias: str
    fields: Dict[str, SemanticFieldInput]
    measures: List[DBTSemanticMeasure]
    dataset: SemanticModelDataset


class DbtSemanticModelMapper:
    """Maps dbt semantic models and metrics to first-class DataHub entities.

    One `semanticModel` per dbt project holding the join relationships, one
    `metric` per `create_metric` measure and per top-level `metrics:` entry,
    and - layered onto the dataset the connector already emits for each dbt
    semantic model - the aspects that make it a semantic-model dataset.

    The dataset urn is untouched, and so is every aspect the ordinary dbt path
    writes for it: see `_ADDITIVE_DATASET_ASPECTS`.
    """

    def __init__(
        self,
        *,
        config: DBTCommonConfig,
        report: DBTSourceReport,
        project_name: str,
        platform_instance: Optional[str],
        meta_processor: OperationProcessor,
        compiled_owner_extraction_pattern: Optional[Pattern[str]],
        merge_with_server_aspects: Optional[
            Callable[[str, List[_Aspect]], None]
        ] = None,
    ) -> None:
        self.config = config
        # Set under write_semantics PATCH: merges ownership, tags and terms
        # with the server's in place, as the dbt node path does.
        self.merge_with_server_aspects = merge_with_server_aspects
        # The source's own, so a rule maps a metric's meta exactly as it maps
        # a model's.
        self.meta_processor = meta_processor
        self.compiled_owner_extraction_pattern = compiled_owner_extraction_pattern
        self.report = report
        self.project_name = project_name
        self.platform_instance = platform_instance
        self.path = self._build_path(platform_instance, project_name)
        self.model_urn = str(
            SemanticModelUrn(
                platform=DBT_PLATFORM, path=self.path, id=SEMANTIC_MODEL_ID
            )
        )
        self.dialect = _TARGET_PLATFORM_TO_DIALECT.get(
            (config.target_platform or "").lower(), DialectClass.ANSI_SQL
        )

    @staticmethod
    def _build_path(platform_instance: Optional[str], project_name: str) -> str:
        # semanticModelKey/metricKey have no platform_instance field, so the
        # instance is folded into the path. DataHub's documented multi-project
        # dbt setup sets platform_instance to the project name, so avoid
        # emitting "analytics.analytics" in that (common) case.
        if not platform_instance:
            return project_name
        if platform_instance == project_name:
            return platform_instance
        return f"{platform_instance}.{project_name}"

    def emit(
        self,
        *,
        semantic_model_nodes: List[DBTNode],
        metric_definitions: List[DBTMetric],
        filtered_semantic_model_nodes: List[DBTNode],
        filtered_metric_names: Dict[str, str],
    ) -> Iterable[MetadataWorkUnit]:
        """Emit the semantic-model layer.

        Deliberately takes no view of the rest of the manifest: the dataset
        this layer annotates, and its lineage to the dbt model it sits on, are
        already emitted by the ordinary dbt path.

        `filtered_semantic_model_nodes` are the semantic models
        `node_name_pattern` filtered out. They are neither annotated nor part
        of the semanticModel, but a metric built on one keeps its lineage to
        it, as any other dbt node keeps its lineage to a filtered upstream.
        `filtered_metric_names` maps the casefolded name of each metric it
        filtered out to its declared name. None is emitted, including from a
        `create_metric` measure of the same name, but a metric built on one
        keeps its `derivedFrom` edge to it.
        """
        models = self._prepare(semantic_model_nodes)
        if not models:
            if semantic_model_nodes or metric_definitions:
                self.report.warning(
                    title="No dbt semantic models could be emitted",
                    message="No semanticModel or metric entities were produced, "
                    "and no dataset was annotated. Metrics hang off a semantic "
                    "model, so none can be emitted either. The datasets "
                    "themselves are unaffected.",
                    context=self.project_name,
                )
            return

        relationships = self._relationships(models)
        metrics = self._metrics(
            models,
            metric_definitions,
            filtered_semantic_model_nodes=filtered_semantic_model_nodes,
            filtered_metric_names=filtered_metric_names,
        )

        model = SemanticModel(
            platform=DBT_PLATFORM,
            path=self.path,
            id=SEMANTIC_MODEL_ID,
            platform_instance=self.platform_instance,
            name=self.project_name,
            datasets=[prepared.dataset for prepared in models],
            relationships=relationships or None,
            extra_aspects=self._common_aspects(),
        )

        # The SDK validates strictly at as_mcps() time and raises SdkUsageError
        # on a bad alias or an unresolvable join column. Materialize up front so
        # a modelling problem degrades rather than aborting the run - but only
        # SdkUsageError: any other exception is a bug in this mapper and must
        # surface as a crash rather than be laundered into a warning.
        try:
            workunits = list(model.as_workunits())
        except SdkUsageError as e:
            # The semanticModel carries the relationships and owns every
            # dataset's membership, so losing it makes the whole layer useless.
            self.report.failure(
                title="Failed to emit dbt semantic model entities",
                message="No semanticModel or metric entities were emitted for "
                "this project, and no dataset was annotated. The datasets "
                "themselves are unaffected. Fix the reported modelling "
                "problem, or set emit_semantic_model_entities to false.",
                context=f"dbt project {self.project_name}",
                exc=e,
            )
            # Everything built for this project is now dropped. Counted so the
            # report still reconciles: from_measures + from_manifest ==
            # emitted + dropped.
            self.report.num_semantic_model_datasets_dropped += len(models)
            self.report.num_metrics_dropped += len(metrics)
            return

        annotated_datasets = 0
        for prepared in models:
            # Per-entity, so one unrepresentable dataset does not cost the
            # whole project.
            dataset_workunits = self._dataset_annotation_workunits(prepared)
            if dataset_workunits is None:
                self.report.num_semantic_model_datasets_dropped += 1
                continue
            workunits.extend(dataset_workunits)
            annotated_datasets += 1

        emitted_metrics = 0
        for metric in metrics:
            entity_workunits = self._entity_workunits(metric, f"metric {metric.urn}")
            if entity_workunits is None:
                self.report.num_metrics_dropped += 1
                continue
            workunits.extend(entity_workunits)
            emitted_metrics += 1

        # Counted before yielding, so the report is accurate even if the
        # pipeline stops part-way through the stream.
        self.report.num_semantic_model_entities_emitted += 1
        self.report.num_semantic_model_datasets_annotated += annotated_datasets
        self.report.num_semantic_model_relationships_emitted += len(relationships)
        self.report.num_metrics_emitted += emitted_metrics

        yield from workunits

    def _entity_workunits(
        self, entity: Entity, context: str
    ) -> Optional[List[MetadataWorkUnit]]:
        try:
            return list(entity.as_workunits())
        except SdkUsageError as e:
            self.report.warning(
                title="Failed to emit a dbt semantic model entity",
                message="Skipping this entity; the rest of the project's "
                "semantic model is still emitted.",
                context=context,
                exc=e,
            )
            return None

    def _dataset_annotation_workunits(
        self, prepared: _PreparedModel
    ) -> Optional[List[MetadataWorkUnit]]:
        """The semantic-model aspects to layer onto an already-emitted dataset.

        See `_ADDITIVE_DATASET_ASPECTS` for why the SDK's dataset-anchored
        aspects are filtered rather than emitted wholesale.
        """
        try:
            mcps = prepared.dataset.as_mcps()
        except SdkUsageError as e:
            self.report.warning(
                title="Failed to annotate a dbt semantic model dataset",
                message="Skipping this dataset's semantic-model aspects; the "
                "dataset itself is emitted as usual, and the rest of the "
                "project's semantic model is still emitted.",
                context=f"semantic model {prepared.node.dbt_name}",
                exc=e,
            )
            return None
        return [
            MetadataWorkUnit(id=MetadataWorkUnit.generate_workunit_id(mcp), mcp=mcp)
            for mcp in mcps
            if self._is_additive(mcp)
        ]

    def _is_additive(self, mcp: MetadataChangeProposalWrapper) -> bool:
        entity_urn = mcp.entityUrn or ""
        allowed = (
            _ADDITIVE_FIELD_ASPECTS
            if entity_urn.startswith(_SCHEMA_FIELD_URN_PREFIX)
            else _ADDITIVE_DATASET_ASPECTS
        )
        if mcp.aspectName in allowed:
            return True
        if mcp.aspectName not in _DBT_PATH_OWNED_DATASET_ASPECTS:
            # An aspect in neither set is one a newer SDK started producing and
            # nobody has decided about. Dropped, but not silently.
            self.report.warning(
                title="Unrecognized dbt semantic model aspect was not emitted",
                message="The DataHub SDK produced an aspect this connector has "
                "not vetted as safe to layer onto an already-emitted dbt "
                "dataset, so it was dropped rather than risk overwriting what "
                "the dbt path wrote.",
                context=f"{mcp.aspectName} on {entity_urn}",
            )
        return False

    def _common_aspects(self) -> List[BrowsePathsV2Class]:
        """Browse path for the entities this mapper emits.

        Needed because neither `semanticModel` nor `metric` has a `container`
        aspect in the entity registry - containers model the *physical*
        organization of an asset (database, schema), and these are logical. So
        the usual route, AutoBrowsePathV2Processor deriving a path from the
        container hierarchy, is closed to them, and without an explicit aspect
        GMS falls back to BrowsePathV2Utils, which puts anything that is not a
        dataset/chart/dashboard/dataJob into a literal "Default" folder.

        Flat under the project, unlike Snowflake's db/schema/view nesting: dbt
        emits exactly one semanticModel per project, so a `<project>/<model>`
        level would partition identically to `<project>` and only add a step.

        TODO: dbt emits no containers at all, so every dbt entity - not just
        these - relies on the GMS fallback for its browse path (which happens
        to work for datasets, whose dotted name it can split). Giving the
        connector a real container hierarchy is a broader change than this
        feature and is deliberately left out of it.
        """
        instance = self.platform_instance
        entries: List[BrowsePathEntryClass] = []
        if instance:
            entries.append(
                BrowsePathEntryClass(
                    id=instance,
                    urn=make_dataplatform_instance_urn(DBT_PLATFORM, instance),
                )
            )
        # Same fold as _build_path: the documented multi-project dbt setup sets
        # platform_instance to the project name, and a second identical level
        # would partition nothing. Keep the instance entry, which carries the
        # dataPlatformInstance urn the project-only entry has no equivalent of.
        if instance != self.project_name:
            entries.append(BrowsePathEntryClass(id=self.project_name))
        return [BrowsePathsV2Class(path=entries)]

    def _prepare(self, semantic_model_nodes: List[DBTNode]) -> List[_PreparedModel]:
        """Resolve each semantic model into everything downstream steps need.

        Sorted by dbt_name so alias and metric deduplication is stable across
        runs rather than dependent on manifest iteration order.
        """
        nodes = sorted(
            (node for node in semantic_model_nodes if self._has_definition(node)),
            key=lambda node: node.dbt_name,
        )
        alias_by_dbt_name = self._build_aliases(nodes)

        models: List[_PreparedModel] = []
        for node in nodes:
            definition = node.semantic_model_def
            if definition is None:
                continue  # unreachable: filtered by _has_definition
            alias = alias_by_dbt_name[node.dbt_name]
            annotated = self._semantic_fields(node, definition)
            fields = annotated.fields
            if not fields:
                self.report.warning(
                    title="dbt semantic model has no usable fields",
                    message="Skipping this semantic model's semantic-model "
                    "aspects; it declares no entities, dimensions or measures "
                    "that could be annotated. The dataset itself is emitted as "
                    "usual.",
                    context=node.dbt_name,
                )
                self.report.semantic_models_skipped.append(node.dbt_name)
                continue
            try:
                # Deliberately minimal. `name` reproduces the urn the dbt path
                # already emitted for this node, and nothing else the Dataset
                # builder can set is passed, because every other aspect belongs
                # to that path. See `_ADDITIVE_DATASET_ASPECTS`.
                dataset = SemanticModelDataset(
                    platform=DBT_PLATFORM,
                    name=self._dataset_name(node),
                    semantic_model=self.model_urn,
                    alias=alias,
                    schema=list(fields.values()),
                    platform_instance=self.platform_instance,
                    env=self.config.env,
                )
            except SdkUsageError as e:
                # The SDK validates here as well as at emit time, so one
                # unrepresentable model must not cost the project the rest.
                self.report.warning(
                    title="Could not build a dbt semantic model dataset",
                    message="Skipping this semantic model's semantic-model "
                    "aspects; the dataset itself is emitted as usual.",
                    context=node.dbt_name,
                    exc=e,
                )
                self.report.semantic_models_skipped.append(node.dbt_name)
                self.report.num_semantic_model_datasets_dropped += 1
                continue
            models.append(
                _PreparedModel(
                    node=node,
                    definition=definition,
                    alias=alias,
                    fields=fields,
                    measures=annotated.measures,
                    dataset=dataset,
                )
            )
        return models

    def _dataset_name(self, node: DBTNode) -> str:
        """The dataset name the connector already emitted for this node.

        Reuses DBTNode.get_db_fqn and its casing rule rather than restating
        them, so the annotated urn cannot drift from the emitted one.
        """
        db_fqn = node.get_db_fqn()
        return db_fqn.lower() if node.convert_urns_to_lowercase else db_fqn

    def _has_definition(self, node: DBTNode) -> bool:
        definition = node.semantic_model_def
        if definition is None or definition.has_no_fields():
            self.report.warning(
                title="dbt semantic model has no definition",
                message="Skipping this semantic model's semantic-model "
                "aspects; its entities, dimensions and measures are all absent "
                "or empty. The dataset itself is emitted as usual.",
                context=node.dbt_name,
            )
            self.report.semantic_models_skipped.append(node.dbt_name)
            return False
        return True

    def _build_aliases(
        self,
        nodes: List[DBTNode],
        taken_aliases: Iterable[str] = (),
        report_issues: bool = True,
    ) -> Dict[str, str]:
        """Assign a unique alias per semantic model.

        The alias is the join identity in relationships and the qualifier in
        every synthesized expression, and the SDK raises when two attached
        datasets share one. Two semantic models can share a `name` across dbt
        packages, so disambiguate with the package name and then a numeric
        suffix.

        Uniqueness is checked in the same case space the dataset urn uses:
        with convert_urns_to_lowercase, "Orders" and "orders" are distinct
        aliases but would collide on one urn.

        `report_issues=False` is for semantic models node_name_pattern filtered
        out: the user excluded them, so nothing about them is reported.
        """
        aliases: Dict[str, str] = {}

        def key(alias: str) -> str:
            return alias.lower() if self.config.convert_urns_to_lowercase else alias

        taken: Set[str] = {key(alias) for alias in taken_aliases}

        for node in nodes:
            candidates = [node.name]
            if node.dbt_package_name:
                candidates.append(f"{node.dbt_package_name}_{node.name}")
            alias = next(
                (c for c in candidates if c and c.strip() and key(c) not in taken), None
            )
            if alias is None:
                base = node.name if node.name and node.name.strip() else node.dbt_name
                suffix = 2
                while key(f"{base}_{suffix}") in taken:
                    suffix += 1
                alias = f"{base}_{suffix}"
            if alias != node.name and report_issues:
                self.report.warning(
                    title="dbt semantic model did not get its own name as alias",
                    message="This semantic model's name was blank or already "
                    "taken by another semantic model, so it was given a "
                    "disambiguated alias. Relationships and expressions refer "
                    "to it by that alias, not by its name.",
                    context=f"{node.dbt_name} -> {alias}",
                )
            taken.add(key(alias))
            aliases[node.dbt_name] = alias
        return aliases

    def _semantic_fields(
        self,
        node: DBTNode,
        definition: DBTSemanticModelDefinition,
        report_issues: bool = True,
    ) -> _AnnotatedFields:
        """Build the annotated field set, keyed by field path.

        dbt only enforces name uniqueness within each of entities/dimensions/
        measures, so a name can repeat across the three kinds. The SDK raises
        on a duplicate field_path, so dedupe here with entities > dimensions >
        measures precedence - the same precedence
        `convert_semantic_model_fields_to_columns` gives the dataset's schema,
        so the annotations line up with the columns that are already there.

        `type` on each spec only reaches the schemaMetadata the SDK builds,
        which is filtered out (`_ADDITIVE_DATASET_ASPECTS`) because the dbt
        path already emitted that aspect. It is still set to the same
        `entity:`/`dimension:`/`measure:` string that path uses, so the two
        representations cannot disagree if the schema is ever emitted.

        `report_issues=False` skips reporting fields that are dropped, as for
        `_build_aliases`.
        """
        fields: Dict[str, SemanticFieldInput] = {}

        for entity in definition.entities:
            self._add_field(
                fields,
                node,
                entity.name,
                "entity",
                self._entity_field(entity),
                report_issues,
            )
        for dimension in definition.dimensions:
            self._add_field(
                fields,
                node,
                dimension.name,
                "dimension",
                self._dimension_field(dimension),
                report_issues,
            )
        measures = [
            measure
            for measure in definition.measures
            if self._add_field(
                fields,
                node,
                measure.name,
                "measure",
                self._measure_field(measure),
                report_issues,
            )
        ]
        return _AnnotatedFields(fields=fields, measures=measures)

    def _add_field(
        self,
        fields: Dict[str, SemanticFieldInput],
        node: DBTNode,
        name: str,
        kind: str,
        field_input: SemanticFieldInput,
        report_issues: bool,
    ) -> bool:
        """Add one field, or report why it was skipped. True when it was added."""
        if not name or not name.strip():
            if not report_issues:
                return False
            self.report.warning(
                title="dbt semantic model field has no name",
                message="Skipping an unnamed entity, dimension or measure; it "
                "cannot be annotated, and a measure without a name has no "
                "metric urn either.",
                context=f"{node.dbt_name} ({kind})",
            )
            return False
        # Keyed by the field path, not the raw dbt name: the path is what the
        # schemaField urn and the SDK's join-column check both use, so keying
        # by anything else would resolve a join to a column that does not
        # exist. It also makes the duplicate check right when paths are
        # lowercased -- two names differing only by case are then one column.
        path = field_input.field_path
        if path in fields:
            if not report_issues:
                return False
            self.report.warning(
                title="Duplicate dbt semantic model field name",
                message="Skipping this field; one with the same name was already "
                "annotated (entities take precedence over dimensions, which take "
                "precedence over measures).",
                context=f"{node.dbt_name}.{name} ({kind})",
            )
            return False
        fields[path] = field_input
        return True

    @staticmethod
    def _key_entity_names(definition: DBTSemanticModelDefinition) -> Set[str]:
        """Entity names that identify a row, and so are valid join targets."""
        names = {entity.name for entity in definition.entities if entity.is_key}
        if definition.primary_entity:
            names.add(definition.primary_entity)
        return names

    def _expression(self, expr: Optional[str]) -> Optional[DialectExpressionInput]:
        # build_metric_expression rejects a blank expression, and the SDK
        # synthesizes "alias.field_path" when none is given - which is what
        # Snowflake's mapper does too.
        if not expr or not expr.strip():
            return None
        return DialectExpressionInput(expression=expr, dialect=self.dialect)

    def _column_path(self, name: str) -> str:
        """A field path that matches the column the dbt path already emitted.

        `schemaMetadata.fieldPath` is lowercased when
        `convert_column_urns_to_lowercase` is on -- forced on for a snowflake
        target, so this is the common case. Annotating the raw dbt name would
        address a schemaField urn the dataset does not have, and the semantic
        metadata would silently attach to nothing.
        """
        return name.lower() if self.config.convert_column_urns_to_lowercase else name

    def _entity_field(self, entity: DBTSemanticEntity) -> SemanticFieldInput:
        # A MetricFlow entity is a groupable, joinable column, which is what a
        # dimension is; FILTER and OTHER fit nothing dbt produces.
        return SemanticFieldInput(
            field_path=self._column_path(entity.name),
            type=f"entity:{entity.type}",
            semantic_type=SemanticFieldTypeClass.DIMENSION,
            description=entity.description or None,
            expression=self._expression(entity.expr),
        )

    def _dimension_field(self, dimension: DBTSemanticDimension) -> SemanticFieldInput:
        return SemanticFieldInput(
            field_path=self._column_path(dimension.name),
            type=f"dimension:{dimension.type}",
            semantic_type=SemanticFieldTypeClass.DIMENSION,
            description=dimension.description or None,
            # The granularity itself has nowhere to go: semanticFieldAnnotation
            # carries only a boolean. TODO: emit it when the aspect grows a
            # field for it.
            is_time_dimension=dimension.is_time,
            expression=self._expression(dimension.expr),
        )

    def _measure_field(self, measure: DBTSemanticMeasure) -> SemanticFieldInput:
        return SemanticFieldInput(
            field_path=self._column_path(measure.name),
            type=f"measure:{measure.agg}",
            semantic_type=SemanticFieldTypeClass.MEASURE,
            description=measure.description or None,
            aggregation_function=measure.aggregation,
            expression=self._expression(measure.expr),
        )

    def _relationships(
        self, models: List[_PreparedModel]
    ) -> List[SemanticModelRelationshipInput]:
        """Derive relationships from MetricFlow's own join semantics.

        MetricFlow joins semantic model A to B when A declares an entity named
        X as foreign (or unique/natural) and B declares X as a key. Entity
        names need not be unique across semantic models - that name match *is*
        the join. The referencing model is the many side, so cardinality is
        N_ONE; a `unique` target is not one-to-one, since dbt documents joining
        a single unique key to multiple foreign keys.

        `unique` and `natural` are both a key and a join source, so two models
        that each declare the same entity that way produce an edge in each
        direction. That is deliberate: MetricFlow will join them either way,
        and dropping one direction would hide a join that a query can use. It
        does mean such a pair renders as a two-node cycle.
        """
        # Keyed by the folded name so a case-differing reference resolves, and
        # valued with the field path actually present in the target's schema so
        # the join column the SDK validates is the one that exists.
        owners_by_entity: Dict[str, List[_JoinTarget]] = defaultdict(list)
        for prepared in models:
            for name in sorted(self._key_entity_names(prepared.definition)):
                field_path = self._field_path(prepared, name)
                if field_path is None:
                    # A primary_entity naming no `entities:` entry has no
                    # column, so it cannot be a join target. dbt allows this
                    # precisely for models with no such column, so emitting a
                    # synthetic field would fabricate one.
                    self.report.semantic_model_relationships_unresolved.append(
                        f"{prepared.node.dbt_name}.{name} (declared as a key but "
                        "has no matching entity, so it cannot be joined to)"
                    )
                    continue
                owners_by_entity[name.casefold()].append(
                    _JoinTarget(alias=prepared.alias, field_path=field_path)
                )

        relationships: List[SemanticModelRelationshipInput] = []
        seen: Set[Tuple[str, str, str]] = set()
        for prepared in models:
            for entity in sorted(prepared.definition.entities, key=lambda e: e.name):
                if not entity.is_join_source:
                    continue
                from_field = self._field_path(prepared, entity.name)
                if from_field is None:
                    self.report.warning(
                        title="dbt semantic model join column not in schema",
                        message="Skipping this relationship; the referencing "
                        "entity was dropped from the annotated fields, most "
                        "likely as a duplicate field name.",
                        context=f"{prepared.node.dbt_name}.{entity.name}",
                    )
                    continue
                owners = [
                    owner
                    for owner in owners_by_entity.get(entity.name.casefold(), [])
                    # A self-join is meaningless as a relationship, and
                    # from_ == to would read as a loop in the UI.
                    if owner.alias != prepared.alias
                ]
                if not owners:
                    # Legitimate when the target model is outside the ingested
                    # scope (a package this run filtered out, or a key declared
                    # in another project), so this is a counter rather than a
                    # warning.
                    self.report.semantic_model_relationships_unresolved.append(
                        f"{prepared.node.dbt_name}.{entity.name}"
                    )
                    continue
                # One relationship per owner. Two models declaring the same
                # entity as a key is valid dbt - MetricFlow joins the
                # referencing model to each of them - so both edges are real,
                # and emitting neither would lose joins rather than avoid a
                # guess.
                for target in sorted(owners, key=lambda owner: owner.alias):
                    key = (prepared.alias, target.alias, entity.name.casefold())
                    if key in seen:
                        continue
                    seen.add(key)
                    relationships.append(
                        SemanticModelRelationshipInput(
                            from_alias=prepared.alias,
                            # The join column is always the entity's name, never
                            # its `expr`: `name` is the field_path in the schema,
                            # and the SDK raises on a join column it cannot find
                            # there.
                            from_columns=[from_field],
                            to_alias=target.alias,
                            to_columns=[target.field_path],
                            name=(
                                f"{prepared.alias}_to_{target.alias}_on_{entity.name}"
                            ),
                            cardinality=ERModelRelationshipCardinalityClass.N_ONE,
                        )
                    )
        return relationships

    @staticmethod
    def _field_path(prepared: _PreparedModel, name: str) -> Optional[str]:
        """The field path for an entity name, matched case-insensitively.

        Resolving owners case-insensitively but checking membership
        case-sensitively would resolve a join and then fail it.
        """
        if name in prepared.fields:
            return name
        folded = name.casefold()
        return next(
            (path for path in prepared.fields if path.casefold() == folded), None
        )

    def _index_measures(self, sources: List[_MeasureSource]) -> _MeasureIndex:
        """Index measures by name so top-level metrics can resolve their inputs.

        Measure names are unique per semantic model but not across a project,
        so a duplicated name is ambiguous. It is reported and attributed to the
        first model in sort order, matching how an ambiguous join target is
        reported rather than silently resolved.
        """
        index = _MeasureIndex()
        for source in sorted(sources, key=lambda source: source.node.dbt_name):
            dbt_name = source.node.dbt_name
            index.dataset_urn_by_dbt_name[dbt_name] = source.dataset_urn
            for measure in source.measures:
                key = measure.name.casefold()
                location = _MeasureLocation(
                    dataset_urn=source.dataset_urn,
                    field_path=self._column_path(measure.name),
                    expression=self._measure_expression(measure, source.alias),
                )
                index.by_model.setdefault(dbt_name, {})[key] = location
                if key in index.by_name:
                    self.report.warning(
                        title="Ambiguous dbt measure name",
                        message="More than one semantic model declares a measure "
                        "with this name. A metric naming its semantic model in "
                        "`depends_on` still resolves to the right one; anything "
                        "referencing the measure by name alone is attributed to "
                        "the first model in name order.",
                        context=f"{dbt_name}.{measure.name}",
                    )
                    continue
                index.by_name[key] = location
        return index

    def _filtered_measure_sources(
        self, filtered_nodes: List[DBTNode], models: List[_PreparedModel]
    ) -> List[_MeasureSource]:
        """The measures of the semantic models node_name_pattern filtered out.

        Prepared as the allowed models are, so a metric built on one keeps the
        lineage it would have had: the models are neither annotated nor added
        to the semanticModel. Their aliases only qualify metric expressions, so
        they must not take one an allowed model already has. Nothing about
        them is reported, except a measure name another model also declares:
        that changes which model a metric naming the measure resolves to.
        """
        nodes = sorted(
            (node for node in filtered_nodes if node.semantic_model_def is not None),
            key=lambda node: node.dbt_name,
        )
        aliases = self._build_aliases(
            nodes,
            taken_aliases=[prepared.alias for prepared in models],
            report_issues=False,
        )
        sources: List[_MeasureSource] = []
        for node in nodes:
            definition = node.semantic_model_def
            if definition is None:
                continue  # unreachable: filtered above
            sources.append(
                _MeasureSource(
                    node=node,
                    dataset_urn=node.get_urn(
                        DBT_PLATFORM, self.config.env, self.platform_instance
                    ),
                    alias=aliases[node.dbt_name],
                    measures=self._semantic_fields(
                        node, definition, report_issues=False
                    ).measures,
                )
            )
        return sources

    def _metrics_from_measures(
        self,
        models: List[_PreparedModel],
        index: _MeasureIndex,
        filtered_metric_names: Dict[str, str],
    ) -> Dict[str, Metric]:
        """One metric per measure that sets `create_metric: true`.

        Except the ones in `filtered_metric_names`: dbt writes a top-level
        metric for every create_metric measure, and node_name_pattern filtered
        that one out.
        """
        metrics: Dict[str, Metric] = {}
        for prepared in models:
            # prepared.measures, not definition.measures: see _AnnotatedFields.
            for measure in prepared.measures:
                if not measure.create_metric:
                    continue
                key = measure.name.casefold()
                if key in filtered_metric_names:
                    continue
                if key in metrics:
                    self.report.warning(
                        title="Duplicate dbt metric name",
                        message="Two measures with create_metric share a name. "
                        "Only the first is emitted; they would otherwise collide "
                        "on one metric urn.",
                        context=f"{prepared.node.dbt_name}.{measure.name}",
                    )
                    continue
                metrics[key] = self._metric_from_measure(
                    measure=measure,
                    location=index.by_model[prepared.node.dbt_name][key],
                )
        return metrics

    def _metrics(
        self,
        models: List[_PreparedModel],
        metric_definitions: List[DBTMetric],
        *,
        filtered_semantic_model_nodes: List[DBTNode],
        filtered_metric_names: Dict[str, str],
    ) -> List[Metric]:
        """Build metrics from `create_metric` measures and `metrics:` entries.

        Both share one project-flat urn namespace, because MetricFlow queries
        metrics by bare name with no qualifier. A name declared both ways is
        therefore one logical metric: the top-level definition wins, since it
        carries a label, description, type and derivation.
        """
        index = self._index_measures(
            [
                _MeasureSource(
                    node=prepared.node,
                    dataset_urn=str(prepared.dataset.urn),
                    alias=prepared.alias,
                    measures=prepared.measures,
                )
                for prepared in models
            ]
            + self._filtered_measure_sources(filtered_semantic_model_nodes, models)
        )
        metrics = self._metrics_from_measures(models, index, filtered_metric_names)
        self.report.num_metrics_from_measures += len(metrics)
        accepted = self._accepted_metric_definitions(metric_definitions, set(metrics))

        # Built before any edge is resolved, so a metric skipped here is not
        # the target of another metric's derivedFrom edge.
        meta_aspects_by_key: Dict[str, List[_Aspect]] = {}
        skipped_keys: Set[str] = set()
        emittable: List[DBTMetric] = []
        for metric_definition in accepted:
            key = metric_definition.name.casefold()
            meta_aspects = self._merged_metric_meta_aspects(metric_definition)
            if meta_aspects is None:
                # Counted so the report still reconciles: from_measures +
                # from_manifest == emitted + dropped.
                self.report.num_metrics_dropped += 1
                # A same-named create_metric measure would otherwise be
                # emitted in its place, under the urn this metric owns.
                metrics.pop(key, None)
                skipped_keys.add(key)
                continue
            meta_aspects_by_key[key] = meta_aspects
            emittable.append(metric_definition)

        # Canonical id per folded name, so a derivedFrom edge is built from the
        # case the metric was actually emitted with rather than the case the
        # reference happened to use. Built from the definitions that will be
        # emitted only: two names differing just by case collide on one urn,
        # and taking the skipped one's case, or a metric skipped above, would
        # point an edge at a urn never emitted. Metrics node_name_pattern
        # filtered out are the exception: a metric built on one keeps its edge
        # to it, as any dbt node keeps its lineage to a filtered upstream.
        canonical_id_by_name = dict(filtered_metric_names)
        canonical_id_by_name.update(
            {key: metric.urn.id for key, metric in metrics.items()}
        )
        canonical_id_by_name.update(
            {definition.name.casefold(): definition.name for definition in emittable}
        )
        for metric_definition in emittable:
            key = metric_definition.name.casefold()
            metrics[key] = self._metric_from_definition(
                metric_definition=metric_definition,
                index=index,
                canonical_id_by_name=canonical_id_by_name,
                skipped_keys=skipped_keys,
                meta_aspects=meta_aspects_by_key[key],
            )

        return [metrics[key] for key in sorted(metrics)]

    def _accepted_metric_definitions(
        self, metric_definitions: List[DBTMetric], measure_metric_keys: Set[str]
    ) -> List[DBTMetric]:
        """The top-level definitions that will be emitted, in build order.

        Resolved before any metric is built, because a metric's `derivedFrom`
        edges are built from the id its target was emitted with - so which of
        two colliding definitions wins has to be settled first.
        """
        accepted: List[DBTMetric] = []
        # unique_id of the definition that claimed each name, for collision
        # reporting.
        claimed: Dict[str, str] = {}
        for metric_definition in sorted(metric_definitions, key=lambda m: m.unique_id):
            if not metric_definition.name:
                self.report.warning(
                    title="dbt metric has no name",
                    message="Skipping this metric; a name is required for its urn.",
                    context=metric_definition.unique_id,
                )
                continue
            key = metric_definition.name.casefold()
            if key in claimed:
                # Two top-level definitions, not a measure collision: the
                # earlier one would be silently replaced.
                self.report.warning(
                    title="Duplicate dbt metric name",
                    message="Two top-level metrics resolve to the same name, so "
                    "they would collide on one metric urn. Only the first is "
                    "emitted.",
                    context=f"{claimed[key]} and {metric_definition.unique_id}",
                )
                continue
            if key in measure_metric_keys:
                if not self._is_dbt_generated_measure_metric(metric_definition):
                    self.report.warning(
                        title="dbt metric shadows a create_metric measure",
                        message="A measure with create_metric and a top-level "
                        "metric share a name. The top-level definition is "
                        "emitted, since it also carries a label, type and "
                        "derivation.",
                        context=metric_definition.unique_id,
                    )
                # It is a manifest metric now, not a measure one, so move the
                # count rather than dropping it.
                self.report.num_metrics_from_measures -= 1
            claimed[key] = metric_definition.unique_id
            self.report.num_metrics_from_manifest += 1
            accepted.append(metric_definition)
        return accepted

    @staticmethod
    def _locate_measure(
        metric_definition: DBTMetric, index: _MeasureIndex, measure_name: str
    ) -> Optional[_MeasureLocation]:
        """Find a measure, preferring the semantic model the metric declares.

        A measure name is unique per semantic model but not per project, so the
        project-wide map can point at the wrong model - which would both add a
        bogus upstream edge and qualify the synthesized expression with the
        wrong alias.
        """
        folded = measure_name.casefold()
        for dbt_name in metric_definition.depends_on:
            if not dbt_name.startswith(_SEMANTIC_MODEL_DEPENDS_ON_PREFIX):
                continue
            located = index.by_model.get(dbt_name, {}).get(folded)
            if located:
                return located
        return index.by_name.get(folded)

    def _metric_urn(self, metric_id: str) -> str:
        return str(MetricUrn(platform=DBT_PLATFORM, path=self.path, id=metric_id))

    @staticmethod
    def _measure_expression(measure: DBTSemanticMeasure, alias: str) -> Optional[str]:
        # No aggregation means we cannot say how the metric is computed, which
        # is more honest as an absent expression than as a fabricated one.
        agg = measure.aggregation
        return f"{agg}({alias}.{measure.name})" if agg else None

    def _column_lineage(
        self, upstream_fields: List[SchemaFieldUrn]
    ) -> Optional[List[SchemaFieldUrn]]:
        # None leaves fieldUpstreams unset, as dataset upstreamLineage leaves
        # fineGrainedLineages unset when include_column_lineage is off. The
        # metricUpstreams aspect is upserted whole, so this still clears column
        # edges an earlier run wrote.
        if not self.config.include_column_lineage:
            return None
        return upstream_fields or None

    def _metric_from_measure(
        self, *, measure: DBTSemanticMeasure, location: _MeasureLocation
    ) -> Metric:
        expression = self._expression(location.expression)
        return Metric(
            platform=DBT_PLATFORM,
            path=self.path,
            id=measure.name,
            semantic_model=self.model_urn,
            platform_instance=self.platform_instance,
            name=measure.name,
            description=measure.description or None,
            expression=expression,
            upstream_datasets=[location.dataset_urn],
            # The measure's own column, which the dbt path already emitted on
            # this dataset: `measure` comes from `_AnnotatedFields.measures`.
            upstream_fields=self._column_lineage(
                [SchemaFieldUrn(location.dataset_urn, location.field_path)]
            ),
            # A simple metric derives from no metric: [] clears stale edges.
            derived_from=[],
            extra_aspects=[
                SubTypesClass(typeNames=[_metric_subtype(METRIC_TYPE_SIMPLE)]),
                *self._common_aspects(),
            ],
        )

    def _metric_from_definition(
        self,
        *,
        metric_definition: DBTMetric,
        index: _MeasureIndex,
        canonical_id_by_name: Dict[str, str],
        skipped_keys: Set[str],
        meta_aspects: List[_Aspect],
    ) -> Metric:
        resolved = self._resolve_metric_inputs(
            metric_definition, index, canonical_id_by_name, skipped_keys
        )

        upstreams: List[str] = []
        upstream_fields: List[SchemaFieldUrn] = []
        declared_measure_names = [
            measure_input.name for measure_input in metric_definition.measures
        ]
        declared_folded = {name.casefold() for name in declared_measure_names}
        measure_names = [*declared_measure_names, *resolved.measure_names]
        # A ratio's sides usually name other metrics, so they become derivedFrom
        # edges rather than measure references - but `_ratio_side` still renders
        # each side as `agg(alias.measure)` whenever the name also resolves to a
        # measure. Without this the expression would name columns on a dataset
        # the metric has no upstream edge to, and the documented
        # Metric -> Semantic Model Dataset -> Physical Dataset chain would be
        # broken for every ratio built over measures. Names that resolve to no
        # measure are dropped by `_locate_measure` below.
        ratio_side_names = [
            side.name
            for side in (metric_definition.numerator, metric_definition.denominator)
            if side is not None
        ]
        measure_names.extend(ratio_side_names)
        # A side that names a metric is a derivedFrom edge only: the columns it
        # reads come from dbt's compiled input_measures, as for every side, so
        # a measure that merely shares the metric's name gets no column edge.
        column_folded = {name.casefold() for name in measure_names} - {
            name.casefold()
            for name in ratio_side_names
            if name.casefold() in canonical_id_by_name
            and name.casefold() not in declared_folded
        }
        # A dbt 1.6-style ratio over measures lists the same measure both in
        # input_measures and as a ratio side; visit each name once so a missing
        # measure is counted once.
        seen_folded: Set[str] = set()
        for measure_name in measure_names:
            folded = measure_name.casefold()
            if folded in seen_folded:
                continue
            seen_folded.add(folded)
            located = self._locate_measure(metric_definition, index, measure_name)
            if located is None:
                # Only a name dbt declares as a measure was expected to resolve:
                # a ratio side that matches no measure names another metric,
                # and is already a derivedFrom edge.
                if folded in declared_folded and self.config.include_column_lineage:
                    self.report.num_metric_upstream_fields_unresolved += 1
                continue
            if located.dataset_urn not in upstreams:
                upstreams.append(located.dataset_urn)
            # Built from the field set the dataset annotation uses, so the
            # column is one the dataset's schema carries.
            field_urn = SchemaFieldUrn(located.dataset_urn, located.field_path)
            if folded in column_folded and field_urn not in upstream_fields:
                upstream_fields.append(field_urn)
        for dbt_name in metric_definition.depends_on:
            if not dbt_name.startswith(_SEMANTIC_MODEL_DEPENDS_ON_PREFIX):
                continue
            dataset_urn = index.dataset_urn_by_dbt_name.get(dbt_name)
            if dataset_urn and dataset_urn not in upstreams:
                upstreams.append(dataset_urn)
        if not upstreams:
            # A derived metric over other metrics legitimately has no direct
            # dataset upstream, so emit it rather than skipping it.
            self.report.num_metrics_without_upstreams += 1

        return Metric(
            platform=DBT_PLATFORM,
            path=self.path,
            id=metric_definition.name,
            semantic_model=self.model_urn,
            platform_instance=self.platform_instance,
            name=metric_definition.display_name,
            description=metric_definition.description or None,
            expression=self._metric_definition_expression(metric_definition, index),
            upstream_datasets=upstreams,
            upstream_fields=self._column_lineage(upstream_fields),
            derived_from=resolved.metric_urns,
            # Not the SDK's owners=/tags= setters: they cannot carry the
            # SOURCE_CONTROL ownership source or the PATCH-merged server values,
            # and _set_extra_aspects would not catch the two clashing.
            extra_aspects=[
                SubTypesClass(typeNames=[_metric_subtype(metric_definition.type)]),
                *self._common_aspects(),
                *meta_aspects,
            ],
        )

    def _merged_metric_meta_aspects(
        self, metric_definition: DBTMetric
    ) -> Optional[List[_Aspect]]:
        """The metric's tags, owners and meta_mapping aspects, merged under PATCH.

        None when they cannot be built or merged: the metric is then skipped and
        reported rather than written without them, the same choice the dbt node
        path makes when its meta_mapping or merge fails.
        """
        try:
            aspects = self._metric_meta_aspects(metric_definition)
        except Exception as e:
            self.report.record_node_failure(
                metric_definition.unique_id,
                e,
                title="Failed to build dbt metric metadata",
                message="Skipping this metric; its tags, owners or meta_mapping "
                "metadata could not be built from its dbt definition. Every "
                "other metric is still ingested.",
                kind="emission",
            )
            return None
        if self.merge_with_server_aspects is None:
            return aspects
        try:
            self.merge_with_server_aspects(
                self._metric_urn(metric_definition.name), aspects
            )
        except Exception as e:
            self.report.record_node_failure(
                metric_definition.unique_id,
                e,
                title="Failed to read existing dbt metric metadata from DataHub",
                message="Skipping this metric; write_semantics PATCH needs its "
                "current owners, tags and terms, and they could not be read. "
                "Every other metric is still ingested.",
                kind="emission",
            )
            return None
        return aspects

    def _metric_meta_aspects(self, metric_definition: DBTMetric) -> List[_Aspect]:
        meta_aspects: Dict[str, Any] = {}
        if self.config.enable_meta_mapping and metric_definition.meta:
            meta_aspects = self.meta_processor.process(metric_definition.meta)
        # Mapped owners replace meta.owner, so it is only reported when it would
        # have been used.
        if (
            metric_definition.owner_unusable
            and self.config.enable_owner_extraction
            and not meta_aspects.get(Constants.ADD_OWNER_OPERATION)
        ):
            self.report.warning(
                title="Ignored the owner of a dbt metric",
                message="meta.owner is neither a string nor a list of strings, "
                "so it is not used as this metric's owner.",
                context=metric_definition.unique_id,
            )
        return build_meta_mapped_aspects(
            meta_aspects,
            owner=metric_definition.owner,
            tags=metric_definition.tags,
            config=self.config,
            compiled_owner_extraction_pattern=self.compiled_owner_extraction_pattern,
        )

    def _metric_definition_expression(
        self, metric_definition: DBTMetric, index: _MeasureIndex
    ) -> Optional[DialectExpressionInput]:
        computation = self._metric_computation(metric_definition, index)
        if computation is None:
            return None
        # metricInfo.expression has no filter field, and a metric whose filter
        # is dropped computes a different number than the dbt definition - so
        # fold the predicates into the expression rather than publishing a
        # broader metric as authoritative. dbt keeps these as Jinja templates
        # (`{{ Dimension(...) }}`), so the result is not always parseable SQL;
        # the leading aggregation still names the column it reads, which is
        # more than a dropped expression would carry.
        #
        # TODO: resolve the Jinja to real field references, which would make
        # both filter kinds fully parseable and usable for column-level
        # lineage: `{{ Dimension('payment__payment_amount') }}` is
        # `<alias>.payment_amount`, and this mapper already holds the alias and
        # the model's field paths. Deliberately not done here - a dimension
        # reached through a join belongs to another model's alias, and
        # `TimeDimension('metric_time', 'month')` implies a grain to render, so
        # it needs its own design rather than a regex.
        predicates = [
            predicate
            for predicate in (computation.measure_predicate, metric_definition.filter)
            if predicate
        ]
        if predicates and not computation.takes_filter_clause:
            # Stated as a comment rather than a FILTER clause it cannot carry,
            # so the predicate is still visible and the expression still reads
            # as the computation dbt declared.
            return self._expression(
                self._annotated(
                    computation.expression,
                    "; ".join(
                        [f"filtered: {' AND '.join(predicates)}"]
                        + ([computation.annotation] if computation.annotation else [])
                    ),
                )
            )
        if not predicates:
            return self._expression(
                self._annotated(computation.expression, computation.annotation)
            )
        if len(predicates) > 1:
            # AND binds tighter than OR, so joining `a OR b` to `c OR d` bare
            # yields `a OR (b AND c) OR d` - a different set of rows than dbt
            # applying both predicates. A lone predicate needs no grouping,
            # since nothing is joined to it.
            predicates = [f"({predicate})" for predicate in predicates]
        return self._expression(
            self._annotated(
                f"{computation.expression} FILTER (WHERE {' AND '.join(predicates)})",
                computation.annotation,
            )
        )

    @staticmethod
    def _annotated(expression: str, annotation: Optional[str]) -> str:
        """Append an annotation as a SQL comment.

        A comment rather than invented syntax: it is legal wherever whitespace
        is, so the expression stays parseable and the leading aggregation still
        yields its column reference.

        TODO: this is tactical. The proper home for a cumulative metric's
        window is a field on metricInfo; until the aspect has one, anything we
        do here is a convention this connector owns. Drop the comment in favour
        of the real field when it exists.
        """
        return f"{expression} /* {annotation} */" if annotation else expression

    def _metric_computation(
        self, metric_definition: DBTMetric, index: _MeasureIndex
    ) -> Optional[_MetricComputation]:
        # Computed once: it describes the metric, not the branch, and an
        # early return that forgot it would store a running total as the plain
        # total it is built on.
        annotation = _accumulation_note(metric_definition)
        expr = (metric_definition.expr or "").strip()
        # dbt materializes a `create_metric: true` measure into `metrics` itself
        # and sets type_params.expr to the bare measure name. Honouring that
        # verbatim would publish an identifier where a computation belongs and
        # lose the aggregation, so fall through to the aggregation form. An
        # author who writes `expr: revenue` over measure `revenue` means the
        # same thing, so preferring the aggregation is right either way.
        if expr and not self._expr_is_bare_measure_name(metric_definition, expr):
            # An author's expression is arbitrary SQL, not necessarily an
            # aggregate call, so a FILTER clause cannot be hung off it either.
            return _MetricComputation(
                expr,
                takes_filter_clause=False,
                annotation=_join_notes(
                    [annotation, *map(_input_note, metric_definition.derived_inputs)]
                ),
            )
        numerator = metric_definition.numerator
        denominator = metric_definition.denominator
        if (
            metric_definition.type == METRIC_TYPE_RATIO
            and numerator is not None
            and denominator is not None
        ):
            # A side that is a metric name can't carry its own filter: SQL
            # FILTER attaches only to an aggregate call, and folding it at the
            # top level, `(a / b) FILTER (WHERE p)`, would constrain both. So it
            # is stated in the comment; without it, a win rate over one metric
            # filtered to won deals reads `deals / deals`.
            return _MetricComputation(
                f"{self._ratio_side(metric_definition, index, numerator)} / "
                f"{self._ratio_side(metric_definition, index, denominator)}",
                takes_filter_clause=False,
                annotation=_join_notes(
                    [
                        annotation,
                        self._ratio_side_note(
                            metric_definition, index, numerator, "numerator"
                        ),
                        self._ratio_side_note(
                            metric_definition, index, denominator, "denominator"
                        ),
                    ]
                ),
            )
        # A simple metric is just its measure's aggregation, so reuse it rather
        # than leaving the metric with no expression at all.
        if len(metric_definition.measures) == 1:
            measure_input = metric_definition.measures[0]
            located = self._locate_measure(metric_definition, index, measure_input.name)
            if located is None or located.expression is None:
                return None
            # Only the synthesized aggregation carries the input's filter: an
            # author-written `expr` is theirs, and folding a predicate into it
            # would be putting words in their mouth.
            return _MetricComputation(
                located.expression,
                measure_predicate=measure_input.filter,
                annotation=annotation,
            )
        return None

    @staticmethod
    def _is_dbt_generated_measure_metric(metric_definition: DBTMetric) -> bool:
        """True when this is dbt's own copy of a `create_metric: true` measure.

        dbt materializes such a measure into `metrics:` itself, as a simple
        metric over the same-named measure. So the name overlap is dbt's doing
        rather than an author's mistake, and warning about it would fire on
        every `create_metric` measure in every project.
        """
        return (
            metric_definition.type == METRIC_TYPE_SIMPLE
            and len(metric_definition.measures) == 1
            and metric_definition.measures[0].name.casefold()
            == metric_definition.name.casefold()
        )

    def _ratio_side(
        self, metric_definition: DBTMetric, index: _MeasureIndex, side: DBTMetricInput
    ) -> str:
        """One side of a ratio, as its aggregation where that is knowable.

        Preferred over the bare name because the two sides of a rate metric
        often name the *same* measure and differ only by filter - so names
        alone would render as `x / x`. A side that resolves to no measure is a
        reference to another metric, which has no aggregation to render and
        nothing for a FILTER clause to attach to.
        """
        located = self._locate_measure(metric_definition, index, side.name)
        if located is None or located.expression is None:
            return side.name
        if side.filter:
            return f"{located.expression} FILTER (WHERE {side.filter})"
        return located.expression

    def _ratio_side_note(
        self,
        metric_definition: DBTMetric,
        index: _MeasureIndex,
        side: DBTMetricInput,
        label: str,
    ) -> Optional[str]:
        """What `_ratio_side` could not render about one side of a ratio."""
        located = self._locate_measure(metric_definition, index, side.name)
        in_expression = located is not None and located.expression is not None
        # A ratio never uses an alias, so one is nothing to explain.
        return _input_note(
            replace(side, alias=None), label=label, with_filter=not in_expression
        )

    @staticmethod
    def _expr_is_bare_measure_name(metric_definition: DBTMetric, expr: str) -> bool:
        return len(metric_definition.measures) == 1 and (
            expr.casefold() == metric_definition.measures[0].name.casefold()
        )

    def _resolve_metric_inputs(
        self,
        metric_definition: DBTMetric,
        index: _MeasureIndex,
        canonical_id_by_name: Dict[str, str],
        skipped_keys: Set[str],
    ) -> _ResolvedMetricInputs:
        """Split a metric's inputs into metric references and measure names.

        A ratio's numerator/denominator names metrics in modern dbt but named
        measures in dbt 1.6, and the manifest does not say which. Resolve
        against the known metric names first, then fall back to the measure
        index - a measure-valued input becomes an upstream dataset rather than
        a derivedFrom edge.
        """
        if not metric_definition.references_metrics:
            return _ResolvedMetricInputs()
        names: List[str] = [
            metric_input.name for metric_input in metric_definition.input_metrics
        ]
        names.extend(
            dbt_name.split(".")[-1]
            for dbt_name in metric_definition.depends_on
            if dbt_name.startswith(_METRIC_DEPENDS_ON_PREFIX)
        )
        resolved = _ResolvedMetricInputs()
        for name in names:
            folded = name.casefold()
            if folded == metric_definition.name.casefold():
                continue
            canonical_id = canonical_id_by_name.get(folded)
            if canonical_id is not None:
                # Built from the id the referenced metric was emitted with, not
                # from the referencing string's case, so the edge cannot dangle.
                urn = self._metric_urn(canonical_id)
                if urn not in resolved.metric_urns:
                    resolved.metric_urns.append(urn)
            elif self._locate_measure(metric_definition, index, name) is not None:
                if name not in resolved.measure_names:
                    resolved.measure_names.append(name)
            elif folded in skipped_keys:
                # Not emitted this run, and already reported as skipped.
                continue
            else:
                # derivedFrom is indexed as lineage, so a wrong edge is worse
                # than a missing one.
                self.report.warning(
                    title="dbt metric references an unknown metric",
                    message="Dropping this derivedFrom edge; the referenced name "
                    "matched neither a metric nor a measure in the manifest.",
                    context=f"{metric_definition.unique_id} -> {name}",
                )
        return resolved
