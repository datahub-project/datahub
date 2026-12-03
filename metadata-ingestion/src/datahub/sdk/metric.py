from __future__ import annotations

import json
from datetime import datetime
from typing import (
    Dict,
    List,
    NamedTuple,
    Optional,
    Sequence,
    Tuple,
    Type,
    Union,
)

from typing_extensions import Self, TypeAlias

from datahub.emitter.aspect import JSON_PATCH_CONTENT_TYPE
from datahub.emitter.mce_builder import parse_ts_millis
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.errors import InvalidUpstreamUrnError
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.metadata.schema_classes import (
    AiContextClass,
    ChangeTypeClass,
    DerivedMetricInputClass,
    DialectClass,
    EdgeClass,
    GenericAspectClass,
    MetadataChangeProposalClass,
    MetricExpressionClass,
    MetricInfoClass,
    MetricRelationshipsClass,
    MetricUpstreamsClass,
    StatusClass,
)
from datahub.metadata.urns import (
    DatasetUrn,
    MetricUrn,
    SchemaFieldUrn,
    SemanticModelUrn,
    Urn,
)
from datahub.sdk._semantic_shared import (
    AiContextInput,
    DialectExpressionInput,
    MetricExpressionInputType,
    as_input_list,
    build_ai_context,
    build_metric_expression,
    make_audit_stamp,
    validate_semantic_model_urn,
)
from datahub.sdk._shared import (
    BrowsePathInputType,
    DomainInputType,
    HasBrowsePath,
    HasDomain,
    HasInstitutionalMemory,
    HasOwnership,
    HasPlatformInstance,
    HasStructuredProperties,
    HasSubtype,
    HasTags,
    HasTerms,
    LinksInputType,
    OwnersInputType,
    StructuredPropertyInputType,
    TagsInputType,
    TermsInputType,
    parse_dataset_urn_input,
)
from datahub.sdk._utils import replace_edges, replace_edges_with
from datahub.sdk.entity import Entity, ExtraAspectsType
from datahub.utilities.urns.error import InvalidUrnError

__all__ = [
    "AiContextInput",
    "DialectExpressionInput",
    "DerivedFromInputType",
    "Metric",
    "MetricInputType",
    "MetricExpressionInputType",
    "SemanticModelInputType",
    "UpstreamDatasetInputType",
    "UpstreamFieldInputType",
]

SemanticModelInputType: TypeAlias = Union[str, SemanticModelUrn]
MetricInputType: TypeAlias = Union[str, MetricUrn, "Metric"]
DerivedFromInputType: TypeAlias = MetricInputType
UpstreamDatasetInputType: TypeAlias = Union[str, DatasetUrn]
UpstreamFieldInputType: TypeAlias = Union[str, SchemaFieldUrn]

_DERIVED_FROM_HINT = "For metric-to-metric lineage, use derived_from."


_UPSTREAM_DATASETS_HINT = "For metric-to-dataset lineage, use upstream_datasets."


def _parse_derived_from(value: DerivedFromInputType) -> str:
    return _parse_metric(value, input_name="derived_from")


def _parse_metric(value: MetricInputType, *, input_name: str) -> str:
    if isinstance(value, Metric):
        return str(value.urn)
    if isinstance(value, MetricUrn):
        return str(value)
    try:
        return str(MetricUrn.from_string(str(value)))
    except InvalidUrnError as e:
        hint = ""
        try:
            if Urn.from_string(str(value)).entity_type == "dataset":
                hint = f" {_UPSTREAM_DATASETS_HINT}"
        except InvalidUrnError:
            pass
        raise InvalidUpstreamUrnError(
            f"{input_name} entry is not a metric URN: {str(value)!r}.{hint}"
        ) from e


class _ResolvedUpstreams(NamedTuple):
    datasets: Tuple[str, ...]
    fields: Tuple[str, ...]


def _parse_upstream_dataset(value: UpstreamDatasetInputType) -> str:
    return str(
        parse_dataset_urn_input(
            value, input_name="upstream_datasets", metric_hint=_DERIVED_FROM_HINT
        )
    )


def _parse_upstream_field(value: UpstreamFieldInputType) -> SchemaFieldUrn:
    try:
        field = (
            value
            if isinstance(value, SchemaFieldUrn)
            else SchemaFieldUrn.from_string(str(value))
        )
        DatasetUrn.from_string(field.parent)
    except InvalidUrnError as e:
        raise InvalidUpstreamUrnError(
            f"upstream_fields entry is not a schemaField URN of a dataset: "
            f"{str(value)!r}."
        ) from e
    return field


def _resolve_upstreams(
    *,
    datasets: Sequence[UpstreamDatasetInputType],
    fields: Sequence[UpstreamFieldInputType],
) -> _ResolvedUpstreams:
    """Parse and de-duplicate upstreams, adding each field's parent dataset.

    The server requires every field's parent in ``datasetUpstreams``. Order is
    kept: the caller's datasets first, then parents only reachable via fields.
    """
    dataset_urns: Dict[str, None] = {}
    for ds in as_input_list(datasets):
        dataset_urns[_parse_upstream_dataset(ds)] = None
    field_urns: Dict[str, None] = {}
    for f in as_input_list(fields):
        field = _parse_upstream_field(f)
        dataset_urns.setdefault(str(DatasetUrn.from_string(field.parent)), None)
        field_urns[str(field)] = None
    return _ResolvedUpstreams(datasets=tuple(dataset_urns), fields=tuple(field_urns))


class Metric(
    HasPlatformInstance,
    HasSubtype,
    HasBrowsePath,
    HasOwnership,
    HasInstitutionalMemory,
    HasTags,
    HasTerms,
    HasDomain,
    HasStructuredProperties,
    Entity,
):
    """A metric: a business measure calculated over a semantic model.

    A semantic-model-backed metric points at its owning model via
    ``metricInfo.semanticModel`` (``ModeledBy``). Its lineage flows
    ``Metric -> Logical Dataset -> Physical Dataset`` via
    ``metricUpstreams`` (pointing at Semantic Model Dataset URNs) and each
    logical dataset's ``upstreamLineage``.

    This builder emits semantic-model-backed metrics; ``semantic_model`` is
    required. Pass ``upstream_datasets`` with the logical-dataset URNs the
    metric reads from so lineage is authored, and ``upstream_fields`` with the
    logical columns (``schemaField`` URNs) for column-level lineage. A field's
    parent dataset is added to ``upstream_datasets`` automatically, as the
    server requires. The logical-to-physical column mapping does not belong
    here: it lives on the logical dataset's ``upstreamLineage``.

    Lineage arguments follow the SDK convention: ``None`` (the default) leaves
    what DataHub has alone, and a list, including ``[]``, replaces it. So
    ``Metric(..., description=...)`` can update a metric's metadata without
    clearing its lineage.

    - ``derived_from``, ``parent_metric`` and ``related_metrics`` share the
      ``metricRelationships`` aspect, which is written whole when any of them
      is set. Setting one on a new ``Metric`` therefore clears the other two in
      DataHub: the producer that owns a metric's relationships should pass all
      three. Updating a metric read with ``client.entities.get()`` keeps them.
    - ``upstream_datasets`` and ``upstream_fields`` share ``metricUpstreams``,
      which is also written whole: a re-emit with ``upstream_datasets`` set
      clears column edges unless ``upstream_fields`` is passed too.
    ``metricInfo.expression`` is optional and is omitted when not provided.

    Semantic models and metrics cannot have a ``container`` aspect; use
    ``browse_path`` to place the metric in the browse tree.

    Server compatibility: requires a server build that includes the
    semanticModel/metric model (operator's responsibility — no automatic
    check). See :func:`datahub.sdk.require_metrics_support` for an opt-in
    preflight helper.
    """

    __slots__ = ()

    @classmethod
    def get_urn_type(cls) -> Type[MetricUrn]:
        return MetricUrn

    def __init__(
        self,
        *,
        platform: str,
        path: str,
        id: str,
        semantic_model: SemanticModelInputType,
        platform_instance: Optional[str] = None,
        name: Optional[str] = None,
        description: Optional[str] = None,
        external_url: Optional[str] = None,
        created: Optional[datetime] = None,
        last_modified: Optional[datetime] = None,
        expression: Optional[MetricExpressionInputType] = None,
        derived_from: Optional[Sequence[DerivedFromInputType]] = None,
        parent_metric: Optional[MetricInputType] = None,
        related_metrics: Optional[Sequence[MetricInputType]] = None,
        upstream_datasets: Optional[Sequence[UpstreamDatasetInputType]] = None,
        upstream_fields: Optional[Sequence[UpstreamFieldInputType]] = None,
        ai_context: Optional[AiContextInput] = None,
        subtype: Optional[str] = None,
        browse_path: Optional[BrowsePathInputType] = None,
        owners: Optional[OwnersInputType] = None,
        links: Optional[LinksInputType] = None,
        tags: Optional[TagsInputType] = None,
        terms: Optional[TermsInputType] = None,
        domain: Optional[DomainInputType] = None,
        structured_properties: Optional[StructuredPropertyInputType] = None,
        extra_aspects: ExtraAspectsType = None,
    ):
        urn = MetricUrn(platform=platform, path=path, id=id)
        super().__init__(urn)
        self._set_extra_aspects(extra_aspects)
        self._set_platform_instance(urn.platform, platform_instance)
        # Status is part of the producer contract for this entity.
        self._set_aspect(StatusClass(removed=False))
        self._ensure_metric_props(
            semantic_model=validate_semantic_model_urn(semantic_model)
        )

        if name is not None:
            self.set_name(name)
        if description is not None:
            self.set_description(description)
        if external_url is not None:
            self.set_external_url(external_url)
        if created is not None:
            self.set_created(created)
        if last_modified is not None:
            self.set_last_modified(last_modified)
        if expression is not None:
            self.set_expression(expression)
        if ai_context is not None:
            self.set_ai_context(ai_context)
        # Unset lineage arguments leave DataHub's values alone; as_mcps still
        # makes sure metricRelationships exists (see _ensure_relationships_patch).
        if derived_from is not None:
            self.set_derived_from(derived_from)
        if parent_metric is not None:
            self.set_parent_metric(parent_metric)
        if related_metrics is not None:
            self.set_related_metrics(related_metrics)
        if upstream_datasets is not None or upstream_fields is not None:
            # fieldUpstreams is written only when given or non-empty; the
            # aspect is replaced whole on upsert, so leaving it out also
            # clears column edges.
            self.set_upstream_datasets(
                upstream_datasets or [], upstream_fields=upstream_fields
            )
        if subtype is not None:
            self.set_subtype(subtype)
        if browse_path is not None:
            self.set_browse_path(browse_path)
        if owners is not None:
            self.set_owners(owners)
        if links is not None:
            self.set_links(links)
        if tags is not None:
            self.set_tags(tags)
        if terms is not None:
            self.set_terms(terms)
        if domain is not None:
            self.set_domain(domain)
        if structured_properties is not None:
            self._set_structured_properties_input(structured_properties)

    @classmethod
    def _new_from_graph(cls, urn: Urn, current_aspects: object) -> Self:  # type: ignore[override]
        assert isinstance(urn, MetricUrn)
        # Construct without routing through the strict __init__ (which requires
        # semantic_model). _init_from_graph resets self._aspects = {} before
        # repopulating from the graph, so the placeholder props created here
        # are discarded.
        entity = cls.__new__(cls)
        Entity.__init__(entity, urn)  # type: ignore[arg-type]
        return entity._init_from_graph(current_aspects)  # type: ignore[arg-type]

    @property
    def urn(self) -> MetricUrn:
        return self._urn  # type: ignore

    def _ensure_metric_props(
        self, *, semantic_model: Optional[str] = None
    ) -> MetricInfoClass:
        props = self._get_aspect(MetricInfoClass)
        if props is None:
            # name is required on the aspect; default to the URN id. semanticModel
            # is also required by the contract; use the provided value or None
            # (only the _new_from_graph path passes None, and it resets aspects
            # before repopulating).
            props = MetricInfoClass(
                name=self.urn.id,
                semanticModel=semantic_model,
            )
            self._set_aspect(props)
        return props

    @property
    def name(self) -> str:
        return self._ensure_metric_props().name

    def set_name(self, name: str) -> None:
        self._ensure_metric_props().name = name

    @property
    def description(self) -> Optional[str]:
        return self._ensure_metric_props().description

    def set_description(self, description: str) -> None:
        self._ensure_metric_props().description = description

    @property
    def external_url(self) -> Optional[str]:
        return self._ensure_metric_props().externalUrl

    def set_external_url(self, external_url: str) -> None:
        self._ensure_metric_props().externalUrl = external_url

    @property
    def created(self) -> Optional[datetime]:
        stamp = self._ensure_metric_props().created
        if stamp is None or stamp.time == 0:
            return None
        return parse_ts_millis(stamp.time)

    def set_created(self, created: datetime) -> None:
        self._ensure_metric_props().created = make_audit_stamp(created)

    @property
    def last_modified(self) -> Optional[datetime]:
        stamp = self._ensure_metric_props().lastModified
        if stamp is None or stamp.time == 0:
            return None
        return parse_ts_millis(stamp.time)

    def set_last_modified(self, last_modified: datetime) -> None:
        self._ensure_metric_props().lastModified = make_audit_stamp(last_modified)

    @property
    def semantic_model(self) -> Optional[str]:
        return self._ensure_metric_props().semanticModel

    def set_semantic_model(self, semantic_model: SemanticModelInputType) -> None:
        self._ensure_metric_props().semanticModel = validate_semantic_model_urn(
            semantic_model
        )

    @property
    def expression(self) -> Optional[MetricExpressionClass]:
        return self._ensure_metric_props().expression

    def set_expression(
        self,
        expression: MetricExpressionInputType,
        *,
        default_dialect: Union[str, DialectClass] = DialectClass.ANSI_SQL,
    ) -> None:
        self._ensure_metric_props().expression = build_metric_expression(
            expression, default_dialect=default_dialect
        )

    @property
    def derived_from(self) -> List[DerivedMetricInputClass]:
        rels = self._get_aspect(MetricRelationshipsClass)
        if rels is None or rels.derivedFrom is None:
            return []
        return list(rels.derivedFrom)

    def _ensure_metric_relationships(self) -> MetricRelationshipsClass:
        # On a graph-hydrated metric this keeps the server's other fields when
        # only one of derivedFrom, parentMetric or relatedMetrics changes.
        rels = self._get_aspect(MetricRelationshipsClass)
        if rels is None:
            rels = MetricRelationshipsClass()
            self._set_aspect(rels)
        return rels

    def set_derived_from(self, derived_from: Sequence[DerivedFromInputType]) -> None:
        # Mutate only derivedFrom; leave parentMetric/relatedMetrics untouched.
        # Normalize so a bare URN string isn't iterated character-by-character.
        # Parse every input before touching the aspect, so a rejected input
        # leaves the metric unchanged.
        urns = [_parse_derived_from(d) for d in as_input_list(derived_from)]
        rels = self._ensure_metric_relationships()
        rels.derivedFrom = replace_edges_with(
            rels.derivedFrom,
            urns,
            lambda urn: DerivedMetricInputClass(destinationUrn=urn),
        )

    def add_derived_from(self, metric: DerivedFromInputType) -> None:
        rels = self._ensure_metric_relationships()
        dest = _parse_derived_from(metric)
        if all(d.destinationUrn != dest for d in rels.derivedFrom):
            rels.derivedFrom.append(DerivedMetricInputClass(destinationUrn=dest))

    def remove_derived_from(self, metric: DerivedFromInputType) -> None:
        dest = _parse_derived_from(metric)
        rels = self._get_aspect(MetricRelationshipsClass)
        # Nothing set locally: don't materialize an empty aspect, which an
        # upsert would write and so clear the server's relationships.
        if rels is None:
            return
        rels.derivedFrom = [d for d in rels.derivedFrom if d.destinationUrn != dest]

    @property
    def parent_metric(self) -> Optional[str]:
        """The metric this one is a component of, used for the metric hierarchy."""
        rels = self._get_aspect(MetricRelationshipsClass)
        return None if rels is None else rels.parentMetric

    def set_parent_metric(self, parent_metric: Optional[MetricInputType]) -> None:
        """Set the parent metric. ``None`` clears it, making this a top-level metric."""
        parent = (
            None
            if parent_metric is None
            else _parse_metric(parent_metric, input_name="parent_metric")
        )
        if parent is not None and parent == str(self.urn):
            raise InvalidUpstreamUrnError("parent_metric cannot be the metric itself.")
        self._ensure_metric_relationships().parentMetric = parent

    @property
    def related_metrics(self) -> List[str]:
        """Metrics related to this one without lineage, such as ones sharing a dimension."""
        rels = self._get_aspect(MetricRelationshipsClass)
        if rels is None or rels.relatedMetrics is None:
            return []
        return [edge.destinationUrn for edge in rels.relatedMetrics]

    def set_related_metrics(self, related_metrics: Sequence[MetricInputType]) -> None:
        urns = [
            _parse_metric(m, input_name="related_metrics")
            for m in as_input_list(related_metrics)
        ]
        rels = self._ensure_metric_relationships()
        rels.relatedMetrics = replace_edges(rels.relatedMetrics, urns)

    def add_related_metric(self, metric: MetricInputType) -> None:
        dest = _parse_metric(metric, input_name="related_metrics")
        rels = self._ensure_metric_relationships()
        if all(e.destinationUrn != dest for e in rels.relatedMetrics):
            rels.relatedMetrics.append(EdgeClass(destinationUrn=dest))

    def remove_related_metric(self, metric: MetricInputType) -> None:
        dest = _parse_metric(metric, input_name="related_metrics")
        rels = self._get_aspect(MetricRelationshipsClass)
        # Nothing set locally: don't materialize an empty aspect, which an
        # upsert would write and so clear the server's relationships.
        if rels is None:
            return
        rels.relatedMetrics = [
            e for e in rels.relatedMetrics if e.destinationUrn != dest
        ]

    def _ensure_relationships_patch(self) -> MetadataChangeProposalClass:
        # Why a patch, and why an empty one:
        #
        # The UI lists a model's top-level metrics, and the metrics sidebar
        # its roots, by searching hasParentMetric=false. That field is indexed
        # from metricRelationships, so on some search index versions a metric
        # without the aspect is never found as top-level.
        #
        # Writing a default MetricRelationships whenever the caller set none of
        # derived_from, parent_metric or related_metrics would fix that, but an
        # upsert replaces the whole aspect: updating only a metric's
        # description would wipe its derivedFrom, parentMetric and
        # relatedMetrics. So we send a generic JSON patch with no operations
        # instead. On a metric without the aspect the server applies it to the
        # aspect's defaults and stores them; on a metric that has one, it
        # changes nothing. Generic patching works for every aspect since
        # v1.4.0, before the metric aspects existed, and naming the arrays in
        # arrayPrimaryKeys is what makes the server materialize them.
        return MetadataChangeProposalClass(
            entityType=MetricUrn.ENTITY_TYPE,
            entityUrn=str(self.urn),
            changeType=ChangeTypeClass.PATCH,
            aspectName=MetricRelationshipsClass.ASPECT_NAME,
            aspect=GenericAspectClass(
                contentType=JSON_PATCH_CONTENT_TYPE,
                value=json.dumps(
                    {
                        "arrayPrimaryKeys": {
                            "derivedFrom": ["destinationUrn"],
                            "relatedMetrics": ["destinationUrn"],
                        },
                        "patch": [],
                    }
                ).encode(),
            ),
        )

    def as_mcps(  # type: ignore[override]
        self,
        change_type: Union[str, ChangeTypeClass] = ChangeTypeClass.UPSERT,
    ) -> List[Union[MetadataChangeProposalWrapper, MetadataChangeProposalClass]]:
        """Convert the metric to MetadataChangeProposals.

        When ``metricRelationships`` is not set, this also returns a patch that
        creates it with defaults if DataHub has none and changes nothing
        otherwise, so the metric is listed as top-level in its model. A
        ``CREATE`` writes the default aspect directly, since the metric is new.
        """
        mcps: List[
            Union[MetadataChangeProposalWrapper, MetadataChangeProposalClass]
        ] = list(super().as_mcps(change_type=change_type))
        if self._get_aspect(MetricRelationshipsClass) is None:
            if change_type == ChangeTypeClass.CREATE:
                mcps.append(
                    MetadataChangeProposalWrapper(
                        entityUrn=str(self.urn),
                        aspect=MetricRelationshipsClass(),
                        changeType=change_type,
                    )
                )
            else:
                mcps.append(self._ensure_relationships_patch())
        return mcps

    def as_workunits(self) -> List[MetadataWorkUnit]:
        workunits = []
        for mcp in self.as_mcps():
            if isinstance(mcp, MetadataChangeProposalWrapper):
                workunits.append(mcp.as_workunit())
            else:
                workunits.append(
                    MetadataWorkUnit(
                        id=f"{mcp.entityUrn}-{mcp.aspectName}-ensure",
                        mcp_raw=mcp,
                    )
                )
        return workunits

    def _ensure_metric_upstreams(self) -> MetricUpstreamsClass:
        upstreams = self._get_aspect(MetricUpstreamsClass)
        if upstreams is None:
            upstreams = MetricUpstreamsClass()
            self._set_aspect(upstreams)
        return upstreams

    @property
    def upstream_datasets(self) -> Optional[List[str]]:
        """The dataset URNs this metric reads.

        ``None`` when ``metricUpstreams`` (or its ``datasetUpstreams``) is
        unset, and a list, possibly empty, when it is set.
        """
        upstreams = self._get_aspect(MetricUpstreamsClass)
        if upstreams is None or upstreams.datasetUpstreams is None:
            return None
        return [edge.destinationUrn for edge in upstreams.datasetUpstreams]

    @property
    def upstream_fields(self) -> Optional[List[str]]:
        """The column (``schemaField``) URNs this metric reads.

        ``None`` when ``fieldUpstreams`` is unset, and a list, possibly empty,
        when it is set.
        """
        upstreams = self._get_aspect(MetricUpstreamsClass)
        if upstreams is None or upstreams.fieldUpstreams is None:
            return None
        return [edge.destinationUrn for edge in upstreams.fieldUpstreams]

    def _write_upstreams(
        self, resolved: _ResolvedUpstreams, *, fields_given: bool
    ) -> None:
        upstreams = self._ensure_metric_upstreams()
        upstreams.datasetUpstreams = replace_edges(
            upstreams.datasetUpstreams, resolved.datasets
        )
        # Leave fieldUpstreams unset unless there are columns, the caller set
        # them (an explicit [] is kept), or it is already set. Upserts replace
        # the whole aspect, so unset and [] leave the server in the same state.
        if resolved.fields or fields_given or upstreams.fieldUpstreams is not None:
            upstreams.fieldUpstreams = replace_edges(
                upstreams.fieldUpstreams, resolved.fields
            )

    def set_upstream_datasets(
        self,
        upstream_datasets: Sequence[UpstreamDatasetInputType],
        *,
        upstream_fields: Optional[Sequence[UpstreamFieldInputType]] = None,
    ) -> None:
        """Set the datasets (and optionally the columns) this metric reads from.

        For semantic-model-backed metrics these should be Semantic Model
        Dataset URNs so lineage flows Metric → SMD → Physical Dataset.

        Args:
            upstream_datasets: The full set of upstream datasets.
            upstream_fields: ``None`` (default) keeps the current column edges
                whose dataset is still upstream, so a dataset-only update does
                not wipe column lineage written earlier. A list, including
                ``[]``, replaces the column edges; their parent datasets are
                added to ``upstream_datasets``.
        """
        fields_given = upstream_fields is not None
        if upstream_fields is None:
            datasets = {
                _parse_upstream_dataset(ds) for ds in as_input_list(upstream_datasets)
            }
            upstream_fields = [
                f
                for f in self.upstream_fields or []
                if SchemaFieldUrn.from_string(f).parent in datasets
            ]
        self._write_upstreams(
            _resolve_upstreams(datasets=upstream_datasets, fields=upstream_fields),
            fields_given=fields_given,
        )

    def add_upstream_dataset(self, upstream_dataset: UpstreamDatasetInputType) -> None:
        self._write_upstreams(
            _resolve_upstreams(
                datasets=[*(self.upstream_datasets or []), upstream_dataset],
                fields=self.upstream_fields or [],
            ),
            fields_given=False,
        )

    def remove_upstream_dataset(
        self, upstream_dataset: UpstreamDatasetInputType
    ) -> None:
        """Remove an upstream dataset together with its column edges."""
        dataset = _parse_upstream_dataset(upstream_dataset)
        # Nothing set locally: don't materialize an empty aspect, which an
        # upsert would write and so clear the server's upstreams.
        if self._get_aspect(MetricUpstreamsClass) is None:
            return
        self._write_upstreams(
            _resolve_upstreams(
                datasets=[ds for ds in self.upstream_datasets or [] if ds != dataset],
                fields=[
                    f
                    for f in self.upstream_fields or []
                    if SchemaFieldUrn.from_string(f).parent != dataset
                ],
            ),
            fields_given=False,
        )

    def set_upstream_fields(
        self, upstream_fields: Sequence[UpstreamFieldInputType]
    ) -> None:
        """Replace the column edges, keeping the current upstream datasets.

        Each field's parent dataset is added to the upstream datasets.
        """
        self._write_upstreams(
            _resolve_upstreams(
                datasets=self.upstream_datasets or [], fields=upstream_fields
            ),
            fields_given=True,
        )

    def add_upstream_field(self, upstream_field: UpstreamFieldInputType) -> None:
        self._write_upstreams(
            _resolve_upstreams(
                datasets=self.upstream_datasets or [],
                fields=[*(self.upstream_fields or []), upstream_field],
            ),
            fields_given=True,
        )

    def remove_upstream_field(self, upstream_field: UpstreamFieldInputType) -> None:
        """Remove a column edge. Its parent dataset stays upstream."""
        field = str(_parse_upstream_field(upstream_field))
        if self._get_aspect(MetricUpstreamsClass) is None:
            return
        self._write_upstreams(
            _resolve_upstreams(
                datasets=self.upstream_datasets or [],
                fields=[f for f in self.upstream_fields or [] if f != field],
            ),
            fields_given=True,
        )

    @property
    def ai_context(self) -> Optional[AiContextClass]:
        return self._get_aspect(AiContextClass)

    def set_ai_context(self, ai_context: AiContextInput) -> None:
        built = build_ai_context(ai_context)
        if built is not None:
            self._set_aspect(built)
            return
        # Empty input clears it. On a graph-hydrated metric that previously had
        # an aiContext, emit an empty aspect to overwrite the server value —
        # as_mcps only emits present aspects, so a plain pop would leave the
        # server copy intact.
        if AiContextClass.ASPECT_NAME in (self._prev_aspects or {}):
            self._set_aspect(AiContextClass())
        else:
            self._aspects.pop(AiContextClass.ASPECT_NAME, None)  # type: ignore
