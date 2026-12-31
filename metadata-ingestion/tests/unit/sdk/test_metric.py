"""Unit tests for the Metric SDK.

These tests assert the producer contract for the ``metric`` entity: URN
pattern, ``metricInfo`` shape (with optional expression and semantic-model
back-ref), the always-emitted ``metricRelationships`` (so ``hasParentMetric``
indexes as false), the always-emitted ``metricUpstreams`` (empty clears stale
upstreams), aiContext-only-when-non-empty, and ``metricUpstreams`` for
Metric → SMD table and column lineage.
"""

import json
import pathlib
from datetime import datetime, timezone
from typing import Any, Callable

import pytest

from datahub.errors import InvalidUpstreamUrnError, SdkUsageError
from datahub.metadata.schema_classes import (
    AiContextClass,
    AuditStampClass,
    ChangeTypeClass,
    DerivedMetricInputClass,
    DialectClass,
    EdgeClass,
    MetadataChangeProposalClass,
    MetricExpressionClass,
    MetricInfoClass,
    MetricRelationshipsClass,
    MetricUpstreamsClass,
    StatusClass,
)
from datahub.metadata.urns import (
    CorpUserUrn,
    DataPlatformUrn,
    MetricUrn,
    SchemaFieldUrn,
)
from datahub.sdk.entity import Entity
from datahub.sdk.metric import Metric
from datahub.sdk.semantic_model import (
    AiContextInput,
    DialectExpressionInput,
)
from datahub.testing.sdk_v2_helpers import assert_entity_golden
from datahub.utilities.urns.error import InvalidUrnError

_GOLDEN_DIR = pathlib.Path(__file__).parent / "metric_golden"


def _aspects_by_name(entity: Entity) -> dict[str, Any]:
    return {mcp.aspectName: mcp.aspect for mcp in entity.as_mcps() if mcp.aspectName}


def test_metric_urn_and_core_aspects() -> None:
    model_urn = (
        "urn:li:semanticModel:(urn:li:dataPlatform:snowflake,analytics,orders_model)"
    )
    metric = Metric(
        platform="snowflake",
        path="analytics",
        id="total_revenue",
        semantic_model=model_urn,
        name="Total Revenue",
        description="Sum of order amounts.",
    )
    assert metric.urn == MetricUrn(
        "urn:li:dataPlatform:snowflake", "analytics", "total_revenue"
    )
    assert str(metric.urn) == (
        "urn:li:metric:(urn:li:dataPlatform:snowflake,analytics,total_revenue)"
    )
    aspects = _aspects_by_name(metric)
    assert "status" in aspects
    assert isinstance(aspects["status"], StatusClass)
    assert aspects["status"].removed is False
    info = aspects["metricInfo"]
    assert isinstance(info, MetricInfoClass)
    assert info.name == "Total Revenue"
    assert info.description == "Sum of order amounts."
    assert info.semanticModel == model_urn
    # No expression provided -> omitted (never fabricated).
    assert info.expression is None
    # Lineage not given: left alone in DataHub.
    assert "metricRelationships" not in aspects
    assert "metricUpstreams" not in aspects
    # No aiContext when none provided.
    assert "aiContext" not in aspects


def test_metric_upstream_datasets() -> None:
    smd_urn = "urn:li:dataset:(urn:li:dataPlatform:snowflake,analytics.orders_model.orders_ds,PROD)"
    customers_urn = "urn:li:dataset:(urn:li:dataPlatform:snowflake,analytics.orders_model.customers_ds,PROD)"
    metric = Metric(
        platform="snowflake",
        path="analytics",
        id="total_revenue",
        semantic_model="urn:li:semanticModel:(urn:li:dataPlatform:snowflake,analytics,orders_model)",
        upstream_datasets=[smd_urn],
    )
    assert metric.upstream_datasets == [smd_urn]
    aspects = _aspects_by_name(metric)
    upstreams = aspects["metricUpstreams"]
    assert isinstance(upstreams, MetricUpstreamsClass)
    assert upstreams.datasetUpstreams == [EdgeClass(destinationUrn=smd_urn)]

    metric.set_upstream_datasets([smd_urn, customers_urn])
    assert metric.upstream_datasets == [smd_urn, customers_urn]
    aspects = _aspects_by_name(metric)
    assert aspects["metricUpstreams"].datasetUpstreams == [
        EdgeClass(destinationUrn=smd_urn),
        EdgeClass(destinationUrn=customers_urn),
    ]


_ORDERS_DS = "urn:li:dataset:(urn:li:dataPlatform:snowflake,analytics.orders_model.orders_ds,PROD)"
_AMOUNT_FIELD = f"urn:li:schemaField:({_ORDERS_DS},amount)"
_OTHER_FIELD = "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:snowflake,analytics.other,PROD),amount)"


def _orders_metric(**kwargs: Any) -> Metric:
    return Metric(
        platform="snowflake",
        path="analytics",
        id="total_revenue",
        semantic_model="urn:li:semanticModel:(urn:li:dataPlatform:snowflake,analytics,orders_model)",
        upstream_datasets=[_ORDERS_DS],
        **kwargs,
    )


def test_metric_upstream_fields() -> None:
    # Unset reads as None, so it can be told apart from an explicit [].
    assert _orders_metric().upstream_fields is None
    # A metric read from the server without metricUpstreams has no datasets set.
    built = _orders_metric()
    aspects = dict(built._aspects)
    aspects.pop("metricUpstreams")
    hydrated = Metric._new_from_graph(built.urn, aspects)
    assert hydrated.upstream_datasets is None
    assert hydrated.upstream_fields is None

    metric = _orders_metric(upstream_fields=[_AMOUNT_FIELD])
    assert metric.upstream_fields == [_AMOUNT_FIELD]
    assert _aspects_by_name(metric)["metricUpstreams"].fieldUpstreams == [
        EdgeClass(destinationUrn=_AMOUNT_FIELD)
    ]

    metric.set_upstream_fields([SchemaFieldUrn.from_string(_AMOUNT_FIELD)])
    assert metric.upstream_fields == [_AMOUNT_FIELD]

    metric.set_upstream_fields([])
    assert _aspects_by_name(metric)["metricUpstreams"].fieldUpstreams == []
    assert metric.upstream_fields == []


def test_metric_upstream_fields_keep_their_datasets_consistent() -> None:
    # A field's dataset is added rather than rejected.
    other_ds = SchemaFieldUrn.from_string(_OTHER_FIELD).parent
    metric = _orders_metric(upstream_fields=[_OTHER_FIELD])
    assert metric.upstream_datasets == [_ORDERS_DS, other_ds]

    # Removing a dataset drops its fields instead of raising.
    metric = _orders_metric(upstream_fields=[_AMOUNT_FIELD])
    metric.set_upstream_datasets([])
    assert metric.upstream_datasets == []
    assert metric.upstream_fields == []


def test_metric_name_defaults_to_id() -> None:
    metric = Metric(
        platform="snowflake",
        path="analytics",
        id="total_revenue",
        semantic_model="urn:li:semanticModel:(urn:li:dataPlatform:snowflake,analytics,orders_model)",
    )
    assert metric.name == "total_revenue"


def test_metric_expression_with_dialect() -> None:
    metric = Metric(
        platform="snowflake",
        path="analytics",
        id="total_revenue",
        semantic_model="urn:li:semanticModel:(urn:li:dataPlatform:snowflake,analytics,orders_model)",
        expression=DialectExpressionInput(
            expression="SUM(ORDERS.amount)", dialect=DialectClass.SNOWFLAKE
        ),
    )
    expr = metric.expression
    assert isinstance(expr, MetricExpressionClass)
    assert expr.dialects[0].dialect == DialectClass.SNOWFLAKE
    assert expr.dialects[0].expression == "SUM(ORDERS.amount)"


def test_metric_expression_bare_string_defaults_to_ansi_sql() -> None:
    metric = Metric(
        platform="snowflake",
        path="analytics",
        id="total_revenue",
        semantic_model="urn:li:semanticModel:(urn:li:dataPlatform:snowflake,analytics,orders_model)",
        expression="2 * total_revenue",
    )
    expr = metric.expression
    assert expr is not None
    assert expr.dialects[0].dialect == DialectClass.ANSI_SQL
    assert expr.dialects[0].expression == "2 * total_revenue"


def test_metric_expression_omitted_when_absent() -> None:
    metric = Metric(
        platform="snowflake",
        path="analytics",
        id="total_revenue",
        semantic_model="urn:li:semanticModel:(urn:li:dataPlatform:snowflake,analytics,orders_model)",
    )
    assert metric.expression is None
    info = _aspects_by_name(metric)["metricInfo"]
    assert info.expression is None


def test_metadata_only_metric_leaves_lineage_alone() -> None:
    # Updating a metric's metadata must not clear lineage stored in DataHub.
    metric = _metric(description="Updated description.")
    assert all(
        not isinstance(m.aspect, (MetricRelationshipsClass, MetricUpstreamsClass))
        for m in metric.as_mcps()
    )
    # An empty patch makes sure metricRelationships exists, so the metric is
    # listed as top-level, without changing an existing one.
    (patch,) = metric._extra_mcps()
    assert patch.aspectName == "metricRelationships"
    assert patch.changeType == ChangeTypeClass.PATCH
    assert json.loads(patch.aspect.value)["patch"] == []  # type: ignore[union-attr]
    assert any(
        isinstance(wu.metadata, MetadataChangeProposalClass)
        and wu.metadata.aspectName == "metricRelationships"
        for wu in metric.as_workunits()
    )


def test_create_writes_default_relationships() -> None:
    # A CREATE is for a new metric, so the default aspect is written directly.
    (rels,) = [
        m.aspect
        for m in _metric().as_mcps(ChangeTypeClass.CREATE)
        if m.aspectName == "metricRelationships"
    ]
    assert rels == MetricRelationshipsClass()
    assert _metric()._extra_mcps(ChangeTypeClass.CREATE) == []


def test_explicit_empty_lists_clear_lineage() -> None:
    aspects = _aspects_by_name(_metric(derived_from=[], upstream_datasets=[]))
    assert aspects["metricRelationships"] == MetricRelationshipsClass()
    assert aspects["metricUpstreams"].datasetUpstreams == []


def test_parent_and_related_metrics() -> None:
    parent = "urn:li:metric:(urn:li:dataPlatform:snowflake,analytics,orders)"
    other = "urn:li:metric:(urn:li:dataPlatform:snowflake,analytics,margin)"
    metric = _metric(parent_metric=parent, related_metrics=[other, other])
    assert metric.parent_metric == parent
    assert metric.related_metrics == [other]
    rels = _aspects_by_name(metric)["metricRelationships"]
    assert rels.parentMetric == parent
    assert rels.derivedFrom == []

    metric.add_related_metric(parent)
    metric.remove_related_metric(other)
    assert metric.related_metrics == [parent]
    metric.set_parent_metric(None)
    assert metric.parent_metric is None

    with pytest.raises(InvalidUpstreamUrnError):
        metric.set_parent_metric(_ORDERS)
    with pytest.raises(SdkUsageError):
        metric.set_parent_metric(metric.urn)
    with pytest.raises(InvalidUpstreamUrnError):
        metric.add_related_metric(_ORDERS)


def test_metric_derived_from_records_destination_urns() -> None:
    parent_urn = "urn:li:metric:(urn:li:dataPlatform:snowflake,analytics,total_revenue)"
    metric = Metric(
        platform="snowflake",
        path="analytics",
        id="double_revenue",
        semantic_model="urn:li:semanticModel:(urn:li:dataPlatform:snowflake,analytics,orders_model)",
        derived_from=[parent_urn],
    )
    rels = _aspects_by_name(metric)["metricRelationships"]
    assert len(rels.derivedFrom) == 1
    assert isinstance(rels.derivedFrom[0], DerivedMetricInputClass)
    assert rels.derivedFrom[0].destinationUrn == parent_urn
    assert rels.parentMetric is None


def test_metric_add_derived_from_dedupes() -> None:
    parent_urn = "urn:li:metric:(urn:li:dataPlatform:snowflake,analytics,total_revenue)"
    metric = Metric(
        platform="snowflake",
        path="analytics",
        id="double_revenue",
        semantic_model="urn:li:semanticModel:(urn:li:dataPlatform:snowflake,analytics,orders_model)",
        derived_from=[parent_urn],
    )
    metric.add_derived_from(parent_urn)  # duplicate -> no-op
    metric.add_derived_from(
        "urn:li:metric:(urn:li:dataPlatform:snowflake,analytics,other_metric)"
    )
    assert [d.destinationUrn for d in metric.derived_from] == [
        parent_urn,
        "urn:li:metric:(urn:li:dataPlatform:snowflake,analytics,other_metric)",
    ]


def test_metric_ai_context_only_emitted_when_non_empty() -> None:
    # Empty aiContext -> no aspect.
    metric = Metric(
        platform="snowflake",
        path="analytics",
        id="total_revenue",
        semantic_model="urn:li:semanticModel:(urn:li:dataPlatform:snowflake,analytics,orders_model)",
        ai_context=AiContextInput(),
    )
    assert "aiContext" not in _aspects_by_name(metric)
    assert metric.ai_context is None

    # Non-empty aiContext -> aspect emitted.
    metric2 = Metric(
        platform="snowflake",
        path="analytics",
        id="total_revenue",
        semantic_model="urn:li:semanticModel:(urn:li:dataPlatform:snowflake,analytics,orders_model)",
        ai_context=AiContextInput(synonyms=["revenue"]),
    )
    ai = metric2.ai_context
    assert isinstance(ai, AiContextClass)
    assert ai.synonyms == ["revenue"]


def test_metric_created_last_modified_roundtrip() -> None:
    ts = datetime(2023, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
    metric = Metric(
        platform="snowflake",
        path="analytics",
        id="total_revenue",
        semantic_model="urn:li:semanticModel:(urn:li:dataPlatform:snowflake,analytics,orders_model)",
        created=ts,
        last_modified=ts,
    )
    assert metric.created == ts
    assert metric.last_modified == ts


def test_metric_semantic_model_back_ref() -> None:
    model_urn = (
        "urn:li:semanticModel:(urn:li:dataPlatform:snowflake,analytics,orders_model)"
    )
    metric = Metric(
        platform="snowflake",
        path="analytics",
        id="total_revenue",
        semantic_model=model_urn,
    )
    assert metric.semantic_model == model_urn
    info = _aspects_by_name(metric)["metricInfo"]
    assert info.semanticModel == model_urn


def test_metric_platform() -> None:
    metric = Metric(
        platform="snowflake",
        path="analytics",
        id="total_revenue",
        semantic_model="urn:li:semanticModel:(urn:li:dataPlatform:snowflake,analytics,orders_model)",
    )
    assert metric.platform == DataPlatformUrn("urn:li:dataPlatform:snowflake")


def test_derived_from_mutators_preserve_sibling_relationship_fields() -> None:
    # Read-modify-write must not clobber parentMetric/relatedMetrics when only
    # derivedFrom changes.
    from datahub.metadata.schema_classes import EdgeClass

    parent = "urn:li:metric:(urn:li:dataPlatform:snowflake,analytics,base_revenue)"
    related = "urn:li:metric:(urn:li:dataPlatform:snowflake,analytics,related_revenue)"
    existing = "urn:li:metric:(urn:li:dataPlatform:snowflake,analytics,seed_revenue)"
    new = "urn:li:metric:(urn:li:dataPlatform:snowflake,analytics,extra_revenue)"

    metric = Metric(
        platform="snowflake",
        path="analytics",
        id="total_revenue",
        semantic_model="urn:li:semanticModel:(urn:li:dataPlatform:snowflake,analytics,orders_model)",
    )
    # Simulate a graph-hydrated aspect carrying server-set sibling fields.
    metric._set_aspect(
        MetricRelationshipsClass(
            parentMetric=parent,
            relatedMetrics=[EdgeClass(destinationUrn=related)],
            derivedFrom=[DerivedMetricInputClass(destinationUrn=existing)],
        )
    )

    metric.add_derived_from(new)
    rels = metric._get_aspect(MetricRelationshipsClass)
    assert rels is not None
    assert rels.parentMetric == parent
    assert [e.destinationUrn for e in rels.relatedMetrics] == [related]
    assert {d.destinationUrn for d in rels.derivedFrom} == {existing, new}

    metric.set_derived_from([new])
    rels = metric._get_aspect(MetricRelationshipsClass)
    assert rels is not None
    assert rels.parentMetric == parent
    assert [e.destinationUrn for e in rels.relatedMetrics] == [related]
    assert [d.destinationUrn for d in rels.derivedFrom] == [new]


def test_set_derived_from_dedupes_and_keeps_existing_entry_metadata() -> None:
    kept = "urn:li:metric:(urn:li:dataPlatform:snowflake,analytics,seed_revenue)"
    dropped = "urn:li:metric:(urn:li:dataPlatform:snowflake,analytics,old_revenue)"
    added = "urn:li:metric:(urn:li:dataPlatform:snowflake,analytics,extra_revenue)"
    stamp = AuditStampClass(time=1_700_000_000_000, actor="urn:li:corpuser:alice")

    metric = Metric(
        platform="snowflake",
        path="analytics",
        id="total_revenue",
        semantic_model="urn:li:semanticModel:(urn:li:dataPlatform:snowflake,analytics,orders_model)",
    )
    # Simulate a graph-hydrated aspect whose entries carry server-set stamps.
    metric._set_aspect(
        MetricRelationshipsClass(
            derivedFrom=[
                DerivedMetricInputClass(
                    destinationUrn=kept,
                    created=stamp,
                    lastModified=stamp,
                    properties={"k": "v"},
                ),
                DerivedMetricInputClass(destinationUrn=dropped),
            ],
        )
    )

    metric.set_derived_from([kept, added, kept])

    entries = metric.derived_from
    assert [d.destinationUrn for d in entries] == [kept, added]
    assert entries[0].created == stamp
    assert entries[0].lastModified == stamp
    assert entries[0].properties == {"k": "v"}
    assert entries[1].created is None


_SM = "urn:li:semanticModel:(urn:li:dataPlatform:snowflake,analytics,orders_model)"


def test_derived_from_scalar_string_is_single_edge() -> None:
    # A bare URN string must be one edge, not one edge per character.
    from datahub.sdk import require_metrics_support  # noqa: F401  (import sanity)

    metric = Metric(
        platform="snowflake",
        path="analytics",
        id="revenue",
        semantic_model=_SM,
        derived_from="urn:li:metric:(urn:li:dataPlatform:snowflake,analytics,base)",
    )
    edges = metric.derived_from
    assert len(edges) == 1
    assert (
        edges[0].destinationUrn
        == "urn:li:metric:(urn:li:dataPlatform:snowflake,analytics,base)"
    )


def test_semantic_model_reference_rejects_blank_and_malformed() -> None:
    from datahub.errors import SdkUsageError

    for bad in ("", "   ", "urn:li:placeholder"):
        with pytest.raises(SdkUsageError):
            Metric(
                platform="snowflake",
                path="analytics",
                id="revenue",
                semantic_model=bad,
            )


def test_set_semantic_model_rejects_blank() -> None:
    from datahub.errors import SdkUsageError

    metric = Metric(
        platform="snowflake", path="analytics", id="revenue", semantic_model=_SM
    )
    with pytest.raises(SdkUsageError):
        metric.set_semantic_model("")


def test_clear_hydrated_ai_context_emits_empty_overwrite() -> None:
    # Clearing an aiContext that was read from the graph must emit an empty
    # aspect to overwrite the server value, not silently drop it.
    metric = Metric(
        platform="snowflake",
        path="analytics",
        id="revenue",
        semantic_model=_SM,
        ai_context=AiContextInput(synonyms=["rev"]),
    )
    hydrated = Metric._new_from_graph(metric.urn, dict(metric._aspects))
    assert hydrated.ai_context is not None

    hydrated.set_ai_context(AiContextInput())  # clear
    emitted = {mcp.aspectName: mcp.aspect for mcp in hydrated.as_mcps()}
    assert "aiContext" in emitted  # overwrite emitted, not dropped
    cleared = emitted["aiContext"]
    assert isinstance(cleared, AiContextClass)
    assert cleared.synonyms is None
    assert cleared.instructions is None
    assert cleared.examples is None
    assert cleared.customInstructions is None


_ORDERS = (
    "urn:li:dataset:(urn:li:dataPlatform:snowflake,analytics.orders_model.orders,PROD)"
)
_CUSTOMERS = "urn:li:dataset:(urn:li:dataPlatform:snowflake,analytics.orders_model.customers,PROD)"
_AMOUNT = f"urn:li:schemaField:({_ORDERS},amount)"
_DISCOUNT = f"urn:li:schemaField:({_CUSTOMERS},discount)"


def _metric(**kwargs: Any) -> Metric:
    return Metric(
        platform="snowflake",
        path="analytics",
        id="revenue",
        semantic_model=_SM,
        **kwargs,
    )


def test_field_upstreams_written_only_when_given() -> None:
    # Omitted: left unset (an upsert replaces the whole aspect anyway).
    upstreams = _aspects_by_name(_metric(upstream_datasets=[]))["metricUpstreams"]
    assert upstreams.datasetUpstreams == []
    assert upstreams.fieldUpstreams is None
    # An explicit empty list is kept, to state "no columns".
    explicit = _aspects_by_name(_metric(upstream_fields=[]))["metricUpstreams"]
    assert explicit.fieldUpstreams == []


def test_upstream_fields_add_their_parent_datasets() -> None:
    # Plain strings and SchemaFieldUrn objects are both accepted.
    metric = _metric(
        upstream_datasets=[_ORDERS],
        upstream_fields=[_AMOUNT, SchemaFieldUrn(_CUSTOMERS, "discount")],
    )
    assert metric.upstream_datasets == [_ORDERS, _CUSTOMERS]
    assert metric.upstream_fields == [_AMOUNT, _DISCOUNT]
    upstreams = _aspects_by_name(metric)["metricUpstreams"]
    assert upstreams.fieldUpstreams == [
        EdgeClass(destinationUrn=_AMOUNT),
        EdgeClass(destinationUrn=_DISCOUNT),
    ]


def test_set_upstream_datasets_keeps_fields_unless_replaced() -> None:
    metric = _metric(upstream_fields=[_AMOUNT, _DISCOUNT])

    # None (default) keeps the fields whose dataset is still upstream.
    metric.set_upstream_datasets([_ORDERS])
    assert metric.upstream_datasets == [_ORDERS]
    assert metric.upstream_fields == [_AMOUNT]

    # An explicit empty list clears the column edges.
    metric.set_upstream_datasets([_ORDERS], upstream_fields=[])
    assert metric.upstream_fields == []


def test_dataset_and_field_add_remove() -> None:
    metric = _metric()
    metric.add_upstream_field(_AMOUNT)
    metric.add_upstream_field(_AMOUNT)
    assert metric.upstream_datasets == [_ORDERS]
    assert metric.upstream_fields == [_AMOUNT]

    metric.add_upstream_dataset(_CUSTOMERS)
    metric.remove_upstream_field(_AMOUNT)
    assert metric.upstream_datasets == [_ORDERS, _CUSTOMERS]
    assert metric.upstream_fields == []

    # Removing a dataset also drops its columns, so the server's
    # field-parent rule keeps holding.
    metric.set_upstream_fields([_AMOUNT, _DISCOUNT])
    metric.remove_upstream_dataset(_ORDERS)
    assert metric.upstream_datasets == [_CUSTOMERS]
    assert metric.upstream_fields == [_DISCOUNT]


_OTHER_METRIC = "urn:li:metric:(urn:li:dataPlatform:snowflake,analytics,other)"


@pytest.mark.parametrize(
    "kwargs",
    [
        {"upstream_datasets": [_OTHER_METRIC]},
        {"upstream_fields": ["not-a-urn"]},
        {"upstream_fields": [f"urn:li:schemaField:({_OTHER_METRIC},x)"]},
        {"derived_from": [_ORDERS]},
    ],
    ids=["metric-as-dataset", "bad-field", "field-of-metric", "dataset-as-metric"],
)
def test_bad_upstream_input_raises_one_error_type(kwargs: dict[str, Any]) -> None:
    with pytest.raises(InvalidUpstreamUrnError) as excinfo:
        _metric(**kwargs)
    # Callers catching either base class keep working.
    assert isinstance(excinfo.value, SdkUsageError)
    assert isinstance(excinfo.value, InvalidUrnError)


@pytest.mark.parametrize(
    "kwargs, hint",
    [
        ({"upstream_datasets": [_OTHER_METRIC]}, "derived_from"),
        ({"derived_from": [_ORDERS]}, "upstream_datasets"),
    ],
)
def test_wrong_entity_type_points_at_the_right_input(
    kwargs: dict[str, Any], hint: str
) -> None:
    with pytest.raises(InvalidUpstreamUrnError, match=hint):
        _metric(**kwargs)


def test_hydrated_metric_keeps_fields_and_edge_metadata_on_dataset_update() -> None:
    metric = _metric(upstream_fields=[_AMOUNT])
    upstreams = metric._get_aspect(MetricUpstreamsClass)
    assert upstreams is not None and upstreams.fieldUpstreams is not None
    upstreams.fieldUpstreams[0].properties = {"source": "ingestion"}

    hydrated = Metric._new_from_graph(metric.urn, dict(metric._aspects))
    hydrated.set_upstream_datasets([_ORDERS, _CUSTOMERS])

    emitted = _aspects_by_name(hydrated)["metricUpstreams"]
    assert [e.destinationUrn for e in emitted.datasetUpstreams] == [_ORDERS, _CUSTOMERS]
    assert emitted.fieldUpstreams == [
        EdgeClass(destinationUrn=_AMOUNT, properties={"source": "ingestion"})
    ]


def test_remove_derived_from() -> None:
    parent = "urn:li:metric:(urn:li:dataPlatform:snowflake,analytics,orders)"
    metric = _metric(derived_from=[parent])
    metric.remove_derived_from(parent)
    assert metric.derived_from == []


@pytest.mark.parametrize(
    "aspect_name, remove",
    [
        (
            "metricRelationships",
            lambda m: m.remove_derived_from(
                "urn:li:metric:(urn:li:dataPlatform:snowflake,analytics,orders)"
            ),
        ),
        (
            "metricRelationships",
            lambda m: m.remove_related_metric(
                "urn:li:metric:(urn:li:dataPlatform:snowflake,analytics,orders)"
            ),
        ),
        ("metricUpstreams", lambda m: m.remove_upstream_dataset(_ORDERS)),
        ("metricUpstreams", lambda m: m.remove_upstream_field(_AMOUNT)),
    ],
    ids=["derived_from", "related_metric", "upstream_dataset", "upstream_field"],
)
def test_remove_on_hydrated_metric_without_aspect_emits_nothing(
    aspect_name: str, remove: Callable[[Metric], None]
) -> None:
    # A hydrated metric whose server copy lacks the aspect: materializing an
    # empty one would clear the server's edges on upsert.
    metric = _metric(derived_from=[], upstream_datasets=[])
    aspects = dict(metric._aspects)
    aspects.pop(aspect_name)
    hydrated = Metric._new_from_graph(metric.urn, aspects)
    remove(hydrated)
    assert aspect_name not in _aspects_by_name(hydrated)


def test_derived_from_accepts_metric_entity() -> None:
    parent = Metric(
        platform="snowflake", path="analytics", id="orders", semantic_model=_SM
    )
    metric = _metric(derived_from=[parent])
    assert [d.destinationUrn for d in metric.derived_from] == [str(parent.urn)]


def test_derived_from_rejects_non_metric_input() -> None:
    metric = _metric()
    for mutate in (metric.add_derived_from, metric.remove_derived_from):
        with pytest.raises(InvalidUpstreamUrnError):
            mutate("not-a-urn")


def test_metric_external_url_subtype_and_browse_path() -> None:
    metric = _metric(
        external_url="https://example.com/metrics/revenue",
        subtype="Simple Metric",
        browse_path=["analytics", "orders_model"],
    )
    aspects = _aspects_by_name(metric)
    assert aspects["metricInfo"].externalUrl == "https://example.com/metrics/revenue"
    assert aspects["subTypes"].typeNames == ["Simple Metric"]
    assert [e.id for e in aspects["browsePathsV2"].path] == [
        "analytics",
        "orders_model",
    ]
    # Metrics cannot carry a container aspect.
    assert "container" not in aspects


def test_metric_browse_path_accepts_tuple_and_single_string() -> None:
    metric = _metric(browse_path=("analytics", "orders_model"))
    assert [e.id for e in _aspects_by_name(metric)["browsePathsV2"].path] == [
        "analytics",
        "orders_model",
    ]
    # A bare string is a one-entry path, not an empty one.
    metric.set_browse_path("analytics")
    assert [e.id for e in _aspects_by_name(metric)["browsePathsV2"].path] == [
        "analytics"
    ]


def test_metric_set_browse_path_none_clears_and_unsupported_type_raises() -> None:
    metric = _metric(browse_path=["analytics"])

    metric.set_browse_path(None)
    assert _aspects_by_name(metric)["browsePathsV2"].path == []

    metric.set_browse_path(["analytics"])
    with pytest.raises(SdkUsageError):
        metric.set_browse_path({"analytics": "orders_model"})  # type: ignore[arg-type]
    # A rejected input leaves the existing path in place.
    assert [e.id for e in _aspects_by_name(metric)["browsePathsV2"].path] == [
        "analytics"
    ]


def test_metric_full_golden() -> None:
    orders = "urn:li:dataset:(urn:li:dataPlatform:snowflake,analytics.orders_model.orders_ds,PROD)"
    customers = "urn:li:dataset:(urn:li:dataPlatform:snowflake,analytics.orders_model.customers_ds,PROD)"
    metric = Metric(
        platform="snowflake",
        path="analytics",
        id="revenue_per_customer",
        semantic_model="urn:li:semanticModel:(urn:li:dataPlatform:snowflake,analytics,orders_model)",
        name="Revenue per Customer",
        description="Order amount divided by distinct customers.",
        external_url="https://example.com/metrics/revenue_per_customer",
        created=datetime(2025, 1, 2, 3, 4, 5, tzinfo=timezone.utc),
        last_modified=datetime(2025, 1, 3, 3, 4, 5, tzinfo=timezone.utc),
        expression=DialectExpressionInput(
            expression="SUM(ORDERS.amount) / COUNT(DISTINCT CUSTOMERS.customer_id)",
            dialect=DialectClass.SNOWFLAKE,
        ),
        upstream_datasets=[orders],
        # The customers field's dataset is not listed above: it is added to
        # the upstream datasets automatically.
        upstream_fields=[
            f"urn:li:schemaField:({orders},amount)",
            f"urn:li:schemaField:({customers},customer_id)",
        ],
        derived_from=[
            "urn:li:metric:(urn:li:dataPlatform:snowflake,analytics,total_revenue)"
        ],
        subtype="Derived Metric",
        browse_path=["analytics", "orders_model"],
        owners=[CorpUserUrn("jdoe")],
        tags=["urn:li:tag:finance"],
    )

    assert_entity_golden(metric, _GOLDEN_DIR / "test_metric_full_golden.json")


_OTHER = "urn:li:metric:(urn:li:dataPlatform:snowflake,analytics,margin)"
_DERIVED = "urn:li:metric:(urn:li:dataPlatform:snowflake,analytics,orders)"


@pytest.mark.parametrize(
    "mutate",
    [
        lambda m: m.set_parent_metric(_OTHER),
        lambda m: m.set_related_metrics([_OTHER]),
        lambda m: m.add_related_metric(_OTHER),
    ],
    ids=["set_parent_metric", "set_related_metrics", "add_related_metric"],
)
def test_relationship_setters_keep_derived_from_on_hydrated_metric(
    mutate: Callable[[Metric], None],
) -> None:
    source = _metric(derived_from=[_DERIVED])
    hydrated = Metric._new_from_graph(source.urn, dict(source._aspects))
    mutate(hydrated)
    assert [d.destinationUrn for d in hydrated.derived_from] == [_DERIVED]


@pytest.mark.parametrize(
    "mutate",
    [
        lambda m: m.set_derived_from([_OTHER, _ORDERS]),
        lambda m: m.add_derived_from(_ORDERS),
        lambda m: m.set_related_metrics([_OTHER, _ORDERS]),
        lambda m: m.add_related_metric(_ORDERS),
        lambda m: m.set_parent_metric(_ORDERS),
    ],
    ids=[
        "set_derived_from",
        "add_derived_from",
        "set_related_metrics",
        "add_related_metric",
        "set_parent_metric",
    ],
)
def test_rejected_input_leaves_metric_unchanged(
    mutate: Callable[[Metric], None],
) -> None:
    # On a metric with relationships set, nothing changes.
    metric = _metric(derived_from=[_DERIVED])
    before = MetricRelationshipsClass.from_obj(
        _aspects_by_name(metric)["metricRelationships"].to_obj()
    )
    with pytest.raises(InvalidUpstreamUrnError):
        mutate(metric)
    assert _aspects_by_name(metric)["metricRelationships"] == before

    # On a metric with none set, no aspect is created: an empty one would
    # replace DataHub's relationships on upsert.
    fresh = _metric()
    with pytest.raises(InvalidUpstreamUrnError):
        mutate(fresh)
    assert "metricRelationships" not in _aspects_by_name(fresh)


def test_upstream_fields_alone_replace_upstream_datasets() -> None:
    # Documented: fields without datasets write metricUpstreams too, with the
    # columns' parents as its datasets.
    upstreams = _aspects_by_name(_metric(upstream_fields=[_AMOUNT]))["metricUpstreams"]
    assert [e.destinationUrn for e in upstreams.datasetUpstreams] == [_ORDERS]
    cleared = _aspects_by_name(_metric(upstream_fields=[]))["metricUpstreams"]
    assert cleared.datasetUpstreams == []
    assert cleared.fieldUpstreams == []
