import pathlib
from typing import Any, Dict, List, Optional, Set, Tuple, Type, TypeVar
from unittest import mock

import pytest

from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.errors import SdkUsageError
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.dbt.dbt_common import (
    DBTCommonConfig,
    DBTMetric,
    DBTNode,
    DBTProject,
    DBTSourceReport,
    compile_owner_extraction_pattern,
    extract_dbt_metrics,
    make_meta_action_processor,
    parse_dbt_metric_filter,
    parse_semantic_model,
)
from datahub.ingestion.source.dbt.dbt_core import (
    DBTCoreConfig,
    DBTCoreSource,
    _resolve_database_schema,
)
from datahub.ingestion.source.dbt.dbt_semantic_model import (
    DbtSemanticModelMapper,
)
from datahub.metadata.schema_classes import (
    AuditStampClass,
    BrowsePathsV2Class,
    DatasetPropertiesClass,
    DialectClass,
    DialectExpressionClass,
    DomainsClass,
    ERModelRelationshipCardinalityClass,
    GlobalTagsClass,
    GlossaryTermAssociationClass,
    GlossaryTermsClass,
    MetricExpressionClass,
    MetricInfoClass,
    MetricRelationshipsClass,
    MetricUpstreamsClass,
    OwnerClass,
    OwnershipClass,
    SchemaMetadataClass,
    SemanticFieldAnnotationClass,
    SemanticFieldTypeClass,
    SemanticModelInfoClass,
    SemanticModelPropertiesClass,
    SemanticModelRelationshipClass,
    StructuredPropertiesClass,
    SubTypesClass,
    TagAssociationClass,
    UpstreamLineageClass,
)
from datahub.sdk.semantic_model import SemanticModel, SemanticModelDataset

_A = TypeVar("_A")

_PROJECT = "jaffle_shop"


def _mapper(
    *, project_name: str = _PROJECT, **overrides: Any
) -> DbtSemanticModelMapper:
    base: Dict[str, Any] = {"target_platform": "bigquery"}
    base.update(overrides)
    config = DBTCommonConfig.model_validate(base)
    return DbtSemanticModelMapper(
        config=config,
        report=DBTSourceReport(),
        project_name=project_name,
        platform_instance=config.platform_instance,
        meta_processor=make_meta_action_processor(config),
        compiled_owner_extraction_pattern=compile_owner_extraction_pattern(config),
    )


def _sm_node(
    name: str,
    raw: Dict[str, Any],
    *,
    upstreams: Optional[List[str]] = None,
    package_name: str = _PROJECT,
    convert_urns_to_lowercase: bool = False,
    description: str = "",
) -> DBTNode:
    return DBTNode(
        dbt_name=f"semantic_model.{package_name}.{name}",
        dbt_adapter="bigquery",
        dbt_package_name=package_name,
        database="db",
        schema="sc",
        name=name,
        alias=name,
        dbt_file_path="models/semantic_models.yml",
        node_type="semantic_model",
        max_loaded_at=None,
        comment="",
        description=description,
        upstream_nodes=upstreams or [],
        materialization=None,
        catalog_type=None,
        missing_from_catalog=False,
        meta={},
        query_tag={},
        tags=[],
        owner=None,
        language="yaml",
        columns=[],
        compiled_code=None,
        raw_code=None,
        convert_urns_to_lowercase=convert_urns_to_lowercase,
        semantic_model_def=parse_semantic_model(raw).definition,
    )


def _emit(
    mapper: DbtSemanticModelMapper,
    nodes: List[DBTNode],
    metrics: Optional[List[DBTMetric]] = None,
) -> List[MetadataWorkUnit]:
    return list(
        mapper.emit(
            semantic_model_nodes=nodes,
            metric_definitions=metrics or [],
            filtered_semantic_model_nodes=[],
            filtered_metric_names={},
        )
    )


def _aspects(
    workunits: List[MetadataWorkUnit], aspect_type: Type[_A]
) -> List[Tuple[str, _A]]:
    found: List[Tuple[str, _A]] = []
    for wu in workunits:
        aspect = getattr(wu.metadata, "aspect", None)
        urn = getattr(wu.metadata, "entityUrn", None)
        if isinstance(aspect, aspect_type) and urn is not None:
            found.append((urn, aspect))
    return found


def _one(workunits: List[MetadataWorkUnit], aspect_type: Type[_A]) -> _A:
    matches = _aspects(workunits, aspect_type)
    assert len(matches) == 1, f"expected exactly one {aspect_type.__name__}"
    return matches[0][1]


def _expression_of(
    expression: Optional[MetricExpressionClass],
) -> DialectExpressionClass:
    assert expression is not None
    assert len(expression.dialects) == 1
    return expression.dialects[0]


def _destinations(edges: Optional[List[Any]]) -> List[str]:
    assert edges is not None
    return [edge.destinationUrn for edge in edges]


def _relationships(
    info: SemanticModelInfoClass,
) -> List[SemanticModelRelationshipClass]:
    assert info.relationships is not None
    return info.relationships


def _is_time(annotation: SemanticFieldAnnotationClass) -> bool:
    assert annotation.dimension is not None
    return annotation.dimension.isTime


def _annotations(
    workunits: List[MetadataWorkUnit],
) -> Dict[str, SemanticFieldAnnotationClass]:
    return {
        urn.rsplit(",", 1)[1].rstrip(")"): aspect
        for urn, aspect in _aspects(workunits, SemanticFieldAnnotationClass)
    }


def _metrics(raw: Dict[str, Any]) -> List[DBTMetric]:
    return extract_dbt_metrics(manifest_metrics=raw, tag_prefix="").metrics


_ORDERS = {
    "entities": [
        {"name": "order_id", "type": "primary", "description": "The order key"},
        {"name": "customer_id", "type": "foreign"},
    ],
    "dimensions": [
        {
            "name": "ordered_at",
            "type": "time",
            "type_params": {"time_granularity": "day"},
        },
        {"name": "status", "type": "categorical", "description": "Order status"},
    ],
    "measures": [
        {"name": "order_total", "agg": "sum", "create_metric": True},
        {"name": "order_count", "agg": "count"},
    ],
}
_CUSTOMERS = {
    "entities": [{"name": "customer_id", "type": "primary"}],
    "dimensions": [{"name": "country", "type": "categorical"}],
    "measures": [{"name": "customer_ltv", "agg": "sum", "expr": "ltv * 0.9"}],
}


# --- the layer is additive --------------------------------------------------


def test_the_dataset_urn_is_the_one_the_dbt_path_already_emitted():
    node = _sm_node("orders", _ORDERS)
    workunits = _emit(_mapper(), [node])

    urns = [urn for urn, _ in _aspects(workunits, SemanticModelPropertiesClass)]
    assert urns == [node.get_urn("dbt", "PROD", None)]


def test_no_dataset_aspect_other_than_semantic_model_properties_is_written():
    # The ordinary dbt path owns datasetProperties, schemaMetadata, subTypes,
    # tags, owners and upstreamLineage for this urn, and runs them through
    # write_semantics. Re-emitting any of them here would silently overwrite.
    workunits = _emit(_mapper(), [_sm_node("orders", _ORDERS)])

    dataset_aspects = {
        getattr(wu.metadata, "aspectName", None)
        for wu in workunits
        if getattr(wu.metadata, "entityUrn", "").startswith("urn:li:dataset:")
    }
    assert dataset_aspects == {SemanticModelPropertiesClass.ASPECT_NAME}
    for forbidden in (
        DatasetPropertiesClass,
        SchemaMetadataClass,
        SubTypesClass,
        GlobalTagsClass,
        UpstreamLineageClass,
    ):
        assert not [
            urn
            for urn, _ in _aspects(workunits, forbidden)
            if urn.startswith("urn:li:dataset:")
        ]


def test_an_unvetted_field_aspect_is_dropped_rather_than_emitted(monkeypatch):
    # The dbt path writes schemaField-anchored aspects of its own
    # (structuredProperties, from column_meta_mapping), so "anchored on a
    # field" is not on its own a licence to emit.
    real_as_mcps = SemanticModelDataset.as_mcps

    def with_extra(self: SemanticModelDataset, **kwargs: Any) -> Any:
        mcps = real_as_mcps(self, **kwargs)
        field_urn = str(mcps[-1].entityUrn)
        return mcps + [
            MetadataChangeProposalWrapper(
                entityUrn=field_urn,
                aspect=StructuredPropertiesClass(properties=[]),
            )
        ]

    monkeypatch.setattr(SemanticModelDataset, "as_mcps", with_extra)
    mapper = _mapper()
    workunits = _emit(mapper, [_sm_node("orders", _ORDERS)])

    assert not _aspects(workunits, StructuredPropertiesClass)
    assert mapper.report.warnings


def test_dataset_urn_follows_convert_urns_to_lowercase():
    node = _sm_node("Orders", _ORDERS, convert_urns_to_lowercase=True)
    workunits = _emit(_mapper(convert_urns_to_lowercase=True), [node])

    urn, _ = _aspects(workunits, SemanticModelPropertiesClass)[0]
    assert urn.endswith("semantic_model.jaffle_shop.orders,PROD)")


# --- urns and structure -----------------------------------------------------


def test_one_semantic_model_per_project():
    workunits = _emit(
        _mapper(), [_sm_node("orders", _ORDERS), _sm_node("customers", _CUSTOMERS)]
    )

    model_urns = {urn for urn, _ in _aspects(workunits, SemanticModelInfoClass)}
    assert model_urns == {
        "urn:li:semanticModel:(urn:li:dataPlatform:dbt,jaffle_shop,semantic_layer)"
    }


def test_every_dataset_points_back_at_the_project_semantic_model():
    workunits = _emit(
        _mapper(), [_sm_node("orders", _ORDERS), _sm_node("customers", _CUSTOMERS)]
    )

    props = _aspects(workunits, SemanticModelPropertiesClass)
    assert {aspect.alias for _, aspect in props} == {"orders", "customers"}
    assert {aspect.semanticModel for _, aspect in props} == {
        "urn:li:semanticModel:(urn:li:dataPlatform:dbt,jaffle_shop,semantic_layer)"
    }


def test_platform_instance_is_folded_into_the_semantic_model_path():
    # semanticModelKey has no platform_instance field, so it has to live in
    # the path or two instances of one project would collide.
    workunits = _emit(
        _mapper(platform_instance="prod_dbt"), [_sm_node("orders", _ORDERS)]
    )

    model_urns = {urn for urn, _ in _aspects(workunits, SemanticModelInfoClass)}
    assert model_urns == {
        "urn:li:semanticModel:(urn:li:dataPlatform:dbt,prod_dbt.jaffle_shop,semantic_layer)"
    }


def test_platform_instance_equal_to_project_name_is_not_doubled():
    workunits = _emit(
        _mapper(platform_instance=_PROJECT), [_sm_node("orders", _ORDERS)]
    )

    model_urns = {urn for urn, _ in _aspects(workunits, SemanticModelInfoClass)}
    assert model_urns == {
        "urn:li:semanticModel:(urn:li:dataPlatform:dbt,jaffle_shop,semantic_layer)"
    }


def test_semantic_models_sharing_a_name_get_distinct_aliases():
    workunits = _emit(
        _mapper(),
        [
            _sm_node("orders", _ORDERS),
            _sm_node("orders", _CUSTOMERS, package_name="other_pkg"),
        ],
    )

    aliases = {
        aspect.alias for _, aspect in _aspects(workunits, SemanticModelPropertiesClass)
    }
    assert aliases == {"orders", "other_pkg_orders"}


# --- field annotations ------------------------------------------------------


def test_entities_dimensions_and_measures_become_annotated_fields():
    workunits = _emit(_mapper(), [_sm_node("orders", _ORDERS)])

    annotations = _annotations(workunits)
    assert set(annotations) == {
        "order_id",
        "customer_id",
        "ordered_at",
        "status",
        "order_total",
        "order_count",
    }
    assert annotations["order_id"].type == SemanticFieldTypeClass.DIMENSION
    assert annotations["order_total"].type == SemanticFieldTypeClass.MEASURE
    assert annotations["order_total"].aggregationFunction == "sum"


def test_time_dimension_sets_is_time():
    workunits = _emit(_mapper(), [_sm_node("orders", _ORDERS)])

    annotations = _annotations(workunits)
    assert _is_time(annotations["ordered_at"])
    assert not _is_time(annotations["status"])


def test_primary_entity_declared_on_the_model_is_a_join_target():
    # dbt lets a model name its key with `primary_entity` instead of listing
    # an entity of type `primary`; MetricFlow joins on it either way.
    workunits = _emit(
        _mapper(),
        [
            _sm_node("orders", {"entities": [{"name": "order_id", "type": "foreign"}]}),
            _sm_node(
                "lines",
                {
                    "entities": [{"name": "order_id", "type": "foreign"}],
                    "primary_entity": "order_id",
                },
            ),
        ],
    )

    rels = _relationships(_one(workunits, SemanticModelInfoClass))
    assert [(rel.from_, rel.to) for rel in rels] == [("orders", "lines")]


def test_field_expr_is_passed_through_and_absent_expr_is_alias_qualified():
    node = _sm_node(
        "orders",
        {
            "dimensions": [
                {"name": "day", "type": "categorical", "expr": "date_trunc(d)"},
                {"name": "plain", "type": "categorical"},
            ]
        },
    )
    annotations = _annotations(_emit(_mapper(), [node]))
    assert _expression_of(annotations["day"].expression).expression == "date_trunc(d)"
    assert _expression_of(annotations["plain"].expression).expression == "orders.plain"


def test_duplicate_field_name_across_kinds_is_dropped_with_a_warning():
    # dbt only enforces uniqueness within each of entities/dimensions/measures.
    mapper = _mapper()
    node = _sm_node(
        "orders",
        {
            "entities": [{"name": "amount", "type": "primary"}],
            "measures": [{"name": "amount", "agg": "sum"}],
        },
    )
    annotations = _annotations(_emit(mapper, [node]))

    assert annotations["amount"].type == SemanticFieldTypeClass.DIMENSION
    assert mapper.report.warnings


def test_unnamed_field_is_skipped_but_the_rest_survive():
    mapper = _mapper()
    node = _sm_node(
        "orders",
        {
            "entities": [{"name": "order_id", "type": "primary"}, {"type": "foreign"}],
        },
    )
    annotations = _annotations(_emit(mapper, [node]))

    assert set(annotations) == {"order_id"}
    assert mapper.report.warnings


def test_dialect_is_inferred_from_the_target_platform():
    node = _sm_node(
        "orders",
        {"dimensions": [{"name": "day", "type": "categorical", "expr": "trunc(d)"}]},
    )
    annotation = _annotations(_emit(_mapper(target_platform="snowflake"), [node]))[
        "day"
    ]
    assert _expression_of(annotation.expression).dialect == DialectClass.SNOWFLAKE


def test_unknown_target_platform_falls_back_to_ansi_sql():
    node = _sm_node(
        "orders",
        {"dimensions": [{"name": "day", "type": "categorical", "expr": "trunc(d)"}]},
    )
    annotation = _annotations(_emit(_mapper(target_platform="postgres"), [node]))["day"]
    assert _expression_of(annotation.expression).dialect == DialectClass.ANSI_SQL


# --- relationships ----------------------------------------------------------


def test_foreign_to_key_entity_derives_an_n_one_relationship():
    workunits = _emit(
        _mapper(), [_sm_node("orders", _ORDERS), _sm_node("customers", _CUSTOMERS)]
    )

    rels = _relationships(_one(workunits, SemanticModelInfoClass))
    assert len(rels) == 1
    assert (rels[0].from_, rels[0].to) == ("orders", "customers")
    assert rels[0].fromColumns == ["customer_id"]
    assert rels[0].toColumns == ["customer_id"]
    assert rels[0].cardinality == ERModelRelationshipCardinalityClass.N_ONE


def test_unique_target_is_also_n_one_not_one_one():
    # dbt documents joining one unique key to many foreign keys, so a unique
    # target is still the "one" side of a many-to-one.
    workunits = _emit(
        _mapper(),
        [
            _sm_node(
                "orders", {"entities": [{"name": "customer_id", "type": "foreign"}]}
            ),
            _sm_node(
                "customers", {"entities": [{"name": "customer_id", "type": "unique"}]}
            ),
        ],
    )

    rels = _relationships(_one(workunits, SemanticModelInfoClass))
    assert rels[0].cardinality == ERModelRelationshipCardinalityClass.N_ONE


def test_join_column_is_the_entity_name_not_its_expr():
    # `name` is the field path in the schema; the SDK raises on a join column
    # it cannot find there.
    workunits = _emit(
        _mapper(),
        [
            _sm_node(
                "orders",
                {
                    "entities": [
                        {"name": "customer_id", "type": "foreign", "expr": "cust_fk"}
                    ]
                },
            ),
            _sm_node(
                "customers",
                {
                    "entities": [
                        {"name": "customer_id", "type": "primary", "expr": "id"}
                    ]
                },
            ),
        ],
    )

    rels = _relationships(_one(workunits, SemanticModelInfoClass))
    assert rels[0].fromColumns == ["customer_id"]
    assert rels[0].toColumns == ["customer_id"]


def test_self_referencing_entity_produces_no_relationship():
    mapper = _mapper()
    workunits = _emit(
        mapper,
        [_sm_node("orders", {"entities": [{"name": "order_id", "type": "unique"}]})],
    )

    assert _one(workunits, SemanticModelInfoClass).relationships is None


def test_a_key_shared_across_models_joins_to_each_of_them():
    # Valid dbt: MetricFlow joins the referencing model to both, so emitting
    # neither edge would lose joins rather than avoid a guess.
    workunits = _emit(
        _mapper(),
        [
            _sm_node(
                "orders", {"entities": [{"name": "customer_id", "type": "foreign"}]}
            ),
            _sm_node(
                "customers", {"entities": [{"name": "customer_id", "type": "primary"}]}
            ),
            _sm_node(
                "accounts", {"entities": [{"name": "customer_id", "type": "primary"}]}
            ),
        ],
    )

    rels = _relationships(_one(workunits, SemanticModelInfoClass))
    assert {rel.to for rel in rels} == {"customers", "accounts"}


def test_unresolved_join_target_is_recorded_without_a_warning():
    # Legitimate when the referenced model is outside the ingested scope.
    mapper = _mapper()
    _emit(
        mapper,
        [
            _sm_node(
                "orders", {"entities": [{"name": "customer_id", "type": "foreign"}]}
            )
        ],
    )

    assert list(mapper.report.semantic_model_relationships_unresolved) == [
        "semantic_model.jaffle_shop.orders.customer_id"
    ]
    assert not mapper.report.warnings


def test_case_differing_entity_names_still_resolve_a_relationship():
    workunits = _emit(
        _mapper(),
        [
            _sm_node(
                "orders", {"entities": [{"name": "Customer_ID", "type": "foreign"}]}
            ),
            _sm_node(
                "customers", {"entities": [{"name": "customer_id", "type": "primary"}]}
            ),
        ],
    )

    rels = _relationships(_one(workunits, SemanticModelInfoClass))
    assert rels[0].fromColumns == ["Customer_ID"]
    assert rels[0].toColumns == ["customer_id"]


def test_primary_entity_without_a_matching_entity_is_not_a_join_target():
    # dbt allows primary_entity precisely for models with no such column, so
    # synthesizing one would fabricate a column that does not exist.
    mapper = _mapper()
    workunits = _emit(
        mapper,
        [
            _sm_node(
                "orders", {"entities": [{"name": "customer_id", "type": "foreign"}]}
            ),
            _sm_node(
                "customers",
                {
                    "dimensions": [{"name": "country", "type": "categorical"}],
                    "primary_entity": "customer_id",
                },
            ),
        ],
    )

    assert _one(workunits, SemanticModelInfoClass).relationships is None
    assert any(
        "cannot be joined to" in entry
        for entry in mapper.report.semantic_model_relationships_unresolved
    )


# --- metrics from measures --------------------------------------------------


def test_create_metric_measure_emits_a_metric_with_expression_and_upstream():
    node = _sm_node("orders", _ORDERS)
    workunits = _emit(_mapper(), [node])

    metrics = _aspects(workunits, MetricInfoClass)
    assert [urn for urn, _ in metrics] == [
        "urn:li:metric:(urn:li:dataPlatform:dbt,jaffle_shop,order_total)"
    ]
    assert (
        _expression_of(metrics[0][1].expression).expression == "sum(orders.order_total)"
    )
    upstreams = _one(workunits, MetricUpstreamsClass)
    assert _destinations(upstreams.datasetUpstreams) == [
        node.get_urn("dbt", "PROD", None)
    ]


def test_measure_without_create_metric_emits_no_metric():
    workunits = _emit(
        _mapper(), [_sm_node("orders", {"measures": [{"name": "total", "agg": "sum"}]})]
    )
    assert not _aspects(workunits, MetricInfoClass)


def test_measure_without_agg_emits_a_metric_without_an_expression():
    # A fabricated aggregation would be worse than an absent one.
    workunits = _emit(
        _mapper(),
        [_sm_node("orders", {"measures": [{"name": "total", "create_metric": True}]})],
    )
    assert _one(workunits, MetricInfoClass).expression is None


def test_metric_relationships_and_upstreams_are_always_emitted():
    # metricRelationships makes hasParentMetric index as false; metricUpstreams
    # clears stale upstreams on re-emit.
    workunits = _emit(_mapper(), [_sm_node("orders", _ORDERS)])
    assert _aspects(workunits, MetricRelationshipsClass)
    assert _aspects(workunits, MetricUpstreamsClass)


def test_a_create_metric_measure_with_no_name_does_not_abort_the_run():
    # MetricUrn rejects an empty id with InvalidUrnError, which is not an
    # SdkUsageError, so it would escape every guard and end the whole run.
    mapper = _mapper()
    workunits = _emit(
        mapper,
        [
            _sm_node(
                "orders",
                {
                    "measures": [
                        {"agg": "sum", "create_metric": True},
                        {"name": "total", "agg": "sum", "create_metric": True},
                    ]
                },
            )
        ],
    )

    assert [urn for urn, _ in _aspects(workunits, MetricInfoClass)] == [
        "urn:li:metric:(urn:li:dataPlatform:dbt,jaffle_shop,total)"
    ]
    assert mapper.report.warnings


def test_a_measure_dropped_as_a_duplicate_gets_no_metric():
    # Its metric's expression would qualify a field path the dataset's
    # annotated fields do not contain.
    mapper = _mapper()
    workunits = _emit(
        mapper,
        [
            _sm_node(
                "orders",
                {
                    "entities": [{"name": "amount", "type": "primary"}],
                    "measures": [
                        {"name": "amount", "agg": "sum", "create_metric": True}
                    ],
                },
            )
        ],
    )

    assert not _aspects(workunits, MetricInfoClass)
    assert mapper.report.warnings


def test_two_create_metric_measures_sharing_a_name_emit_one_metric():
    mapper = _mapper()
    measure = {"name": "total", "agg": "sum", "create_metric": True}
    workunits = _emit(
        mapper,
        [
            _sm_node("orders", {"measures": [measure]}),
            _sm_node("payments", {"measures": [measure]}),
        ],
    )

    assert len(_aspects(workunits, MetricInfoClass)) == 1
    assert mapper.report.warnings


# --- metrics from the manifest ----------------------------------------------


def test_manifest_metric_resolves_upstream_via_type_params_measure():
    node = _sm_node("orders", _ORDERS)
    metrics = _metrics(
        {
            "metric.jaffle_shop.revenue": {
                "name": "revenue",
                "label": "Revenue",
                "type": "simple",
                "type_params": {"measure": {"name": "order_count"}},
            }
        }
    )
    workunits = _emit(_mapper(), [node], metrics)

    info = {urn: aspect for urn, aspect in _aspects(workunits, MetricInfoClass)}
    revenue_urn = "urn:li:metric:(urn:li:dataPlatform:dbt,jaffle_shop,revenue)"
    assert info[revenue_urn].name == "Revenue"
    assert (
        _expression_of(info[revenue_urn].expression).expression
        == "count(orders.order_count)"
    )
    upstreams = {
        urn: aspect for urn, aspect in _aspects(workunits, MetricUpstreamsClass)
    }
    assert _destinations(upstreams[revenue_urn].datasetUpstreams) == [
        node.get_urn("dbt", "PROD", None)
    ]


def test_manifest_metric_resolves_upstream_via_depends_on():
    node = _sm_node("orders", _ORDERS)
    metrics = _metrics(
        {
            "metric.jaffle_shop.anything": {
                "name": "anything",
                "type": "simple",
                "depends_on": {"nodes": ["semantic_model.jaffle_shop.orders"]},
            }
        }
    )
    workunits = _emit(_mapper(), [node], metrics)

    upstreams = {
        urn: aspect for urn, aspect in _aspects(workunits, MetricUpstreamsClass)
    }
    anything = "urn:li:metric:(urn:li:dataPlatform:dbt,jaffle_shop,anything)"
    assert _destinations(upstreams[anything].datasetUpstreams) == [
        node.get_urn("dbt", "PROD", None)
    ]


def test_derived_metric_derives_from_referenced_metrics():
    metrics = _metrics(
        {
            "metric.jaffle_shop.base": {
                "name": "base",
                "type": "simple",
                "type_params": {"measure": {"name": "order_count"}},
            },
            "metric.jaffle_shop.discounted": {
                "name": "discounted",
                "type": "derived",
                "type_params": {"expr": "base * 0.9", "metrics": [{"name": "base"}]},
            },
        }
    )
    workunits = _emit(_mapper(), [_sm_node("orders", _ORDERS)], metrics)

    rels = {
        urn: aspect for urn, aspect in _aspects(workunits, MetricRelationshipsClass)
    }
    discounted = "urn:li:metric:(urn:li:dataPlatform:dbt,jaffle_shop,discounted)"
    assert _destinations(rels[discounted].derivedFrom) == [
        "urn:li:metric:(urn:li:dataPlatform:dbt,jaffle_shop,base)"
    ]


def test_ratio_metric_renders_both_sides_of_the_division():
    metrics = _metrics(
        {
            "metric.jaffle_shop.aov": {
                "name": "aov",
                "type": "ratio",
                "type_params": {
                    "numerator": {"name": "order_total"},
                    "denominator": {"name": "order_count"},
                },
            }
        }
    )
    workunits = _emit(_mapper(), [_sm_node("orders", _ORDERS)], metrics)

    info = {urn: aspect for urn, aspect in _aspects(workunits, MetricInfoClass)}
    aov = "urn:li:metric:(urn:li:dataPlatform:dbt,jaffle_shop,aov)"
    assert (
        _expression_of(info[aov].expression).expression
        == "sum(orders.order_total) / count(orders.order_count)"
    )


def test_a_ratio_keeps_lineage_to_the_dataset_its_expression_reads():
    # Its sides resolve to metrics for derivedFrom, but the expression is
    # rendered from the underlying measures, so the Metric -> Semantic Model
    # Dataset edge has to survive too.
    node = _sm_node("orders", _ORDERS)
    metrics = _metrics(
        {
            "metric.jaffle_shop.order_total": {
                "name": "order_total",
                "type": "simple",
                "type_params": {"measure": {"name": "order_total"}},
            },
            "metric.jaffle_shop.aov": {
                "name": "aov",
                "type": "ratio",
                "type_params": {
                    "numerator": {"name": "order_total"},
                    "denominator": {"name": "order_count"},
                },
            },
        }
    )
    workunits = _emit(_mapper(), [node], metrics)

    upstreams = {
        urn: aspect for urn, aspect in _aspects(workunits, MetricUpstreamsClass)
    }
    aov = "urn:li:metric:(urn:li:dataPlatform:dbt,jaffle_shop,aov)"
    assert _destinations(upstreams[aov].datasetUpstreams) == [
        node.get_urn("dbt", "PROD", None)
    ]
    rels = {
        urn: aspect for urn, aspect in _aspects(workunits, MetricRelationshipsClass)
    }
    assert _destinations(rels[aov].derivedFrom) == [
        "urn:li:metric:(urn:li:dataPlatform:dbt,jaffle_shop,order_total)"
    ]


# --- metric column-level lineage --------------------------------------------


def _field_upstreams(workunits: List[MetadataWorkUnit]) -> Dict[str, List[str]]:
    return {
        urn: _destinations(aspect.fieldUpstreams or [])
        for urn, aspect in _aspects(workunits, MetricUpstreamsClass)
    }


def _field(node: DBTNode, field_path: str) -> str:
    return f"urn:li:schemaField:({node.get_urn('dbt', 'PROD', None)},{field_path})"


def test_a_create_metric_measure_reads_its_own_column():
    node = _sm_node("orders", _ORDERS)
    workunits = _emit(_mapper(), [node])

    assert _field_upstreams(workunits) == {
        "urn:li:metric:(urn:li:dataPlatform:dbt,jaffle_shop,order_total)": [
            _field(node, "order_total")
        ]
    }


def test_metric_columns_follow_the_column_lowercase_rule():
    # The schemaField has to be the one the dbt path emitted, which is
    # lowercased under convert_column_urns_to_lowercase.
    node = _sm_node("orders", {"measures": [{"name": "Order_Total", "agg": "sum"}]})
    metrics = _metrics(
        {
            "metric.jaffle_shop.revenue": {
                "name": "revenue",
                "type": "simple",
                "type_params": {"measure": {"name": "Order_Total"}},
            }
        }
    )
    workunits = _emit(_mapper(convert_column_urns_to_lowercase=True), [node], metrics)

    revenue = "urn:li:metric:(urn:li:dataPlatform:dbt,jaffle_shop,revenue)"
    assert _field_upstreams(workunits)[revenue] == [_field(node, "order_total")]


def test_a_ratio_over_measures_reads_a_column_on_each_side():
    orders = _sm_node("orders", _ORDERS)
    customers = _sm_node("customers", _CUSTOMERS)
    metrics = _metrics(
        {
            "metric.jaffle_shop.ltv_per_order": {
                "name": "ltv_per_order",
                "type": "ratio",
                "type_params": {
                    "numerator": {"name": "customer_ltv"},
                    "denominator": {"name": "order_count"},
                },
            }
        }
    )
    workunits = _emit(_mapper(), [orders, customers], metrics)

    metric = "urn:li:metric:(urn:li:dataPlatform:dbt,jaffle_shop,ltv_per_order)"
    assert _field_upstreams(workunits)[metric] == [
        _field(customers, "customer_ltv"),
        _field(orders, "order_count"),
    ]
    upstreams = {
        urn: aspect for urn, aspect in _aspects(workunits, MetricUpstreamsClass)
    }
    assert _destinations(upstreams[metric].datasetUpstreams) == [
        customers.get_urn("dbt", "PROD", None),
        orders.get_urn("dbt", "PROD", None),
    ]


def test_a_derived_metric_reads_the_columns_dbt_lists_as_its_input_measures():
    # A compiled manifest fills a derived metric's input_measures with the
    # measures of every metric it builds on.
    metrics = _metrics(
        {
            "metric.jaffle_shop.base": {
                "name": "base",
                "type": "simple",
                "type_params": {"measure": {"name": "order_count"}},
            },
            "metric.jaffle_shop.discounted": {
                "name": "discounted",
                "type": "derived",
                "type_params": {
                    "expr": "base * 0.9",
                    "metrics": [{"name": "base"}],
                    "input_measures": [{"name": "order_count"}],
                },
            },
        }
    )
    mapper = _mapper()
    orders = _sm_node("orders", _ORDERS)
    workunits = _emit(mapper, [orders], metrics)

    discounted = "urn:li:metric:(urn:li:dataPlatform:dbt,jaffle_shop,discounted)"
    assert _field_upstreams(workunits)[discounted] == [_field(orders, "order_count")]
    assert mapper.report.num_metric_upstream_fields_unresolved == 0


def test_a_missing_measure_named_twice_is_counted_once():
    # A dbt 1.6-style ratio over measures lists each side in input_measures too.
    mapper = _mapper()
    metrics = _metrics(
        {
            "metric.jaffle_shop.ratio": {
                "name": "ratio",
                "type": "ratio",
                "type_params": {
                    "numerator": {"name": "nowhere"},
                    "denominator": {"name": "order_count"},
                    "input_measures": [{"name": "nowhere"}, {"name": "order_count"}],
                },
            }
        }
    )
    _emit(mapper, [_sm_node("orders", _ORDERS)], metrics)

    assert mapper.report.num_metric_upstream_fields_unresolved == 1


def test_an_unresolvable_measure_is_counted_not_referenced():
    # A schemaField urn for a column the dataset does not have would dangle.
    mapper = _mapper()
    metrics = _metrics(
        {
            "metric.jaffle_shop.revenue": {
                "name": "revenue",
                "type": "simple",
                "type_params": {"measure": {"name": "nowhere"}},
            }
        }
    )
    workunits = _emit(mapper, [_sm_node("orders", _ORDERS)], metrics)

    revenue = "urn:li:metric:(urn:li:dataPlatform:dbt,jaffle_shop,revenue)"
    assert _field_upstreams(workunits)[revenue] == []
    assert mapper.report.num_metric_upstream_fields_unresolved == 1


def test_a_ratio_side_naming_a_metric_is_not_counted_as_unresolved():
    # Each side is a derivedFrom edge, not a measure that failed to resolve;
    # the columns of both sides come from input_measures.
    mapper = _mapper()
    metrics = _metrics(
        {
            "metric.jaffle_shop.revenue": {
                "name": "revenue",
                "type": "simple",
                "type_params": {"measure": {"name": "order_total"}},
            },
            "metric.jaffle_shop.orders": {
                "name": "orders",
                "type": "simple",
                "type_params": {"measure": {"name": "order_count"}},
            },
            "metric.jaffle_shop.revenue_per_order": {
                "name": "revenue_per_order",
                "type": "ratio",
                "type_params": {
                    "numerator": {"name": "revenue"},
                    "denominator": {"name": "orders"},
                    "input_measures": [
                        {"name": "order_total"},
                        {"name": "order_count"},
                    ],
                },
            },
        }
    )
    orders = _sm_node("orders", _ORDERS)
    workunits = _emit(mapper, [orders], metrics)

    metric = "urn:li:metric:(urn:li:dataPlatform:dbt,jaffle_shop,revenue_per_order)"
    assert _field_upstreams(workunits)[metric] == [
        _field(orders, "order_total"),
        _field(orders, "order_count"),
    ]
    assert mapper.report.num_metric_upstream_fields_unresolved == 0


def test_a_ratio_side_naming_a_metric_skips_a_measure_that_only_shares_its_name():
    # The metric customer_ltv aggregates orders.order_total; the measure of the
    # same name on customers is not something the ratio reads.
    mapper = _mapper()
    metrics = _metrics(
        {
            "metric.jaffle_shop.customer_ltv": {
                "name": "customer_ltv",
                "type": "simple",
                "type_params": {"measure": {"name": "order_total"}},
            },
            "metric.jaffle_shop.ltv_per_order": {
                "name": "ltv_per_order",
                "type": "ratio",
                "type_params": {
                    "numerator": {"name": "customer_ltv"},
                    "denominator": {"name": "order_count"},
                    "input_measures": [
                        {"name": "order_total"},
                        {"name": "order_count"},
                    ],
                },
            },
        }
    )
    orders = _sm_node("orders", _ORDERS)
    customers = _sm_node("customers", _CUSTOMERS)
    workunits = _emit(mapper, [orders, customers], metrics)

    ratio = "urn:li:metric:(urn:li:dataPlatform:dbt,jaffle_shop,ltv_per_order)"
    assert _field_upstreams(workunits)[ratio] == [
        _field(orders, "order_total"),
        _field(orders, "order_count"),
    ]


def test_a_ratio_over_metrics_without_input_measures_gets_no_column_lineage():
    # Columns come from input_measures, which older manifests leave out on a
    # ratio. A side naming a metric is a derivedFrom edge only, even when a
    # measure shares the metric's name, so both sides are treated alike.
    mapper = _mapper()
    metrics = _metrics(
        {
            "metric.jaffle_shop.order_total": {
                "name": "order_total",
                "type": "simple",
                "type_params": {"measure": {"name": "order_total"}},
            },
            "metric.jaffle_shop.average_order": {
                "name": "average_order",
                "type": "ratio",
                "type_params": {
                    "numerator": {"name": "order_total"},
                    "denominator": {"name": "order_count"},
                },
            },
        }
    )
    orders = _sm_node("orders", _ORDERS)
    workunits = _emit(mapper, [orders], metrics)

    ratio = "urn:li:metric:(urn:li:dataPlatform:dbt,jaffle_shop,average_order)"
    # `order_count` names no metric, so it is a dbt 1.6-style measure side.
    assert _field_upstreams(workunits)[ratio] == [_field(orders, "order_count")]


def test_no_metric_column_lineage_when_column_lineage_is_disabled():
    mapper = _mapper(include_column_lineage=False)
    metrics = _metrics(
        {
            "metric.jaffle_shop.ltv_per_order": {
                "name": "ltv_per_order",
                "type": "ratio",
                "type_params": {
                    "numerator": {"name": "customer_ltv"},
                    "denominator": {"name": "nowhere"},
                    "input_measures": [
                        {"name": "customer_ltv"},
                        {"name": "nowhere"},
                    ],
                },
            }
        }
    )
    orders = _sm_node("orders", _ORDERS)
    customers = _sm_node("customers", _CUSTOMERS)
    workunits = _emit(mapper, [orders, customers], metrics)

    upstreams = dict(_aspects(workunits, MetricUpstreamsClass))
    order_total = "urn:li:metric:(urn:li:dataPlatform:dbt,jaffle_shop,order_total)"
    ratio = "urn:li:metric:(urn:li:dataPlatform:dbt,jaffle_shop,ltv_per_order)"
    assert set(upstreams) == {order_total, ratio}
    assert all(aspect.fieldUpstreams is None for aspect in upstreams.values())
    # Dataset-level lineage is not governed by the column-lineage option.
    assert _destinations(upstreams[order_total].datasetUpstreams) == [
        orders.get_urn("dbt", "PROD", None)
    ]
    assert _destinations(upstreams[ratio].datasetUpstreams) == [
        customers.get_urn("dbt", "PROD", None)
    ]
    assert mapper.report.num_metric_upstream_fields_unresolved == 0


def test_unresolvable_metric_reference_is_dropped_with_a_warning():
    # derivedFrom is indexed as lineage, so a wrong edge is worse than none.
    mapper = _mapper()
    metrics = _metrics(
        {
            "metric.jaffle_shop.derived": {
                "name": "derived",
                "type": "derived",
                "type_params": {"expr": "x", "metrics": [{"name": "nowhere"}]},
            }
        }
    )
    workunits = _emit(mapper, [_sm_node("orders", _ORDERS)], metrics)

    rels = {
        urn: aspect for urn, aspect in _aspects(workunits, MetricRelationshipsClass)
    }
    derived = "urn:li:metric:(urn:li:dataPlatform:dbt,jaffle_shop,derived)"
    assert _destinations(rels[derived].derivedFrom) == []
    assert mapper.report.warnings


def test_dbts_own_copy_of_a_create_metric_measure_is_not_warned_about():
    # dbt materializes a create_metric measure into `metrics:` itself, so the
    # name overlap is dbt's doing, not an author's mistake.
    mapper = _mapper()
    metrics = _metrics(
        {
            "metric.jaffle_shop.order_total": {
                "name": "order_total",
                "type": "simple",
                "type_params": {"measure": {"name": "order_total"}},
            }
        }
    )
    workunits = _emit(mapper, [_sm_node("orders", _ORDERS)], metrics)

    assert len(_aspects(workunits, MetricInfoClass)) == 1
    assert not mapper.report.warnings


def test_a_genuine_name_collision_with_a_measure_is_warned_about():
    mapper = _mapper()
    metrics = _metrics(
        {
            "metric.jaffle_shop.order_total": {
                "name": "order_total",
                "type": "derived",
                "type_params": {"expr": "something_else * 2"},
            }
        }
    )
    _emit(mapper, [_sm_node("orders", _ORDERS)], metrics)

    assert mapper.report.warnings


def test_metric_without_a_name_is_skipped():
    mapper = _mapper()
    metrics = _metrics({"metric.jaffle_shop.x": {"type": "simple"}})
    workunits = _emit(mapper, [_sm_node("orders", _ORDERS)], metrics)

    assert len(_aspects(workunits, MetricInfoClass)) == 1  # only order_total
    assert mapper.report.warnings


def test_metric_counters_reconcile_with_the_emitted_total():
    mapper = _mapper()
    metrics = _metrics(
        {
            "metric.jaffle_shop.revenue": {
                "name": "revenue",
                "type": "simple",
                "type_params": {"measure": {"name": "order_count"}},
            }
        }
    )
    _emit(mapper, [_sm_node("orders", _ORDERS)], metrics)

    report = mapper.report
    assert (
        report.num_metrics_from_measures + report.num_metrics_from_manifest
        == report.num_metrics_emitted + report.num_metrics_dropped
    )


# --- metric attributes metricInfo has no field for --------------------------


def test_metric_type_is_emitted_as_a_subtype():
    metrics = _metrics(
        {
            "metric.jaffle_shop.aov": {
                "name": "aov",
                "type": "ratio",
                "type_params": {
                    "numerator": {"name": "order_total"},
                    "denominator": {"name": "order_count"},
                },
            }
        }
    )
    workunits = _emit(_mapper(), [_sm_node("orders", _ORDERS)], metrics)

    subtypes = {
        urn: aspect.typeNames
        for urn, aspect in _aspects(workunits, SubTypesClass)
        if urn.startswith("urn:li:metric:")
    }
    assert subtypes["urn:li:metric:(urn:li:dataPlatform:dbt,jaffle_shop,aov)"] == [
        "Ratio"
    ]


def test_metric_filter_is_folded_into_the_expression():
    # metricInfo.expression has no filter field, and a dropped filter computes
    # a different number than the dbt definition.
    metrics = _metrics(
        {
            "metric.jaffle_shop.big": {
                "name": "big",
                "type": "simple",
                "type_params": {"measure": {"name": "order_total"}},
                "filter": {"where_filters": [{"where_sql_template": "amount > 100"}]},
            }
        }
    )
    workunits = _emit(_mapper(), [_sm_node("orders", _ORDERS)], metrics)

    info = {urn: aspect for urn, aspect in _aspects(workunits, MetricInfoClass)}
    big = "urn:li:metric:(urn:li:dataPlatform:dbt,jaffle_shop,big)"
    assert (
        _expression_of(info[big].expression).expression
        == "sum(orders.order_total) FILTER (WHERE amount > 100)"
    )
    # A filter in neither the string nor the where_filters shape is not read.
    assert parse_dbt_metric_filter({"unexpected": True}) is None
    assert parse_dbt_metric_filter(None) is None


def test_two_predicates_are_parenthesised_so_or_keeps_its_scope():
    metrics = _metrics(
        {
            "metric.jaffle_shop.big": {
                "name": "big",
                "type": "simple",
                "type_params": {
                    "measure": {
                        "name": "order_total",
                        "filter": {"where_filters": [{"where_sql_template": "a OR b"}]},
                    }
                },
                "filter": {"where_filters": [{"where_sql_template": "c OR d"}]},
            }
        }
    )
    workunits = _emit(_mapper(), [_sm_node("orders", _ORDERS)], metrics)

    info = {urn: aspect for urn, aspect in _aspects(workunits, MetricInfoClass)}
    big = "urn:li:metric:(urn:li:dataPlatform:dbt,jaffle_shop,big)"
    assert _expression_of(info[big].expression).expression == (
        "sum(orders.order_total) FILTER (WHERE (a OR b) AND (c OR d))"
    )


def test_a_cumulative_metric_says_how_it_accumulates():
    # Without the note a 7-day running total reads exactly like a plain total.
    metrics = _metrics(
        {
            "metric.jaffle_shop.running": {
                "name": "running",
                "type": "cumulative",
                "type_params": {
                    "measure": {"name": "order_total"},
                    "window": {"count": 7, "granularity": "day"},
                },
            }
        }
    )
    workunits = _emit(_mapper(), [_sm_node("orders", _ORDERS)], metrics)

    info = {urn: aspect for urn, aspect in _aspects(workunits, MetricInfoClass)}
    running = "urn:li:metric:(urn:li:dataPlatform:dbt,jaffle_shop,running)"
    assert _expression_of(info[running].expression).expression == (
        "sum(orders.order_total) /* cumulative over 7 day */"
    )


def test_a_simple_metric_gets_no_accumulation_note():
    metrics = _metrics(
        {
            "metric.jaffle_shop.plain": {
                "name": "plain",
                "type": "simple",
                "type_params": {"measure": {"name": "order_total"}},
            }
        }
    )
    workunits = _emit(_mapper(), [_sm_node("orders", _ORDERS)], metrics)

    info = {urn: aspect for urn, aspect in _aspects(workunits, MetricInfoClass)}
    plain = "urn:li:metric:(urn:li:dataPlatform:dbt,jaffle_shop,plain)"
    assert (
        _expression_of(info[plain].expression).expression == "sum(orders.order_total)"
    )


def _expression_for(name: str, metric: Dict[str, Any]) -> str:
    metrics = _metrics({f"metric.jaffle_shop.{name}": {"name": name, **metric}})
    workunits = _emit(_mapper(), [_sm_node("orders", _ORDERS)], metrics)
    info = {urn: aspect for urn, aspect in _aspects(workunits, MetricInfoClass)}
    urn = f"urn:li:metric:(urn:li:dataPlatform:dbt,jaffle_shop,{name})"
    return _expression_of(info[urn].expression).expression


@pytest.mark.parametrize(
    "offset, note",
    [
        pytest.param(
            {"offset_window": {"count": 1, "granularity": "month"}},
            "offset_window 1 month",
            id="offset_window",
        ),
        pytest.param(
            {"offset_window": "1 month"}, "offset_window 1 month", id="bare_string"
        ),
        pytest.param(
            {"offset_to_grain": "month"}, "offset_to_grain month", id="offset_to_grain"
        ),
    ],
)
def test_a_growth_metric_says_what_its_alias_stands_for(offset, note):
    # Both inputs are order_total; only the offset makes this growth and not 0.
    assert _expression_for(
        "growth",
        {
            "type": "derived",
            "type_params": {
                "expr": "(order_total - last_month) / last_month",
                "metrics": [
                    {"name": "order_total", "alias": None, "offset_window": None},
                    {"name": "order_total", "alias": "last_month", **offset},
                ],
            },
        },
    ) == (
        "(order_total - last_month) / last_month "
        f"/* last_month = order_total, {note} */"
    )


def test_a_derived_metric_states_the_filters_on_its_inputs():
    assert _expression_for(
        "net",
        {
            "type": "derived",
            "type_params": {
                "expr": "order_total - refunded",
                "metrics": [
                    {"name": "order_total"},
                    {
                        "name": "order_total",
                        "alias": "refunded",
                        "filter": {
                            "where_filters": [{"where_sql_template": "refunded"}]
                        },
                    },
                ],
            },
            "filter": {"where_filters": [{"where_sql_template": "region = 'EU'"}]},
        },
    ) == (
        "order_total - refunded /* filtered: region = 'EU'; "
        "refunded = order_total, filtered: refunded */"
    )


@pytest.mark.parametrize("alias", [None, "", "order_total"])
def test_an_input_that_is_just_its_metric_gets_no_note(alias):
    expr = "order_total * 2"
    assert (
        _expression_for(
            "double",
            {
                "type": "derived",
                "type_params": {
                    "expr": expr,
                    "metrics": [{"name": "order_total", "alias": alias}],
                },
            },
        )
        == expr
    )


def test_a_ratio_of_one_metric_to_itself_states_the_filter_that_differs():
    # `deals` is a metric, not a measure, so there is no aggregate for a FILTER.
    won = {"where_filters": [{"where_sql_template": "stage = 'won'"}]}
    assert _expression_for(
        "win_rate",
        {
            "type": "ratio",
            "type_params": {
                "numerator": {"name": "deals", "filter": won, "alias": "won_deals"},
                "denominator": {"name": "deals"},
            },
        },
    ) == ("deals / deals /* numerator = deals, filtered: stage = 'won' */")


def test_a_ratio_side_with_only_an_alias_gets_no_note():
    # A ratio's expression never uses the alias, so there is nothing to explain.
    assert (
        _expression_for(
            "win_rate",
            {
                "type": "ratio",
                "type_params": {
                    "numerator": {"name": "won", "alias": "won_deals"},
                    "denominator": {"name": "deals"},
                },
            },
        )
        == "won / deals"
    )


def test_a_ratio_over_measures_states_an_offset_but_not_its_filter_twice():
    paid = {"where_filters": [{"where_sql_template": "paid"}]}
    assert _expression_for(
        "retention",
        {
            "type": "ratio",
            "type_params": {
                "numerator": {"name": "order_total", "filter": paid},
                "denominator": {
                    "name": "order_total",
                    "filter": paid,
                    "offset_window": {"count": 12, "granularity": "month"},
                },
            },
        },
    ) == (
        "sum(orders.order_total) FILTER (WHERE paid) / "
        "sum(orders.order_total) FILTER (WHERE paid) "
        "/* denominator = order_total, offset_window 12 month */"
    )


def test_a_filter_on_a_ratio_is_stated_not_hung_off_the_denominator():
    # SQL's FILTER attaches to an aggregate call; `(a / b) FILTER (...)` would
    # constrain both sides, which is not what dbt means.
    metrics = _metrics(
        {
            "metric.jaffle_shop.aov": {
                "name": "aov",
                "type": "ratio",
                "type_params": {
                    "numerator": {"name": "order_total"},
                    "denominator": {"name": "order_count"},
                },
                "filter": {"where_filters": [{"where_sql_template": "region = 'EU'"}]},
            }
        }
    )
    workunits = _emit(_mapper(), [_sm_node("orders", _ORDERS)], metrics)

    info = {urn: aspect for urn, aspect in _aspects(workunits, MetricInfoClass)}
    aov = "urn:li:metric:(urn:li:dataPlatform:dbt,jaffle_shop,aov)"
    assert _expression_of(info[aov].expression).expression == (
        "sum(orders.order_total) / count(orders.order_count) "
        "/* filtered: region = 'EU' */"
    )


# --- meta_mapping on metrics -----------------------------------------------

_TERM_MAPPING = {
    "datahub.business_term": {
        "match": "^(.*)$",
        "operation": "add_term",
        "config": {"term": "{{ $match }}"},
    }
}
_REVENUE_URN = "urn:li:metric:(urn:li:dataPlatform:dbt,jaffle_shop,revenue)"


def _revenue(**fields: Any) -> List[DBTMetric]:
    return _metrics(
        {
            "metric.jaffle_shop.revenue": {
                "name": "revenue",
                "type": "simple",
                "type_params": {"measure": {"name": "order_count"}},
                **fields,
            }
        }
    )


def _metric_aspect(
    workunits: List[MetadataWorkUnit], aspect_type: Type[_A]
) -> Optional[_A]:
    return dict(_aspects(workunits, aspect_type)).get(_REVENUE_URN)


@pytest.mark.parametrize(
    "fields",
    [
        pytest.param(
            {"config": {"meta": {"datahub": {"business_term": "sales.revenue"}}}},
            id="config_meta",
        ),
        pytest.param(
            {"meta": {"datahub": {"business_term": "sales.revenue"}}},
            id="top_level_meta",
        ),
    ],
)
def test_meta_mapping_adds_glossary_terms_to_a_metric(fields: Dict[str, Any]) -> None:
    mapper = _mapper(enable_meta_mapping=True, meta_mapping=_TERM_MAPPING)
    workunits = _emit(mapper, [_sm_node("orders", _ORDERS)], _revenue(**fields))

    terms = _metric_aspect(workunits, GlossaryTermsClass)
    assert terms is not None
    assert [t.urn for t in terms.terms] == ["urn:li:glossaryTerm:sales.revenue"]


def test_meta_mapping_is_not_applied_to_metrics_when_disabled():
    mapper = _mapper(enable_meta_mapping=False, meta_mapping=_TERM_MAPPING)
    metrics = _revenue(config={"meta": {"datahub": {"business_term": "x"}}})
    workunits = _emit(mapper, [_sm_node("orders", _ORDERS)], metrics)

    assert _metric_aspect(workunits, GlossaryTermsClass) is None


def test_meta_mapped_tags_merge_with_the_metrics_own_tags():
    mapper = _mapper(
        enable_meta_mapping=True,
        meta_mapping={
            "tier": {
                "match": ".*",
                "operation": "add_tag",
                "config": {"tag": "tier_{{ $match }}"},
            }
        },
    )
    metrics = _revenue(tags=["finance"], config={"meta": {"tier": "gold"}})
    workunits = _emit(mapper, [_sm_node("orders", _ORDERS)], metrics)

    tags = _metric_aspect(workunits, GlobalTagsClass)
    assert tags is not None
    # The processor applies tag_prefix ("dbt:" by default) as it does for
    # models; _metrics() parses the metric's own tags with an empty prefix.
    assert [t.tag for t in tags.tags] == [
        "urn:li:tag:dbt:tier_gold",
        "urn:li:tag:finance",
    ]


def test_meta_mapped_owners_follow_enable_owner_extraction():
    owner_mapping = {
        "owner": {
            "match": ".*",
            "operation": "add_owner",
            "config": {"owner_type": "user"},
        }
    }
    metrics = _revenue(config={"meta": {"owner": "alice"}})

    enabled = _emit(
        _mapper(enable_meta_mapping=True, meta_mapping=owner_mapping),
        [_sm_node("orders", _ORDERS)],
        metrics,
    )
    ownership = _metric_aspect(enabled, OwnershipClass)
    assert ownership is not None
    assert [o.owner for o in ownership.owners] == ["urn:li:corpuser:alice"]

    disabled = _emit(
        _mapper(
            enable_meta_mapping=True,
            meta_mapping=owner_mapping,
            enable_owner_extraction=False,
        ),
        [_sm_node("orders", _ORDERS)],
        metrics,
    )
    assert _metric_aspect(disabled, OwnershipClass) is None


@pytest.mark.parametrize(
    "meta_owner, expected",
    [
        ("team:alice@example.com", ["urn:li:corpuser:alice"]),
        (
            ["team:alice@example.com", "team:bob@example.com"],
            ["urn:li:corpuser:alice", "urn:li:corpuser:bob"],
        ),
    ],
)
def test_metric_owner_falls_back_to_meta_owner_like_a_dbt_node(
    meta_owner: Any, expected: List[str]
) -> None:
    # No add_owner rule: a model with this meta gets the owner from meta.owner,
    # after owner_extraction_pattern and strip_user_ids_from_email, applied to
    # each owner of a list.
    mapper = _mapper(
        owner_extraction_pattern=r"^team:(?P<owner>.+)$",
        strip_user_ids_from_email=True,
    )
    metrics = _revenue(meta={"owner": meta_owner})
    workunits = _emit(mapper, [_sm_node("orders", _ORDERS)], metrics)

    ownership = _metric_aspect(workunits, OwnershipClass)
    assert ownership is not None
    assert [o.owner for o in ownership.owners] == expected


def _two_metrics(**revenue_fields: Any) -> List[DBTMetric]:
    return _metrics(
        {
            "metric.jaffle_shop.revenue": {
                "name": "revenue",
                "type": "simple",
                "type_params": {"measure": {"name": "order_count"}},
                **revenue_fields,
            },
            "metric.jaffle_shop.orders_placed": {
                "name": "orders_placed",
                "type": "simple",
                "type_params": {"measure": {"name": "order_count"}},
            },
        }
    )


def _metric_info_urns(workunits: List[MetadataWorkUnit]) -> Set[str]:
    return {urn for urn, _ in _aspects(workunits, MetricInfoClass)}


_ORDERS_PLACED_URN = "urn:li:metric:(urn:li:dataPlatform:dbt,jaffle_shop,orders_placed)"


def test_a_failed_server_merge_skips_only_that_metric_like_a_dbt_node() -> None:
    def failing_merge(urn: str, aspects: List[Any]) -> None:
        if urn == _REVENUE_URN:
            raise RuntimeError("503 from GMS")

    mapper = _mapper(enable_meta_mapping=True, meta_mapping=_TERM_MAPPING)
    mapper.merge_with_server_aspects = failing_merge
    metrics = _two_metrics(
        tags=["finance"], config={"meta": {"datahub": {"business_term": "t"}}}
    )
    workunits = _emit(mapper, [_sm_node("orders", _ORDERS)], metrics)

    # Not written without its merged aspects, which would overwrite the server's.
    emitted = _metric_info_urns(workunits)
    assert _ORDERS_PLACED_URN in emitted and _REVENUE_URN not in emitted
    assert mapper.report.node_emission_failures == 1
    assert mapper.report.num_metrics_dropped == 1
    assert len(mapper.report.warnings) == 1


def test_a_failed_meta_mapping_skips_only_that_metric_like_a_dbt_node() -> None:
    mapper = _mapper(enable_meta_mapping=True, meta_mapping=_TERM_MAPPING)
    metrics = _two_metrics(config={"meta": {"datahub": {"business_term": "t"}}})
    with mock.patch.object(
        mapper.meta_processor, "process", side_effect=ValueError("bad rule")
    ):
        workunits = _emit(mapper, [_sm_node("orders", _ORDERS)], metrics)

    # orders_placed has no meta, so the processor never runs for it.
    emitted = _metric_info_urns(workunits)
    assert _ORDERS_PLACED_URN in emitted and _REVENUE_URN not in emitted
    assert mapper.report.node_emission_failures == 1
    assert mapper.report.num_metrics_dropped == 1
    assert len(mapper.report.warnings) == 1


def _reconciles(report: DBTSourceReport) -> bool:
    return (
        report.num_metrics_from_measures + report.num_metrics_from_manifest
        == report.num_metrics_emitted + report.num_metrics_dropped
    )


def test_a_skipped_metric_is_not_replaced_by_its_create_metric_measure() -> None:
    # dbt copies every create_metric measure into `metrics:`, so a metric
    # sharing a measure's name is the common case.
    order_total = "urn:li:metric:(urn:li:dataPlatform:dbt,jaffle_shop,order_total)"
    mapper = _mapper(enable_meta_mapping=True, meta_mapping=_TERM_MAPPING)
    metrics = _metrics(
        {
            "metric.jaffle_shop.order_total": {
                "name": "order_total",
                "type": "simple",
                "type_params": {"measure": {"name": "order_total"}},
                "config": {"meta": {"datahub": {"business_term": "t"}}},
            }
        }
    )
    with mock.patch.object(
        mapper.meta_processor, "process", side_effect=ValueError("bad rule")
    ):
        workunits = _emit(mapper, [_sm_node("orders", _ORDERS)], metrics)

    assert order_total not in {wu.get_urn() for wu in workunits}
    assert mapper.report.num_metrics_dropped == 1
    assert _reconciles(mapper.report)


def test_a_derived_metric_has_no_edge_to_a_skipped_metric() -> None:
    mapper = _mapper(enable_meta_mapping=True, meta_mapping=_TERM_MAPPING)
    metrics = _metrics(
        {
            "metric.jaffle_shop.base": {
                "name": "base",
                "type": "simple",
                "type_params": {"measure": {"name": "order_count"}},
                "config": {"meta": {"datahub": {"business_term": "t"}}},
            },
            "metric.jaffle_shop.discounted": {
                "name": "discounted",
                "type": "derived",
                "type_params": {"expr": "base * 0.9", "metrics": [{"name": "base"}]},
            },
        }
    )
    with mock.patch.object(
        mapper.meta_processor, "process", side_effect=ValueError("bad rule")
    ):
        workunits = _emit(mapper, [_sm_node("orders", _ORDERS)], metrics)

    rels = dict(_aspects(workunits, MetricRelationshipsClass))
    discounted = "urn:li:metric:(urn:li:dataPlatform:dbt,jaffle_shop,discounted)"
    assert _destinations(rels[discounted].derivedFrom) == []
    # Only the skip itself is reported, not an "unknown metric" reference.
    assert len(mapper.report.warnings) == 1


@pytest.mark.parametrize(
    "meta_owner",
    [{"email": "alice@example.com"}, 7, ["alice", 7]],
)
def test_an_unusable_meta_owner_is_reported_and_the_metric_still_emitted(
    meta_owner: Any,
) -> None:
    mapper = _mapper()
    metrics = _revenue(meta={"owner": meta_owner})
    workunits = _emit(mapper, [_sm_node("orders", _ORDERS)], metrics)

    assert _REVENUE_URN in _metric_info_urns(workunits)
    assert _metric_aspect(workunits, OwnershipClass) is None
    assert [w.title for w in mapper.report.warnings] == [
        "Ignored the owner of a dbt metric"
    ]


@pytest.mark.parametrize("meta_owner", ["", []])
def test_an_empty_meta_owner_is_treated_as_absent(meta_owner: Any) -> None:
    mapper = _mapper()
    metrics = _revenue(meta={"owner": meta_owner})
    workunits = _emit(mapper, [_sm_node("orders", _ORDERS)], metrics)

    assert _metric_aspect(workunits, OwnershipClass) is None
    assert not mapper.report.warnings


def test_an_unusable_meta_owner_is_not_reported_when_add_owner_matched() -> None:
    mapper = _mapper(
        enable_meta_mapping=True,
        meta_mapping={
            "team": {
                "match": ".*",
                "operation": "add_owner",
                "config": {"owner_type": "user"},
            }
        },
    )
    metrics = _revenue(meta={"owner": {"email": "alice@example.com"}, "team": "bob"})
    workunits = _emit(mapper, [_sm_node("orders", _ORDERS)], metrics)

    ownership = _metric_aspect(workunits, OwnershipClass)
    assert ownership is not None
    assert [o.owner for o in ownership.owners] == ["urn:li:corpuser:bob"]
    assert not mapper.report.warnings


def test_meta_mapping_adds_a_domain_to_a_metric() -> None:
    mapper = _mapper(
        enable_meta_mapping=True,
        meta_mapping={
            "area": {
                "match": ".*",
                "operation": "add_domain",
                "config": {"domain": "Finance"},
            }
        },
    )
    metrics = _revenue(config={"meta": {"area": "finance"}})
    workunits = _emit(mapper, [_sm_node("orders", _ORDERS)], metrics)

    domains = _metric_aspect(workunits, DomainsClass)
    assert domains is not None
    assert domains.domains == ["urn:li:domain:Finance"]


def _server_graph() -> mock.MagicMock:
    graph = mock.MagicMock()
    graph.get_ownership.return_value = OwnershipClass(
        owners=[OwnerClass(owner="urn:li:corpuser:ui_owner", type="DATAOWNER")]
    )
    graph.get_tags.return_value = GlobalTagsClass(
        tags=[
            TagAssociationClass(tag="urn:li:tag:server_tag"),
            # Written by an earlier run; this run no longer has it.
            TagAssociationClass(tag="urn:li:tag:dbt:old"),
        ]
    )
    graph.get_glossary_terms.return_value = GlossaryTermsClass(
        terms=[GlossaryTermAssociationClass(urn="urn:li:glossaryTerm:server_term")],
        auditStamp=AuditStampClass(time=0, actor="urn:li:corpuser:ui"),
    )
    return graph


@pytest.mark.parametrize(
    "write_semantics, keeps_server_values",
    [("PATCH", True), ("OVERRIDE", False)],
)
def test_patch_keeps_server_owners_tags_and_terms_on_metrics(
    write_semantics: str, keeps_server_values: bool
) -> None:
    source = _source(
        write_semantics=write_semantics,
        graph=_server_graph(),
        target_platform="bigquery",
        emit_semantic_model_entities=True,
        enable_meta_mapping=True,
        meta_mapping=_TERM_MAPPING,
    )
    metrics = extract_dbt_metrics(
        manifest_metrics={
            "metric.jaffle_shop.revenue": {
                "name": "revenue",
                "type": "simple",
                "type_params": {"measure": {"name": "order_count"}},
                "tags": ["finance"],
                "meta": {"owner": "alice"},
                "config": {"meta": {"datahub": {"business_term": "sales.revenue"}}},
            }
        },
        tag_prefix="dbt:",
    )
    node = _sm_node("orders", _ORDERS)
    project = DBTProject(
        nodes=[node],
        exposures=[],
        metrics=metrics,
        platform_instance=None,
        project_name=_PROJECT,
        manifest_path=None,
        artifact_props={},
        catalog_generated_at=None,
        manifest_generated_at=None,
    )
    workunits = list(
        source._create_semantic_model_workunits(
            project,
            [node],
            filtered_semantic_model_nodes=[],
        )
    )

    ownership = _metric_aspect(workunits, OwnershipClass)
    tags = _metric_aspect(workunits, GlobalTagsClass)
    terms = _metric_aspect(workunits, GlossaryTermsClass)
    assert ownership is not None and tags is not None and terms is not None
    owner_urns = [o.owner for o in ownership.owners]
    tag_urns = [t.tag for t in tags.tags]
    term_urns = [t.urn for t in terms.terms]
    assert ("urn:li:corpuser:ui_owner" in owner_urns) is keeps_server_values
    assert ("urn:li:tag:server_tag" in tag_urns) is keeps_server_values
    assert ("urn:li:glossaryTerm:server_term" in term_urns) is keeps_server_values
    assert "urn:li:corpuser:alice" in owner_urns
    assert "urn:li:tag:dbt:finance" in tag_urns
    # A dbt-prefixed tag on the server is this source's own, so it is replaced.
    assert "urn:li:tag:dbt:old" not in tag_urns
    assert "urn:li:glossaryTerm:sales.revenue" in term_urns


@pytest.mark.parametrize(
    "fields, expected",
    [
        ({"config": {"meta": {"a": 1}}, "meta": {"b": 2}}, {"a": 1}),
        ({"config": {"meta": {}}, "meta": {"b": 2}}, {"b": 2}),
        ({"config": {"meta": "not an object"}, "meta": {"b": 2}}, {"b": 2}),
        ({"meta": "not an object"}, {}),
        ({}, {}),
    ],
)
def test_metric_meta_prefers_config_meta(
    fields: Dict[str, Any], expected: Dict[str, Any]
) -> None:
    assert _revenue(**fields)[0].meta == expected


@pytest.mark.parametrize(
    "fields, expected",
    [
        # Unlike meta, top-level meta.owner wins, as for dbt nodes.
        (
            {"config": {"meta": {"owner": "a"}}, "meta": {"owner": "b"}},
            "b",
        ),
        ({"config": {"meta": {"owner": "a"}}, "meta": {}}, "a"),
    ],
)
def test_metric_owner_prefers_top_level_meta(
    fields: Dict[str, Any], expected: str
) -> None:
    assert _revenue(**fields)[0].owner == expected


# --- browse paths -----------------------------------------------------------


def test_browse_paths_are_emitted_for_the_semantic_model_and_its_metrics():
    # Neither entity type has a container aspect, so without this GMS drops
    # them into a literal "Default" folder.
    workunits = _emit(_mapper(), [_sm_node("orders", _ORDERS)])

    paths = {urn for urn, _ in _aspects(workunits, BrowsePathsV2Class)}
    assert paths == {
        "urn:li:semanticModel:(urn:li:dataPlatform:dbt,jaffle_shop,semantic_layer)",
        "urn:li:metric:(urn:li:dataPlatform:dbt,jaffle_shop,order_total)",
    }


def test_browse_path_leads_with_the_platform_instance_when_set():
    workunits = _emit(
        _mapper(platform_instance="prod_dbt"), [_sm_node("orders", _ORDERS)]
    )
    _, path = _aspects(workunits, BrowsePathsV2Class)[0]
    assert [entry.id for entry in path.path] == ["prod_dbt", "jaffle_shop"]


def test_browse_path_folds_an_instance_equal_to_the_project_name():
    workunits = _emit(
        _mapper(platform_instance=_PROJECT), [_sm_node("orders", _ORDERS)]
    )
    _, path = _aspects(workunits, BrowsePathsV2Class)[0]
    assert [entry.id for entry in path.path] == ["jaffle_shop"]


# --- degradation ------------------------------------------------------------


def test_semantic_model_with_an_empty_definition_is_skipped():
    mapper = _mapper()
    workunits = _emit(mapper, [_sm_node("orders", {})])

    assert workunits == []
    assert list(mapper.report.semantic_models_skipped) == [
        "semantic_model.jaffle_shop.orders"
    ]


def test_nothing_is_emitted_without_semantic_models():
    mapper = _mapper()
    assert _emit(mapper, []) == []
    assert not mapper.report.warnings


def test_metrics_are_not_emitted_without_a_semantic_model_to_attach_to():
    mapper = _mapper()
    metrics = _metrics({"metric.jaffle_shop.revenue": {"name": "revenue"}})
    workunits = _emit(mapper, [], metrics)

    assert workunits == []
    assert mapper.report.warnings


def test_a_project_level_sdk_failure_is_a_failure_not_a_warning(monkeypatch):
    # Losing the semanticModel loses the relationships and every membership
    # back-reference, so the whole layer is unusable.
    mapper = _mapper()

    def boom(self: SemanticModel, change_type: Any = None) -> Any:
        raise SdkUsageError("bad model")

    monkeypatch.setattr(SemanticModel, "as_mcps", boom)
    workunits = _emit(mapper, [_sm_node("orders", _ORDERS)])

    assert workunits == []
    assert mapper.report.failures
    assert mapper.report.num_semantic_model_datasets_dropped == 1
    assert mapper.report.num_metrics_dropped == 1


def test_a_project_level_failure_leaves_the_datasets_alone():
    # The connector emits the datasets before this mapper runs, so a failure
    # here must not be able to retract them - it simply yields nothing.
    mapper = _mapper()
    workunits = _emit(mapper, [_sm_node("orders", {})])
    assert not [
        wu
        for wu in workunits
        if getattr(wu.metadata, "entityUrn", "").startswith("urn:li:dataset:")
    ]


def test_one_unbuildable_dataset_does_not_cost_the_project(monkeypatch):
    # The SDK validates at construction as well as at emit time.
    real_init = SemanticModelDataset.__init__

    def selective_init(self: SemanticModelDataset, **kwargs: Any) -> None:
        if kwargs["alias"] == "bad":
            raise SdkUsageError("unrepresentable")
        real_init(self, **kwargs)

    monkeypatch.setattr(SemanticModelDataset, "__init__", selective_init)
    mapper = _mapper()
    workunits = _emit(mapper, [_sm_node("bad", _ORDERS), _sm_node("good", _CUSTOMERS)])

    aliases = {
        aspect.alias for _, aspect in _aspects(workunits, SemanticModelPropertiesClass)
    }
    assert aliases == {"good"}
    assert mapper.report.num_semantic_model_datasets_dropped == 1
    assert mapper.report.warnings


def test_an_unexpected_error_is_not_laundered_into_a_warning(monkeypatch):
    # Only SdkUsageError is a user modelling problem; anything else is a bug
    # in this mapper and must crash rather than be silently reported.
    mapper = _mapper()

    def boom(self: SemanticModel, change_type: Any = None) -> Any:
        raise RuntimeError("bug")

    monkeypatch.setattr(SemanticModel, "as_mcps", boom)
    with pytest.raises(RuntimeError):
        _emit(mapper, [_sm_node("orders", _ORDERS)])


def test_a_non_string_agg_does_not_abort_emission():
    workunits = _emit(
        _mapper(),
        [
            _sm_node(
                "orders",
                {"measures": [{"name": "total", "agg": 7, "create_metric": True}]},
            )
        ],
    )
    assert _one(workunits, MetricInfoClass).expression is None


# --- parsing tolerance ------------------------------------------------------


def test_a_malformed_section_costs_only_that_section():
    parsed = parse_semantic_model(
        {
            "entities": "not a list",
            "dimensions": [{"name": "country", "type": "categorical"}],
            "measures": [{"name": "total", "agg": "sum"}],
        }
    )

    assert not parsed.definition.entities
    assert [d.name for d in parsed.definition.dimensions] == ["country"]
    assert [m.name for m in parsed.definition.measures] == ["total"]
    assert parsed.discarded


def test_a_malformed_entry_costs_only_that_entry():
    parsed = parse_semantic_model(
        {"measures": ["not an object", {"name": "total", "agg": "sum"}]}
    )

    assert [m.name for m in parsed.definition.measures] == ["total"]
    assert parsed.discarded == ["measures[0] is str, expected an object"]


def test_an_explicit_null_agg_is_absent_not_malformed():
    parsed = parse_semantic_model({"measures": [{"name": "total", "agg": None}]})

    assert parsed.definition.measures[0].aggregation is None
    assert not parsed.discarded


def test_a_non_object_type_params_costs_only_the_granularity():
    parsed = parse_semantic_model(
        {"dimensions": [{"name": "d", "type": "time", "type_params": "oops"}]}
    )

    dimension = parsed.definition.dimensions[0]
    assert dimension.is_time
    assert dimension.time_granularity is None
    assert parsed.discarded


def test_camel_case_keys_from_the_dbt_cloud_api_are_read():
    parsed = parse_semantic_model(
        {
            "primaryEntity": "order_id",
            "dimensions": [
                {"name": "d", "type": "time", "typeParams": {"timeGranularity": "day"}}
            ],
            "measures": [{"name": "m", "agg": "sum", "createMetric": True}],
        }
    )

    assert parsed.definition.primary_entity == "order_id"
    assert parsed.definition.dimensions[0].time_granularity == "day"
    assert parsed.definition.measures[0].create_metric


def test_a_malformed_metric_costs_only_that_metric():
    parsed = extract_dbt_metrics(
        manifest_metrics={
            "metric.p.bad": {"name": "bad", "type_params": "not an object"},
            "metric.p.good": {"name": "good", "type": "simple"},
        },
        tag_prefix="",
    )

    assert [m.name for m in parsed.metrics] == ["good"]
    # Handed back rather than reported at parse time; the source reports it
    # only on a run that would have emitted metrics.
    assert [key for key, _ in parsed.unreadable] == ["metric.p.bad"]


def test_a_bare_string_measure_reference_from_dbt_1_6_is_read():
    metrics = _metrics(
        {"metric.p.m": {"name": "m", "type_params": {"input_measures": ["total"]}}}
    )
    assert [i.name for i in metrics[0].measures] == ["total"]


def test_dbt_1_9_nested_conversion_measures_are_read():
    metrics = _metrics(
        {
            "metric.p.conv": {
                "name": "conv",
                "type": "conversion",
                "type_params": {
                    "conversion_type_params": {
                        "base_measure": {"name": "visits"},
                        "conversion_measure": {"name": "signups"},
                    }
                },
            }
        }
    )
    assert {i.name for i in metrics[0].measures} == {"visits", "signups"}


def test_node_relation_schema_name_is_read():
    # dbt writes `schema_name`; NodeRelation sets additionalProperties: false,
    # so `schema` never appears in a real manifest.
    assert _resolve_database_schema(
        {"database": "db", "schema_name": "sc"}, {}, {}
    ) == ("db", "sc")


# --- the tri-state gate, as the dbt source drives it ------------------------


def _source(**overrides: Any) -> DBTCoreSource:
    config: Dict[str, Any] = {
        "manifest_path": "temp/",
        "catalog_path": "temp/",
        "sources_path": "temp/",
        "target_platform": "postgres",
        "write_semantics": "OVERRIDE",
    }
    graph = overrides.pop("graph", None)
    config.update(overrides)
    ctx = PipelineContext(run_id="test-run-id")
    ctx.graph = graph
    return DBTCoreSource(DBTCoreConfig(**config), ctx)


def _cloud_graph(*, version: str = "2.5.0", is_cloud: bool = True) -> Any:
    graph = mock.MagicMock()
    graph.server_config.is_datahub_cloud = is_cloud
    graph.server_config.service_version = version
    graph.server_config.supports_feature.return_value = True
    graph.execute_graphql.return_value = {"appConfig": {"featureFlags": {}}}
    return graph


def test_unset_without_a_graph_stays_off_and_does_not_warn():
    source = _source()
    assert not source._emit_semantic_model_entities()
    assert not source.report.warnings
    assert source.report.semantic_model_emission_effective is False
    assert source.report.semantic_model_emission_reason


def test_unset_on_a_capable_cloud_server_turns_on():
    source = _source(graph=_cloud_graph())
    assert source._emit_semantic_model_entities()
    assert not source.report.warnings


def test_explicit_true_without_a_graph_turns_on():
    source = _source(emit_semantic_model_entities=True)
    assert source._emit_semantic_model_entities()


def test_explicit_false_forces_off_against_a_capable_server():
    source = _source(emit_semantic_model_entities=False, graph=_cloud_graph())
    assert not source._emit_semantic_model_entities()
    assert not source.report.warnings


def test_an_explicit_request_the_server_refuses_is_warned_about():
    graph = _cloud_graph()
    graph.server_config.supports_feature.return_value = False
    source = _source(emit_semantic_model_entities=True, graph=graph)

    assert not source._emit_semantic_model_entities()
    assert [w.title for w in source.report.warnings] == [
        "emit_semantic_model_entities forced off"
    ]


def test_a_failed_metrics_probe_warns_even_on_the_auto_enable_path():
    # Fails closed, so the recipe-request warning cannot fire; without this
    # warning the run would silently stay off.
    graph = _cloud_graph()
    graph.execute_graphql.side_effect = RuntimeError("network")
    source = _source(graph=graph)

    assert not source._emit_semantic_model_entities()
    assert source.report.warnings


# --- project name -----------------------------------------------------------


def test_the_package_name_is_the_fallback_when_there_is_no_manifest_metadata():
    # dbt Cloud has no manifest metadata, but the Discovery API returns
    # packageName for each semantic model.
    source = _source()
    assert (
        source._resolve_semantic_model_project_name(
            None, [_sm_node("orders", _ORDERS, package_name="cloud_project")]
        )
        == "cloud_project"
    )


def test_several_packages_pick_the_most_common_one_with_a_warning():
    source = _source()
    nodes = [
        _sm_node("a", _ORDERS, package_name="root"),
        _sm_node("b", _ORDERS, package_name="root"),
        _sm_node("c", _ORDERS, package_name="installed_pkg"),
    ]
    assert source._resolve_semantic_model_project_name(None, nodes) == "root"
    assert source.report.warnings


def test_an_undeterminable_project_name_is_a_failure_not_a_guess():
    # The project name is urn identity; entities minted under a placeholder
    # would need a hard delete to correct.
    source = _source()
    node = _sm_node("orders", _ORDERS)
    node.dbt_package_name = None

    assert source._resolve_semantic_model_project_name(None, [node]) is None
    assert source.report.failures


def test_the_deprecated_top_level_project_name_still_pins_it():
    source = _source(semantic_model_project_name="pinned")
    assert source._resolve_semantic_model_project_name("from_manifest", []) == "pinned"


def test_emit_semantic_model_entities_is_a_boolean():
    config = DBTCommonConfig.model_validate(
        {"target_platform": "postgres", "emit_semantic_model_entities": True}
    )
    assert config.emit_semantic_model_entities is True


@pytest.mark.parametrize("value", ["", "   ", "a,b", "a(b", "a)b"])
def test_an_unusable_project_name_override_is_rejected_at_config_time(
    value: str,
) -> None:
    with pytest.raises(ValueError):
        DBTCommonConfig.model_validate(
            {
                "target_platform": "postgres",
                "semantic_model_project_name": value,
            }
        )


def test_field_paths_follow_the_column_lowercase_rule():
    """Annotations must address the schemaField the dbt path actually emitted.

    `schemaMetadata.fieldPath` is lowercased when
    `convert_column_urns_to_lowercase` is on, which a snowflake target forces.
    Annotating the raw dbt name would address a urn the dataset does not have.
    """
    mixed = {
        "entities": [{"name": "Order_ID", "type": "primary"}],
        "dimensions": [{"name": "Order_Status", "type": "categorical"}],
        "measures": [{"name": "Order_Total", "agg": "sum"}],
    }

    lowered = _emit(
        _mapper(convert_column_urns_to_lowercase=True), [_sm_node("orders", mixed)]
    )
    assert sorted(_annotations(lowered)) == [
        "order_id",
        "order_status",
        "order_total",
    ]

    # Off, the dbt path keeps the raw casing and so must we.
    kept = _emit(
        _mapper(convert_column_urns_to_lowercase=False), [_sm_node("orders", mixed)]
    )
    assert sorted(_annotations(kept)) == ["Order_ID", "Order_Status", "Order_Total"]


def test_joins_still_resolve_when_field_paths_are_lowercased():
    """The join column has to be the lowercased path too, or the SDK rejects it."""
    orders = {
        "entities": [
            {"name": "Order_ID", "type": "primary"},
            {"name": "Customer_ID", "type": "foreign"},
        ],
        "measures": [{"name": "Total", "agg": "sum"}],
    }
    customers = {
        "entities": [{"name": "Customer_ID", "type": "primary"}],
        "measures": [{"name": "Count", "agg": "count"}],
    }
    workunits = _emit(
        _mapper(convert_column_urns_to_lowercase=True),
        [_sm_node("orders", orders), _sm_node("customers", customers)],
    )

    info = _one(workunits, SemanticModelInfoClass)
    relationship = _relationships(info)[0]
    assert relationship.fromColumns == ["customer_id"]
    assert relationship.toColumns == ["customer_id"]


def test_an_author_written_expr_keeps_the_accumulation_note():
    """The note describes the metric, not the branch that built its expression."""
    workunits = _emit(
        _mapper(),
        [_sm_node("orders", _ORDERS)],
        _metrics(
            {
                "metric.jaffle_shop.running": {
                    "name": "running",
                    "label": "Running",
                    "description": "",
                    "type": "cumulative",
                    "type_params": {
                        "measure": {"name": "order_count"},
                        "window": {"count": 7, "granularity": "day"},
                        "expr": "order_count * 2",
                    },
                }
            }
        ),
    )

    info = dict(_aspects(workunits, MetricInfoClass))[
        f"urn:li:metric:(urn:li:dataPlatform:dbt,{_PROJECT},running)"
    ]
    assert _expression_of(info.expression).expression == (
        "order_count * 2 /* cumulative over 7 day */"
    )


# --- node_name_pattern and metrics, through the dbt Core source -------------

_FIXTURES = pathlib.Path(__file__).parents[2] / "integration" / "dbt"
_SAMPLE = "sample_dbt"


def _sample_metric_urn(name: str) -> str:
    return f"urn:li:metric:(urn:li:dataPlatform:dbt,{_SAMPLE},{name})"


def _run_sample_project(
    node_name_pattern: Dict[str, Any], **overrides: Any
) -> Tuple[List[MetadataWorkUnit], DBTSourceReport]:
    """Ingest the semantic-model fixture manifest with a node_name_pattern.

    Goes through the source rather than the mapper: node_name_pattern is
    applied by the source, and metrics reach the mapper from the source.
    """
    source = _source(
        manifest_path=str(_FIXTURES / "dbt_manifest_semantic_models.json"),
        catalog_path=str(_FIXTURES / "sample_dbt_catalog_2.json"),
        sources_path=str(_FIXTURES / "sample_dbt_sources_2.json"),
        emit_semantic_model_entities=True,
        node_name_pattern=node_name_pattern,
        **overrides,
    )
    # nodes_filtered samples past its cap; keep it whole so tests can assert
    # on every filtered id.
    source.report.nodes_filtered.max_elements = 1000
    workunits = [
        wu for wu in source.get_workunits() if isinstance(wu, MetadataWorkUnit)
    ]
    return workunits, source.report


def _emitted_metric_urns(workunits: List[MetadataWorkUnit]) -> Set[str]:
    return {urn for urn, _ in _aspects(workunits, MetricInfoClass)}


def test_node_name_pattern_baseline_emits_every_metric() -> None:
    """Guards the fixture the tests below rely on."""
    workunits, report = _run_sample_project({"allow": [".*"]})

    assert _emitted_metric_urns(workunits) == {
        _sample_metric_urn(name)
        for name in (
            "average_payment",
            "discounted_payments",
            "large_payment_amount",
            "payment_amount",
            "payment_count",
        )
    }
    assert _reconciles(report)


def test_node_name_pattern_denies_a_top_level_metric() -> None:
    workunits, report = _run_sample_project(
        {"deny": [r"metric\.sample_dbt\.large_payment_amount"]}
    )

    assert _sample_metric_urn("large_payment_amount") not in _emitted_metric_urns(
        workunits
    )
    assert _sample_metric_urn("payment_count") in _emitted_metric_urns(workunits)
    # Only the denied metric: the allowed ones are not listed.
    assert [
        unique_id
        for unique_id in report.nodes_filtered
        if unique_id.startswith("metric.")
    ] == ["metric.sample_dbt.large_payment_amount"]
    # Never built, so neither read from the manifest nor emitted nor dropped.
    assert report.num_metrics_from_manifest == 4
    assert report.num_metrics_dropped == 0
    assert _reconciles(report)


def test_a_pattern_allowing_only_models_filters_every_metric() -> None:
    workunits, report = _run_sample_project({"allow": [r"model\..*"]})

    assert _emitted_metric_urns(workunits) == set()
    assert {
        f"metric.sample_dbt.{name}"
        for name in (
            "average_payment",
            "discounted_payments",
            "large_payment_amount",
            "payment_amount",
            "payment_count",
        )
    } <= set(report.nodes_filtered)


def test_a_filtered_metric_is_not_emitted_but_metrics_built_on_it_keep_their_edge() -> (
    None
):
    """dbt writes a top-level `metrics:` entry for every `create_metric` measure.

    Denying that entry must not let the measure re-emit the same urn, and a
    metric derived from it keeps its edge, as any dbt node keeps its lineage
    to a filtered upstream.
    """
    workunits, report = _run_sample_project(
        {"deny": [r"metric\.sample_dbt\.payment_amount"]}
    )

    assert _sample_metric_urn("payment_amount") not in _emitted_metric_urns(workunits)
    assert report.num_metrics_from_measures == 0
    rels = dict(_aspects(workunits, MetricRelationshipsClass))
    assert _destinations(
        rels[_sample_metric_urn("discounted_payments")].derivedFrom
    ) == [_sample_metric_urn("payment_amount")]
    assert not [
        w
        for w in report.warnings
        if w.title == "dbt metric references an unknown metric"
    ]
    assert _reconciles(report)


def test_a_filtered_unreadable_metric_is_not_warned_about_or_rebuilt() -> None:
    source = _source(
        target_platform="bigquery",
        emit_semantic_model_entities=True,
        node_name_pattern={"deny": [r"metric\.p\.order_total"]},
    )
    metrics = extract_dbt_metrics(
        manifest_metrics={
            "metric.p.order_total": {
                "name": "order_total",
                "type_params": "not an object",
            }
        },
        tag_prefix="",
    )
    project = DBTProject(
        nodes=[_sm_node("orders", _ORDERS, package_name="p")],
        exposures=[],
        metrics=metrics,
        platform_instance=None,
        project_name="p",
        manifest_path=None,
        artifact_props={},
        catalog_generated_at=None,
        manifest_generated_at=None,
    )
    workunits = [
        wu for wu in source._emit_project(project) if isinstance(wu, MetadataWorkUnit)
    ]

    assert not [
        w for w in source.report.warnings if w.title == "Could not read a dbt metric"
    ]
    assert "metric.p.order_total" in source.report.nodes_filtered
    assert _emitted_metric_urns(workunits) == set()


def test_metrics_on_a_filtered_semantic_model_keep_the_lineage_of_an_unfiltered_run() -> (
    None
):
    """As any dbt node keeps its lineage to a filtered upstream."""
    overrides = {"platform_instance": "my_instance", "convert_urns_to_lowercase": True}
    unfiltered, _ = _run_sample_project({"allow": [".*"]}, **overrides)
    filtered, report = _run_sample_project(
        {"deny": [r"semantic_model\.sample_dbt\.payments"]}, **overrides
    )

    def lineage(workunits: List[MetadataWorkUnit]) -> Dict[str, Any]:
        expressions = {
            urn: info.expression for urn, info in _aspects(workunits, MetricInfoClass)
        }
        return {
            urn: (upstreams.to_obj(), expressions[urn])
            for urn, upstreams in _aspects(workunits, MetricUpstreamsClass)
        }

    assert len(lineage(filtered)) == 5
    assert lineage(filtered) == lineage(unfiltered)
    assert report.num_metrics_without_upstreams == 0

    # The filtered semantic model itself is still not annotated.
    def annotated(workunits: List[MetadataWorkUnit]) -> Set[str]:
        return {urn for urn, _ in _aspects(workunits, SemanticModelPropertiesClass)}

    assert annotated(unfiltered) - annotated(filtered) == {
        "urn:li:dataset:(urn:li:dataPlatform:dbt,"
        "my_instance.semantic_model.sample_dbt.payments,PROD)"
    }
    assert _reconciles(report)


def _emit_with_filtered(
    mapper: DbtSemanticModelMapper,
    nodes: List[DBTNode],
    filtered: List[DBTNode],
    metrics: List[DBTMetric],
) -> List[MetadataWorkUnit]:
    return list(
        mapper.emit(
            semantic_model_nodes=nodes,
            metric_definitions=metrics,
            filtered_semantic_model_nodes=filtered,
            filtered_metric_names={},
        )
    )


def test_a_filtered_semantic_model_does_not_borrow_an_allowed_models_alias() -> None:
    allowed = _sm_node("orders", _CUSTOMERS, package_name="pkg_a")
    denied = _sm_node("orders", _ORDERS, package_name="pkg_b")
    metrics = _metrics(
        {
            "metric.pkg_b.order_count": {
                "name": "order_count",
                "type": "simple",
                "type_params": {"measure": {"name": "order_count"}},
                "depends_on": {"nodes": ["semantic_model.pkg_b.orders"]},
            }
        }
    )
    workunits = _emit_with_filtered(_mapper(), [allowed], [denied], metrics)

    info = dict(_aspects(workunits, MetricInfoClass))[
        "urn:li:metric:(urn:li:dataPlatform:dbt,jaffle_shop,order_count)"
    ]
    assert (
        _expression_of(info.expression).expression == "count(pkg_b_orders.order_count)"
    )


def test_metric_column_lineage_reaches_a_filtered_semantic_model() -> None:
    orders = _sm_node("orders", _ORDERS)
    customers = _sm_node("customers", _CUSTOMERS)
    metrics = _metrics(
        {
            "metric.jaffle_shop.order_count": {
                "name": "order_count",
                "type": "simple",
                "type_params": {"measure": {"name": "order_count"}},
                "depends_on": {"nodes": ["semantic_model.jaffle_shop.orders"]},
            }
        }
    )
    mapper = _mapper()
    workunits = _emit_with_filtered(mapper, [customers], [orders], metrics)

    metric = "urn:li:metric:(urn:li:dataPlatform:dbt,jaffle_shop,order_count)"
    upstreams = dict(_aspects(workunits, MetricUpstreamsClass))
    assert _destinations(upstreams[metric].datasetUpstreams) == [
        orders.get_urn("dbt", "PROD", None)
    ]
    assert _field_upstreams(workunits)[metric] == [_field(orders, "order_count")]
    # The filtered model is neither annotated nor rebuilt as create_metric
    # metrics.
    annotated = {urn for urn, _ in _aspects(workunits, SemanticModelPropertiesClass)}
    assert annotated == {customers.get_urn("dbt", "PROD", None)}
    assert _emitted_metric_urns(workunits) == {metric}
    assert _reconciles(mapper.report)


def test_an_ambiguous_measure_on_a_filtered_semantic_model_is_warned_about() -> None:
    orders = _sm_node("orders", _ORDERS)
    more_orders = _sm_node("more_orders", _ORDERS)
    mapper = _mapper()
    _emit_with_filtered(
        mapper, [_sm_node("customers", _CUSTOMERS)], [orders, more_orders], []
    )

    assert [w.title for w in mapper.report.warnings] == ["Ambiguous dbt measure name"]


def test_a_filtered_semantic_model_raises_no_warnings_an_allowed_one_would() -> None:
    allowed = _sm_node("orders", _CUSTOMERS, package_name="pkg_a")
    # Its name is taken by the allowed model, an entity and a measure have no
    # name, and a dimension and a measure repeat an entity's name.
    malformed = _sm_node(
        "orders",
        {
            "entities": [{"name": "order_id", "type": "primary"}, {"type": "foreign"}],
            "dimensions": [{"name": "order_id", "type": "categorical"}],
            "measures": [
                {"name": "order_count", "agg": "count"},
                {"agg": "sum"},
                {"name": "order_id", "agg": "count"},
            ],
        },
        package_name="pkg_b",
    )
    filtered_mapper = _mapper()
    _emit_with_filtered(filtered_mapper, [allowed], [malformed], [])
    allowed_mapper = _mapper()
    _emit_with_filtered(allowed_mapper, [allowed, malformed], [], [])

    assert not filtered_mapper.report.warnings
    contexts = {
        w.title: " ".join(w.context or []) for w in allowed_mapper.report.warnings
    }
    assert "dbt semantic model did not get its own name as alias" in contexts
    for title in (
        "dbt semantic model field has no name",
        "Duplicate dbt semantic model field name",
    ):
        assert "(measure)" in contexts[title]


def test_a_filtered_create_metric_name_shared_by_two_measures_is_not_warned_about() -> (
    None
):
    measure = {"name": "total", "agg": "sum", "create_metric": True}
    mapper = _mapper()
    workunits = list(
        mapper.emit(
            semantic_model_nodes=[
                _sm_node("orders", {"measures": [measure]}),
                _sm_node("payments", {"measures": [measure]}),
            ],
            metric_definitions=[],
            filtered_semantic_model_nodes=[],
            filtered_metric_names={"total": "total"},
        )
    )

    assert _emitted_metric_urns(workunits) == set()
    assert "Duplicate dbt metric name" not in {w.title for w in mapper.report.warnings}
    assert mapper.report.num_metrics_from_measures == 0
    assert _reconciles(mapper.report)
