import pathlib
from typing import Dict, List, Optional, Sequence, Set, Tuple, Type, TypeVar

import pytest

from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.source.looker.looker_common import ViewField, ViewFieldType
from datahub.ingestion.source.looker.lookml_config import (
    LookMLSourceConfig,
    LookMLSourceReport,
)
from datahub.ingestion.source.looker.lookml_semantic_model import (
    LookMLSemanticModelMapper,
    LookMLSemanticView,
)
from datahub.metadata.schema_classes import (
    DialectClass,
    ERModelRelationshipCardinalityClass,
    MetricInfoClass,
    SemanticFieldAnnotationClass,
    SemanticModelInfoClass,
    SemanticModelPropertiesClass,
)

_A = TypeVar("_A")


def _dimension(
    name: str,
    sql: Optional[str] = None,
    *,
    type: str = "number",
    hidden: bool = False,
    primary_key: bool = False,
) -> ViewField:
    return ViewField(
        name=name,
        label=None,
        type=type,
        description="",
        field_type=ViewFieldType.DIMENSION,
        sql=sql,
        hidden=hidden,
        is_primary_key=primary_key,
    )


def _measure(
    name: str,
    type: str,
    sql: Optional[str] = None,
    *,
    tags: Sequence[str] = (),
    hidden: bool = False,
    filters: Optional[str] = None,
) -> ViewField:
    return ViewField(
        name=name,
        label=None,
        type=type,
        description="",
        field_type=ViewFieldType.MEASURE,
        sql=sql,
        hidden=hidden,
        tags=list(tags),
        filters=filters,
    )


def _view(name: str, *fields: ViewField) -> LookMLSemanticView:
    return LookMLSemanticView(
        name=name,
        urn=f"urn:li:dataset:(urn:li:dataPlatform:looker,my_project.view.{name},PROD)",
        platform="postgres",
        fields=list(fields),
    )


ORDERS = _view(
    "orders",
    _dimension("id", "${TABLE}.id", hidden=True, primary_key=True),
    _dimension("customer_id", "${TABLE}.customer_id", hidden=True),
    _dimension("amount", "${TABLE}.price * ${TABLE}.qty"),
    _measure("count", "count"),
    _measure("revenue", "sum", "${amount}", tags=["kpi"]),
    _measure("revenue_plus_one", "average", "${amount} + 1"),
    _measure("completed", "count_distinct", "${id}", filters='filters: [s: "done"]'),
    _measure("customer_reach", "count_distinct", "${customers.id}"),
    _measure("templated", "sum", "{% if x %}${amount}{% endif %}"),
    _measure("internal", "sum", "${amount}", tags=["kpi"], hidden=True),
)
CUSTOMERS = _view(
    "customers",
    _dimension("id", "${TABLE}.id", primary_key=True),
    _dimension("name", type="string"),
)


def _config(
    tmp_path: pathlib.Path, metric_tag: Optional[str] = None
) -> LookMLSourceConfig:
    return LookMLSourceConfig.model_validate(
        {
            "base_folder": str(tmp_path),
            "connection_to_platform_map": {"my_connection": "postgres"},
            "project_name": "my_project",
            "emit_semantic_model_entities": True,
            "metric_tag": metric_tag,
        }
    )


def _emit(
    config: LookMLSourceConfig,
    explore: Dict,
    views: Dict[str, LookMLSemanticView],
    explores_by_name: Optional[Dict[str, Dict]] = None,
) -> Tuple[List[MetadataChangeProposalWrapper], LookMLSourceReport]:
    report = LookMLSourceReport()
    mapper = LookMLSemanticModelMapper(config=config, report=report)
    workunits = mapper.emit(
        project_name="my_project",
        model_name="shop",
        explore_dict=explore,
        explores_by_name=explores_by_name or {explore["name"]: explore},
        views=views,
    )
    mcps = [
        wu.metadata
        for wu in workunits
        if isinstance(wu.metadata, MetadataChangeProposalWrapper)
    ]
    return mcps, report


def _aspects(
    mcps: List[MetadataChangeProposalWrapper], aspect_type: Type[_A]
) -> Dict[str, _A]:
    return {
        str(mcp.entityUrn): mcp.aspect
        for mcp in mcps
        if isinstance(mcp.aspect, aspect_type)
    }


def _field_name(schema_field_urn: str) -> str:
    return schema_field_urn.rsplit(",", 1)[1].rstrip(")")


@pytest.mark.parametrize(
    "metric_tag, expected",
    [
        (None, set()),
        ("kpi", {"revenue"}),
        (
            "*",
            {
                "count",
                "revenue",
                "revenue_plus_one",
                "completed",
                "customer_reach",
                "templated",
            },
        ),
    ],
)
def test_metric_tag_selects_measures(
    tmp_path: pathlib.Path, metric_tag: Optional[str], expected: Set[str]
) -> None:
    mcps, _ = _emit(
        _config(tmp_path, metric_tag), {"name": "orders"}, {"orders": ORDERS}
    )

    assert {m.name for m in _aspects(mcps, MetricInfoClass).values()} == expected


def test_measures_render_as_sql_unless_they_need_lookml(tmp_path: pathlib.Path) -> None:
    mcps, _ = _emit(_config(tmp_path), {"name": "orders"}, {"orders": ORDERS})

    expressions = {
        _field_name(urn): (
            annotation.expression.dialects[0].dialect,
            annotation.expression.dialects[0].expression,
        )
        for urn, annotation in _aspects(mcps, SemanticFieldAnnotationClass).items()
    }
    ansi = DialectClass.ANSI_SQL
    assert expressions["amount"] == (ansi, "orders.price * orders.qty")
    assert expressions["count"] == (ansi, "COUNT(DISTINCT orders.id)")
    assert expressions["revenue"] == (ansi, "SUM(orders.price * orders.qty)")
    assert expressions["revenue_plus_one"] == (
        ansi,
        "AVG((orders.price * orders.qty) + 1)",
    )
    # A filter, another view's field or Liquid would change the number if dropped.
    for name in ("completed", "customer_reach", "templated"):
        assert expressions[name][0] == DialectClass.OTHER
    assert "internal" not in expressions
    assert "id" not in expressions


def test_joins_become_relationships(tmp_path: pathlib.Path) -> None:
    explore = {
        "name": "orders",
        "joins": [
            {"name": "customers", "sql_on": "${orders.customer_id} = ${customers.id}"},
            {
                "name": "buyer",
                "from": "customers",
                "foreign_key": "customer_id",
                "relationship": "one_to_one",
            },
            {
                "name": "named_customers",
                "from": "customers",
                "sql_on": "${orders.customer_id} = ${named_customers.id} "
                "AND ${named_customers.name} IS NOT NULL",
            },
        ],
    }
    mcps, report = _emit(
        _config(tmp_path), explore, {"orders": ORDERS, "customers": CUSTOMERS}
    )

    [info] = _aspects(mcps, SemanticModelInfoClass).values()
    relationships = {
        r.name: (r.from_, r.fromColumns, r.to, r.toColumns, r.cardinality)
        for r in info.relationships or []
    }
    assert relationships == {
        "orders_to_customers": (
            "orders",
            ["customer_id"],
            "customers",
            ["id"],
            ERModelRelationshipCardinalityClass.N_ONE,
        ),
        "orders_to_buyer": (
            "orders",
            ["customer_id"],
            "buyer",
            ["id"],
            ERModelRelationshipCardinalityClass.ONE_ONE,
        ),
    }
    aliases = {p.alias for p in _aspects(mcps, SemanticModelPropertiesClass).values()}
    assert aliases == {"orders", "customers", "buyer", "named_customers"}
    # The hidden join key is added because a relationship needs it.
    assert any(
        "shop.orders.orders," in urn and _field_name(urn) == "customer_id"
        for urn in _aspects(mcps, SemanticFieldAnnotationClass)
    )
    assert [w.title for w in report.warnings] == [
        "LookML join not mapped to a relationship"
    ]


def test_extending_explore_inherits_parent_joins(tmp_path: pathlib.Path) -> None:
    parent = {
        "name": "orders",
        "joins": [
            {"name": "customers", "sql_on": "${orders.customer_id} = ${customers.id}"}
        ],
    }
    child = {
        "name": "orders_plus",
        "view_name": "orders",
        "extends__all": [["orders"]],
        "joins": [{"name": "buyer", "from": "customers", "foreign_key": "customer_id"}],
    }
    mcps, report = _emit(
        _config(tmp_path),
        child,
        {"orders": ORDERS, "customers": CUSTOMERS},
        explores_by_name={"orders": parent, "orders_plus": child},
    )

    [info] = _aspects(mcps, SemanticModelInfoClass).values()
    assert {r.name for r in info.relationships or []} == {
        "orders_to_customers",
        "orders_to_buyer",
    }
    assert not report.warnings


def test_explore_without_ingested_base_view_is_skipped(tmp_path: pathlib.Path) -> None:
    mcps, report = _emit(
        _config(tmp_path), {"name": "orders"}, {"customers": CUSTOMERS}
    )

    assert mcps == []
    assert report.num_semantic_models_skipped == 1
    assert [w.title for w in report.warnings] == ["LookML explore base view not found"]
