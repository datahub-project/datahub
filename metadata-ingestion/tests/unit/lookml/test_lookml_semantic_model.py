import pathlib
from typing import Dict, List, Optional, Sequence, Set, Tuple, Type, TypeVar, Union
from unittest.mock import MagicMock

import pytest

from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.source.looker.looker_common import ViewField, ViewFieldType
from datahub.ingestion.source.looker.lookml_config import (
    LookMLSourceConfig,
    LookMLSourceReport,
)
from datahub.ingestion.source.looker.lookml_semantic_model import (
    LookMLSemanticModelMapper,
    LookMLSemanticView,
)
from datahub.ingestion.source.looker.lookml_source import LookMLSource
from datahub.metadata.schema_classes import (
    DialectClass,
    ERModelRelationshipCardinalityClass,
    MetricInfoClass,
    SemanticFieldAnnotationClass,
    SemanticModelInfoClass,
    SemanticModelPropertiesClass,
)

_A = TypeVar("_A")
_Dialect = Union[str, DialectClass]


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
REGIONS = _view(
    "regions",
    _dimension("id", "${TABLE}.id", primary_key=True),
)
EVENTS_NO_PK = _view(
    "events",
    _dimension("category", type="string"),
    _measure("event_count", "count"),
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


def _field_expressions(
    mcps: List[MetadataChangeProposalWrapper],
) -> Dict[str, Tuple[_Dialect, str, Optional[str]]]:
    return {
        _field_name(urn): (
            annotation.expression.dialects[0].dialect,
            annotation.expression.dialects[0].expression,
            annotation.aggregationFunction,
        )
        for urn, annotation in _aspects(mcps, SemanticFieldAnnotationClass).items()
    }


def _metric_expressions(
    mcps: List[MetadataChangeProposalWrapper],
) -> Dict[str, Tuple[_Dialect, str]]:
    return {
        info.name: (
            info.expression.dialects[0].dialect,
            info.expression.dialects[0].expression,
        )
        for info in _aspects(mcps, MetricInfoClass).values()
        if info.expression is not None
    }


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


def test_explore_sql_always_clauses_keep_measure_lookml(
    tmp_path: pathlib.Path,
) -> None:
    explore = {
        "name": "orders",
        "sql_always_where": "${TABLE}.is_active",
        "sql_always_having": "SUM(${TABLE}.amount) > 0",
    }
    mcps, _ = _emit(_config(tmp_path, "*"), explore, {"orders": ORDERS})

    expressions = _field_expressions(mcps)
    other = DialectClass.OTHER
    revenue = expressions["revenue"]
    assert revenue[0] == other
    assert "type: sum" in revenue[1]
    assert "sql: ${amount} ;;" in revenue[1]
    assert "sql_always_where: ${TABLE}.is_active ;;" in revenue[1]
    assert "sql_always_having: SUM(${TABLE}.amount) > 0 ;;" in revenue[1]
    assert expressions["count"][0] == other
    assert _metric_expressions(mcps)["revenue"] == (other, revenue[1])


def test_explore_always_filter_does_not_force_measure_lookml(
    tmp_path: pathlib.Path,
) -> None:
    explore = {
        "name": "orders",
        "always_filter": {
            "filters": [{"field": "status", "value": "open"}],
        },
    }
    mcps, _ = _emit(_config(tmp_path), explore, {"orders": ORDERS})

    assert _field_expressions(mcps)["revenue"] == (
        DialectClass.ANSI_SQL,
        "orders.price * orders.qty",
        "SUM",
    )


def test_measures_render_as_sql_unless_they_need_lookml(tmp_path: pathlib.Path) -> None:
    mcps, _ = _emit(_config(tmp_path, "*"), {"name": "orders"}, {"orders": ORDERS})

    fields = _field_expressions(mcps)
    metrics = _metric_expressions(mcps)
    ansi = DialectClass.ANSI_SQL
    assert fields["amount"] == (ansi, "orders.price * orders.qty", None)
    # The field holds the pre-aggregation SQL and aggregationFunction applies on
    # top of it; the Metric holds the whole aggregate.
    assert fields["count"] == (ansi, "orders.id", "COUNT_DISTINCT")
    assert metrics["count"] == (ansi, "COUNT(DISTINCT orders.id)")
    assert fields["revenue"] == (ansi, "orders.price * orders.qty", "SUM")
    assert metrics["revenue"] == (ansi, "SUM(orders.price * orders.qty)")
    assert fields["revenue_plus_one"] == (
        ansi,
        "(orders.price * orders.qty) + 1",
        "AVG",
    )
    assert metrics["revenue_plus_one"] == (ansi, "AVG((orders.price * orders.qty) + 1)")
    # A filter, another view's field or Liquid would change the number if dropped.
    for name in ("completed", "customer_reach", "templated"):
        assert fields[name][0] == DialectClass.OTHER
        assert metrics[name] == fields[name][:2]
    assert "internal" not in fields
    assert "id" not in fields


def test_count_measure_without_primary_key_uses_count_star(
    tmp_path: pathlib.Path,
) -> None:
    mcps, _ = _emit(
        _config(tmp_path, "*"), {"name": "events"}, {"events": EVENTS_NO_PK}
    )

    ansi = DialectClass.ANSI_SQL
    assert _field_expressions(mcps)["event_count"] == (ansi, "*", "COUNT")
    assert _metric_expressions(mcps)["event_count"] == (ansi, "COUNT(*)")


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


def test_join_skipped_when_sql_on_references_missing_view_alias(
    tmp_path: pathlib.Path,
) -> None:
    explore = {
        "name": "orders",
        "joins": [
            {
                "name": "regions",
                "sql_on": "${customers.region_id} = ${regions.id}",
            },
        ],
    }
    mcps, report = _emit(
        _config(tmp_path), explore, {"orders": ORDERS, "regions": REGIONS}
    )

    [info] = _aspects(mcps, SemanticModelInfoClass).values()
    assert not info.relationships
    aliases = {p.alias for p in _aspects(mcps, SemanticModelPropertiesClass).values()}
    assert aliases == {"orders", "regions"}
    assert [w.title for w in report.warnings] == [
        "LookML join references a view not in the semantic model",
    ]


def test_extending_explore_view_name_resolves_before_parent_from(
    tmp_path: pathlib.Path,
) -> None:
    parent = {"name": "parent_explore", "from": "raw_orders"}
    child = {
        "name": "child_explore",
        "view_name": "orders",
        "extends__all": [["parent_explore"]],
    }
    mcps, report = _emit(
        _config(tmp_path),
        child,
        {"orders": ORDERS},
        explores_by_name={
            "parent_explore": parent,
            "child_explore": child,
        },
    )

    aliases = {p.alias for p in _aspects(mcps, SemanticModelPropertiesClass).values()}
    assert aliases == {"orders"}
    assert not report.warnings
    assert report.num_semantic_models_skipped == 0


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


def test_semantic_model_mapper_exception_records_failure(
    tmp_path: pathlib.Path,
) -> None:
    source = LookMLSource(_config(tmp_path), PipelineContext(run_id="test"))
    mapper = MagicMock(spec=LookMLSemanticModelMapper)
    mapper.emit.side_effect = RuntimeError("unexpected semantic mapper error")

    list(
        source._emit_semantic_models(
            mapper=mapper,
            project_name="my_project",
            model_name="shop",
            explores=[{"name": "orders"}],
            explores_by_name={"orders": {"name": "orders"}},
            includes=[],
            views_by_file={},
        )
    )

    assert source.reporter.num_semantic_models_skipped == 1
    assert source.reporter.failures
    assert any(
        f.title == "Failed to emit LookML explore as a semantic model"
        for f in source.reporter.failures
    )
