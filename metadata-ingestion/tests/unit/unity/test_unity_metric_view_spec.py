from typing import Any, Dict

import yaml

from datahub.ingestion.source.unity.metric_view_spec import parse_metric_view_spec


def _parse(body: str) -> Any:
    raw: Dict[str, Any] = yaml.safe_load(body)
    return parse_metric_view_spec(raw)


def test_fields_and_dimensions_are_merged_fields_first() -> None:
    spec = _parse(
        """
source: cat.sch.orders
fields:
  - name: a
    expr: x
dimensions:
  - name: b
    expr: y
"""
    )
    assert [d["name"] for d in spec.dimensions] == ["a", "b"]
    assert spec.duplicate_field_names == []


def test_duplicate_field_name_keeps_first() -> None:
    spec = _parse(
        """
source: cat.sch.orders
fields:
  - name: a
    expr: from_fields
dimensions:
  - name: a
    expr: from_dimensions
"""
    )
    assert spec.dimensions == [{"name": "a", "expr": "from_fields"}]
    assert spec.duplicate_field_names == ["a"]


def test_fields_key_leaves_materialization_dimensions_untouched() -> None:
    spec = _parse(
        """
source: cat.sch.orders
fields:
  - name: a
    expr: x
measures:
  - name: m
    expr: COUNT(1)
materialization:
  schedule: every 6 hours
  mode: relaxed
  materialized_views:
    - name: by_a
      type: aggregated
      dimensions:
        - a
      measures:
        - m
"""
    )
    assert spec.raw["materialization"]["materialized_views"][0]["dimensions"] == ["a"]
    assert "dimensions" not in spec.raw
    assert [d["name"] for d in spec.dimensions] == ["a"]


def test_nested_joins_are_flattened_depth_first() -> None:
    spec = _parse(
        """
source: cat.sch.orders
joins:
  - name: customers
    source: cat.sch.customers
    on: source.customer_id = customers.id
    joins:
      - name: nation
        source: cat.sch.nation
        on: customers.nation_id = nation.id
        joins:
          - name: region
            source: cat.sch.region
            on: nation.region_id = region.id
  - name: products
    source: cat.sch.products
    using: [product_id]
    cardinality: many_to_one
"""
    )
    assert [(j.key, j.parent_key) for j in spec.joins] == [
        ("customers", ""),
        ("nation", "customers"),
        ("region", "nation"),
        ("products", ""),
    ]
    products = spec.joins[-1]
    assert products.raw_source == "cat.sch.products"
    assert products.using == ["product_id"]
    assert products.on is None
    assert products.cardinality == "many_to_one"
    assert spec.shape_issues == []


def test_repeated_join_name_is_a_shape_issue() -> None:
    spec = _parse(
        """
source: cat.sch.orders
joins:
  - name: customers
    source: cat.sch.customers
    on: source.customer_id = customers.id
  - name: Customers
    source: cat.sch.other_customers
    on: source.customer_id = Customers.id
"""
    )
    assert [j.raw_source for j in spec.joins] == ["cat.sch.customers"]
    assert spec.shape_issues == ["join name 'Customers' is used twice"]


def test_unnamed_entries_are_reported() -> None:
    spec = _parse(
        """
source: cat.sch.orders
measures:
  - expr: COUNT(1)
"""
    )
    assert spec.unnamed_entries == 1
    assert len(spec.measures) == 0
