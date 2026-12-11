import json
from typing import Any, Dict, Optional

import yaml

from datahub.ingestion.source.unity.metric_view_spec import (
    merge_column_metadata,
    parse_metric_view_spec,
)
from datahub.ingestion.source.unity.proxy_types import (
    Catalog,
    Column,
    Schema,
    Table,
)
from datahub.ingestion.source.unity.report import UnityCatalogReport


def _parse(body: str) -> Any:
    raw: Dict[str, Any] = yaml.safe_load(body)
    return parse_metric_view_spec(raw, UnityCatalogReport())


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
    assert products.using == ("product_id",)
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


def test_duplicate_measure_name_keeps_first() -> None:
    spec = _parse(
        """
source: cat.sch.orders
measures:
  - name: m
    expr: COUNT(1)
  - name: M
    expr: SUM(x)
"""
    )
    assert spec.measures == [{"name": "m", "expr": "COUNT(1)"}]
    assert spec.duplicate_measure_names == ["M"]


def test_joins_nested_under_a_skipped_join_are_counted() -> None:
    spec = _parse(
        """
source: cat.sch.orders
joins:
  - source: cat.sch.customers
    joins:
      - name: nation
        source: cat.sch.nation
        joins:
          - name: region
            source: cat.sch.region
      - just_a_string
"""
    )
    assert spec.joins == []
    assert spec.skipped_joins == 4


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


_REGION_TYPE_JSON = json.dumps(
    {
        "name": "region",
        "type": "string",
        "metadata": {
            "semantic_metadata": json.dumps(
                {
                    "display_name": "Region",
                    "synonyms": ["area"],
                    "format": {
                        "number": {"decimal_places": {"type": "exact", "places": 2}}
                    },
                }
            )
        },
    }
)


def _metric_view_table(
    *,
    comment: Optional[str] = None,
    type_json: Optional[str] = None,
    properties: Optional[Dict[str, str]] = None,
) -> Table:
    catalog = Catalog(
        id="c", name="c", metastore=None, comment=None, owner=None, type=None
    )
    schema = Schema(id="c.s", name="s", catalog=catalog, comment=None, owner=None)
    return Table(
        id="c.s.revenue",
        name="revenue",
        comment=None,
        schema=schema,
        columns=[
            Column(
                id="c.s.revenue.region",
                name="region",
                type_text="string",
                type_name=None,
                type_precision=None,
                type_scale=None,
                position=None,
                nullable=True,
                comment=comment,
                type_json=type_json,
            )
        ],
        storage_location=None,
        data_source_format=None,
        table_type=None,
        owner=None,
        generation=None,
        created_at=None,
        created_by=None,
        updated_at=None,
        updated_by=None,
        table_id=None,
        view_definition=None,
        properties=properties or {},
    )


def _region_spec(**entry: Any) -> Dict[str, Any]:
    return {
        "source": "c.s.orders",
        "fields": [{"name": "region", "expr": "region_cd", **entry}],
    }


def test_column_metadata_fills_what_yaml_lacks() -> None:
    spec = _region_spec()
    merge = merge_column_metadata(
        spec,
        _metric_view_table(comment="Sales region", type_json=_REGION_TYPE_JSON),
    )
    (entry,) = parse_metric_view_spec(merge.spec, UnityCatalogReport()).dimensions
    assert entry["comment"] == "Sales region"
    assert entry["display_name"] == "Region"
    assert entry["synonyms"] == ["area"]
    assert entry["format"] == {
        "type": "number",
        "decimal_places": {"type": "exact", "places": 2},
    }
    assert merge.invalid_columns == []
    assert "comment" not in spec["fields"][0]


def test_column_comment_alone_fills_description() -> None:
    # The channel that strips field metadata from the YAML keeps only the
    # column comment, with no semantic_metadata in type_json.
    merge = merge_column_metadata(
        _region_spec(),
        _metric_view_table(
            comment="Sales region",
            type_json='{"name":"region","type":"string","metadata":{}}',
        ),
    )
    (entry,) = parse_metric_view_spec(merge.spec, UnityCatalogReport()).dimensions
    assert entry["comment"] == "Sales region"
    assert "display_name" not in entry
    assert merge.invalid_columns == []


def test_yaml_value_wins_over_column() -> None:
    merge = merge_column_metadata(
        _region_spec(display_name="R", comment="From YAML"),
        _metric_view_table(comment="Sales region", type_json=_REGION_TYPE_JSON),
    )
    (entry,) = parse_metric_view_spec(merge.spec, UnityCatalogReport()).dimensions
    assert entry["display_name"] == "R"
    assert entry["comment"] == "From YAML"
    assert entry["synonyms"] == ["area"]


def test_malformed_column_type_json_is_counted_not_raised() -> None:
    spec = _region_spec()
    merge = merge_column_metadata(spec, _metric_view_table(type_json="not json"))
    assert merge.invalid_columns == ["region"]
    assert merge.spec == spec


def test_filter_is_read_from_table_property_when_yaml_lacks_it() -> None:
    spec = _region_spec()
    merge = merge_column_metadata(
        spec, _metric_view_table(properties={"metric_view.where": "amount > 0"})
    )
    assert (
        parse_metric_view_spec(merge.spec, UnityCatalogReport()).filter == "amount > 0"
    )
    assert "filter" not in spec


def test_malformed_semantic_metadata_in_valid_type_json_is_counted() -> None:
    type_json = json.dumps(
        {"name": "region", "metadata": {"semantic_metadata": "{not json"}}
    )
    merge = merge_column_metadata(
        _region_spec(), _metric_view_table(comment="Sales region", type_json=type_json)
    )
    assert merge.invalid_columns == ["region"]
    (entry,) = parse_metric_view_spec(merge.spec, UnityCatalogReport()).dimensions
    # The column comment is still read: only the semantic metadata is unusable.
    assert entry["comment"] == "Sales region"
    assert "display_name" not in entry


def test_measure_window_is_read_from_column_metadata() -> None:
    window = [
        {"order": "order_date", "range": "trailing 7 day", "semiadditive": "last"}
    ]
    table = _metric_view_table(
        type_json=json.dumps(
            {"name": "region", "metadata": {"metric_view.window": window}}
        )
    )
    spec = {
        "source": "c.s.orders",
        "dimensions": [{"name": "order_date", "expr": "order_date"}],
        "measures": [{"name": "region", "expr": "COUNT(1)"}],
    }
    merge = merge_column_metadata(spec, table)
    (measure,) = parse_metric_view_spec(merge.spec, UnityCatalogReport()).measures
    assert measure["window"] == window
    assert "window" not in spec["measures"][0]


def test_malformed_sections_are_shape_issues() -> None:
    spec = _parse(
        """
source: cat.sch.orders
filter: 42
comment: [a, b]
fields: not a list
measures:
  name: m
joins:
  - name: customers
    source: cat.sch.customers
    "on": 5
"""
    )
    assert spec.shape_issues == [
        "`filter` is int, expected str",
        "`comment` is list, expected str",
        "join 'customers' `on` is int, expected str",
        "`fields` is str, expected list",
        "`measures` is dict, expected list",
    ]
    assert spec.dimensions == [] and spec.measures == []
