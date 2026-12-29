"""LookerViewContext / LookerFieldContext over real LookML files: view pattern
classification, ``extends`` resolution, upstream dispatch and LookerView building."""

import copy
from typing import Callable, Dict, List, Optional

import pytest

from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.source.looker.looker_common import (
    ViewFieldType,
    ViewFieldValue,
)
from datahub.ingestion.source.looker.lookml_concept_context import (
    LookerFieldContext,
    LookerViewContext,
)
from datahub.ingestion.source.looker.lookml_source import LookerView
from datahub.ingestion.source.looker.view_upstream import (
    DerivedQueryUpstreamSource,
    DirectQueryUpstreamSource,
    DotSqlTableNameViewUpstream,
    NativeDerivedViewUpstream,
    RegularViewUpstream,
)
from tests.unit.lookml.conftest import LookMLProject, dataset_urn

PARENT_VIEW = """
view: parent {
  sql_table_name: analytics.parent_table ;;
  dimension: id { type: number sql: ${TABLE}.id ;; }
  dimension: shared { type: string sql: ${TABLE}.parent_shared ;; }
  measure: count { type: count }
}
"""


@pytest.fixture
def project(lookml_project_factory: Callable[..., LookMLProject]) -> LookMLProject:
    return lookml_project_factory(liquid_variables={"region": "emea"})


class TestLookerFieldContext:
    def test_field_without_sql_maps_to_its_own_name(self) -> None:
        assert LookerFieldContext({"name": "id"}).column_name_in_sql_attribute() == [
            "id"
        ]

    def test_extracts_every_table_column_from_expression(self) -> None:
        field = LookerFieldContext(
            {"name": "profit", "sql": "${TABLE}.Revenue - ${TABLE}.cost"}
        )

        assert field.column_name_in_sql_attribute() == ["revenue", "cost"]

    def test_strips_quotes_from_column_names(self) -> None:
        field = LookerFieldContext({"name": "grp", "sql": '${TABLE}."group"'})

        assert field.column_name_in_sql_attribute() == ["group"]

    def test_sql_without_table_reference_yields_no_columns(self) -> None:
        field = LookerFieldContext({"name": "const", "sql": "1"})

        assert field.column_name_in_sql_attribute() == []


class TestViewPatternClassification:
    def test_view_without_sql_table_name_defaults_to_view_name(
        self, project: LookMLProject
    ) -> None:
        ctx = project.context("view: orders { dimension: id {} }", "orders")

        assert ctx.is_regular_case()
        assert ctx.sql_table_name() == "orders"
        assert ctx.datahub_transformed_sql_table_name() == "orders"

    def test_quoted_sql_table_name_is_cleaned(self, project: LookMLProject) -> None:
        ctx = project.context(
            'view: orders { sql_table_name: "Analytics"."Orders" ;; }', "orders"
        )

        assert ctx.is_regular_case()
        assert ctx.datahub_transformed_sql_table_name() == "analytics.orders"

    def test_liquid_in_sql_table_name_is_resolved(self, project: LookMLProject) -> None:
        ctx = project.context(
            "view: orders { sql_table_name: {{ region }}_schema.orders ;; }", "orders"
        )

        assert ctx.datahub_transformed_sql_table_name() == "emea_schema.orders"

    def test_sql_table_name_referring_to_another_view(
        self, project: LookMLProject
    ) -> None:
        ctx = project.context(
            "view: orders { sql_table_name: ${base_orders.SQL_TABLE_NAME} ;; }",
            "orders",
        )

        assert ctx.is_sql_table_name_referring_to_view()
        assert not ctx.is_regular_case()
        assert ctx.datahub_transformed_sql_table_name() == "base_orders.sql_table_name"

    def test_sql_based_derived_table(self, project: LookMLProject) -> None:
        ctx = project.context(
            "view: orders { derived_table: { sql: SELECT id FROM base ;; } dimension: id {} }",
            "orders",
        )

        assert ctx.is_sql_based_derived_case()
        assert not ctx.is_regular_case()
        assert not ctx.is_sql_based_derived_view_without_fields_case()
        assert ctx.datahub_transformed_sql() == "SELECT id FROM base"

    def test_sql_based_derived_table_without_fields(
        self, project: LookMLProject
    ) -> None:
        ctx = project.context(
            "view: orders { derived_table: { sql: SELECT id FROM base ;; } }", "orders"
        )

        assert ctx.is_sql_based_derived_view_without_fields_case()

    def test_native_derived_table(self, project: LookMLProject) -> None:
        ctx = project.context(
            "view: orders { derived_table: { explore_source: base_explore { column: id {} } } }",
            "orders",
        )

        assert ctx.is_native_derived_case()
        assert not ctx.is_regular_case()
        assert ctx.explore_source()["name"] == "base_explore"

    def test_direct_sql_query_in_sql_table_name(self, project: LookMLProject) -> None:
        ctx = project.context(
            "view: orders { sql_table_name: (SELECT id FROM base) ;; dimension: id {} }",
            "orders",
        )

        assert ctx.is_direct_sql_query_case()
        assert not ctx.is_regular_case()
        assert not ctx.is_sql_table_name_referring_to_view()
        # The query text must be left intact for the SQL parser.
        assert ctx.datahub_transformed_sql_table_name() == "(SELECT id FROM base)"

    @pytest.mark.parametrize(
        "derived_table, expected",
        [
            ("sql: SELECT 1 ;; sql_trigger_value: SELECT 1 ;;", True),
            ("sql: SELECT 1 ;; datagroup_trigger: daily", True),
            ('sql: SELECT 1 ;; persist_for: "24 hours"', True),
            ('sql: SELECT 1 ;; interval_trigger: "3 hours"', True),
            ("sql: SELECT 1 ;; materialized_view: yes", True),
            ("sql: SELECT 1 ;; materialized_view: no", False),
            ("sql: SELECT 1 ;;", False),
        ],
    )
    def test_materialized_derived_view_detection(
        self, project: LookMLProject, derived_table: str, expected: bool
    ) -> None:
        ctx = project.context(
            f"view: orders {{ derived_table: {{ {derived_table} }} }}", "orders"
        )

        assert ctx.is_materialized_derived_view() == expected


class TestExtends:
    def test_fields_and_sql_table_name_are_inherited_from_parent_in_same_file(
        self, project: LookMLProject
    ) -> None:
        lkml = (
            PARENT_VIEW
            + """
view: child {
  extends: [parent]
  dimension: shared { type: string sql: ${TABLE}.child_shared ;; }
  dimension: extra { type: string sql: ${TABLE}.extra ;; }
}
"""
        )
        ctx = project.context(lkml, "child")

        assert ctx.sql_table_name() == "analytics.parent_table"
        dims = {d["name"]: d for d in ctx.dimensions()}
        assert set(dims) == {"shared", "extra", "id"}
        # child definition wins over the parent's
        assert dims["shared"]["sql"] == "${TABLE}.child_shared"
        assert [m["name"] for m in ctx.measures()] == ["count"]

    def test_parent_from_included_file_is_resolved(
        self, project: LookMLProject
    ) -> None:
        project.write("views/parent.view.lkml", PARENT_VIEW)
        lkml = 'include: "/views/parent.view.lkml"\nview: child { extends: [parent] }\n'
        ctx = project.context(lkml, "child")

        assert ctx.sql_table_name() == "analytics.parent_table"
        assert [d["name"] for d in ctx.dimensions()] == ["id", "shared"]

    def test_last_parent_in_extends_list_takes_precedence(
        self, project: LookMLProject
    ) -> None:
        lkml = """
view: first { sql_table_name: first_table ;; }
view: second { sql_table_name: second_table ;; }
view: child { extends: [first, second] }
"""
        ctx = project.context(lkml, "child")

        assert ctx.sql_table_name() == "second_table"

    def test_unresolvable_parent_raises(self, project: LookMLProject) -> None:
        ctx = project.context("view: child { extends: [ghost] }", "child")

        with pytest.raises(NameError):
            ctx.sql_table_name()

    def test_inheriting_parent_fields_does_not_mutate_child_raw_view(
        self, project: LookMLProject
    ) -> None:
        lkml = (
            PARENT_VIEW
            + """
view: child {
  extends: [parent]
  dimension: extra { type: string sql: ${TABLE}.extra ;; }
}
"""
        )
        ctx = project.context(lkml, "child")
        child_dims_before = copy.deepcopy(ctx.raw_view["dimensions"])

        merged_dims = ctx.dimensions()

        assert {d["name"] for d in merged_dims} == {"extra", "id", "shared"}
        assert ctx.raw_view["dimensions"] == child_dims_before

    def test_three_level_extends_inherits_fields_across_files_without_mutating_parents(
        self, project: LookMLProject
    ) -> None:
        gp_path = project.write(
            "views/grandparent.view.lkml",
            """
view: grandparent {
  sql_table_name: analytics.orders ;;
  dimension: gp_only { type: string sql: ${TABLE}.gp_only ;; }
  dimension: overridden_by_parent { type: string sql: ${TABLE}.gp_val ;; }
  dimension: overridden_by_child { type: string sql: ${TABLE}.gp_child ;; }
  dimension_group: created { type: time timeframes: [date] sql: ${TABLE}.created_at ;; }
  measure: gp_count { type: count }
}
""",
        )
        parent_path = project.write(
            "views/parent.view.lkml",
            """
include: "/views/grandparent.view.lkml"
view: parent {
  extends: [grandparent]
  dimension: parent_only { type: string sql: ${TABLE}.parent_only ;; }
  dimension: overridden_by_parent { type: string sql: ${TABLE}.parent_val ;; }
  measure: parent_sum { type: sum sql: ${TABLE}.amount ;; }
}
""",
        )
        ctx = project.context(
            """
include: "/views/parent.view.lkml"
view: child {
  extends: [parent]
  dimension: child_only { type: string sql: ${TABLE}.child_only ;; }
  dimension: overridden_by_child { type: string sql: ${TABLE}.child_val ;; }
}
""",
            "child",
            file_name="views/child.view.lkml",
        )

        dims = {d["name"]: d for d in ctx.dimensions()}
        assert set(dims) == {
            "gp_only",
            "parent_only",
            "child_only",
            "overridden_by_parent",
            "overridden_by_child",
        }
        assert dims["overridden_by_parent"]["sql"] == "${TABLE}.parent_val"
        assert dims["overridden_by_child"]["sql"] == "${TABLE}.child_val"
        assert {m["name"] for m in ctx.measures()} == {"gp_count", "parent_sum"}
        assert [g["name"] for g in ctx.dimension_groups()] == ["created"]

        # Parent and grandparent cached view dicts remain unmutated.
        parent_vf = project.load(parent_path)
        gp_vf = project.load(gp_path)
        assert parent_vf is not None and gp_vf is not None
        assert {d["name"] for d in parent_vf.views[0]["dimensions"]} == {
            "parent_only",
            "overridden_by_parent",
        }
        assert {d["name"] for d in gp_vf.views[0]["dimensions"]} == {
            "gp_only",
            "overridden_by_parent",
            "overridden_by_child",
        }

    def test_multiple_extends_collects_fields_from_all_parents_with_last_winning(
        self, project: LookMLProject
    ) -> None:
        lkml = """
view: a_base {
  dimension: a_base_dim { type: string sql: ${TABLE}.a_base_dim ;; }
  dimension: shared_ab { type: string sql: ${TABLE}.from_a_base ;; }
}
view: a {
  extends: [a_base]
  dimension: a_dim { type: string sql: ${TABLE}.a_dim ;; }
  dimension: shared_ab { type: string sql: ${TABLE}.from_a ;; }
  measure: a_measure { type: count }
}
view: b {
  dimension: b_dim { type: string sql: ${TABLE}.b_dim ;; }
  dimension: shared_ab { type: string sql: ${TABLE}.from_b ;; }
  dimension: shared_child { type: string sql: ${TABLE}.from_b_child ;; }
  measure: b_measure { type: sum sql: ${TABLE}.amount ;; }
}
view: child {
  extends: [a, b]
  dimension: child_dim { type: string sql: ${TABLE}.child_dim ;; }
  dimension: shared_child { type: string sql: ${TABLE}.from_child ;; }
}
"""
        ctx = project.context(lkml, "child")

        dims = {d["name"]: d for d in ctx.dimensions()}
        assert set(dims) == {
            "a_base_dim",
            "a_dim",
            "b_dim",
            "child_dim",
            "shared_ab",
            "shared_child",
        }
        assert dims["shared_ab"]["sql"] == "${TABLE}.from_b"
        assert dims["shared_child"]["sql"] == "${TABLE}.from_child"
        assert {m["name"] for m in ctx.measures()} == {"a_measure", "b_measure"}

    def test_unresolvable_grandparent_still_returns_parent_and_child_fields(
        self, project: LookMLProject
    ) -> None:
        project.write(
            "views/parent.view.lkml",
            """
view: parent {
  extends: [missing_grandparent]
  sql_table_name: analytics.parent ;;
  dimension: parent_dim { type: string sql: ${TABLE}.parent_dim ;; }
}
""",
        )
        ctx = project.context(
            """
include: "/views/parent.view.lkml"
view: child {
  extends: [parent]
  dimension: child_dim { type: string sql: ${TABLE}.child_dim ;; }
}
""",
            "child",
            file_name="views/child.view.lkml",
        )

        assert {d["name"] for d in ctx.dimensions()} == {"child_dim", "parent_dim"}

    def test_cyclic_extends_does_not_recurse_infinitely(
        self, project: LookMLProject
    ) -> None:
        lkml = """
view: alpha {
  extends: [beta]
  dimension: a_dim { type: string sql: ${TABLE}.a_dim ;; }
}
view: beta {
  extends: [alpha]
  dimension: b_dim { type: string sql: ${TABLE}.b_dim ;; }
}
"""
        ctx = project.context(lkml, "alpha")

        assert {d["name"] for d in ctx.dimensions()} == {"a_dim", "b_dim"}

    def test_sql_table_name_and_derived_table_lookup_remain_non_recursive(
        self, project: LookMLProject
    ) -> None:
        lkml = """
view: gp_table {
  sql_table_name: analytics.gp_table ;;
}
view: parent_dt {
  extends: [gp_table]
  derived_table: { sql: SELECT id FROM analytics.parent_src ;; }
}
view: child_from_dt {
  extends: [parent_dt]
}
view: gp_dt {
  derived_table: { sql: SELECT id FROM analytics.gp_dt_src ;; }
}
view: parent_table {
  extends: [gp_dt]
  sql_table_name: analytics.parent_table ;;
}
view: child_from_table {
  extends: [parent_table]
}
"""
        ctx_dt = project.context(lkml, "child_from_dt")
        assert ctx_dt.derived_table()["sql"] == "SELECT id FROM analytics.parent_src"
        assert ctx_dt._get_sql_table_name_field() is None

        ctx_table = project.context(lkml, "child_from_table")
        assert ctx_table._get_sql_table_name_field() == "analytics.parent_table"
        assert ctx_table.get_including_extends("derived_table") is None

    def test_diamond_extends_preserves_precedence_and_linear_traversal(
        self, project: LookMLProject
    ) -> None:
        lkml = """
view: base {
  dimension: x { type: string sql: ${TABLE}.from_base ;; }
  dimension: base_only { type: string sql: ${TABLE}.base_only ;; }
}
view: left {
  extends: [base]
  dimension: x { type: string sql: ${TABLE}.from_left ;; }
  dimension: left_only { type: string sql: ${TABLE}.left_only ;; }
}
view: right {
  extends: [base]
  dimension: right_only { type: string sql: ${TABLE}.right_only ;; }
}
view: child {
  extends: [left, right]
}
"""
        ctx = project.context(lkml, "child")
        dims = {d["name"]: d for d in ctx.dimensions()}
        assert set(dims) == {"x", "base_only", "left_only", "right_only"}
        # right appears after left in extends, so right's inherited base.x wins over left.x.
        assert dims["x"]["sql"] == "${TABLE}.from_base"

        # Deep diamond DAG (depth 25 -> 2^25 naive paths) must resolve instantaneously in O(V + E).
        deep_blocks = [
            "view: d_0 { dimension: root_dim { type: string sql: ${TABLE}.root ;; } }"
        ]
        for level in range(1, 26):
            prev_a = f"d_{level - 1}_a" if level > 1 else "d_0"
            prev_b = f"d_{level - 1}_b" if level > 1 else "d_0"
            if level == 1:
                deep_blocks.append("view: d_1_a { extends: [d_0] }")
                deep_blocks.append("view: d_1_b { extends: [d_0] }")
            else:
                deep_blocks.append(
                    f"view: d_{level}_a {{ extends: [{prev_a}, {prev_b}] }}"
                )
                deep_blocks.append(
                    f"view: d_{level}_b {{ extends: [{prev_a}, {prev_b}] }}"
                )
        deep_blocks.append(
            "view: deep_leaf { extends: [d_25_a, d_25_b] dimension: leaf_dim { type: string } }"
        )
        deep_ctx = project.context("\n".join(deep_blocks), "deep_leaf")
        assert {d["name"] for d in deep_ctx.dimensions()} == {"root_dim", "leaf_dim"}

    def test_multiple_extends_blocks_and_refinements_on_grandparent(
        self, lookml_project_factory: Callable[..., LookMLProject]
    ) -> None:
        proj = lookml_project_factory(process_refinements=True)
        proj.write(
            "views/grandparent.view.lkml",
            "view: grandparent { dimension: gp_dim { type: string } }\n",
        )
        proj.write(
            "refinements/gp.layer.lkml",
            "view: +grandparent { dimension: gp_refined_dim { type: string } }\n",
        )
        proj.write(
            "views/parent_a.view.lkml",
            'include: "/views/grandparent.view.lkml"\n'
            "view: parent_a { extends: [grandparent] dimension: a_dim { type: string } }\n",
        )
        proj.write(
            "views/parent_b.view.lkml",
            "view: parent_b { dimension: b_dim { type: string } }\n",
        )
        ctx = proj.context(
            """
include: "/views/parent_a.view.lkml"
include: "/views/parent_b.view.lkml"
view: child {
  extends: [parent_a]
  extends: [parent_b]
  dimension: c_dim { type: string }
}
""",
            "child",
            file_name="views/child.view.lkml",
        )
        assert {d["name"] for d in ctx.dimensions()} == {
            "gp_dim",
            "gp_refined_dim",
            "a_dim",
            "b_dim",
            "c_dim",
        }

    def test_unresolvable_direct_parent_raises_on_dimensions_and_nameless_ancestor_field_is_skipped(
        self, project: LookMLProject
    ) -> None:
        missing_ctx = project.context("view: child { extends: [ghost] }", "child")
        with pytest.raises(NameError):
            missing_ctx.dimensions()

        self_ctx = project.context(
            "view: self_loop { extends: [self_loop] }", "self_loop"
        )
        with pytest.raises(AssertionError):
            self_ctx.dimensions()

        lkml = """
view: grandparent {
  dimension: { type: string }
  dimension: valid_gp { type: string }
}
view: parent {
  extends: [grandparent]
  dimension: valid_parent { type: string }
}
view: child {
  extends: [parent]
  dimension: valid_child { type: string }
}
"""
        ctx = project.context(lkml, "child")
        assert {d["name"] for d in ctx.dimensions()} == {
            "valid_gp",
            "valid_parent",
            "valid_child",
        }


class TestViewFileName:
    def test_relative_to_base_folder(self, project: LookMLProject) -> None:
        ctx = project.context(
            "view: orders {}", "orders", file_name="nested/orders.view.lkml"
        )

        assert ctx.view_file_name() == "nested/orders.view.lkml"

    def test_not_available_when_outside_base_folder(
        self, project: LookMLProject
    ) -> None:
        ctx = project.context("view: orders {}", "orders")
        ctx.base_folder_path = "/somewhere/else"

        assert ctx.view_file_name() == ViewFieldValue.NOT_AVAILABLE.value


class TestCreateViewUpstream:
    @pytest.mark.parametrize(
        "lkml, expected_type",
        [
            ("view: v { sql_table_name: t ;; }", RegularViewUpstream),
            (
                "view: v { sql_table_name: ${o.SQL_TABLE_NAME} ;; }",
                DotSqlTableNameViewUpstream,
            ),
            (
                "view: v { derived_table: { sql: SELECT 1 FROM t ;; } }",
                DerivedQueryUpstreamSource,
            ),
            (
                "view: v { sql_table_name: (SELECT 1 FROM t) ;; }",
                DirectQueryUpstreamSource,
            ),
            (
                "view: v { derived_table: { explore_source: e {} } }",
                NativeDerivedViewUpstream,
            ),
        ],
    )
    def test_dispatches_on_view_pattern(
        self, project: LookMLProject, lkml: str, expected_type: type
    ) -> None:
        assert isinstance(project.upstream(lkml, "v"), expected_type)

    def test_regular_view_upstream_builds_fully_qualified_urn(
        self, project: LookMLProject
    ) -> None:
        upstream = project.upstream(
            "view: orders { sql_table_name: Sales.Orders ;; }", "orders"
        )

        assert upstream.get_upstream_dataset_urn() == [dataset_urn("db.sales.orders")]

    def test_regular_view_column_refs_fall_back_to_declared_columns(
        self, project: LookMLProject
    ) -> None:
        upstream = project.upstream(
            "view: orders { sql_table_name: orders ;; }", "orders"
        )

        refs = upstream.get_upstream_column_ref(
            LookerFieldContext(
                {"name": "profit", "sql": "${TABLE}.Rev - ${TABLE}.Cost"}
            )
        )

        assert [(r.table.endswith("public.orders,PROD)"), r.column) for r in refs] == [
            (True, "rev"),
            (True, "cost"),
        ]

    def test_dot_sql_table_name_resolves_to_other_view_urn(
        self, project: LookMLProject
    ) -> None:
        project.write(
            "base_orders.view.lkml", "view: base_orders { sql_table_name: t ;; }"
        )
        upstream = project.upstream(
            "view: orders { sql_table_name: ${base_orders.SQL_TABLE_NAME} ;; }",
            "orders",
        )

        urns: List[str] = upstream.get_upstream_dataset_urn()

        assert len(urns) == 1
        assert urns[0].startswith("urn:li:dataset:(urn:li:dataPlatform:looker,")
        assert "base_orders" in urns[0]

    def test_dot_sql_table_name_with_unknown_view_yields_no_upstream(
        self, project: LookMLProject
    ) -> None:
        upstream = project.upstream(
            "view: orders { sql_table_name: ${ghost.SQL_TABLE_NAME} ;; }", "orders"
        )

        assert upstream.get_upstream_dataset_urn() == []
        assert (
            upstream.get_upstream_column_ref(LookerFieldContext({"name": "id"})) == []
        )

    def test_derived_sql_upstream_resolves_tables_and_view_references(
        self, project: LookMLProject
    ) -> None:
        project.write(
            "base_orders.view.lkml", "view: base_orders { sql_table_name: t ;; }"
        )
        upstream = project.upstream(
            "view: orders { derived_table: { sql: SELECT o.id, c.name FROM ${base_orders.SQL_TABLE_NAME} o JOIN sales.customers c ON o.cid = c.id ;; } }",
            "orders",
        )

        urns: List[str] = sorted(upstream.get_upstream_dataset_urn())

        assert len(urns) == 2
        looker_urn: Optional[str] = next(
            (u for u in urns if "dataPlatform:looker" in u), None
        )
        assert looker_urn is not None and "base_orders" in looker_urn
        assert dataset_urn("db.sales.customers") in urns

    def test_derived_sql_without_fields_creates_fields_from_parse(
        self, project: LookMLProject
    ) -> None:
        upstream = project.upstream(
            "view: orders { derived_table: { sql: SELECT id, amount AS total FROM sales.orders ;; } }",
            "orders",
        )

        fields: Dict[str, List[str]] = {
            f.name: [u.column for u in f.upstream_fields]
            for f in upstream.create_fields()
        }

        assert fields == {"id": ["id"], "total": ["amount"]}


class TestLookerViewFromLookerDict:
    def _build(self, project: LookMLProject, ctx: LookerViewContext) -> LookerView:
        view = LookerView.from_looker_dict(
            project_name="test_project",
            model_name="data",
            view_context=ctx,
            looker_view_id_cache=project.view_id_cache,
            reporter=project.reporter,
            max_file_snippet_length=10_000,
            config=project.config,
            ctx=PipelineContext(run_id="test"),
            extract_col_level_lineage=True,
        )
        assert view is not None
        return view

    def test_regular_view_collects_fields_with_column_lineage(
        self, project: LookMLProject
    ) -> None:
        lkml = """
view: orders {
  sql_table_name: sales.orders ;;
  dimension: id { type: number sql: ${TABLE}.id ;; }
  dimension_group: created { type: time sql: ${TABLE}.created_at ;; }
  measure: total { type: sum sql: ${TABLE}.amount ;; }
}
"""
        view = self._build(project, project.context(lkml, "orders"))

        assert view.id.view_name == "orders"
        assert view.id.file_path == "orders.view.lkml"
        assert view.upstream_dataset_urns == [dataset_urn("db.sales.orders")]
        fields = {f.name: f for f in view.fields}
        assert fields["id"].field_type == ViewFieldType.DIMENSION
        assert fields["created"].field_type == ViewFieldType.DIMENSION_GROUP
        assert fields["total"].field_type == ViewFieldType.MEASURE
        assert [c.column for c in fields["total"].upstream_fields] == ["amount"]
        assert view.view_details is not None
        assert view.view_details.viewLanguage == "lookml"
        assert "sql_table_name: sales.orders" in view.view_details.viewLogic

    def test_derived_sql_view_without_fields_derives_them_from_sql(
        self, project: LookMLProject
    ) -> None:
        lkml = """
view: order_summary {
  derived_table: {
    sql: SELECT customer_id, SUM(amount) AS spend FROM sales.orders GROUP BY 1 ;;
    sql_trigger_value: SELECT 1 ;;
  }
}
"""
        view = self._build(project, project.context(lkml, "order_summary"))

        assert view.upstream_dataset_urns == [dataset_urn("db.sales.orders")]
        assert sorted(f.name for f in view.fields) == ["customer_id", "spend"]
        assert view.view_details is not None
        assert view.view_details.viewLanguage == "sql"
        assert view.view_details.viewLogic.startswith("SELECT customer_id")
