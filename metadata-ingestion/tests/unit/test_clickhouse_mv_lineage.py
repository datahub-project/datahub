from typing import Dict, List, Set, Tuple

import pytest

from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.source.sql.clickhouse import ClickHouseConfig, ClickHouseSource
from datahub.metadata.schema_classes import (
    QueryPropertiesClass,
    UpstreamLineageClass,
)
from datahub.metadata.urns import DatasetUrn, SchemaFieldUrn

COLUMNS = {"id": "Int32", "v": "Int32", "w": "Int32"}
DATASETS = [
    "db.src_a",
    "db.src_b",
    "db.src_c",
    "db.target",
    "db.mv_a",
    "db.mv_b",
    "db.mv_c",
    "db.mv_inner",
    "db.view_a",
]

MV_A = "CREATE MATERIALIZED VIEW db.mv_a TO db.target (`id` Int32, `v` Int32) AS SELECT id, v FROM db.src_a"
MV_B = "CREATE MATERIALIZED VIEW db.mv_b TO db.target (`id` Int32, `v` Int32) AS SELECT id, v FROM db.src_b"
MV_C = "CREATE MATERIALIZED VIEW db.mv_c TO db.target (`id` Int32, `v` Int32) AS SELECT id, v FROM db.src_c"


def _urn(name: str) -> str:
    return DatasetUrn.create_from_ids("clickhouse", name, "PROD").urn()


def _generate(
    views: Dict[str, str],
) -> Tuple[Dict[str, UpstreamLineageClass], List[str]]:
    """Register each view as the ClickHouse source does; return lineage per dataset and Query urns."""
    source = ClickHouseSource(
        ClickHouseConfig.model_validate({"host_port": "localhost:8123"}),
        PipelineContext(run_id="clickhouse-mv-lineage"),
    )
    for name in DATASETS:
        source.aggregator._schema_resolver.add_raw_schema_info(_urn(name), COLUMNS)
    for name, definition in views.items():
        source._add_view_to_aggregator(
            view_urn=_urn(name),
            view_definition=definition,
            default_db=None,
            default_schema="db",
        )
    mcps = [
        mcp
        for mcp in source.aggregator.gen_metadata()
        if isinstance(mcp, MetadataChangeProposalWrapper)
    ]
    assert not source.report.failures
    lineage = {
        str(mcp.entityUrn): mcp.aspect
        for mcp in mcps
        if isinstance(mcp.aspect, UpstreamLineageClass)
    }
    queries = [
        str(mcp.entityUrn)
        for mcp in mcps
        if isinstance(mcp.aspect, QueryPropertiesClass)
    ]
    return lineage, queries


def _upstream_tables(aspect: UpstreamLineageClass) -> Set[str]:
    return {DatasetUrn.from_string(u.dataset).name for u in aspect.upstreams}


def _column_edges(aspect: UpstreamLineageClass) -> Set[Tuple[str, str]]:
    """(downstream column, upstream table.column) for every fine-grained edge."""
    edges = set()
    for fgl in aspect.fineGrainedLineages or []:
        for down in fgl.downstreams or []:
            for up in fgl.upstreams or []:
                up_field = SchemaFieldUrn.from_string(up)
                edges.add(
                    (
                        SchemaFieldUrn.from_string(down).field_path,
                        f"{DatasetUrn.from_string(up_field.parent).name}.{up_field.field_path}",
                    )
                )
    return edges


def _column_queries(aspect: UpstreamLineageClass) -> Set[str]:
    return {fgl.query for fgl in aspect.fineGrainedLineages or [] if fgl.query}


@pytest.mark.parametrize(
    "views, upstreams, edges",
    [
        pytest.param(
            {"db.mv_a": MV_A},
            {"db.src_a"},
            {("id", "db.src_a.id"), ("v", "db.src_a.v")},
            id="one_mv",
        ),
        pytest.param(
            {"db.mv_a": MV_A, "db.mv_b": MV_B},
            {"db.src_a", "db.src_b"},
            {
                ("id", "db.src_a.id"),
                ("v", "db.src_a.v"),
                ("id", "db.src_b.id"),
                ("v", "db.src_b.v"),
            },
            id="two_mvs",
        ),
        pytest.param(
            {"db.mv_a": MV_A, "db.mv_b": MV_B, "db.mv_c": MV_C},
            {"db.src_a", "db.src_b", "db.src_c"},
            {
                (column, f"db.{src}.{column}")
                for src in ("src_a", "src_b", "src_c")
                for column in ("id", "v")
            },
            id="three_mvs",
        ),
        pytest.param(
            {
                "db.mv_a": MV_A,
                "db.mv_b": "CREATE MATERIALIZED VIEW db.mv_b TO db.target AS "
                "SELECT id, w FROM db.src_a WHERE v > 0",
            },
            {"db.src_a"},
            {("id", "db.src_a.id"), ("v", "db.src_a.v"), ("w", "db.src_a.w")},
            id="two_mvs_same_source",
        ),
        pytest.param(
            {
                "db.mv_a": MV_A,
                "db.mv_b": "CREATE MATERIALIZED VIEW db.mv_b TO db.target AS "
                "SELECT id, w FROM db.src_b",
            },
            {"db.src_a", "db.src_b"},
            {
                ("id", "db.src_a.id"),
                ("id", "db.src_b.id"),
                ("v", "db.src_a.v"),
                ("w", "db.src_b.w"),
            },
            id="overlapping_and_disjoint_columns",
        ),
        pytest.param(
            {
                "db.mv_a": MV_A,
                "db.mv_b": "CREATE MATERIALIZED VIEW db.mv_b TO db.target AS "
                "SELECT b.id AS id, b.v + c.w AS v FROM db.src_b AS b "
                "INNER JOIN db.src_c AS c ON b.id = c.id",
            },
            {"db.src_a", "db.src_b", "db.src_c"},
            {
                ("id", "db.src_a.id"),
                ("v", "db.src_a.v"),
                ("id", "db.src_b.id"),
                ("v", "db.src_b.v"),
                ("v", "db.src_c.w"),
            },
            id="join_and_expression",
        ),
    ],
)
def test_every_mv_contributes_column_lineage_to_its_to_table(
    views: Dict[str, str], upstreams: Set[str], edges: Set[Tuple[str, str]]
) -> None:
    lineage, queries = _generate(views)

    target = lineage[_urn("db.target")]
    assert _upstream_tables(target) == upstreams
    assert _column_edges(target) == edges
    # One Query per MV on the target, distinct from the Query on each MV entity.
    target_queries = _column_queries(target)
    assert len(target_queries) == len(views)
    mv_queries = set().union(*(_column_queries(lineage[_urn(mv)]) for mv in views))
    assert len(mv_queries) == len(views)
    assert not target_queries & mv_queries
    assert set(queries) == target_queries | mv_queries


def test_mv_entity_lineage_is_unchanged() -> None:
    lineage, _ = _generate({"db.mv_a": MV_A, "db.mv_b": MV_B})

    for mv, src, query in (
        (
            "db.mv_a",
            "db.src_a",
            "view_8bd0bb7ef035935ea1430661e6c0423c9a9e366aff62a7412e87512fb7b5c905",
        ),
        (
            "db.mv_b",
            "db.src_b",
            "view_d4220e5b3581bdab7409f16da1e055bcbb0833678e7190d7d4382b107ab4f63e",
        ),
    ):
        aspect = lineage[_urn(mv)]
        assert _upstream_tables(aspect) == {src}
        assert _column_edges(aspect) == {("id", f"{src}.id"), ("v", f"{src}.v")}
        assert _column_queries(aspect) == {f"urn:li:query:{query}"}


def test_unqualified_to_target_uses_the_views_database() -> None:
    # The source passes the view's database as default_schema, not default_db.
    lineage, _ = _generate(
        {
            "db.mv_a": "CREATE MATERIALIZED VIEW db.mv_a TO target AS SELECT id, v FROM db.src_a"
        }
    )

    assert _upstream_tables(lineage[_urn("db.target")]) == {"db.src_a"}


def test_views_without_to_target_are_unchanged() -> None:
    lineage, _ = _generate(
        {
            "db.mv_inner": "CREATE MATERIALIZED VIEW db.mv_inner ENGINE = MergeTree "
            "ORDER BY id AS SELECT id, v FROM db.src_a",
            "db.view_a": "CREATE VIEW db.view_a AS SELECT id, v FROM db.src_b",
        }
    )

    assert set(lineage) == {_urn("db.mv_inner"), _urn("db.view_a")}
    for view, src, query in (
        (
            "db.mv_inner",
            "db.src_a",
            "view_326dd69cb7b152a4073bb92152a12e739df02d967bd400c9714f15ca720604ae",
        ),
        (
            "db.view_a",
            "db.src_b",
            "view_adeb388ab75fec8a51295558ae63cd25c1c2a8b9a3e0097be8984280be61b8ef",
        ),
    ):
        aspect = lineage[_urn(view)]
        assert _column_edges(aspect) == {("id", f"{src}.id"), ("v", f"{src}.v")}
        assert _column_queries(aspect) == {f"urn:li:query:{query}"}
