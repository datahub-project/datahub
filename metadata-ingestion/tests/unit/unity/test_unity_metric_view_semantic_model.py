import contextlib
import json
from typing import ContextManager, Dict, Iterable, Iterator, List, Optional, Tuple
from unittest.mock import Mock, patch

import pytest

from datahub.emitter.mce_builder import (
    make_dataplatform_instance_urn,
    make_schema_field_urn,
)
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.state.entity_removal_state import GenericCheckpointState
from datahub.ingestion.source.unity.config import UnityCatalogSourceConfig
from datahub.ingestion.source.unity.genie import GenieSpaceExtractor
from datahub.ingestion.source.unity.genie_client import GenieSpace, GenieSpaceClient
from datahub.ingestion.source.unity.proxy_types import (
    Catalog,
    Column,
    Notebook,
    NotebookReference,
    Schema,
    Table,
    TableReference,
)
from datahub.ingestion.source.unity.source import UnityCatalogSource
from datahub.metadata.schema_classes import (
    BrowsePathsV2Class,
    DatasetLineageTypeClass,
    DatasetPropertiesClass,
    ERModelRelationshipCardinalityClass,
    FineGrainedLineageClass,
    FineGrainedLineageDownstreamTypeClass,
    FineGrainedLineageUpstreamTypeClass,
    MetricInfoClass,
    MetricRelationshipsClass,
    MetricUpstreamsClass,
    SchemaFieldClass,
    SchemaMetadataClass,
    SemanticFieldAnnotationClass,
    SemanticFieldTypeClass,
    SemanticModelInfoClass,
    SemanticModelPropertiesClass,
    SubTypesClass,
    UpstreamClass,
    UpstreamLineageClass,
    ViewPropertiesClass,
)
from datahub.sdk._attribution import KnownAttribution, change_default_attribution
from datahub.sdk.semantic_model import SemanticModel
from tests.unit.unity.conftest import final_browse_paths

VIEW = "c.s.revenue"


@pytest.fixture(autouse=True)
def _skip_without_metric_view_enum() -> None:
    from databricks.sdk.service.catalog import TableType

    if not hasattr(TableType, "METRIC_VIEW"):
        pytest.skip("Installed databricks-sdk lacks TableType.METRIC_VIEW")


@pytest.fixture
def source() -> Iterable[UnityCatalogSource]:
    with _source(emit_semantic_model_entities=True) as instance:
        yield instance


@contextlib.contextmanager
def _source(**config: object) -> Iterator[UnityCatalogSource]:
    # Ingestion attribution, as in a pipeline: outside one the SDK parses a
    # logical dataset's view definition for lineage itself.
    with (
        patch("datahub.ingestion.source.unity.source.create_workspace_client"),
        change_default_attribution(KnownAttribution.INGESTION),
    ):
        instance = UnityCatalogSource(
            ctx=PipelineContext(run_id="test-run"),
            config=UnityCatalogSourceConfig.model_validate(
                {
                    "token": "t",
                    "workspace_url": "https://test.databricks.com",
                    "include_hive_metastore": False,
                    "include_tags": False,
                    "include_ownership": False,
                    "include_metric_views": True,
                    **config,
                }
            ),
        )
        try:
            instance._resolve_semantic_model_emission()
            yield instance
        finally:
            instance.close()


def _metric_view(yaml_body: str, columns: Tuple[str, ...] = ()) -> Tuple[Table, Schema]:
    from databricks.sdk.service.catalog import TableType

    return _table("revenue", TableType.METRIC_VIEW, yaml_body, columns)


def _table(
    name: str,
    table_type: object,
    view_definition: Optional[str] = None,
    columns: Tuple[str, ...] = (),
) -> Tuple[Table, Schema]:
    # No metastore keeps the URNs to catalog.schema.table.
    catalog = Catalog(id="c", name="c", comment=None, owner=None, type=None)
    schema = Schema(id="c.s", name="s", catalog=catalog, comment=None, owner=None)
    table_id = f"c.s.{name}"
    table = Table(
        id=table_id,
        name=name,
        comment=None,
        schema=schema,
        columns=[
            Column(
                id=f"{table_id}.{column}",
                name=column,
                type_text="date" if column.endswith("_date") else "string",
                type_name=None,
                type_precision=None,
                type_scale=None,
                position=None,
                nullable=True,
                comment=None,
            )
            for column in columns
        ],
        storage_location=None,
        data_source_format=None,
        table_type=table_type,  # type: ignore[arg-type]
        owner=None,
        generation=None,
        created_at=None,
        created_by=None,
        updated_at=None,
        updated_by=None,
        table_id=None,
        view_definition=view_definition,
        properties={},
    )
    return table, schema


def _emit(source: UnityCatalogSource, yaml_body: str) -> List[MetadataWorkUnit]:
    table, schema = _metric_view(yaml_body, columns=("order_date", "region"))
    proxy = Mock()
    proxy.tables.return_value = [table]
    source.unity_catalog_api_proxy = proxy
    return list(source.process_tables(schema))


def _aspects(workunits: List[MetadataWorkUnit], aspect_type: type) -> Dict[str, object]:
    found: Dict[str, object] = {}
    for wu in workunits:
        if isinstance(wu.metadata, MetadataChangeProposalWrapper) and isinstance(
            wu.metadata.aspect, aspect_type
        ):
            found[str(wu.metadata.entityUrn)] = wu.metadata.aspect
    return found


def _dataset(alias: str) -> str:
    return _physical(f"{VIEW}.{alias}")


def _physical(name: str) -> str:
    return f"urn:li:dataset:(urn:li:dataPlatform:databricks,{name},PROD)"


def _ref(name: str) -> TableReference:
    return TableReference(catalog="c", schema="s", table=name)


def _metric(name: str) -> str:
    return f"urn:li:metric:(urn:li:dataPlatform:databricks,{VIEW},{name})"


STAR_SCHEMA = """
version: 1.1
source: c.s.orders
filter: status = 'F'
joins:
  - name: customer
    source: c.s.customers
    on: source.customer_id = customer.id
    joins:
      - name: nation
        source: c.s.nations
        using: [nation_key]
dimensions:
  - name: order_date
    expr: order_date
  - name: region
    expr: customer.region
  - name: label
    expr: concat(source.code, nation.name)
measures:
  - name: revenue
    expr: SUM(amount)
  - name: rows
    expr: COUNT(1)
  - name: per_customer
    expr: MEASURE(revenue) / COUNT(DISTINCT customer.id)
"""


def test_metric_view_replaces_dataset_with_semantic_model(
    source: UnityCatalogSource,
) -> None:
    workunits = _emit(source, STAR_SCHEMA)

    subtypes = _aspects(workunits, SubTypesClass)
    assert not any(
        isinstance(aspect, SubTypesClass) and "Metric View" in aspect.typeNames
        for aspect in subtypes.values()
    )
    assert len(_aspects(workunits, SemanticModelInfoClass)) == 1
    assert set(_aspects(workunits, SemanticModelPropertiesClass)) == {
        _dataset("source"),
        _dataset("customer"),
        _dataset("nation"),
    }
    # Usage and profiling would otherwise recreate the dataset this mode drops.
    assert not source.table_refs
    assert source.report.metric_views.processed_entities


def test_metric_view_is_not_profiled_in_semantic_model_mode() -> None:
    with _source(
        emit_semantic_model_entities=True,
        warehouse_id="w",
        profiling={"enabled": True, "method": "sqlalchemy", "warehouse_id": "w"},
    ) as instance:
        assert instance.config.uses_table_level_profiler()
        _emit(instance, STAR_SCHEMA)
        assert VIEW not in instance.tables


def test_dimensions_land_on_the_table_they_read(source: UnityCatalogSource) -> None:
    workunits = _emit(source, STAR_SCHEMA)
    lineage = _aspects(workunits, UpstreamLineageClass)

    def downstream_fields(alias: str) -> List[str]:
        aspect = lineage[_dataset(alias)]
        assert isinstance(aspect, UpstreamLineageClass)
        return sorted(
            downstream.split(",")[-1].rstrip(")")
            for fgl in aspect.fineGrainedLineages or []
            for downstream in fgl.downstreams or []
        )

    # `label` reads two tables, so it stays at the `source` grain.
    assert "label" in downstream_fields("source")
    assert "order_date" in downstream_fields("source")
    assert "region" in downstream_fields("customer")
    assert source.report.num_metric_view_dimensions_on_source_multi_alias == 1


def test_joins_become_relationships_with_key_fields(
    source: UnityCatalogSource,
) -> None:
    workunits = _emit(source, STAR_SCHEMA)
    (model_info,) = _aspects(workunits, SemanticModelInfoClass).values()
    assert isinstance(model_info, SemanticModelInfoClass)
    relationships = {
        (r.from_, tuple(r.fromColumns or []), r.to, tuple(r.toColumns or []))
        for r in model_info.relationships or []
    }
    assert relationships == {
        ("source", ("customer_id",), "customer", ("id",)),
        ("customer", ("nation_key",), "nation", ("nation_key",)),
    }


@pytest.mark.parametrize(
    "cardinality, expected",
    [
        (None, ERModelRelationshipCardinalityClass.N_ONE),
        ("many_to_one", ERModelRelationshipCardinalityClass.N_ONE),
        ("ONE_TO_MANY", ERModelRelationshipCardinalityClass.ONE_N),
        ("many_to_many", None),
    ],
)
def test_join_cardinality_maps_to_relationship(
    source: UnityCatalogSource, cardinality: Optional[str], expected: Optional[str]
) -> None:
    cardinality_line = (
        f"    cardinality: {cardinality}\n" if cardinality is not None else ""
    )
    yaml_body = (
        "version: 1.1\n"
        "source: c.s.orders\n"
        "joins:\n"
        "  - name: customer\n"
        "    source: c.s.customers\n"
        "    on: source.customer_id = customer.id\n"
        f"{cardinality_line}"
    )
    workunits = _emit(source, yaml_body)

    (model_info,) = _aspects(workunits, SemanticModelInfoClass).values()
    assert isinstance(model_info, SemanticModelInfoClass)
    (relationship,) = model_info.relationships or []
    assert relationship.cardinality == expected
    unknown = expected is None
    assert source.report.num_metric_view_unknown_join_cardinality == int(unknown)
    assert (
        "Unrecognized metric view join cardinality" in _report_titles(source)
    ) == unknown


_JOIN_KEY_DESCRIPTION = (
    "Join key of a metric view join; not a dimension of the metric view."
)


def _field_annotations(
    workunits: List[MetadataWorkUnit],
) -> Dict[str, SemanticFieldAnnotationClass]:
    found: Dict[str, SemanticFieldAnnotationClass] = {}
    for urn, aspect in _aspects(workunits, SemanticFieldAnnotationClass).items():
        assert isinstance(aspect, SemanticFieldAnnotationClass)
        found[urn] = aspect
    return found


def _schema_field(workunits: List[MetadataWorkUnit], alias: str, path: str) -> object:
    schema = _aspects(workunits, SchemaMetadataClass)[_dataset(alias)]
    assert isinstance(schema, SchemaMetadataClass)
    (field,) = [f for f in schema.fields if f.fieldPath == path]
    return field


def test_added_join_keys_are_typed_other_not_dimensions(
    source: UnityCatalogSource,
) -> None:
    workunits = _emit(source, STAR_SCHEMA)

    annotations = _field_annotations(workunits)
    for alias, column in (
        ("source", "customer_id"),
        ("customer", "id"),
        ("customer", "nation_key"),
        ("nation", "nation_key"),
    ):
        annotation = annotations[make_schema_field_urn(_dataset(alias), column)]
        assert annotation.type == SemanticFieldTypeClass.OTHER
        assert annotation.dimension is None
        (dialect,) = annotation.expression.dialects
        assert dialect.expression == f"{alias}.{column}"
        field = _schema_field(workunits, alias, column)
        assert isinstance(field, SchemaFieldClass)
        assert field.description == _JOIN_KEY_DESCRIPTION
    region = annotations[make_schema_field_urn(_dataset("customer"), "region")]
    assert region.type == SemanticFieldTypeClass.DIMENSION


def test_declared_field_covering_a_join_key_stays_a_dimension(
    source: UnityCatalogSource,
) -> None:
    workunits = _emit(
        source,
        """
version: 1.1
source: c.s.orders
joins:
  - name: customer
    source: c.s.customers
    on: source.customer_id = customer.id
dimensions:
  - name: customer_key
    expr: customer.id
measures:
  - name: rows
    expr: COUNT(1)
""",
    )

    (model_info,) = _aspects(workunits, SemanticModelInfoClass).values()
    assert isinstance(model_info, SemanticModelInfoClass)
    (relationship,) = model_info.relationships or []
    assert relationship.toColumns == ["customer_key"]
    assert relationship.fromColumns == ["customer_id"]
    annotations = _field_annotations(workunits)
    covering = annotations[make_schema_field_urn(_dataset("customer"), "customer_key")]
    assert covering.type == SemanticFieldTypeClass.DIMENSION
    added = annotations[make_schema_field_urn(_dataset("source"), "customer_id")]
    assert added.type == SemanticFieldTypeClass.OTHER


def test_compound_join_condition_becomes_one_relationship(
    source: UnityCatalogSource,
) -> None:
    workunits = _emit(
        source,
        """
version: 1.1
source: c.s.orders
joins:
  - name: customer
    source: c.s.customers
    on: source.customer_id = customer.id AND customer.region = source.region
measures:
  - name: rows
    expr: COUNT(1)
""",
    )
    (model_info,) = _aspects(workunits, SemanticModelInfoClass).values()
    assert isinstance(model_info, SemanticModelInfoClass)
    assert [
        (r.from_, r.fromColumns, r.to, r.toColumns)
        for r in model_info.relationships or []
    ] == [("source", ["customer_id", "region"], "customer", ["id", "region"])]


def test_logical_dataset_browse_path_stops_at_semantic_model(
    source: UnityCatalogSource,
) -> None:
    workunits = _emit(source, STAR_SCHEMA)
    browse_paths = _aspects(workunits, BrowsePathsV2Class)
    (model_urn,) = _aspects(workunits, SemanticModelInfoClass)
    for alias in ("source", "customer", "nation"):
        aspect = browse_paths[_dataset(alias)]
        assert isinstance(aspect, BrowsePathsV2Class)
        assert aspect.path[-1].urn == model_urn


@pytest.mark.parametrize("platform_instance", [None, "my_instance"])
def test_semantic_model_browse_paths_start_with_the_instance_once(
    platform_instance: Optional[str],
) -> None:
    with _source(
        emit_semantic_model_entities=True, platform_instance=platform_instance
    ) as source:
        workunits = _emit(source, STAR_SCHEMA)
        (model_urn,) = _aspects(workunits, SemanticModelInfoClass)
        emitted = _aspects(workunits, BrowsePathsV2Class)
        paths = final_browse_paths(source, workunits)

    logical = [urn for urn, aspect in paths.items() if aspect.path[-1].urn == model_urn]
    assert len(logical) == 6  # three logical datasets and three metrics
    for urn in (model_urn, *logical):
        urns = [entry.urn for entry in paths[urn].path]
        if platform_instance:
            instance_urn = make_dataplatform_instance_urn(
                "databricks", platform_instance
            )
            assert urns[0] == instance_urn
            assert urns.count(instance_urn) == 1
            # Also without the processor (generate_browse_path_v2: false).
            raw = emitted[urn]
            assert isinstance(raw, BrowsePathsV2Class)
            assert raw.path[0].urn == instance_urn
        else:
            assert not any(
                u and u.startswith("urn:li:dataPlatformInstance") for u in urns
            )


def test_unqualified_join_condition_is_not_guessed(
    source: UnityCatalogSource,
) -> None:
    workunits = _emit(
        source,
        """
version: 1.1
source: c.s.orders
joins:
  - name: customer
    source: c.s.customers
    on: customer_id = id
measures:
  - name: rows
    expr: COUNT(1)
""",
    )
    (model_info,) = _aspects(workunits, SemanticModelInfoClass).values()
    assert isinstance(model_info, SemanticModelInfoClass)
    assert not model_info.relationships
    assert source.report.num_metric_view_relationships_skipped == 1
    assert "Metric view join not emitted as a relationship" in _report_titles(source)
    assert source.report.num_metric_views_expr_parse_failures == 0


def test_unparseable_join_condition_is_reported_with_exception(
    source: UnityCatalogSource,
) -> None:
    workunits = _emit(
        source,
        """
version: 1.1
source: c.s.orders
joins:
  - name: customers
    source: c.s.customers
    on: source.a = = customers.b
measures:
  - name: rows
    expr: COUNT(1)
""",
    )
    (model_info,) = _aspects(workunits, SemanticModelInfoClass).values()
    assert isinstance(model_info, SemanticModelInfoClass)
    assert not model_info.relationships
    assert source.report.num_metric_views_expr_parse_failures == 1
    (warning,) = [
        w
        for w in source.report.warnings
        if w.title == "Metric view join condition could not be parsed"
    ]
    assert any("ParseError" in context for context in warning.context)


def test_measures_become_metrics_with_lineage(source: UnityCatalogSource) -> None:
    workunits = _emit(source, STAR_SCHEMA)
    upstreams = _aspects(workunits, MetricUpstreamsClass)
    relationships = _aspects(workunits, MetricRelationshipsClass)

    def upstream_urns(name: str) -> List[str]:
        aspect = upstreams[_metric(name)]
        assert isinstance(aspect, MetricUpstreamsClass)
        return [edge.destinationUrn for edge in aspect.datasetUpstreams or []]

    def derived_from(name: str) -> List[str]:
        aspect = relationships[_metric(name)]
        assert isinstance(aspect, MetricRelationshipsClass)
        return [edge.destinationUrn for edge in aspect.derivedFrom or []]

    assert upstream_urns("revenue") == [_dataset("source")]
    # COUNT(1) reads no column but still counts `source` rows.
    assert upstream_urns("rows") == [_dataset("source")]
    assert upstream_urns("per_customer") == [_dataset("customer")]
    assert derived_from("per_customer") == [_metric("revenue")]
    assert derived_from("revenue") == []


def test_measures_read_the_logical_fields_their_columns_are_exposed_as(
    source: UnityCatalogSource,
) -> None:
    workunits = _emit(
        source,
        STAR_SCHEMA
        + """
  - name: days
    expr: COUNT(DISTINCT order_date) + MAX(source.order_date) + MAX(ORDER_DATE)
  - name: regions
    expr: COUNT(DISTINCT customer.region) + MEASURE(revenue)
  - name: customers
    expr: COUNT(DISTINCT customer_id)
  - name: nations
    expr: COUNT(DISTINCT nation.nation_key) + COUNT(DISTINCT customer.nation_key)
""",
    )
    upstreams = _aspects(workunits, MetricUpstreamsClass)

    def edges(name: str) -> Tuple[List[str], List[str]]:
        aspect = upstreams[_metric(name)]
        assert isinstance(aspect, MetricUpstreamsClass)
        return (
            [edge.destinationUrn for edge in aspect.datasetUpstreams or []],
            [edge.destinationUrn for edge in aspect.fieldUpstreams or []],
        )

    def field(alias: str, path: str) -> str:
        return f"urn:li:schemaField:({_dataset(alias)},{path})"

    # Three spellings of one dimension's column fold to one edge.
    assert edges("days") == ([_dataset("source")], [field("source", "order_date")])
    assert edges("regions") == (
        [_dataset("customer")],
        [field("customer", "region")],
    )
    # `customer.id` is not a dimension but is the join key field.
    assert edges("per_customer") == (
        [_dataset("customer")],
        [field("customer", "id")],
    )
    # Both sides of `on` and of `using` are join key fields.
    assert edges("customers") == (
        [_dataset("source")],
        [field("source", "customer_id")],
    )
    assert edges("nations") == (
        [_dataset("customer"), _dataset("nation")],
        [field("customer", "nation_key"), field("nation", "nation_key")],
    )
    # `amount` is neither a dimension nor a join key: the dataset edge stays,
    # the column is counted.
    assert edges("revenue") == ([_dataset("source")], [])
    assert edges("rows") == ([_dataset("source")], [])
    assert source.report.num_metric_view_measure_columns_without_field == 1
    assert not _report_titles(source)


def test_a_measure_reads_every_dimension_exposing_its_column(
    source: UnityCatalogSource,
) -> None:
    workunits = _emit(
        source,
        """
version: 1.1
source: c.s.orders
dimensions:
  - name: order_date
    expr: order_date
  - name: order_day
    expr: source.order_date
measures:
  - name: last_order
    expr: MAX(order_date)
""",
    )
    aspect = _aspects(workunits, MetricUpstreamsClass)[_metric("last_order")]
    assert isinstance(aspect, MetricUpstreamsClass)
    assert [edge.destinationUrn for edge in aspect.fieldUpstreams or []] == [
        f"urn:li:schemaField:({_dataset('source')},order_date)",
        f"urn:li:schemaField:({_dataset('source')},order_day)",
    ]


def test_a_qualified_star_reads_its_table_not_a_column(
    source: UnityCatalogSource,
) -> None:
    workunits = _emit(
        source,
        STAR_SCHEMA
        + """
  - name: customers
    expr: COUNT(customer.*)
""",
    )
    aspect = _aspects(workunits, MetricUpstreamsClass)[_metric("customers")]
    assert isinstance(aspect, MetricUpstreamsClass)
    assert [edge.destinationUrn for edge in aspect.datasetUpstreams or []] == [
        _dataset("customer")
    ]
    assert aspect.fieldUpstreams == []
    # Only `revenue`'s `amount` is counted; `*` is not a column.
    assert source.report.num_metric_view_measure_columns_without_field == 1


def test_measures_get_no_column_lineage_when_column_lineage_is_off() -> None:
    measures = """
  - name: days
    expr: COUNT(DISTINCT order_date)
"""
    with _source(
        emit_semantic_model_entities=True, include_column_lineage=False
    ) as off:
        upstreams = _aspects(_emit(off, STAR_SCHEMA + measures), MetricUpstreamsClass)

        # Dataset edges stay; column edges are left out, as on the logical
        # datasets, and nothing is counted as unresolved.
        for name in ("days", "revenue", "per_customer"):
            aspect = upstreams[_metric(name)]
            assert isinstance(aspect, MetricUpstreamsClass)
            assert aspect.datasetUpstreams
            assert aspect.fieldUpstreams is None
        assert off.report.num_metric_view_measure_columns_without_field == 0


def test_measure_fields_match_on_the_dimension_expression_not_its_name(
    source: UnityCatalogSource,
) -> None:
    workunits = _emit(
        source,
        """
version: 1.1
source: c.s.orders
dimensions:
  - name: status
    expr: CASE WHEN is_active THEN 'active' ELSE 'inactive' END
  - name: shipped_on
    expr: source.`ship_date`
measures:
  - name: open_orders
    expr: COUNT_IF(status = 'x')
  - name: last_shipped
    expr: MAX(ship_date)
""",
    )
    upstreams = _aspects(workunits, MetricUpstreamsClass)

    def field_edges(name: str) -> List[str]:
        aspect = upstreams[_metric(name)]
        assert isinstance(aspect, MetricUpstreamsClass)
        return [edge.destinationUrn for edge in aspect.fieldUpstreams or []]

    # The `status` dimension exposes `is_active`, not the raw `status` column.
    assert field_edges("open_orders") == []
    # A quoted, qualified column is still just that column.
    assert field_edges("last_shipped") == [
        f"urn:li:schemaField:({_dataset('source')},shipped_on)"
    ]
    assert source.report.num_metric_view_measure_columns_without_field == 1


def test_view_filter_is_recorded_without_rewriting_the_expression(
    source: UnityCatalogSource,
) -> None:
    workunits = _emit(source, STAR_SCHEMA)
    info = _aspects(workunits, MetricInfoClass)[_metric("revenue")]
    assert isinstance(info, MetricInfoClass)
    assert info.expression is not None
    (dialect,) = info.expression.dialects
    assert dialect.dialect == "DATABRICKS"
    assert dialect.expression == "SUM(amount) /* filter: status = 'F' */"


@pytest.mark.parametrize(
    "config, enabled",
    [
        ({"emit_semantic_model_entities": True}, True),
        ({"emit_semantic_model_entities": False}, False),
        # No graph to follow, so the default stays on datasets.
        ({}, False),
        (
            {"emit_semantic_model_entities": True, "include_metric_views": False},
            False,
        ),
    ],
)
def test_emission_switch(config: Dict[str, object], enabled: bool) -> None:
    with _source(**config) as instance:
        assert (instance._metric_view_semantic_model_mapper is not None) is enabled


def _genie_space(identifier: str, *, metric_view: bool) -> GenieSpace:
    return GenieSpace(
        space_id="space-1",
        title="Sales",
        description=None,
        serialized_space=json.dumps(
            {
                "version": 2,
                "data_sources": {
                    "metric_views" if metric_view else "tables": [
                        {"identifier": identifier}
                    ]
                },
            }
        ),
    )


@pytest.mark.parametrize(
    "metric_view, logical",
    [
        (True, [_dataset("source"), _dataset("customer")]),
        # A metric view that was not mapped and has no logical dataset left.
        (True, []),
        (False, [_dataset("source"), _dataset("customer")]),
    ],
)
def test_genie_points_metric_views_at_logical_datasets(
    source: UnityCatalogSource, metric_view: bool, logical: List[str]
) -> None:
    def metric_view_urns(ref: TableReference) -> Optional[List[str]]:
        return logical if ref.qualified_table_name == VIEW else None

    client = Mock(spec=GenieSpaceClient)
    space = _genie_space(VIEW, metric_view=metric_view)
    client.list_spaces.return_value = [space]
    client.get_space.return_value = space
    workunits = list(
        GenieSpaceExtractor(
            config=source.config,
            client=client,
            report=source.report,
            table_urn_builder=source.gen_dataset_urn,
            preserve_urn=lambda urn: None,
            preserve_all_urns=lambda: None,
            metric_view_urns_builder=metric_view_urns,
        ).get_workunits()
    )
    lineages = list(_aspects(workunits, UpstreamLineageClass).values())
    upstreams = sorted(
        u.dataset
        for lineage in lineages
        if isinstance(lineage, UpstreamLineageClass)
        for u in lineage.upstreams
    )
    if metric_view:
        assert upstreams == sorted(logical)
    else:
        # A plain table with the same name keeps its own dataset URN.
        assert upstreams == [
            f"urn:li:dataset:(urn:li:dataPlatform:databricks,{VIEW},PROD)"
        ]


def test_notebook_reading_a_metric_view_points_at_logical_datasets() -> None:
    assert _notebook_upstreams(None) == sorted(
        [_dataset("source"), _dataset("customer"), _dataset("nation")]
    )


def _report_titles(source: UnityCatalogSource) -> List[str]:
    return [str(w.title) for w in source.report.warnings]


@pytest.mark.parametrize("metric_view_first", [True, False])
def test_table_reading_a_metric_view_points_at_logical_datasets(
    metric_view_first: bool,
) -> None:
    from databricks.sdk.service.catalog import TableType

    with _source(
        emit_semantic_model_entities=True, include_column_lineage=True
    ) as instance:
        view, schema = _metric_view(STAR_SCHEMA, columns=("order_date", "region"))
        downstream, _ = _table("summary", TableType.MANAGED, columns=("a", "b"))
        downstream.upstreams = {
            _ref("revenue"): {"a": ["region"], "b": ["revenue"]},
            _ref("other"): {},
        }
        tables = [view, downstream] if metric_view_first else [downstream, view]
        instance.unity_catalog_api_proxy = Mock(tables=Mock(return_value=tables))
        workunits = list(instance.process_tables(schema))
        workunits += list(instance._gen_deferred_lineage())

        lineage = _aspects(workunits, UpstreamLineageClass)[_physical("c.s.summary")]
        assert isinstance(lineage, UpstreamLineageClass)
        assert sorted(u.dataset for u in lineage.upstreams) == sorted(
            [
                _dataset("source"),
                _dataset("customer"),
                _dataset("nation"),
                _physical("c.s.other"),
            ]
        )
        # The dimension's lineage moves to its field; the measure's is dropped.
        assert [fgl.upstreams for fgl in lineage.fineGrainedLineages or []] == [
            [f"urn:li:schemaField:({_dataset('customer')},region)"]
        ]
        assert instance.report.num_metric_view_lineage_redirected == 1


@pytest.mark.parametrize(
    "raw_source, view_definition",
    [
        (
            "SELECT * FROM c.s.orders WHERE amount > 0",
            "SELECT * FROM c.s.orders WHERE amount > 0",
        ),
        ("(SELECT * FROM c.s.orders)", "(SELECT * FROM c.s.orders)"),
        # A one-part name is not SQL a viewer could run, so it is not kept.
        ("orders", None),
    ],
)
def test_only_a_subquery_source_becomes_a_view_definition(
    source: UnityCatalogSource, raw_source: str, view_definition: Optional[str]
) -> None:
    workunits = _emit(
        source,
        f"""
version: 1.1
source: "{raw_source}"
measures:
  - name: rows
    expr: COUNT(1)
""",
    )
    view_properties = _aspects(workunits, ViewPropertiesClass).get(_dataset("source"))
    if view_definition is None:
        assert view_properties is None
    else:
        assert isinstance(view_properties, ViewPropertiesClass)
        assert view_properties.viewLogic == view_definition


def test_subquery_source_takes_upstreams_from_table_lineage(
    source: UnityCatalogSource,
) -> None:
    yaml_body = """
version: 1.1
source: SELECT * FROM c.s.orders WHERE amount > 0
joins:
  - name: customer
    source: c.s.customers
    on: source.customer_id = customer.id
dimensions:
  - name: region
    expr: customer.region
measures:
  - name: revenue
    expr: SUM(amount)
"""
    table, schema = _metric_view(yaml_body)

    def table_lineage(t: Table, **_: object) -> None:
        t.upstreams = {_ref("orders"): {}, _ref("customers"): {}}

    source.unity_catalog_api_proxy = Mock(
        tables=Mock(return_value=[table]), table_lineage=table_lineage
    )
    lineages = _aspects(list(source.process_tables(schema)), UpstreamLineageClass)

    source_lineage = lineages[_dataset("source")]
    assert isinstance(source_lineage, UpstreamLineageClass)
    assert [u.dataset for u in source_lineage.upstreams] == [_physical("c.s.orders")]
    customer_lineage = lineages[_dataset("customer")]
    assert isinstance(customer_lineage, UpstreamLineageClass)
    assert [u.dataset for u in customer_lineage.upstreams] == [
        _physical("c.s.customers")
    ]


def test_ambiguous_table_lineage_is_reported_not_guessed(
    source: UnityCatalogSource,
) -> None:
    yaml_body = """
version: 1.1
source: SELECT * FROM c.s.orders
joins:
  - name: customer
    source: SELECT * FROM c.s.customers
    on: source.customer_id = customer.id
"""
    table, schema = _metric_view(yaml_body)

    def table_lineage(t: Table, **_: object) -> None:
        t.upstreams = {_ref("orders"): {}, _ref("customers"): {}}

    source.unity_catalog_api_proxy = Mock(
        tables=Mock(return_value=[table]), table_lineage=table_lineage
    )
    workunits = list(source.process_tables(schema))

    assert not _aspects(workunits, UpstreamLineageClass)
    assert source.report.num_metric_view_datasets_without_upstreams == 2
    assert "Metric view table has no upstream lineage" in _report_titles(source)


def test_only_skipped_joins_count_as_joins_skipped(
    source: UnityCatalogSource,
) -> None:
    workunits = _emit(
        source,
        """
version: 1.1
source: [c.s.orders]
joins:
  - name: customer
    source: c.s.customers
    on: source.customer_id = customer.id
""",
    )

    assert _aspects(workunits, SemanticModelInfoClass)
    assert "Metric view YAML entries skipped" in _report_titles(source)
    assert source.report.num_metric_view_joins_skipped == 0


def test_malformed_joins_are_reported(source: UnityCatalogSource) -> None:
    yaml_body = """
version: 1.1
source: c.s.orders
joins:
  - just a string
  - source: c.s.customers
  - name: customer
    source: c.s.customers
  - name: customer
    source: c.s.other
"""
    workunits = _emit(source, yaml_body)

    assert _aspects(workunits, SemanticModelInfoClass)
    assert source.report.num_metric_view_joins_skipped == 3
    assert "Metric view YAML entries skipped" in _report_titles(source)


def test_fields_key_and_skipped_entries_are_reported(
    source: UnityCatalogSource,
) -> None:
    yaml_body = """
version: 1.1
source: c.s.orders
fields:
  - name: region
    expr: region
dimensions:
  - name: order_date
    expr: order_date
  - name: Region
    expr: other_region
measures:
  - expr: COUNT(1)
  - name: orders
    expr: COUNT(1)
  - name: Orders
    expr: SUM(amount)
"""
    workunits = _emit(source, yaml_body)

    schema = _aspects(workunits, SchemaMetadataClass)[_dataset("source")]
    assert isinstance(schema, SchemaMetadataClass)
    assert sorted(f.fieldPath for f in schema.fields) == ["order_date", "region"]
    (metric_info,) = _aspects(workunits, MetricInfoClass).values()
    assert isinstance(metric_info, MetricInfoClass)
    assert metric_info.expression is not None
    (dialect,) = metric_info.expression.dialects
    assert dialect.expression == "COUNT(1)"
    assert source.report.num_metric_view_entries_without_name == 1
    assert source.report.num_metric_view_duplicate_field_names == 1
    assert source.report.num_metric_view_duplicate_measure_names == 1
    assert _report_titles(source).count("Metric view entries skipped") == 1


def test_metric_view_properties_land_on_logical_datasets(
    source: UnityCatalogSource,
) -> None:
    yaml_body = """
version: 1.1
source: c.s.orders
joins:
  - name: customers
    source: c.s.customers
    on: source.customer_id = customers.id
    cardinality: many_to_one
materialization:
  schedule: every 6 hours
  mode: relaxed
dimensions:
  - name: region
    expr: customers.region
    format:
      type: number
      decimal_places:
        type: exact
        places: 2
  - name: order_date
    expr: order_date
    display_name: Order date
measures:
  - name: rolling_orders
    expr: COUNT(1)
    window:
      - order: order_date
        range: trailing 7 day
        semiadditive: last
"""
    table, schema = _metric_view(yaml_body, columns=("order_date", "region"))
    # Unity Catalog's own table properties stay off the logical datasets.
    table.properties = {"metric_view.from.name": "c.s.orders"}
    proxy = Mock()
    proxy.tables.return_value = [table]
    source.unity_catalog_api_proxy = proxy
    workunits = list(source.process_tables(schema))

    props = _aspects(workunits, DatasetPropertiesClass)
    root = props[_dataset("source")]
    customers = props[_dataset("customers")]
    assert isinstance(root, DatasetPropertiesClass)
    assert isinstance(customers, DatasetPropertiesClass)
    view_name = VIEW.rsplit(".", 1)[-1]
    assert root.name == f"{view_name}.source"
    assert customers.name == f"{view_name}.customers"
    root_props = root.customProperties
    assert root_props["metric_view.spec_version"] == "1.1"
    assert root_props["metric_view.materialization.mode"] == "relaxed"
    assert root_props["metric_view.field.rolling_orders.window.range"] == (
        "trailing 7 day"
    )
    assert root_props["metric_view.join.customers.cardinality"] == "many_to_one"
    assert root_props["metric_view.field.order_date.display_name"] == "Order date"
    assert "metric_view.field.region.format.type" not in root_props
    assert "metric_view.from.name" not in root_props
    assert customers.customProperties == {
        "metric_view.field.region.format.type": "number",
        "metric_view.field.region.format.decimal_places.type": "exact",
        "metric_view.field.region.format.decimal_places.places": "2",
    }


def test_dimension_properties_stay_on_the_dataset_holding_it(
    source: UnityCatalogSource,
) -> None:
    # `customer_id` is a dimension on `source` and also the joined table's key,
    # which is added to `customer` as a join-key field of the same name.
    workunits = _emit(
        source,
        """
version: 1.1
source: c.s.orders
joins:
  - name: customer
    source: c.s.customers
    on: source.customer_id = customer.customer_id
dimensions:
  - name: customer_id
    expr: customer_id
    display_name: Customer
measures:
  - name: rows
    expr: COUNT(1)
""",
    )

    props = _aspects(workunits, DatasetPropertiesClass)
    root = props[_dataset("source")]
    assert isinstance(root, DatasetPropertiesClass)
    assert root.customProperties["metric_view.field.customer_id.display_name"] == (
        "Customer"
    )
    customer = props.get(_dataset("customer"))
    assert customer is None or not any(
        key.startswith("metric_view.field.customer_id.")
        for key in customer.customProperties  # type: ignore[attr-defined]
    )
    mapper = source._metric_view_semantic_model_mapper
    assert mapper is not None
    redirected = mapper.redirect_lineage(
        UpstreamLineageClass(
            upstreams=[
                UpstreamClass(
                    dataset=_physical(VIEW), type=DatasetLineageTypeClass.VIEW
                )
            ],
            fineGrainedLineages=[
                FineGrainedLineageClass(
                    upstreamType=FineGrainedLineageUpstreamTypeClass.FIELD_SET,
                    upstreams=[make_schema_field_urn(_physical(VIEW), "customer_id")],
                    downstreamType=FineGrainedLineageDownstreamTypeClass.FIELD,
                    downstreams=[make_schema_field_urn(_physical("c.s.t"), "c")],
                )
            ],
        )
    )
    assert [fgl.upstreams for fgl in redirected.fineGrainedLineages or []] == [
        [make_schema_field_urn(_dataset("source"), "customer_id")]
    ]


def test_join_without_cardinality_has_no_cardinality_property(
    source: UnityCatalogSource,
) -> None:
    workunits = _emit(source, STAR_SCHEMA)
    root = _aspects(workunits, DatasetPropertiesClass)[_dataset("source")]
    assert isinstance(root, DatasetPropertiesClass)
    assert not any(key.startswith("metric_view.join.") for key in root.customProperties)


def _entity_urns(workunits: List[MetadataWorkUnit]) -> List[str]:
    return [
        str(wu.metadata.entityUrn)
        for wu in workunits
        if isinstance(wu.metadata, MetadataChangeProposalWrapper)
    ]


class _MappingFailure(Exception):
    pass


UNREADABLE_YAML = 'version: 1.1\nsource: "unterminated\n'


def _fail_serializing(view: str) -> ContextManager[object]:
    """Make the SDK reject `view`'s semantic model when it is serialized."""
    original = SemanticModel.as_workunits

    def as_workunits(self: SemanticModel, *args: object, **kwargs: object) -> object:
        if str(self.urn).endswith(f",{view})"):
            raise _MappingFailure("semantic model rejected")
        return original(self, *args, **kwargs)  # type: ignore[arg-type]

    return patch.object(SemanticModel, "as_workunits", as_workunits)


def _failing(kind: str, table: Table) -> ContextManager[object]:
    """Make `table` fail: its YAML cannot be read, or its model cannot be built."""
    if kind == "yaml":
        table.view_definition = UNREADABLE_YAML
        return contextlib.nullcontext()
    return _fail_serializing(table.ref.table)


FAILURE_KINDS = ["yaml", "mapping"]


def _mapped_view_urns(view_table: Table, schema: Schema) -> List[str]:
    """Every entity URN a successful run emits for the view, so checkpoints it."""
    with _source(emit_semantic_model_entities=True) as instance:
        instance.unity_catalog_api_proxy = Mock(tables=Mock(return_value=[view_table]))
        return sorted(set(_entity_urns(list(instance.process_tables(schema)))))


@pytest.mark.parametrize("kind", FAILURE_KINDS)
def test_failed_view_is_skipped_and_carried_forward(
    source: UnityCatalogSource, kind: str
) -> None:
    from databricks.sdk.service.catalog import TableType

    failing, schema = _metric_view(STAR_SCHEMA, columns=("order_date", "region"))
    healthy, _ = _table(
        "revenue_extra", TableType.METRIC_VIEW, STAR_SCHEMA, ("order_date",)
    )
    failing_urns = _mapped_view_urns(failing, schema)
    assert failing_urns
    source.unity_catalog_api_proxy = Mock(tables=Mock(return_value=[failing, healthy]))

    unrelated_urns = [
        # The view's own dataset belongs to the `Metric View` path, and a view
        # whose name only starts with this one's is a different view.
        _physical(VIEW),
        _physical("c.s.revenue_old.source"),
        "urn:li:metric:(urn:li:dataPlatform:databricks,c.s.revenue_old,revenue)",
    ]
    current = Mock(state=GenericCheckpointState())
    last = Mock(state=GenericCheckpointState(urns=failing_urns + unrelated_urns))

    with (
        _failing(kind, failing),
        patch.object(
            source.state_provider, "get_current_checkpoint", return_value=current
        ),
        patch.object(source.state_provider, "get_last_checkpoint", return_value=last),
    ):
        workunits = list(source.process_tables(schema))

    urns = _entity_urns(workunits)
    # Nothing for the failed view: no semantic model, and no `Metric View` dataset.
    assert not [urn for urn in urns if "c.s.revenue," in urn or "c.s.revenue." in urn]
    assert (
        "urn:li:semanticModel:(urn:li:dataPlatform:databricks,c.s,revenue_extra)"
        in urns
    )
    assert source.report.num_metric_views_semantic_model_failed == 1
    failures = [
        w
        for w in source.report.warnings
        if w.title == "Metric view could not be mapped to a semantic model"
    ]
    if kind == "mapping":
        assert len(failures) == 1
        assert any(
            _MappingFailure.__name__ in context for context in failures[0].context
        )
    else:
        # The parse warning already says the view was skipped.
        assert not failures
        assert source.report.num_metric_views_yaml_parse_failures == 1
    assert sorted(current.state.urns) == failing_urns


@pytest.mark.parametrize("kind", FAILURE_KINDS)
def test_failed_view_is_not_counted_as_processed(
    source: UnityCatalogSource, kind: str
) -> None:
    from databricks.sdk.service.catalog import TableType

    failing, schema = _metric_view(STAR_SCHEMA, columns=("order_date", "region"))
    healthy, _ = _table(
        "revenue_extra", TableType.METRIC_VIEW, STAR_SCHEMA, ("order_date",)
    )
    source.unity_catalog_api_proxy = Mock(tables=Mock(return_value=[failing, healthy]))

    with _failing(kind, failing):
        list(source.process_tables(schema))

    for entity_report in (source.report.tables, source.report.metric_views):
        # Neither processed nor filtered: the failure warning and counter cover it.
        assert failing.id not in entity_report.processed_entities
        assert failing.id not in entity_report.dropped_entities
        assert healthy.id in entity_report.processed_entities


def _notebook_upstreams(
    failure: Optional[str], *, first_stateful_run: bool = False
) -> List[str]:
    with _source(emit_semantic_model_entities=True, include_notebooks=True) as instance:
        notebook = Notebook(
            id=7, path="/a/nb", language=None, created_at=None, modified_at=None
        )
        instance.notebooks[str(notebook.id)] = notebook
        table, schema = _metric_view(STAR_SCHEMA, columns=("order_date", "region"))
        table.downstream_notebooks = {
            notebook.id: NotebookReference(id=notebook.id, last_updated=None)
        }
        instance.unity_catalog_api_proxy = Mock(tables=Mock(return_value=[table]))
        current = Mock(state=GenericCheckpointState()) if first_stateful_run else None
        with (
            _failing(failure, table) if failure else contextlib.nullcontext(),
            patch.object(
                instance.state_provider, "get_current_checkpoint", return_value=current
            ),
            patch.object(
                instance.state_provider, "get_last_checkpoint", return_value=None
            ),
        ):
            list(instance.process_tables(schema))
        wu = instance._gen_notebook_lineage(instance.notebooks[str(notebook.id)])
        assert wu is not None
        assert isinstance(wu.metadata, MetadataChangeProposalWrapper)
        lineage = wu.metadata.aspect
        assert isinstance(lineage, UpstreamLineageClass)
        return sorted(u.dataset for u in lineage.upstreams)


def test_failed_view_keeps_notebook_upstreams_on_logical_datasets() -> None:
    succeeded = _notebook_upstreams(None)
    # Without stale removal the previous run's datasets are kept, and the YAML
    # still says which they are.
    assert _notebook_upstreams("mapping") == succeeded


@pytest.mark.parametrize(
    "failure, first_stateful_run",
    [("mapping", True), ("yaml", True), ("yaml", False)],
)
def test_failed_view_with_no_known_datasets_drops_lineage_to_it(
    failure: str, first_stateful_run: bool
) -> None:
    # Nothing was carried forward (first stateful run) or nothing is known about
    # the view (unreadable YAML), so there is no logical dataset to point at,
    # and the view's own dataset URN is never emitted in this mode.
    assert _notebook_upstreams(failure, first_stateful_run=first_stateful_run) == []


@pytest.mark.parametrize("kind", FAILURE_KINDS)
def test_failed_view_keeps_notebook_lineage_from_table_lineage(kind: str) -> None:
    # Notebooks that read a metric view are found through its table lineage,
    # so a skipped view still needs it to point them at what was kept.
    table, schema = _metric_view(STAR_SCHEMA, columns=("order_date", "region"))
    kept = [
        urn
        for urn in _mapped_view_urns(table, schema)
        if urn.startswith("urn:li:dataset:")
    ]
    assert kept
    with _source(emit_semantic_model_entities=True, include_notebooks=True) as instance:
        notebook = Notebook(
            id=7, path="/a/nb", language=None, created_at=None, modified_at=None
        )
        instance.notebooks[str(notebook.id)] = notebook

        def table_lineage(t: Table, **_: object) -> None:
            t.downstream_notebooks = {
                notebook.id: NotebookReference(id=notebook.id, last_updated=None)
            }

        instance.unity_catalog_api_proxy = Mock(
            tables=Mock(return_value=[table]), table_lineage=table_lineage
        )
        current = Mock(state=GenericCheckpointState())
        last = Mock(state=GenericCheckpointState(urns=kept))
        with (
            _failing(kind, table),
            patch.object(
                instance.state_provider, "get_current_checkpoint", return_value=current
            ),
            patch.object(
                instance.state_provider, "get_last_checkpoint", return_value=last
            ),
        ):
            list(instance.process_tables(schema))
        wu = instance._gen_notebook_lineage(instance.notebooks[str(notebook.id)])
        assert wu is not None
        assert isinstance(wu.metadata, MetadataChangeProposalWrapper)
        lineage = wu.metadata.aspect
        assert isinstance(lineage, UpstreamLineageClass)
        assert sorted(u.dataset for u in lineage.upstreams) == sorted(kept)


def test_failed_view_reports_nothing_about_its_entries(
    source: UnityCatalogSource,
) -> None:
    # A join entry that is not a mapping, and a dimension reading two tables:
    # both are reported only for a view whose model is built.
    table, schema = _metric_view(
        STAR_SCHEMA.replace("joins:\n", "joins:\n  - just a string\n", 1),
        columns=("order_date", "region"),
    )
    source.unity_catalog_api_proxy = Mock(tables=Mock(return_value=[table]))

    with _fail_serializing("revenue"):
        list(source.process_tables(schema))

    assert source.report.num_metric_views_semantic_model_failed == 1
    assert source.report.num_metric_view_joins_skipped == 0
    assert source.report.num_metric_view_dimensions_on_source_multi_alias == 0
    assert source.report.num_metric_view_measure_columns_without_field == 0
    assert "Metric view YAML entries skipped" not in _report_titles(source)


def test_unreadable_yaml_is_skipped_not_emitted_as_a_dataset(
    source: UnityCatalogSource,
) -> None:
    workunits = _emit(source, UNREADABLE_YAML)

    assert not workunits
    assert source.report.num_metric_views_yaml_parse_failures == 1
    assert source.report.num_metric_views_semantic_model_failed == 1
    # The parse warning already says the view was skipped; no second warning.
    assert len(source.report.warnings) == 1


@pytest.mark.parametrize("kind", FAILURE_KINDS)
def test_failed_view_without_stale_removal_does_not_read_checkpoints(
    source: UnityCatalogSource, kind: str
) -> None:
    table, schema = _metric_view(STAR_SCHEMA, columns=("order_date", "region"))
    source.unity_catalog_api_proxy = Mock(tables=Mock(return_value=[table]))

    with (
        _failing(kind, table),
        patch.object(
            source.state_provider, "get_current_checkpoint", return_value=None
        ),
        patch.object(source.state_provider, "get_last_checkpoint") as last,
    ):
        assert not list(source.process_tables(schema))

    last.assert_not_called()
    assert source.report.num_metric_views_semantic_model_failed == 1


@pytest.mark.parametrize("kind", FAILURE_KINDS)
def test_failed_view_on_a_first_run_carries_nothing_forward(
    source: UnityCatalogSource, kind: str
) -> None:
    table, schema = _metric_view(STAR_SCHEMA, columns=("order_date", "region"))
    source.unity_catalog_api_proxy = Mock(tables=Mock(return_value=[table]))
    current = Mock(state=GenericCheckpointState())

    with (
        _failing(kind, table),
        patch.object(
            source.state_provider, "get_current_checkpoint", return_value=current
        ),
        patch.object(source.state_provider, "get_last_checkpoint", return_value=None),
    ):
        assert not list(source.process_tables(schema))

    assert current.state.urns == []
    assert source.report.num_metric_views_semantic_model_failed == 1


def test_view_urn_matcher_respects_platform_instance_and_env() -> None:
    table, schema = _metric_view(STAR_SCHEMA, columns=("order_date", "region"))
    with _source(
        emit_semantic_model_entities=True, platform_instance="inst", env="DEV"
    ) as instance:
        instance.unity_catalog_api_proxy = Mock(tables=Mock(return_value=[table]))
        emitted = set(_entity_urns(list(instance.process_tables(schema))))
        for prefix in ("urn:li:dataset:", "urn:li:metric:", "urn:li:schemaField:"):
            assert any(urn.startswith(prefix) for urn in emitted)
        mapper = instance._metric_view_semantic_model_mapper
        assert mapper is not None
        matches = mapper.view_urn_matcher(table.ref)
        assert all(matches(urn) for urn in emitted)
        assert not matches(
            "urn:li:dataset:(urn:li:dataPlatform:databricks,inst.c.s.revenue.source,PROD)"
        )
        assert not matches(
            "urn:li:dataset:(urn:li:dataPlatform:databricks,c.s.revenue.source,DEV)"
        )
        assert not matches(
            "urn:li:dataset:(urn:li:dataPlatform:databricks,inst.c.s.revenue,DEV)"
        )
        assert not matches(
            "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:databricks,"
            "inst.c.s.revenue,DEV),region)"
        )


def test_unknown_qualifier_is_reported_on_semantic_model_path(
    source: UnityCatalogSource,
) -> None:
    _emit(
        source,
        """
version: 1.1
source: c.s.orders
dimensions:
  - name: region
    expr: typo.region
  - name: country
    expr: typo.country
measures:
  - name: rows
    expr: COUNT(1)
""",
    )

    assert source.report.num_metric_view_unresolved_qualifiers == 1
    assert (
        _report_titles(source).count(
            "Metric view expression references an unknown table"
        )
        == 1
    )


def test_unparseable_measure_expression_is_reported(
    source: UnityCatalogSource,
) -> None:
    workunits = _emit(
        source,
        """
version: 1.1
source: c.s.orders
measures:
  - name: broken
    expr: SUM(
""",
    )

    upstreams = _aspects(workunits, MetricUpstreamsClass)[_metric("broken")]
    assert isinstance(upstreams, MetricUpstreamsClass)
    assert [e.destinationUrn for e in upstreams.datasetUpstreams or []] == [
        _dataset("source")
    ]
    assert source.report.num_metric_views_expr_parse_failures == 1
    (warning,) = [
        w
        for w in source.report.warnings
        if w.title == "Metric view expression could not be parsed"
    ]
    assert any("ParseError" in context for context in warning.context)


def test_subquery_source_columns_are_not_unknown_tables(
    source: UnityCatalogSource,
) -> None:
    _emit(
        source,
        """
version: 1.1
source: SELECT * FROM c.s.orders
dimensions:
  - name: order_date
    expr: order_date
  - name: city
    expr: source.address.city
measures:
  - name: rows
    expr: COUNT(order_id)
""",
    )

    assert source.report.num_metric_view_unresolved_qualifiers == 0
    assert "Metric view expression references an unknown table" not in (
        _report_titles(source)
    )


def test_struct_field_of_a_table_column_reads_that_column(
    source: UnityCatalogSource,
) -> None:
    workunits = _emit(
        source,
        """
version: 1.1
source: c.s.orders
joins:
  - name: customer
    source: c.s.customers
    on: source.customer_id = customer.id
dimensions:
  - name: city
    expr: customer.address.city
measures:
  - name: rows
    expr: COUNT(1)
""",
    )

    lineage = _aspects(workunits, UpstreamLineageClass)[_dataset("customer")]
    assert isinstance(lineage, UpstreamLineageClass)
    assert [
        (fgl.upstreams, fgl.downstreams)
        for fgl in lineage.fineGrainedLineages or []
        if fgl.downstreams == [make_schema_field_urn(_dataset("customer"), "city")]
    ] == [
        (
            [make_schema_field_urn(_physical("c.s.customers"), "address")],
            [make_schema_field_urn(_dataset("customer"), "city")],
        )
    ]
    assert source.report.num_metric_view_unresolved_qualifiers == 0


def test_measure_that_does_not_parse_reads_source(
    source: UnityCatalogSource,
) -> None:
    workunits = _emit(
        source,
        """
version: 1.1
source: c.s.orders
measures:
  - name: total
    expr: SUM(amount)
  - name: broken
    expr: MEASURE(total) / (
""",
    )

    upstreams = _aspects(workunits, MetricUpstreamsClass)[_metric("broken")]
    assert isinstance(upstreams, MetricUpstreamsClass)
    assert [e.destinationUrn for e in upstreams.datasetUpstreams or []] == [
        _dataset("source")
    ]
    assert source.report.num_metric_views_expr_parse_failures == 1


def test_unreadable_column_metadata_is_counted(source: UnityCatalogSource) -> None:
    table, schema = _metric_view(
        """
version: 1.1
source: c.s.orders
dimensions:
  - name: region
    expr: region
measures:
  - name: rows
    expr: COUNT(1)
""",
        columns=("region", "rows"),
    )
    table.columns[0].type_json = "not json"
    table.columns[1].type_json = json.dumps(
        {"name": "rows", "metadata": {"semantic_metadata": "{not json"}}
    )
    source.unity_catalog_api_proxy = Mock(tables=Mock(return_value=[table]))

    list(source.process_tables(schema))

    assert source.report.num_metric_view_columns_metadata_invalid == 2
    assert "Metric view column metadata could not be read" in _report_titles(source)


def test_view_urn_matcher_covers_dotted_join_names(source: UnityCatalogSource) -> None:
    mapper = source._metric_view_semantic_model_mapper
    assert mapper is not None
    matches = mapper.view_urn_matcher(_ref("revenue"))

    dotted = _dataset("orders.v2")
    assert matches(dotted)
    assert matches(make_schema_field_urn(dotted, "id"))
    assert not matches(_physical("c.s.revenue_old.source"))
    assert not matches(_physical(VIEW))


def test_unqualified_columns_read_source(source: UnityCatalogSource) -> None:
    workunits = _emit(
        source,
        """
version: 1.1
source: c.s.orders
joins:
  - name: customer
    source: c.s.customers
    on: source.customer_id = customer.id
dimensions:
  - name: order_date
    expr: order_date
measures:
  - name: per_customer
    expr: SUM(amount) / COUNT(DISTINCT customer.id)
""",
    )

    upstreams = _aspects(workunits, MetricUpstreamsClass)[_metric("per_customer")]
    assert isinstance(upstreams, MetricUpstreamsClass)
    assert sorted(e.destinationUrn for e in upstreams.datasetUpstreams or []) == [
        _dataset("customer"),
        _dataset("source"),
    ]
    lineage = _aspects(workunits, UpstreamLineageClass)[_dataset("source")]
    assert isinstance(lineage, UpstreamLineageClass)
    assert [
        fgl.upstreams
        for fgl in lineage.fineGrainedLineages or []
        if fgl.downstreams == [make_schema_field_urn(_dataset("source"), "order_date")]
    ] == [[make_schema_field_urn(_physical("c.s.orders"), "order_date")]]
    assert source.report.num_metric_view_unresolved_qualifiers == 0


def test_semantic_model_setting_without_metric_views_warns() -> None:
    with _source(
        emit_semantic_model_entities=True, include_metric_views=False
    ) as instance:
        assert instance._metric_view_semantic_model_mapper is None
        assert instance.report.semantic_model_emission_effective is False
        assert "emit_semantic_model_entities has no effect" in _report_titles(instance)
