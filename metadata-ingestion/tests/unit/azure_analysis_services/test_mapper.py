from typing import Dict, Generator, List, Optional, cast

import pytest

from datahub.emitter import mce_builder as builder
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.azure_analysis_services import constants
from datahub.ingestion.source.azure_analysis_services.config import (
    AzureAnalysisServicesConfig,
)
from datahub.ingestion.source.azure_analysis_services.lineage import (
    AasLineageExtractor,
    UpstreamLineageResult,
)
from datahub.ingestion.source.azure_analysis_services.mapper import (
    AasMapper,
    dax_column_reference,
)
from datahub.ingestion.source.azure_analysis_services.models import (
    AasCalcDependency,
    AasColumn,
    AasDataSource,
    AasMeasure,
    AasPartition,
    AasRelationship,
    AasTable,
    AasTabularModel,
)
from datahub.ingestion.source.azure_analysis_services.report import (
    AzureAnalysisServicesReport,
)
from datahub.ingestion.source.common.subtypes import DatasetSubTypes
from datahub.metadata.schema_classes import (
    ContainerPropertiesClass,
    DatasetLineageTypeClass,
    DateTypeClass,
    ERModelRelationshipCardinalityClass,
    GlobalTagsClass,
    MetadataChangeProposalClass,
    MetricInfoClass,
    MetricUpstreamsClass,
    NullTypeClass,
    NumberTypeClass,
    SchemaMetadataClass,
    SemanticFieldAnnotationClass,
    SemanticFieldTypeClass,
    SemanticModelInfoClass,
    SemanticModelKeyClass,
    SemanticModelPropertiesClass,
    SubTypesClass,
    UpstreamClass,
    UpstreamLineageClass,
    ViewPropertiesClass,
)
from datahub.metadata.urns import MetricUrn, SemanticModelUrn

_SERVER = "asazure://westeurope.asazure.windows.net/myserver"
_POWERBI_SERVER = "powerbi://api.powerbi.com/v1.0/myorg/salesws"
_DATABRICKS_SOURCE = AasDataSource(
    id=1,
    name="dbx",
    platform="databricks",
    server="adb-1.example",
    database="prod",
    schema_name="sales",
)


def _mapper(**config_overrides: object) -> AasMapper:
    payload: Dict[str, object] = {
        "server": _SERVER,
        "tenant_id": "t",
        "client_id": "c",
        "client_secret": "s",
    }
    payload.update(config_overrides)
    config = AzureAnalysisServicesConfig.model_validate(payload)
    report = AzureAnalysisServicesReport()
    ctx = PipelineContext(run_id="t")
    lineage = AasLineageExtractor(config, report, ctx)
    return AasMapper(
        config=config,
        report=report,
        ctx=ctx,
        server_name="myserver",
        lineage_extractor=lineage,
    )


def test_convert_urns_to_lowercase_folds_dataset_urns() -> None:
    mapper = _mapper(convert_urns_to_lowercase=True)
    assert mapper._table_dataset_urn("SalesModel", "Sales") == builder.make_dataset_urn(
        "azure-analysis-services", "salesmodel.sales"
    )


def test_semantic_model_lists_tables_and_replaces_cube_dataset() -> None:
    mapper = _mapper(
        emit_semantic_model={"enabled": True}, table_pattern={"deny": ["Ignored"]}
    )
    model = AasTabularModel(
        catalog="SalesModel",
        name="Model",
        description="Sales semantic model",
        definition='{"name":"SalesModel"}',
        tables=[
            AasTable(
                name="Sales",
                measures=[
                    AasMeasure(name="Total Sales", expression="SUM(Sales[Amount])")
                ],
            ),
            AasTable(name="Product"),
            AasTable(name="Ignored"),
        ],
        relationships=[
            AasRelationship(
                from_table="sales",
                from_column="ProductKey",
                to_table="Product",
                to_column="ProductKey",
            ),
            AasRelationship(
                from_table="Sales",
                from_column="InactiveKey",
                to_table="Product",
                to_column="ProductKey",
                is_active=False,
            ),
            AasRelationship(
                from_table="Sales",
                from_column="IgnoredKey",
                to_table="Ignored",
                to_column="Key",
            ),
        ],
    )

    aspects = [
        (wu.get_urn(), getattr(wu.metadata, "aspect", None))
        for wu in mapper.map_model(model)
    ]
    model_urn = str(
        SemanticModelUrn(
            "urn:li:dataPlatform:azure-analysis-services", "myserver", "SalesModel"
        )
    )
    assert any(
        u == model_urn and isinstance(a, SemanticModelKeyClass) for u, a in aspects
    )
    info = next(
        a
        for u, a in aspects
        if u == model_urn and isinstance(a, SemanticModelInfoClass)
    )
    assert info.name == "SalesModel"
    assert info.description == "Sales semantic model"
    assert info.nativeDefinition == '{"name":"SalesModel"}'
    assert info.relationships is not None
    assert len(info.relationships) == 1
    relationship = info.relationships[0]
    assert relationship.from_ == "Sales"
    assert relationship.to == "Product"
    assert relationship.cardinality == ERModelRelationshipCardinalityClass.N_ONE

    sales_urn = mapper._table_dataset_urn("SalesModel", "Sales")
    membership = next(
        a
        for u, a in aspects
        if u == sales_urn and isinstance(a, SemanticModelPropertiesClass)
    )
    assert membership.alias == "Sales"
    assert membership.semanticModel == model_urn

    ignored_urn = mapper._table_dataset_urn("SalesModel", "Ignored")
    assert not any(u == ignored_urn for u, _ in aspects)

    sales_subtypes = next(
        a for u, a in aspects if u == sales_urn and isinstance(a, SubTypesClass)
    )
    assert sales_subtypes.typeNames[0] == DatasetSubTypes.SEMANTIC_MODEL_DATASET
    catalog_dataset = builder.make_dataset_urn("azure-analysis-services", "SalesModel")
    assert any(u == catalog_dataset for u, _ in aspects)


def test_cube_lists_visible_fields_and_links_directly_to_physical_tables() -> None:
    mapper = _mapper()
    model = AasTabularModel(
        catalog="SalesModel",
        name="Model",
        tables=[
            AasTable(
                name="FactTable",
                columns=[
                    AasColumn(name="Amount", datahub_data_type=NullTypeClass()),
                    AasColumn(
                        name="RowId",
                        datahub_data_type=NullTypeClass(),
                        is_hidden=True,
                    ),
                ],
                measures=[
                    AasMeasure(name="Total", expression="SUM(FactTable[Amount])"),
                    AasMeasure(name="Internal", expression="1", is_hidden=True),
                ],
                partitions=[
                    AasPartition(
                        name="p",
                        query_definition="SELECT Amount FROM FactTable",
                        data_source=_DATABRICKS_SOURCE,
                    )
                ],
            )
        ],
    )
    aspects = [
        (wu.get_urn(), getattr(wu.metadata, "aspect", None))
        for wu in mapper.map_model(model)
    ]
    cube_urn = mapper._dataset_urn("SalesModel")
    schema = next(
        a for u, a in aspects if u == cube_urn and isinstance(a, SchemaMetadataClass)
    )
    assert [field.fieldPath for field in schema.fields] == [
        "FactTable.Amount",
        "FactTable.Total",
    ]
    subtypes = next(
        a for u, a in aspects if u == cube_urn and isinstance(a, SubTypesClass)
    )
    assert subtypes.typeNames == [DatasetSubTypes.CUBE]
    lineage = next(
        a for u, a in aspects if u == cube_urn and isinstance(a, UpstreamLineageClass)
    )
    table_urn = mapper._table_dataset_urn("SalesModel", "FactTable")
    assert [edge.dataset for edge in lineage.upstreams] == [
        builder.make_dataset_urn("databricks", "prod.sales.facttable")
    ]
    assert table_urn not in [edge.dataset for edge in lineage.upstreams]
    assert not any(u.startswith("urn:li:semanticModel:") for u, _ in aspects)
    assert not any(u.startswith("urn:li:metric:") for u, _ in aspects)


def test_hidden_measures_reach_cube_only_when_semantic_model_and_ingest_enabled() -> (
    None
):
    model = AasTabularModel(
        catalog="SalesModel",
        name="Model",
        tables=[
            AasTable(
                name="FactTable",
                columns=[AasColumn(name="Amount", datahub_data_type=NullTypeClass())],
                measures=[AasMeasure(name="Internal", expression="1", is_hidden=True)],
                partitions=[
                    AasPartition(
                        name="p",
                        query_definition="SELECT Amount FROM FactTable",
                        data_source=_DATABRICKS_SOURCE,
                    )
                ],
            )
        ],
    )

    def cube_field_paths(mapper: AasMapper) -> List[str]:
        cube_urn = mapper._dataset_urn("SalesModel")
        aspects = [
            (wu.get_urn(), getattr(wu.metadata, "aspect", None))
            for wu in mapper.map_model(model)
        ]
        schema = next(
            a
            for u, a in aspects
            if u == cube_urn and isinstance(a, SchemaMetadataClass)
        )
        return [field.fieldPath for field in schema.fields]

    both_on = _mapper(
        emit_semantic_model={
            "enabled": True,
            "ingest_hidden_metrics": {"enabled": True},
        }
    )
    assert cube_field_paths(both_on) == ["FactTable.Amount", "FactTable.Internal"]

    semantic_off = _mapper(
        emit_semantic_model={"ingest_hidden_metrics": {"enabled": True}}
    )
    assert cube_field_paths(semantic_off) == ["FactTable.Amount"]

    # emit_semantic_model is ignored with platform=powerbi, its hidden-measure
    # options included.
    powerbi_mode = _mapper(
        platform="powerbi",
        server=_POWERBI_SERVER,
        emit_semantic_model={
            "enabled": True,
            "ingest_hidden_metrics": {"enabled": True},
        },
    )
    assert cube_field_paths(powerbi_mode) == ["FactTable.Amount"]


def test_visible_columns_are_dimensions_and_measures_are_metrics() -> None:
    mapper = _mapper(
        emit_semantic_model={"enabled": True}, table_pattern={"deny": ["Ignored"]}
    )
    model = AasTabularModel(
        catalog="SalesModel",
        name="Model",
        tables=[
            AasTable(
                name="Sales",
                columns=[
                    AasColumn(
                        name="Region",
                        data_type=constants.TomDataType.STRING,
                        datahub_data_type=NullTypeClass(),
                    ),
                    AasColumn(
                        name="OrderDate",
                        data_type=constants.TomDataType.DATETIME,
                        datahub_data_type=DateTypeClass(),
                    ),
                    AasColumn(
                        name="InternalKey",
                        data_type=constants.TomDataType.INT64,
                        datahub_data_type=NumberTypeClass(),
                        is_hidden=True,
                    ),
                ],
                measures=[
                    AasMeasure(
                        name="Total Sales",
                        description="Sum of sales",
                        expression="SUM(Sales[Amount])",
                    ),
                    AasMeasure(name="Margin (%)", expression="1", is_hidden=True),
                    AasMeasure(name="Growth %", expression="1"),
                    AasMeasure(
                        name="Ratio", expression="DIVIDE([Total Sales], Product[Cost])"
                    ),
                ],
            ),
            AasTable(name="Product"),
            AasTable(
                name="Hidden",
                is_hidden=True,
                columns=[
                    AasColumn(
                        name="Secret",
                        data_type=constants.TomDataType.STRING,
                        datahub_data_type=NullTypeClass(),
                    )
                ],
                measures=[AasMeasure(name="Not Exposed", expression="1")],
            ),
            AasTable(
                name="Ignored",
                measures=[AasMeasure(name="Ignored Measure", expression="1")],
            ),
        ],
        calc_dependencies=[
            AasCalcDependency(
                object_type="MEASURE",
                table="Sales",
                object_name="Ratio",
                referenced_object_type="COLUMN",
                referenced_table="Product",
                referenced_object="Cost",
            )
        ],
    )

    aspects = [
        (wu.get_urn(), getattr(wu.metadata, "aspect", None))
        for wu in mapper.map_model(model)
    ]

    sales_urn = mapper._table_dataset_urn("SalesModel", "Sales")
    product_urn = mapper._table_dataset_urn("SalesModel", "Product")
    annotations = {
        u: a for u, a in aspects if isinstance(a, SemanticFieldAnnotationClass)
    }
    assert set(annotations) == {
        builder.make_schema_field_urn(sales_urn, "Region"),
        builder.make_schema_field_urn(sales_urn, "OrderDate"),
    }
    order_date = annotations[builder.make_schema_field_urn(sales_urn, "OrderDate")]
    assert order_date.type == SemanticFieldTypeClass.DIMENSION
    assert order_date.dimension is not None and order_date.dimension.isTime

    model_urn = mapper._semantic_model_urn("SalesModel")

    def metric_urn(metric_id: str) -> str:
        return str(
            MetricUrn(
                "urn:li:dataPlatform:azure-analysis-services",
                "myserver.SalesModel",
                metric_id,
            )
        )

    assert {u for u, a in aspects if isinstance(a, MetricInfoClass)} == {
        metric_urn("Total Sales"),
        metric_urn("Growth %25"),
        metric_urn("Ratio"),
    }
    growth = next(
        a
        for u, a in aspects
        if u == metric_urn("Growth %25") and isinstance(a, MetricInfoClass)
    )
    assert growth.name == "Growth %"
    total_urn = metric_urn("Total Sales")
    info = next(
        a for u, a in aspects if u == total_urn and isinstance(a, MetricInfoClass)
    )
    assert info.semanticModel == model_urn
    assert info.expression is not None
    assert info.expression.dialects[0].expression == "SUM(Sales[Amount])"

    def upstreams(metric_id: str) -> List[str]:
        aspect = next(
            a
            for u, a in aspects
            if u == metric_urn(metric_id) and isinstance(a, MetricUpstreamsClass)
        )
        return [edge.destinationUrn for edge in aspect.datasetUpstreams or []]

    assert upstreams("Total Sales") == [sales_urn]
    assert upstreams("Ratio") == [sales_urn, product_urn]
    assert not any(u == metric_urn("Margin %28%25%29") for u, _ in aspects)
    assert not any(u == metric_urn("Not Exposed") for u, _ in aspects)


def test_ingest_hidden_metrics_tags_only_the_hidden_ones() -> None:
    mapper = _mapper(
        emit_semantic_model={
            "enabled": True,
            "ingest_hidden_metrics": {
                "enabled": True,
                "tag_hidden_metrics": True,
                "hidden_metric_tag": "Internal",
            },
        },
    )
    model = AasTabularModel(
        catalog="SalesModel",
        name="Model",
        tables=[
            AasTable(
                name="Sales",
                measures=[
                    AasMeasure(name="Total Sales", expression="1"),
                    AasMeasure(name="Margin", expression="1", is_hidden=True),
                ],
            ),
            AasTable(
                name="Hidden",
                is_hidden=True,
                measures=[AasMeasure(name="Not Exposed", expression="1")],
            ),
        ],
    )
    aspects = [
        (wu.get_urn(), getattr(wu.metadata, "aspect", None))
        for wu in mapper.map_model(model)
    ]

    def metric_urn(metric_id: str) -> str:
        return str(
            MetricUrn(
                "urn:li:dataPlatform:azure-analysis-services",
                "myserver.SalesModel",
                metric_id,
            )
        )

    def tags(metric_id: str) -> List[str]:
        aspect = next(
            (
                a
                for u, a in aspects
                if u == metric_urn(metric_id) and isinstance(a, GlobalTagsClass)
            ),
            None,
        )
        return [tag.tag for tag in aspect.tags] if aspect is not None else []

    assert tags("Total Sales") == []
    assert tags("Margin") == [builder.make_tag_urn("Internal")]
    assert tags("Not Exposed") == [builder.make_tag_urn("Internal")]


def test_semantic_model_urn_follows_lowercase_and_platform_instance() -> None:
    mapper = _mapper(
        convert_urns_to_lowercase=True, platform_instance="finance_instance"
    )
    assert mapper._semantic_model_urn("SalesModel") == str(
        SemanticModelUrn(
            "urn:li:dataPlatform:azure-analysis-services",
            "finance_instance.myserver",
            "salesmodel",
        )
    )


def test_subtypes_query_table_is_view() -> None:
    mapper = _mapper(emit_semantic_model={"enabled": True})
    table = AasTable(
        name="Sales",
        partitions=[
            AasPartition(name="p", query_definition="let Source = 1 in Source")
        ],
    )
    assert mapper._table_subtypes(table) == [
        DatasetSubTypes.SEMANTIC_MODEL_DATASET,
        DatasetSubTypes.VIEW,
    ]


def test_subtypes_calculated_table() -> None:
    mapper = _mapper(emit_semantic_model={"enabled": True})
    table = AasTable(
        name="SalesSummary",
        is_calculated=True,
        partitions=[AasPartition(name="c", query_definition="SUMMARIZE(Sales)")],
    )
    assert mapper._table_subtypes(table) == [
        DatasetSubTypes.SEMANTIC_MODEL_DATASET,
        DatasetSubTypes.CALCULATED_TABLE,
    ]


def test_subtypes_import_table_without_expression() -> None:
    mapper = _mapper()
    table = AasTable(name="Static")
    assert mapper._table_subtypes(table) == [DatasetSubTypes.TABLE]
    semantic = _mapper(emit_semantic_model={"enabled": True})
    assert semantic._table_subtypes(table) == [DatasetSubTypes.SEMANTIC_MODEL_DATASET]


def test_view_properties_language() -> None:
    mapper = _mapper()
    query_table = AasTable(
        name="Sales",
        partitions=[
            AasPartition(name="p", query_definition="let Source = 1 in Source")
        ],
    )
    vp = mapper._table_view_properties(query_table)
    assert isinstance(vp, ViewPropertiesClass)
    assert vp.viewLanguage == "M"

    calc_table = AasTable(
        name="SalesSummary",
        is_calculated=True,
        partitions=[AasPartition(name="c", query_definition="SUMMARIZE(Sales)")],
    )
    calc_vp = mapper._table_view_properties(calc_table)
    assert calc_vp is not None
    assert calc_vp.viewLanguage == "DAX"


def test_view_properties_multiple_partitions_valid_m() -> None:
    mapper = _mapper()
    table = AasTable(
        name="Sales",
        partitions=[
            AasPartition(name="2023", query_definition="let Source = 2023 in Source"),
            AasPartition(name="2024", query_definition="let Source = 2024 in Source"),
        ],
    )
    vp = mapper._table_view_properties(table)
    assert isinstance(vp, ViewPropertiesClass)
    assert vp.viewLanguage == "M"
    # Both partition definitions must be preserved (no logic dropped)...
    assert "let Source = 2023 in Source" in vp.viewLogic
    assert "let Source = 2024 in Source" in vp.viewLogic
    # ...wrapped as a single valid M record literal, not two concatenated
    # `let ... in` blocks (which is not valid M).
    assert vp.viewLogic.startswith("[")
    assert vp.viewLogic.rstrip().endswith("]")
    assert '#"2023"' in vp.viewLogic
    assert '#"2024"' in vp.viewLogic


def test_view_properties_single_partition_emitted_as_is() -> None:
    mapper = _mapper()
    table = AasTable(
        name="Sales",
        partitions=[
            AasPartition(name="p", query_definition="let Source = 1 in Source")
        ],
    )
    vp = mapper._table_view_properties(table)
    assert isinstance(vp, ViewPropertiesClass)
    # A single partition is not record-wrapped — its M is stored verbatim.
    assert vp.viewLogic == "let Source = 1 in Source"


def test_map_model_skips_case_duplicate_and_filtered_tables() -> None:
    mapper = _mapper(table_pattern={"deny": ["Ignored"]})
    model = AasTabularModel(
        catalog="SalesModel",
        name="Sales Model",
        tables=[
            AasTable(name="Sales"),
            # Collides case-insensitively with "Sales" — must not be re-emitted.
            AasTable(name="SALES"),
            # Filtered out by table_pattern — must not be emitted at all.
            AasTable(name="Ignored"),
        ],
    )
    urns = [wu.get_urn() for wu in mapper.map_model(model)]
    sales_urn = mapper._table_dataset_urn("SalesModel", "Sales")
    ignored_urn = mapper._table_dataset_urn("SalesModel", "Ignored")
    # The case-collision is emitted exactly once, under the first table's URN.
    dataset_urns = [u for u in urns if u == sales_urn]
    assert dataset_urns, urns
    assert ignored_urn not in urns
    assert list(mapper.report.filtered_tables) == ["Ignored"]


def test_foreign_keys() -> None:
    mapper = _mapper()
    model = AasTabularModel(
        catalog="SalesModel",
        name="Sales Model",
        relationships=[
            AasRelationship(
                from_table="Sales",
                from_column="ProductKey",
                to_table="Product",
                to_column="ProductKey",
            )
        ],
    )
    sales = AasTable(name="Sales")
    sales_urn = builder.make_dataset_urn("azure-analysis-services", "SalesModel.Sales")
    product_urn = builder.make_dataset_urn(
        "azure-analysis-services", "SalesModel.Product"
    )
    urn_by_table = {"sales": sales_urn, "product": product_urn}

    keys = mapper._foreign_keys(model, sales, sales_urn, urn_by_table)
    assert len(keys) == 1
    assert keys[0].foreignDataset == product_urn
    assert keys[0].sourceFields == [
        builder.make_schema_field_urn(sales_urn, "ProductKey")
    ]
    assert keys[0].foreignFields == [
        builder.make_schema_field_urn(product_urn, "ProductKey")
    ]


def test_foreign_keys_missing_target_dropped() -> None:
    mapper = _mapper()
    model = AasTabularModel(
        catalog="SalesModel",
        name="Sales Model",
        relationships=[
            AasRelationship(
                from_table="Sales",
                from_column="ProductKey",
                to_table="Missing",
                to_column="Key",
            )
        ],
    )
    sales = AasTable(name="Sales")
    sales_urn = builder.make_dataset_urn("azure-analysis-services", "SalesModel.Sales")
    # The target table is absent from the URN index, so no constraint is emitted.
    keys = mapper._foreign_keys(model, sales, sales_urn, {"sales": sales_urn})
    assert keys == []


def test_cube_metadata_and_table_count_respect_table_pattern() -> None:
    mapper = _mapper(table_pattern={"deny": ["Ignored"]})
    model = AasTabularModel(
        catalog="SalesModel",
        name="Sales Model",
        tables=[
            AasTable(
                name="Sales",
                measures=[AasMeasure(name="Total", expression="SUM(Sales[Amount])")],
            ),
            AasTable(
                name="Ignored",
                measures=[AasMeasure(name="Hidden", expression="SUM(Ignored[X])")],
            ),
        ],
    )

    # table_count must reflect the filtered set, not every model table.
    props = mapper._model_container_properties(model)
    assert props[constants.PROP_TABLE_COUNT] == "1"


def test_map_table_swallows_and_continues() -> None:
    mapper = _mapper()
    model = AasTabularModel(
        catalog="SalesModel",
        name="Sales Model",
        tables=[AasTable(name="Bad"), AasTable(name="Good")],
    )

    original = mapper.lineage_extractor.extract_upstream_for_table

    def selective(table, dataset_urn):
        if table.name == "Bad":
            raise RuntimeError("mapping boom")
        return original(table, dataset_urn)

    mapper.lineage_extractor.extract_upstream_for_table = selective  # type: ignore[method-assign]

    urns = {wu.get_urn() for wu in mapper.map_model(model)}
    # The healthy table still emits despite the sibling failing.
    assert mapper._table_dataset_urn("SalesModel", "Good") in urns
    assert mapper.report.tables_skipped == 1
    # A failure, so stale removal does not soft-delete the skipped table.
    assert [f.title for f in mapper.report.failures] == [
        constants.TITLE_TABLE_MAPPING_FAILED
    ]


def test_map_model_does_not_swallow_consumer_errors() -> None:
    # A sink/pipeline error thrown back into the generator while consuming a
    # table's work units must propagate — not be recorded as a table-mapping
    # failure (which would also drop the rest of that table's work units).
    mapper = _mapper()
    model = AasTabularModel(
        catalog="SalesModel",
        name="Sales Model",
        tables=[AasTable(name="Sales")],
    )
    sales_urn = mapper._table_dataset_urn("SalesModel", "Sales")

    gen = cast(Generator[MetadataWorkUnit, None, None], mapper.map_model(model))
    for wu in gen:
        if wu.get_urn() == sales_urn:
            # Simulate the consumer (a sink) raising while pulling this work unit.
            with pytest.raises(RuntimeError, match="sink boom"):
                gen.throw(RuntimeError("sink boom"))
            break
    else:
        raise AssertionError("table work unit was never yielded")

    assert mapper.report.tables_skipped == 0


def test_model_named_by_catalog_and_dax_edges_get_dataset_upstreams() -> None:
    mapper = _mapper(emit_semantic_model={"enabled": True})
    model = AasTabularModel(
        catalog="SalesModel",
        name="Model",
        tables=[
            AasTable(
                name="Sales",
                columns=[AasColumn(name="Amount", datahub_data_type=NullTypeClass())],
            ),
            AasTable(
                name="SalesSummary",
                columns=[
                    AasColumn(name="TotalAmount", datahub_data_type=NullTypeClass())
                ],
            ),
        ],
        calc_dependencies=[
            AasCalcDependency(
                object_type="CALC_COLUMN",
                table="SalesSummary",
                object_name="TotalAmount",
                referenced_object_type="COLUMN",
                referenced_table="Sales",
                referenced_object="Amount",
            )
        ],
    )
    aspects = [
        (wu.metadata.entityUrn, wu.metadata.aspect)
        for wu in mapper.map_model(model)
        if isinstance(wu.metadata, MetadataChangeProposalWrapper)
    ]

    # TMSCHEMA_MODEL.Name is usually "Model"; the catalog names the model.
    container_names = [
        a.name for _, a in aspects if isinstance(a, ContainerPropertiesClass)
    ]
    assert container_names == ["myserver", "SalesModel"]
    model_urn = mapper._semantic_model_urn("SalesModel")
    [model_info] = [
        a
        for u, a in aspects
        if u == model_urn and isinstance(a, SemanticModelInfoClass)
    ]
    assert model_info.name == "SalesModel"

    summary_urn = mapper._table_dataset_urn("SalesModel", "SalesSummary")
    [lineage] = [
        a
        for u, a in aspects
        if u == summary_urn and isinstance(a, UpstreamLineageClass)
    ]
    assert [u.dataset for u in lineage.upstreams] == [
        mapper._table_dataset_urn("SalesModel", "Sales")
    ]


def _aspects(mapper: AasMapper, model: AasTabularModel) -> List[MetadataWorkUnit]:
    return list(mapper.map_model(model))


def _powerbi_mode_model() -> AasTabularModel:
    return AasTabularModel(
        catalog="SalesModel",
        name="Model",
        tables=[
            AasTable(
                name="Sales",
                description="d",
                columns=[AasColumn(name="Amount", datahub_data_type=NullTypeClass())],
                measures=[AasMeasure(name="Total", expression="SUM(Sales[Amount])")],
                partitions=[
                    AasPartition(
                        name="p",
                        query_definition="SELECT Amount FROM sales",
                        data_source=_DATABRICKS_SOURCE,
                    )
                ],
            )
        ],
    )


def test_powerbi_mode_leaves_semantic_model_to_powerbi_connector() -> None:
    mapper = _mapper(
        platform="powerbi",
        server=_POWERBI_SERVER,
        emit_semantic_model={"enabled": True},
    )
    wus = _aspects(mapper, _powerbi_mode_model())
    urns = {wu.get_urn() for wu in wus}

    # The Power BI connector owns the model, its metrics and the tables'
    # semantic aspects; a second model here would split each dataset in two.
    assert not [
        u for u in urns if u.startswith(("urn:li:semanticModel:", "urn:li:metric:"))
    ]
    assert (
        "urn:li:dataset:(urn:li:dataPlatform:powerbi,SalesModel.Sales,PROD)" not in urns
    )
    assert not [u for u in urns if u.startswith("urn:li:schemaField:")]
    assert not [
        wu
        for wu in wus
        if isinstance(wu.metadata, MetadataChangeProposalWrapper)
        and isinstance(
            wu.metadata.aspect,
            (SemanticModelPropertiesClass, SemanticFieldAnnotationClass),
        )
    ]

    # Everything else this connector owns is still emitted.
    cube_urn = "urn:li:dataset:(urn:li:dataPlatform:powerbi,SalesModel,PROD)"
    assert cube_urn in urns
    [cube_lineage] = [
        wu.metadata.aspect
        for wu in wus
        if isinstance(wu.metadata, MetadataChangeProposalWrapper)
        and wu.get_urn() == cube_urn
        and isinstance(wu.metadata.aspect, UpstreamLineageClass)
    ]
    assert [u.dataset for u in cube_lineage.upstreams] == [
        "urn:li:dataset:(urn:li:dataPlatform:databricks,prod.sales.sales,PROD)"
    ]

    assert [w.title for w in mapper.report.warnings] == [
        constants.TITLE_SEMANTIC_MODEL_OWNED_BY_POWERBI
    ]


def test_powerbi_mode_without_semantic_model_does_not_warn() -> None:
    mapper = _mapper(platform="powerbi", server=_POWERBI_SERVER)
    _aspects(mapper, _powerbi_mode_model())
    assert not list(mapper.report.warnings)


def test_semantic_model_still_emitted_outside_powerbi_mode() -> None:
    mapper = _mapper(emit_semantic_model={"enabled": True})
    urns = {wu.get_urn() for wu in _aspects(mapper, _powerbi_mode_model())}
    assert (
        "urn:li:semanticModel:(urn:li:dataPlatform:azure-analysis-services,myserver,SalesModel)"
        in urns
    )
    assert (
        "urn:li:metric:(urn:li:dataPlatform:azure-analysis-services,myserver.SalesModel,Total)"
        in urns
    )
    assert not list(mapper.report.warnings)


def test_dimension_expression_quotes_table_names() -> None:
    mapper = _mapper(emit_semantic_model={"enabled": True})
    model = AasTabularModel(
        catalog="SalesModel",
        name="Model",
        tables=[
            AasTable(
                name="Sales Data",
                columns=[AasColumn(name="Amount", datahub_data_type=NullTypeClass())],
            ),
            AasTable(
                name="Product",
                columns=[AasColumn(name="Key", datahub_data_type=NullTypeClass())],
            ),
        ],
    )
    expressions = sorted(
        wu.metadata.aspect.expression.dialects[0].expression
        for wu in _aspects(mapper, model)
        if isinstance(wu.metadata, MetadataChangeProposalWrapper)
        and isinstance(wu.metadata.aspect, SemanticFieldAnnotationClass)
        and wu.metadata.aspect.expression
    )
    assert expressions == ["'Sales Data'[Amount]", "Product[Key]"]


@pytest.mark.parametrize(
    "table, column, expected",
    [
        ("Sales", "Amount", "Sales[Amount]"),
        ("Sales Data", "Amount", "'Sales Data'[Amount]"),
        ("Bob's Sales", "Amount", "'Bob''s Sales'[Amount]"),
        ("Date", "Year", "'Date'[Year]"),
        ("Sales", "Odd]Name", "Sales[Odd]]Name]"),
    ],
)
def test_dax_column_reference(table: str, column: str, expected: str) -> None:
    assert dax_column_reference(table, column) == expected


def test_sql_partition_view_language_is_sql() -> None:
    mapper = _mapper()
    table = AasTable(
        name="Sales",
        partitions=[
            AasPartition(
                name="p",
                partition_type=constants.PartitionType.QUERY,
                query_definition="SELECT * FROM dbo.sales",
            )
        ],
    )
    vp = mapper._table_view_properties(table)
    assert vp is not None
    assert vp.viewLanguage == constants.VIEW_LANGUAGE_SQL
    assert vp.viewLogic == "SELECT * FROM dbo.sales"


def test_view_logic_is_redacted() -> None:
    mapper = _mapper()
    table = AasTable(
        name="Sales",
        partitions=[
            AasPartition(
                name="p",
                query_definition=(
                    'let Source = Odbc.Query("dsn=x;pwd=abc123", "select 1") in Source'
                ),
            )
        ],
    )
    vp = mapper._table_view_properties(table)
    assert vp is not None
    assert "abc123" not in vp.viewLogic


@pytest.mark.parametrize(
    "from_end, to_end, expected",
    [
        (
            constants.RelationshipEndCardinality.MANY,
            constants.RelationshipEndCardinality.ONE,
            ERModelRelationshipCardinalityClass.N_ONE,
        ),
        (
            constants.RelationshipEndCardinality.ONE,
            constants.RelationshipEndCardinality.ONE,
            ERModelRelationshipCardinalityClass.ONE_ONE,
        ),
        (
            constants.RelationshipEndCardinality.MANY,
            constants.RelationshipEndCardinality.MANY,
            ERModelRelationshipCardinalityClass.N_N,
        ),
    ],
)
def test_semantic_relationship_cardinality(
    from_end: int, to_end: int, expected: str
) -> None:
    mapper = _mapper(emit_semantic_model={"enabled": True})
    model = AasTabularModel(
        catalog="SalesModel",
        name="Model",
        tables=[AasTable(name="Sales"), AasTable(name="Product")],
        relationships=[
            AasRelationship(
                from_table="Sales",
                from_column="Key",
                to_table="Product",
                to_column="Key",
                from_cardinality=from_end,
                to_cardinality=to_end,
            )
        ],
    )
    relationships = mapper._semantic_model_relationships(model)
    assert relationships is not None
    assert [r.cardinality for r in relationships] == [expected]


def test_semantic_model_urn_encodes_server_and_catalog() -> None:
    mapper = _mapper(emit_semantic_model={"enabled": True})
    mapper.server_name = "srv (eu)"
    # SemanticModelUrn encodes `,` `(` `)`; only `%` is escaped here.
    assert mapper._semantic_model_urn("Sales, 100%") == (
        "urn:li:semanticModel:(urn:li:dataPlatform:azure-analysis-services,"
        "srv %28eu%29,Sales%2C 100%25)"
    )


def _aspects_by_urn(workunits: List[MetadataWorkUnit]) -> Dict[str, set]:
    found: Dict[str, set] = {}
    for wu in workunits:
        mcp = wu.metadata
        assert isinstance(
            mcp, (MetadataChangeProposalWrapper, MetadataChangeProposalClass)
        )
        assert mcp.entityUrn is not None
        found.setdefault(mcp.entityUrn, set()).add(mcp.aspectName)
    return found


@pytest.mark.parametrize(
    "read, withheld",
    [
        (
            constants.DMV_MODEL,
            {
                ("container", "containerProperties"),
                ("cube", "datasetProperties"),
                ("semantic_model", "semanticModelInfo"),
            },
        ),
        (
            constants.DMV_RELATIONSHIPS,
            {("table", "schemaMetadata"), ("semantic_model", "semanticModelInfo")},
        ),
        (
            constants.DMV_ROLES,
            {("container", "containerProperties"), ("cube", "datasetProperties")},
        ),
        (
            constants.DMV_DATA_SOURCES,
            {("table", "upstreamLineage"), ("cube", "upstreamLineage")},
        ),
        (
            constants.DMV_CALC_DEPENDENCY,
            {("table", "upstreamLineage"), ("metric", "metricUpstreams")},
        ),
        (
            constants.DISCOVER_XML_METADATA_REQUEST_TYPE,
            {("semantic_model", "semanticModelInfo")},
        ),
    ],
)
def test_incomplete_read_withholds_only_the_aspects_it_feeds(
    read: str, withheld: set
) -> None:
    # A partial read must not rewrite the whole aspects it feeds: written from
    # partial rows they would replace an earlier run's complete values.
    mapper = _mapper(emit_semantic_model={"enabled": True})
    upstream = UpstreamClass(
        dataset=builder.make_dataset_urn("databricks", "prod.sales.orders"),
        type=DatasetLineageTypeClass.TRANSFORMED,
    )
    mapper.lineage_extractor.extract_upstream_for_table = (  # type: ignore[method-assign]
        lambda table, dataset_urn: UpstreamLineageResult(upstreams=[upstream])
    )

    def model(incomplete: set) -> AasTabularModel:
        return AasTabularModel(
            catalog="SalesModel",
            name="Model",
            description="Sales model",
            definition='{"name":"SalesModel"}',
            tables=[
                AasTable(
                    name="Sales",
                    measures=[AasMeasure(name="Total", expression="SUM(Sales[A])")],
                    partitions=[
                        AasPartition(
                            name="p",
                            query_definition="SELECT * FROM sales.orders",
                            partition_type=constants.PartitionType.QUERY,
                            data_source_id=1,
                        )
                    ],
                )
            ],
            incomplete_reads=incomplete,
        )

    urns = {
        "container": mapper._model_key("SalesModel").as_urn(),
        "cube": mapper._dataset_urn("SalesModel"),
        "table": mapper._table_dataset_urn("SalesModel", "Sales"),
        "semantic_model": mapper._semantic_model_urn("SalesModel"),
    }
    complete = _aspects_by_urn(list(mapper.map_model(model(set()))))
    partial = _aspects_by_urn(list(mapper.map_model(model({read}))))
    metric_urns = [u for u in complete if u.startswith("urn:li:metric:")]
    assert len(metric_urns) == 1
    urns["metric"] = metric_urns[0]

    for entity, urn in urns.items():
        expected_missing = {a for e, a in withheld if e == entity}
        assert expected_missing <= complete[urn]
        assert partial[urn] == complete[urn] - expected_missing
    assert mapper.report.aspects_withheld_after_partial_read == len(withheld)


def test_incomplete_data_sources_withhold_only_lineage_missing_its_source() -> None:
    # Data sources resolve only native SQL partitions, and a row that was read
    # is attached whole. A partial read must withhold only lineage whose SQL
    # partition names a data source that did not attach.
    mapper = _mapper()
    upstream = UpstreamClass(
        dataset=builder.make_dataset_urn("databricks", "prod.sales.orders"),
        type=DatasetLineageTypeClass.TRANSFORMED,
    )
    mapper.lineage_extractor.extract_upstream_for_table = (  # type: ignore[method-assign]
        lambda table, dataset_urn: UpstreamLineageResult(upstreams=[upstream])
    )

    def sql_table(name: str, data_source: Optional[AasDataSource]) -> AasTable:
        return AasTable(
            name=name,
            partitions=[
                AasPartition(
                    name="p",
                    query_definition="SELECT * FROM sales.returns",
                    partition_type=constants.PartitionType.QUERY,
                    data_source_id=1,
                    data_source=data_source,
                )
            ],
        )

    m_table = AasTable(
        name="Orders",
        partitions=[
            AasPartition(
                name="p",
                query_definition="let Source = 1 in Source",
                partition_type=constants.PartitionType.M,
            )
        ],
    )
    resolved = sql_table("Resolved", AasDataSource(id=1, name="dw", platform="mssql"))
    missing = sql_table("Missing", None)

    def lineage_written(tables: List[AasTable]) -> Dict[str, bool]:
        found = _aspects_by_urn(
            list(
                mapper.map_model(
                    AasTabularModel(
                        catalog="SalesModel",
                        name="Model",
                        tables=tables,
                        incomplete_reads={constants.DMV_DATA_SOURCES},
                    )
                )
            )
        )
        names = {
            t.name: mapper._table_dataset_urn("SalesModel", t.name) for t in tables
        }
        names["cube"] = mapper._dataset_urn("SalesModel")
        return {n: "upstreamLineage" in found[urn] for n, urn in names.items()}

    assert lineage_written([m_table, resolved]) == {
        "Orders": True,
        "Resolved": True,
        "cube": True,
    }
    assert lineage_written([m_table, resolved, missing]) == {
        "Orders": True,
        "Resolved": True,
        "Missing": False,
        "cube": False,
    }
