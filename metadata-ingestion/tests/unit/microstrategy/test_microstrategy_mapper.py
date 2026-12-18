import json
from typing import Callable, Dict, Iterable, List, Optional, Tuple, Type, TypeVar
from unittest.mock import patch

import pytest

from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.microstrategy.config import MicroStrategyConfig
from datahub.ingestion.source.microstrategy.constants import (
    DERIVED_TAG_URN,
    DIMENSION_TAG_URN,
    MEASURE_TAG_URN,
    TEMPORAL_TAG_URN,
    UsageTargetKind,
)
from datahub.ingestion.source.microstrategy.lineage import WarehouseLineageContext
from datahub.ingestion.source.microstrategy.mapper import MicroStrategyMapper
from datahub.ingestion.source.microstrategy.models import (
    DashboardDefinition,
    DatasetObject,
    FolderPart,
    MetricEnrichment,
    MicroStrategyObject,
    PredefinedFolderResolution,
    ReportDefinition,
    ReportDerivedMetric,
    extract_folder_parts,
)
from datahub.ingestion.source.microstrategy.report import MicroStrategyReport
from datahub.ingestion.source.microstrategy.spill_cache import SpillConnection
from datahub.ingestion.source.microstrategy.usage import UsageBucket
from datahub.metadata.schema_classes import (
    ChartInfoClass,
    ContainerClass,
    ContainerPropertiesClass,
    DashboardInfoClass,
    DatasetPropertiesClass,
    DatasetUsageStatisticsClass,
    InputFieldsClass,
    OwnershipClass,
    PropertyCardinalityClass,
    SchemaFieldClass,
    SchemaMetadataClass,
    StructuredPropertiesClass,
    StructuredPropertyDefinitionClass,
    SubTypesClass,
    UpstreamLineageClass,
    _Aspect,
)

T = TypeVar("T", bound=_Aspect)


def _aspect(workunits: Iterable[MetadataWorkUnit], aspect_type: Type[T]) -> T:
    for workunit in workunits:
        aspect = workunit.get_aspect_of_type(aspect_type)
        if aspect:
            return aspect
    raise AssertionError(f"Aspect {aspect_type} not found")


def _maybe_aspect(
    workunits: Iterable[MetadataWorkUnit], aspect_type: Type[T]
) -> Optional[T]:
    for workunit in workunits:
        aspect = workunit.get_aspect_of_type(aspect_type)
        if aspect:
            return aspect
    return None


def _container_names(workunits: Iterable[MetadataWorkUnit]) -> Dict[str, str]:
    names: Dict[str, str] = {}
    for workunit in workunits:
        properties = workunit.get_aspect_of_type(ContainerPropertiesClass)
        if properties:
            names[workunit.get_urn()] = properties.name
    return names


def _tag_urns(field: SchemaFieldClass) -> set[str]:
    if not field.globalTags:
        return set()
    return {tag.tag for tag in field.globalTags.tags}


def _definition() -> DashboardDefinition:
    return DashboardDefinition.from_api_response(
        object_id="dash-1",
        object_name="Executive Sales",
        description="Sales dossier",
        response={
            "result": {
                "definition": {
                    "datasets": [
                        {
                            "id": "ds-1",
                            "name": "Sales Cube",
                            "availableObjects": {
                                "metrics": [
                                    {
                                        "id": "metric-1",
                                        "name": "Revenue",
                                        "dataType": "double",
                                    }
                                ],
                                "attributes": [
                                    {
                                        "id": "attr-1",
                                        "name": "Order Date",
                                        "forms": [
                                            {
                                                "id": "form-1",
                                                "name": "ID",
                                                "dataType": "date",
                                                "baseFormCategory": "DATE",
                                            }
                                        ],
                                    }
                                ],
                            },
                        }
                    ],
                    "chapters": [
                        {
                            "pages": [
                                {
                                    "visualizations": [
                                        {
                                            "key": "viz-1",
                                            "name": "Revenue Trend",
                                            "type": "line",
                                            "datasets": ["ds-1"],
                                        }
                                    ]
                                }
                            ]
                        }
                    ],
                }
            }
        },
    )


def _document_definition() -> DashboardDefinition:
    # The shape returned for a Report Services document:
    # layouts as chapters without pages, no visualizations anywhere.
    return DashboardDefinition.from_api_response(
        object_id="doc-1",
        object_name="Weekly Sales Report",
        response={
            "id": "doc-1",
            "name": "Weekly Sales Report",
            "currentChapter": "ch-1",
            "chapters": [
                {"key": "ch-1", "name": "Summary", "filters": [], "pages": []},
                {"key": "ch-2", "name": "Detail", "filters": [], "pages": []},
                {"key": "ch-3", "name": "Appendix", "filters": [], "pages": []},
            ],
            "datasets": [
                {"id": "ds-1", "name": "Sales Report"},
                {"id": "ds-2", "name": "Inventory Report"},
            ],
        },
    )


def _document_object(dashboard: DashboardDefinition) -> MicroStrategyObject:
    return MicroStrategyObject.model_validate(
        {"id": dashboard.id, "name": dashboard.name, "type": "55", "subtype": "14081"}
    )


def _mapper(
    emit_dashboard_dataset_edges: bool = False,
    emit_document_dataset_edges: bool = True,
    extract_warehouse_lineage: bool = False,
    extract_report_sql_lineage: bool = False,
    metric_glossary_term_mapping: Optional[Dict[str, str]] = None,
    folder_pattern: Optional[Dict[str, object]] = None,
    extract_metric_formula_lineage: bool = False,
    dataset_field_order: str = "report",
    emit_chapter_page_structured_properties: bool = False,
    dataset_identity: str = "per_dashboard",
) -> MicroStrategyMapper:
    config = MicroStrategyConfig.model_validate(
        {
            "base_url": "https://mstr.example.com/MicroStrategyLibrary",
            "platform_instance": "prod",
            "dataset_field_order": dataset_field_order,
            "dataset_identity": dataset_identity,
            "emit_dashboard_dataset_edges": emit_dashboard_dataset_edges,
            "emit_document_dataset_edges": emit_document_dataset_edges,
            "extract_warehouse_lineage": extract_warehouse_lineage,
            "extract_report_sql_lineage": extract_report_sql_lineage,
            "metric_glossary_term_mapping": metric_glossary_term_mapping or {},
            "extract_metric_formula_lineage": extract_metric_formula_lineage,
            "emit_chapter_page_structured_properties": (
                emit_chapter_page_structured_properties
            ),
            **({"folder_pattern": folder_pattern} if folder_pattern else {}),
        }
    )
    return MicroStrategyMapper(config, MicroStrategyReport(), SpillConnection())


def test_schema_fields_tag_metrics_attributes_and_temporal_forms() -> None:
    mapper = _mapper()
    dashboard = _definition()
    parent_key = mapper.project_key("project-1")

    workunits = list(
        mapper.gen_dataset_workunits(
            "project-1",
            dashboard,
            dashboard.datasets[0],
            parent_key,
        )
    )
    schema = _aspect(workunits, SchemaMetadataClass)
    fields = {field.fieldPath: field for field in schema.fields}

    assert _tag_urns(fields["Revenue"]) == {MEASURE_TAG_URN}
    assert _tag_urns(fields["Order Date"]) == {DIMENSION_TAG_URN, TEMPORAL_TAG_URN}
    assert '"microstrategyObjectType": "metric"' in (fields["Revenue"].jsonProps or "")
    assert '"microstrategyObjectType": "attribute"' in (
        fields["Order Date"].jsonProps or ""
    )


def test_chart_inputs_are_dataset_lineage() -> None:
    mapper = _mapper()
    dashboard = _definition()
    visualization = dashboard.visualizations[0]

    workunits = list(
        mapper.gen_chart_workunits(
            "project-1",
            dashboard,
            visualization,
            mapper.project_key("project-1"),
        )
    )
    chart_info = _aspect(workunits, ChartInfoClass)
    expected_dataset_urn = mapper.lineage.dataset_urn(
        "project-1", dashboard.id, dashboard.datasets[0]
    )

    assert chart_info.inputs == [expected_dataset_urn]
    assert chart_info.inputEdges is not None
    assert [edge.destinationUrn for edge in chart_info.inputEdges] == [
        expected_dataset_urn
    ]
    assert chart_info.customProperties["microstrategyInputDatasetCount"] == "1"
    assert chart_info.customProperties["microstrategyObjectIdCount"] == "0"


def test_chart_input_fields_reference_metric_and_attribute_fields() -> None:
    mapper = _mapper()
    dashboard = _definition()
    visualization = dashboard.visualizations[0]
    visualization.object_ids = ["metric-1", "attr-1"]
    expected_dataset_urn = mapper.lineage.dataset_urn(
        "project-1", dashboard.id, dashboard.datasets[0]
    )

    workunits = list(
        mapper.gen_chart_workunits(
            "project-1",
            dashboard,
            visualization,
            mapper.project_key("project-1"),
        )
    )
    input_fields = _aspect(workunits, InputFieldsClass)

    schema_fields = [field.schemaField for field in input_fields.fields]
    assert all(field is not None for field in schema_fields)

    assert sorted(field.fieldPath for field in schema_fields if field is not None) == [
        "Order Date",
        "Revenue",
    ]
    assert sorted(field.schemaFieldUrn for field in input_fields.fields) == [
        f"urn:li:schemaField:({expected_dataset_urn},Order Date)",
        f"urn:li:schemaField:({expected_dataset_urn},Revenue)",
    ]


def test_report_chart_uses_report_source_dataset_inputs_and_fields() -> None:
    mapper = _mapper()
    report_object = MicroStrategyObject.model_validate(
        {
            "id": "report-1",
            "name": "Sales Report",
            "type": "3",
            "owner": {"username": "metadata_reader"},
        }
    )
    report_definition = ReportDefinition.from_api_response(
        object_id="report-1",
        object_name="Sales Report",
        response={
            "result": {
                "definition": {
                    "dataSource": {"id": "cube-1", "name": "Sales Cube"},
                    "availableObjects": [
                        {"id": "metric-1", "name": "Revenue", "type": "metric"},
                        {
                            "id": "attr-1",
                            "name": "Region",
                            "type": "attribute",
                        },
                    ],
                }
            }
        },
    )
    source_dataset = DatasetObject.model_validate(
        {
            "id": report_definition.source_id,
            "name": report_definition.source_name,
            "availableObjects": report_definition.available_objects,
        }
    )
    dataset_urn = mapper.lineage.dataset_urn(
        "project-1",
        report_object.id,
        source_dataset,
    )

    dataset_properties = _aspect(
        mapper.gen_report_source_dataset_workunits(
            "project-1",
            report_object,
            source_dataset,
            mapper.project_key("project-1"),
        ),
        DatasetPropertiesClass,
    )
    workunits = list(
        mapper.gen_report_workunits(
            "project-1",
            report_object,
            report_definition,
            source_dataset,
            mapper.project_key("project-1"),
        )
    )
    chart_info = _aspect(workunits, ChartInfoClass)
    input_fields = _aspect(workunits, InputFieldsClass)
    schema_fields = [field.schemaField for field in input_fields.fields]

    assert dataset_properties.customProperties["microstrategyReportId"] == "report-1"
    assert chart_info.inputs == [dataset_urn]
    assert chart_info.inputEdges is not None
    assert [edge.destinationUrn for edge in chart_info.inputEdges] == [dataset_urn]
    assert chart_info.customProperties["microstrategyReportSourceId"] == "cube-1"
    assert all(field is not None for field in schema_fields)
    assert sorted(field.fieldPath for field in schema_fields if field is not None) == [
        "Region",
        "Revenue",
    ]
    assert sorted(field.schemaFieldUrn for field in input_fields.fields) == [
        f"urn:li:schemaField:({dataset_urn},Region)",
        f"urn:li:schemaField:({dataset_urn},Revenue)",
    ]


def test_chart_inputs_are_inferred_from_runtime_visualization_objects() -> None:
    mapper = _mapper()
    dashboard = DashboardDefinition.from_api_response(
        object_id="dash-1",
        object_name="Executive Sales",
        response={
            "datasets": [
                {
                    "id": "ds-yesterday",
                    "name": "Retail Sales Yesterday",
                    "availableObjects": [
                        {"id": "metric-1", "name": "Revenue", "type": "metric"}
                    ],
                },
                {
                    "id": "ds-wtd",
                    "name": "Retail Sales WTD",
                    "availableObjects": [
                        {"id": "metric-1", "name": "Revenue", "type": "metric"}
                    ],
                },
            ],
            "chapters": [
                {
                    "pages": [
                        {
                            "visualizations": [
                                {
                                    "key": "viz-1",
                                    "name": "Revenue Yesterday",
                                    "runtimeDefinition": {
                                        "definition": {
                                            "columns": [
                                                {
                                                    "id": "00000000000000000000000000000000",
                                                    "name": "Metrics",
                                                    "type": "templateMetrics",
                                                    "elements": [
                                                        {
                                                            "id": "metric-1",
                                                            "name": "Revenue",
                                                            "type": "metric",
                                                        }
                                                    ],
                                                }
                                            ]
                                        }
                                    },
                                }
                            ]
                        }
                    ]
                }
            ],
        },
    )

    workunits = list(
        mapper.gen_chart_workunits(
            "project-1",
            dashboard,
            dashboard.visualizations[0],
            mapper.project_key("project-1"),
        )
    )
    chart_info = _aspect(workunits, ChartInfoClass)

    assert chart_info.inputs == [
        mapper.lineage.dataset_urn("project-1", dashboard.id, dashboard.datasets[0])
    ]


def test_dashboard_dataset_edges_are_disabled_by_default() -> None:
    mapper = _mapper()
    dashboard = _definition()
    dashboard_object = MicroStrategyObject.model_validate(
        {"id": dashboard.id, "name": dashboard.name}
    )

    workunits = list(
        mapper.gen_dashboard_workunits(
            "project-1",
            dashboard_object,
            dashboard,
            mapper.project_key("project-1"),
        )
    )
    dashboard_info = _aspect(workunits, DashboardInfoClass)

    assert dashboard_info.datasetEdges is None
    assert dashboard_info.chartEdges is not None
    assert [edge.destinationUrn for edge in dashboard_info.chartEdges] == [
        mapper.chart_urn("project-1", dashboard.id, dashboard.visualizations[0].key)
    ]


def test_dashboard_info_can_include_report_chart_dependency_edges() -> None:
    mapper = _mapper()
    dashboard = _definition()
    dashboard_object = MicroStrategyObject.model_validate(
        {"id": dashboard.id, "name": dashboard.name}
    )
    report_urn = mapper.report_urn("project-1", "report-1")

    dashboard_info = _aspect(
        mapper.gen_dashboard_workunits(
            "project-1",
            dashboard_object,
            dashboard,
            mapper.project_key("project-1"),
            extra_chart_urns=[report_urn],
        ),
        DashboardInfoClass,
    )

    assert dashboard_info.chartEdges is not None
    assert [edge.destinationUrn for edge in dashboard_info.chartEdges] == [
        mapper.chart_urn("project-1", dashboard.id, dashboard.visualizations[0].key),
        report_urn,
    ]
    assert dashboard_info.datasetEdges is None


def test_dashboard_dataset_edges_are_opt_in() -> None:
    mapper = _mapper(emit_dashboard_dataset_edges=True)
    dashboard = _definition()
    dashboard_object = MicroStrategyObject.model_validate(
        {"id": dashboard.id, "name": dashboard.name}
    )

    workunits = list(
        mapper.gen_dashboard_workunits(
            "project-1",
            dashboard_object,
            dashboard,
            mapper.project_key("project-1"),
        )
    )
    dashboard_info = _aspect(workunits, DashboardInfoClass)

    assert dashboard_info.datasetEdges is not None
    assert [edge.destinationUrn for edge in dashboard_info.datasetEdges] == [
        mapper.lineage.dataset_urn("project-1", dashboard.id, dashboard.datasets[0])
    ]


def test_document_links_its_datasets_and_records_layouts_by_default() -> None:
    # A document has no visualizations to carry dataset lineage, so with the
    # dossier fallback off it would otherwise be an empty page.
    mapper = _mapper()
    dashboard = _document_definition()

    dashboard_info = _aspect(
        mapper.gen_dashboard_workunits(
            "project-1",
            _document_object(dashboard),
            dashboard,
            mapper.project_key("project-1"),
        ),
        DashboardInfoClass,
    )

    assert dashboard_info.chartEdges == []
    assert dashboard_info.datasetEdges is not None
    assert [edge.destinationUrn for edge in dashboard_info.datasetEdges] == [
        mapper.lineage.dataset_urn("project-1", dashboard.id, dataset)
        for dataset in dashboard.datasets
    ]
    assert dashboard_info.customProperties["microstrategyLayoutCount"] == "3"
    assert (
        dashboard_info.customProperties["microstrategyLayouts"]
        == "Summary; Detail; Appendix"
    )
    assert dashboard_info.customProperties["visualizationCount"] == "0"
    assert mapper.report.document_dataset_edges == 2
    assert mapper.report.dashboard_dataset_edges == 0


def test_document_dataset_edges_can_be_disabled() -> None:
    mapper = _mapper(emit_document_dataset_edges=False)
    dashboard = _document_definition()

    dashboard_info = _aspect(
        mapper.gen_dashboard_workunits(
            "project-1",
            _document_object(dashboard),
            dashboard,
            mapper.project_key("project-1"),
        ),
        DashboardInfoClass,
    )

    assert dashboard_info.datasetEdges is None
    assert dashboard_info.customProperties["microstrategyLayouts"] == (
        "Summary; Detail; Appendix"
    )
    assert mapper.report.document_dataset_edges == 0


def test_dossier_dataset_edges_stay_opt_in_beside_document_edges() -> None:
    # The document setting must not leak into dossiers, whose charts already
    # carry the dataset lineage.
    mapper = _mapper(emit_document_dataset_edges=True)
    dashboard = _definition()
    dashboard_object = MicroStrategyObject.model_validate(
        {"id": dashboard.id, "name": dashboard.name, "type": "55", "subtype": "14080"}
    )

    dashboard_info = _aspect(
        mapper.gen_dashboard_workunits(
            "project-1",
            dashboard_object,
            dashboard,
            mapper.project_key("project-1"),
        ),
        DashboardInfoClass,
    )

    assert dashboard_info.datasetEdges is None
    assert dashboard_info.chartEdges is not None
    assert len(dashboard_info.chartEdges) == 1
    assert "microstrategyLayouts" not in dashboard_info.customProperties
    assert "microstrategyLayoutCount" not in dashboard_info.customProperties


def test_chart_and_dashboard_descriptions_default_to_empty_string() -> None:
    mapper = _mapper()
    dashboard = DashboardDefinition.from_api_response(
        object_id="dash-1",
        object_name="Executive Sales",
        response={
            "datasets": [{"id": "ds-1", "name": "Sales Cube"}],
            "chapters": [
                {
                    "pages": [
                        {
                            "visualizations": [
                                {
                                    "key": "viz-1",
                                    "name": "Revenue Trend",
                                    "datasets": ["ds-1"],
                                }
                            ]
                        }
                    ]
                }
            ],
        },
    )
    dashboard_object = MicroStrategyObject.model_validate(
        {"id": dashboard.id, "name": dashboard.name}
    )
    parent_key = mapper.project_key("project-1")

    chart_info = _aspect(
        mapper.gen_chart_workunits(
            "project-1", dashboard, dashboard.visualizations[0], parent_key
        ),
        ChartInfoClass,
    )
    dashboard_info = _aspect(
        mapper.gen_dashboard_workunits(
            "project-1", dashboard_object, dashboard, parent_key
        ),
        DashboardInfoClass,
    )

    assert chart_info.description == ""
    assert dashboard_info.description == ""


def test_dataset_properties_include_source_warehouse_when_present() -> None:
    mapper = _mapper()
    dashboard = DashboardDefinition.from_api_response(
        object_id="dash-1",
        object_name="Executive Sales",
        response={
            "datasets": [
                {
                    "id": "ds-1",
                    "name": "Sales Cube",
                    "sourceWarehouse": {
                        "id": "source-1",
                        "name": "Enterprise Warehouse",
                        "datasourceType": "normal",
                        "database": {
                            "type": "snow_flake",
                            "version": "snowflake_1x",
                        },
                        "dbms": {"name": "Snowflake"},
                    },
                }
            ]
        },
    )

    dataset_properties = _aspect(
        mapper.gen_dataset_workunits(
            "project-1",
            dashboard,
            dashboard.datasets[0],
            mapper.project_key("project-1"),
        ),
        DatasetPropertiesClass,
    )

    assert (
        dataset_properties.customProperties["microstrategySourceWarehouseId"]
        == "source-1"
    )
    assert (
        dataset_properties.customProperties["microstrategySourceType"] == "snow_flake"
    )
    assert dataset_properties.customProperties["microstrategyDbmsName"] == "Snowflake"


def test_dashboard_info_includes_lifecycle_metadata() -> None:
    mapper = _mapper()
    dashboard = _definition()
    dashboard_object = MicroStrategyObject.model_validate(
        {
            "id": dashboard.id,
            "name": dashboard.name,
            "type": "55",
            "subtype": "14081",
            "owner": {"username": "metadata_reader"},
            "dateCreated": "2026-06-01T10:00:00.000+0000",
            "dateModified": "2026-06-02T11:30:00.000+0000",
        }
    )

    dashboard_info = _aspect(
        mapper.gen_dashboard_workunits(
            "project-1",
            dashboard_object,
            dashboard,
            mapper.project_key("project-1"),
        ),
        DashboardInfoClass,
    )

    assert dashboard_info.customProperties["microstrategyObjectType"] == "55"
    assert dashboard_info.customProperties["microstrategyObjectSubtype"] == "14081"
    assert dashboard_info.customProperties["microstrategyOwner"] == "metadata_reader"
    assert (
        dashboard_info.customProperties["microstrategyDateCreated"]
        == "2026-06-01T10:00:00.000+0000"
    )
    assert dashboard_info.lastModified is not None
    assert dashboard_info.lastModified.created is not None
    assert (
        dashboard_info.lastModified.created.actor == "urn:li:corpuser:metadata_reader"
    )
    assert dashboard_info.lastModified.lastModified is not None
    assert (
        dashboard_info.lastModified.lastModified.time
        > dashboard_info.lastModified.created.time
    )


def test_dataset_properties_include_semantic_counts() -> None:
    mapper = _mapper()
    dashboard = _definition()

    dataset_properties = _aspect(
        mapper.gen_dataset_workunits(
            "project-1",
            dashboard,
            dashboard.datasets[0],
            mapper.project_key("project-1"),
        ),
        DatasetPropertiesClass,
    )

    assert dataset_properties.customProperties["microstrategyMetricCount"] == "1"
    assert dataset_properties.customProperties["microstrategyAttributeCount"] == "1"
    assert dataset_properties.customProperties["microstrategyAttributeFormCount"] == "1"
    assert dataset_properties.customProperties["microstrategySchemaFieldCount"] == "2"
    assert dataset_properties.customProperties["microstrategyObjectIdCount"] == "2"


def test_dataset_workunits_skip_coarse_warehouse_upstream_lineage_by_default() -> None:
    mapper = _mapper()
    dashboard = _definition()
    dashboard.datasets[0].warehouse_upstream_urns = [
        "urn:li:dataset:(urn:li:dataPlatform:snowflake,sales_db.sales.fact_sales,PROD)",
        "urn:li:dataset:(urn:li:dataPlatform:snowflake,sales_db.orders.fact_orders,PROD)",
    ]

    workunits = list(
        mapper.gen_dataset_workunits(
            "project-1",
            dashboard,
            dashboard.datasets[0],
            mapper.project_key("project-1"),
        )
    )

    assert _maybe_aspect(workunits, UpstreamLineageClass) is None
    dataset_properties = _aspect(workunits, DatasetPropertiesClass)
    assert (
        "microstrategyWarehouseUpstreamCount" not in dataset_properties.customProperties
    )
    assert (
        "microstrategyWarehouseUpstreamPlatforms"
        not in dataset_properties.customProperties
    )


def test_dataset_workunits_include_warehouse_upstream_lineage_when_enabled() -> None:
    mapper = _mapper(extract_warehouse_lineage=True)
    dashboard = _definition()
    dashboard.datasets[0].warehouse_upstream_urns = [
        "urn:li:dataset:(urn:li:dataPlatform:snowflake,sales_db.sales.fact_sales,PROD)",
        "urn:li:dataset:(urn:li:dataPlatform:snowflake,sales_db.orders.fact_orders,PROD)",
    ]

    workunits = list(
        mapper.gen_dataset_workunits(
            "project-1",
            dashboard,
            dashboard.datasets[0],
            mapper.project_key("project-1"),
        )
    )

    upstream_lineage = _aspect(workunits, UpstreamLineageClass)
    dataset_properties = _aspect(workunits, DatasetPropertiesClass)

    assert sorted(upstream.dataset for upstream in upstream_lineage.upstreams) == [
        "urn:li:dataset:(urn:li:dataPlatform:snowflake,sales_db.orders.fact_orders,PROD)",
        "urn:li:dataset:(urn:li:dataPlatform:snowflake,sales_db.sales.fact_sales,PROD)",
    ]
    assert (
        dataset_properties.customProperties["microstrategyWarehouseUpstreamCount"]
        == "2"
    )
    assert (
        dataset_properties.customProperties["microstrategyWarehouseUpstreamPlatforms"]
        == '["snowflake"]'
    )


def test_chart_with_unresolved_inputs_emits_empty_input_fields() -> None:
    mapper = _mapper()
    dashboard = _definition()
    visualization = dashboard.visualizations[0]
    # No binding, no object references: inputs and input fields unresolved.
    visualization.datasets = []
    visualization.object_ids = []
    dashboard.datasets.append(
        DatasetObject.model_validate({"id": "ds-2", "name": "Second Cube"})
    )

    workunits = list(
        mapper.gen_chart_workunits(
            "project-1",
            dashboard,
            visualization,
            mapper.project_key("project-1"),
        )
    )

    chart_info = _aspect(workunits, ChartInfoClass)
    input_fields = _aspect(workunits, InputFieldsClass)

    # Empty aspects are emitted so a previous run's lineage cannot linger.
    assert chart_info.inputs == []
    assert input_fields.fields == []


def test_dataset_upstreams_restricted_to_field_lineage_tables_when_available() -> None:
    mapper = _mapper(extract_warehouse_lineage=True)
    dashboard = _definition()
    dataset = dashboard.datasets[0]
    fact_table = (
        "urn:li:dataset:(urn:li:dataPlatform:snowflake,sales_db.sales.fact_sales,PROD)"
    )
    dim_table = (
        "urn:li:dataset:(urn:li:dataPlatform:snowflake,sales_db.dims.org_hier,PROD)"
    )
    calendar_table = (
        "urn:li:dataset:(urn:li:dataPlatform:snowflake,sales_db.dims.mcal_day,PROD)"
    )
    # SQL view referenced all three, but only the fact table contributes fields.
    dataset.warehouse_upstream_urns = [fact_table, dim_table, calendar_table]
    dataset.field_warehouse_upstreams = {
        "Revenue": [f"urn:li:schemaField:({fact_table},net_sales_amt)"],
    }

    workunits = list(
        mapper.gen_dataset_workunits(
            "project-1",
            dashboard,
            dataset,
            mapper.project_key("project-1"),
        )
    )

    upstream_lineage = _aspect(workunits, UpstreamLineageClass)
    assert [upstream.dataset for upstream in upstream_lineage.upstreams] == [fact_table]
    assert upstream_lineage.fineGrainedLineages
    # The two filter-only tables were pruned and accounted for.
    assert mapper.report.warehouse_upstreams_pruned_by_field_evidence == 2
    assert mapper.report.warehouse_lineage_edges == 1


@pytest.mark.parametrize(
    "enabled_mapper",
    [
        lambda: _mapper(extract_report_sql_lineage=True),
        lambda: _mapper(extract_warehouse_lineage=True),
    ],
    ids=["report_sql", "warehouse"],
)
def test_report_source_dataset_warehouse_lineage_is_opt_in(
    enabled_mapper: Callable[[], MicroStrategyMapper],
) -> None:
    report_object = MicroStrategyObject.model_validate(
        {"id": "report-1", "name": "Sales Report", "type": "3"}
    )
    source_dataset = DatasetObject.model_validate(
        {"id": "cube-1", "name": "Sales Cube"}
    )
    source_dataset.warehouse_upstream_urns = [
        "urn:li:dataset:(urn:li:dataPlatform:snowflake,sales_db.sales.fact_sales,PROD)"
    ]
    parent_key = _mapper().project_key("project-1")

    default_workunits = list(
        _mapper().gen_report_source_dataset_workunits(
            "project-1",
            report_object,
            source_dataset,
            parent_key,
        )
    )
    enabled_workunits = list(
        enabled_mapper().gen_report_source_dataset_workunits(
            "project-1",
            report_object,
            source_dataset,
            parent_key,
        )
    )

    assert _maybe_aspect(default_workunits, UpstreamLineageClass) is None
    assert _aspect(enabled_workunits, UpstreamLineageClass).upstreams[0].dataset == (
        "urn:li:dataset:(urn:li:dataPlatform:snowflake,sales_db.sales.fact_sales,PROD)"
    )


def test_report_source_dataset_includes_model_fine_grained_lineage() -> None:
    mapper = _mapper()
    report_object = MicroStrategyObject.model_validate(
        {"id": "report-1", "name": "Sales Report", "type": "3"}
    )
    source_dataset = DatasetObject.model_validate(
        {
            "id": "cube-1",
            "name": "Sales Cube",
            "availableObjects": {
                "metrics": [{"id": "metric-1", "name": "Revenue", "type": "metric"}]
            },
        }
    )
    upstream_dataset_urn = (
        "urn:li:dataset:(urn:li:dataPlatform:snowflake,sales_db.sales.fact_sales,PROD)"
    )
    source_dataset.field_warehouse_upstreams = {
        "Revenue": [f"urn:li:schemaField:({upstream_dataset_urn},net_sales_amt)"]
    }

    upstream_lineage = _aspect(
        mapper.gen_report_source_dataset_workunits(
            "project-1",
            report_object,
            source_dataset,
            mapper.project_key("project-1"),
        ),
        UpstreamLineageClass,
    )

    assert [upstream.dataset for upstream in upstream_lineage.upstreams] == [
        upstream_dataset_urn
    ]
    fine_grained_lineages = upstream_lineage.fineGrainedLineages or []
    assert len(fine_grained_lineages) == 1
    assert fine_grained_lineages[0].downstreams == [
        (
            "urn:li:schemaField:"
            "(urn:li:dataset:(urn:li:dataPlatform:microstrategy,"
            "prod.project-1.report-1.cube-1,PROD),Revenue)"
        )
    ]


def test_dataset_workunits_include_model_fine_grained_lineage() -> None:
    mapper = _mapper()
    dashboard = _definition()
    dashboard.datasets[0].metric_enrichments["METRIC-1"] = MetricEnrichment(
        fact_ids=["fact-1"]
    )
    upstream_dataset_urn = (
        "urn:li:dataset:"
        "(urn:li:dataPlatform:snowflake,sales_db.orders.fact_orders,PROD)"
    )
    dashboard.datasets[0].warehouse_upstream_urns = [upstream_dataset_urn]
    index = mapper.lineage.model_lineage_index_from_tables(
        [
            {
                "physicalTable": {
                    "namespace": "SALES_DB",
                    "tablePrefix": "ORDERS",
                    "tableName": "fact_orders",
                },
                "facts": [
                    {
                        "information": {"objectId": "fact-1"},
                        "expression": {"text": "net_sales_amt"},
                    }
                ],
                "attributes": [
                    {
                        "information": {"objectId": "attr-1"},
                        "forms": [
                            {
                                "name": "ID",
                                "expression": {"text": "order_date_id"},
                            }
                        ],
                    }
                ],
            }
        ],
        lambda _: WarehouseLineageContext(
            platform="snowflake",
            env="PROD",
            database="SALES_DB",
            schema="SALES",
        ),
    )
    mapper.attach_model_lineage(dashboard, index)

    workunits = list(
        mapper.gen_dataset_workunits(
            "project-1",
            dashboard,
            dashboard.datasets[0],
            mapper.project_key("project-1"),
        )
    )
    upstream_lineage = _aspect(workunits, UpstreamLineageClass)
    dataset_properties = _aspect(workunits, DatasetPropertiesClass)

    assert [upstream.dataset for upstream in upstream_lineage.upstreams] == [
        upstream_dataset_urn
    ]
    fine_grained_lineages = upstream_lineage.fineGrainedLineages or []
    assert len(fine_grained_lineages) == 2
    downstreams = sorted(
        downstream
        for lineage in fine_grained_lineages
        for downstream in (lineage.downstreams or [])
    )
    microstrategy_dataset_urn = (
        "urn:li:dataset:"
        "(urn:li:dataPlatform:microstrategy,prod.project-1.dash-1.ds-1,PROD)"
    )
    assert downstreams == [
        f"urn:li:schemaField:({microstrategy_dataset_urn},Order Date)",
        f"urn:li:schemaField:({microstrategy_dataset_urn},Revenue)",
    ]
    assert (
        "microstrategyWarehouseUpstreamCount" not in dataset_properties.customProperties
    )
    assert (
        dataset_properties.customProperties["microstrategyModelLineageFieldCount"]
        == "2"
    )


def _model_lineage_workunits(tables: List[Dict[str, object]]) -> List[MetadataWorkUnit]:
    mapper = _mapper()
    dashboard = _definition()
    dashboard.datasets[0].metric_enrichments["METRIC-1"] = MetricEnrichment(
        fact_ids=["fact-1"]
    )
    index = mapper.lineage.model_lineage_index_from_tables(
        tables,
        lambda _: WarehouseLineageContext(
            platform="snowflake",
            env="PROD",
            database="SALES_DB",
            schema="SALES",
        ),
    )
    mapper.attach_model_lineage(dashboard, index)
    return list(
        mapper.gen_dataset_workunits(
            "project-1",
            dashboard,
            dashboard.datasets[0],
            mapper.project_key("project-1"),
        )
    )


def _fact_table(table_name: str) -> Dict[str, object]:
    return {
        "physicalTable": {
            "namespace": "SALES_DB",
            "tablePrefix": "ORDERS",
            "tableName": table_name,
        },
        "facts": [
            {
                "information": {"objectId": "fact-1"},
                "expression": {"text": "net_sales_amt"},
            }
        ],
    }


def test_dataset_without_sql_context_uses_fields_the_model_maps_to_one_table() -> None:
    workunits = _model_lineage_workunits([_fact_table("fact_orders")])

    lineage = _maybe_aspect(workunits, UpstreamLineageClass)
    assert lineage is not None
    fact_orders = "urn:li:dataset:(urn:li:dataPlatform:snowflake,sales_db.orders.fact_orders,PROD)"
    assert [upstream.dataset for upstream in lineage.upstreams] == [fact_orders]
    assert [
        (fine_grained.downstreams, fine_grained.upstreams)
        for fine_grained in lineage.fineGrainedLineages or []
    ] == [
        (
            [
                "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:"
                "microstrategy,prod.project-1.dash-1.ds-1,PROD),Revenue)"
            ],
            [f"urn:li:schemaField:({fact_orders},net_sales_amt)"],
        )
    ]


def test_dataset_without_sql_context_skips_fields_the_model_maps_to_several_tables() -> (
    None
):
    workunits = _model_lineage_workunits(
        [_fact_table("fact_orders"), _fact_table("fact_orders_agg")]
    )

    assert _maybe_aspect(workunits, UpstreamLineageClass) is None


def test_dashboard_properties_include_direct_dependency_summary() -> None:
    mapper = _mapper()
    dashboard = _definition()
    dashboard.dependencies = [
        MicroStrategyObject.model_validate(
            {"id": "metric-1", "name": "Revenue", "type": 4, "subtype": 1024}
        ),
        MicroStrategyObject.model_validate(
            {"id": "attr-1", "name": "Order Date", "type": 12, "subtype": 3072}
        ),
    ]
    dashboard_object = MicroStrategyObject.model_validate(
        {"id": dashboard.id, "name": dashboard.name}
    )

    dashboard_info = _aspect(
        mapper.gen_dashboard_workunits(
            "project-1",
            dashboard_object,
            dashboard,
            mapper.project_key("project-1"),
        ),
        DashboardInfoClass,
    )

    assert dashboard_info.customProperties["microstrategyDirectDependencyCount"] == "2"
    assert (
        '"4": 1'
        in dashboard_info.customProperties["microstrategyDirectDependencyTypeCounts"]
    )
    assert (
        "metric-1" in dashboard_info.customProperties["microstrategyDirectDependencies"]
    )


def test_metric_expression_is_preserved_in_field_json_props() -> None:
    mapper = _mapper()
    dashboard = _definition()
    dashboard.datasets[0].metric_enrichments["METRIC-1"] = MetricEnrichment(
        expression_text="Sum(Revenue)",
        expression_tokens='[{"id": "fact-1", "name": "Revenue Fact", "type": "fact"}]',
        fact_ids=["FACT-1"],
    )

    schema = _aspect(
        mapper.gen_dataset_workunits(
            "project-1",
            dashboard,
            dashboard.datasets[0],
            mapper.project_key("project-1"),
        ),
        SchemaMetadataClass,
    )
    revenue = next(field for field in schema.fields if field.fieldPath == "Revenue")

    assert "microstrategyMetricExpressionText" in (revenue.jsonProps or "")
    assert "Revenue Fact" in (revenue.jsonProps or "")
    # The formula also renders in the field description as a markdown code
    # block, after any human-authored description.
    assert revenue.description is not None
    assert revenue.description.endswith("```\nSum(Revenue)\n```")
    assert "MicroStrategy expression" not in revenue.description


def test_metric_description_without_expression_is_unchanged() -> None:
    mapper = _mapper()
    dashboard = _definition()

    schema = _aspect(
        mapper.gen_dataset_workunits(
            "project-1",
            dashboard,
            dashboard.datasets[0],
            mapper.project_key("project-1"),
        ),
        SchemaMetadataClass,
    )
    revenue = next(field for field in schema.fields if field.fieldPath == "Revenue")

    assert "```" not in (revenue.description or "")


def test_extract_folder_parts_from_search_result_payloads() -> None:
    # getAncestors=true responses carry the folder path as an ancestors array.
    assert extract_folder_parts(
        {
            "ancestors": [
                {"id": "f-1", "name": "Public Objects"},
                {"id": "f-2", "name": "Reports"},
            ]
        }
    ) == [
        FolderPart(name="Public Objects", id="f-1"),
        FolderPart(name="Reports", id="f-2"),
    ]
    assert extract_folder_parts({"location": "/Shared Reports/Finance"}) == [
        FolderPart(name="Shared Reports"),
        FolderPart(name="Finance"),
    ]
    assert extract_folder_parts({"folder": {"path": "/A/B"}}) == [
        FolderPart(name="A"),
        FolderPart(name="B"),
    ]
    assert extract_folder_parts({"name": "no folder info"}) == []
    # Malformed ancestors fall back to location.
    assert extract_folder_parts(
        {"ancestors": ["not-a-dict"], "location": "/Fallback"}
    ) == [FolderPart(name="Fallback")]


def test_gen_folder_containers_chain_and_deepest_folder_parent() -> None:
    mapper = _mapper()
    dashboard_object = MicroStrategyObject.model_validate(
        {"id": "dash-1", "name": "Sales Dashboard", "location": "/A/B"}
    )
    project_urn = mapper.project_key("project-1").as_urn()
    folder_a_key = mapper.folder_key("project-1", "A")
    folder_ab_key = mapper.folder_key("project-1", "A/B")

    workunits = list(mapper.gen_folder_containers("project-1", dashboard_object))
    parents: Dict[str, str] = {}
    for workunit in workunits:
        container = workunit.get_aspect_of_type(ContainerClass)
        if container:
            parents[workunit.get_urn()] = container.container

    assert parents[folder_a_key.as_urn()] == project_urn
    assert parents[folder_ab_key.as_urn()] == folder_a_key.as_urn()
    assert (
        mapper.folder_container_for_dashboard("project-1", dashboard_object)
        == folder_ab_key
    )


def test_gen_folder_containers_emits_each_folder_once() -> None:
    mapper = _mapper()
    first = MicroStrategyObject.model_validate(
        {"id": "dash-1", "name": "Sales", "location": "/A/B"}
    )
    sibling = MicroStrategyObject.model_validate(
        {"id": "dash-2", "name": "Margin", "location": "/A/C"}
    )

    list(mapper.gen_folder_containers("project-1", first))
    urns = {wu.get_urn() for wu in mapper.gen_folder_containers("project-1", sibling)}

    assert urns == {mapper.folder_key("project-1", "A/C").as_urn()}


def test_gen_folder_containers_without_folder_labels_uses_raw_name() -> None:
    # No folder_labels passed (the pre-feature/opt-out case): raw metadata names
    # are used untouched, even though the ancestor id is present and would match.
    mapper = _mapper()
    dashboard_object = MicroStrategyObject.model_validate(
        {
            "id": "dash-1",
            "name": "Sales Dashboard",
            "ancestors": [{"id": "reports-folder-id", "name": "Reports"}],
        }
    )
    raw_key = mapper.folder_key("project-1", "Reports")

    workunits = list(mapper.gen_folder_containers("project-1", dashboard_object))
    names = _container_names(workunits)

    assert names[raw_key.as_urn()] == "Reports"
    assert (
        mapper.folder_container_for_dashboard("project-1", dashboard_object) == raw_key
    )


def test_gen_folder_containers_resolves_predefined_folder_label_everywhere() -> None:
    # The resolved label must feed pattern matching, container identity, AND
    # display name identically -- not just the display name.
    mapper = _mapper(folder_pattern={"deny": ["^Reports$"]})
    dashboard_object = MicroStrategyObject.model_validate(
        {
            "id": "dash-1",
            "name": "Sales Dashboard",
            "ancestors": [
                {"id": "public-objects-id", "name": "Public Objects"},
                {"id": "reports-folder-id", "name": "Reports"},
            ],
        }
    )
    # Keys are normalized ids; the ancestor payload's casing must not matter.
    folder_labels = PredefinedFolderResolution(
        labels={"REPORTS-FOLDER-ID": "Shared Reports"}, hidden_ids=set()
    )
    resolved_key = mapper.folder_key("project-1", "Public Objects/Shared Reports")
    raw_key = mapper.folder_key("project-1", "Public Objects/Reports")

    workunits = list(
        mapper.gen_folder_containers(
            "project-1", dashboard_object, predefined_folders=folder_labels
        )
    )
    names = _container_names(workunits)

    # Container identity uses the resolved name, not the raw one.
    assert resolved_key.as_urn() in names
    assert raw_key.as_urn() not in names
    assert names[resolved_key.as_urn()] == "Shared Reports"
    # folder_pattern matched against the resolved name ("Shared Reports"), so the
    # deny rule targeting the raw name ("Reports") no longer applies.
    assert (
        mapper.folder_container_for_dashboard(
            "project-1", dashboard_object, predefined_folders=folder_labels
        )
        == resolved_key
    )


def test_metric_glossary_term_mapping_attaches_term_to_schema_field() -> None:
    mapper = _mapper(
        metric_glossary_term_mapping={"Revenue": "urn:li:glossaryTerm:Revenue"}
    )
    dashboard = _definition()

    schema = _aspect(
        mapper.gen_dataset_workunits(
            "project-1",
            dashboard,
            dashboard.datasets[0],
            mapper.project_key("project-1"),
        ),
        SchemaMetadataClass,
    )
    revenue = next(field for field in schema.fields if field.fieldPath == "Revenue")

    assert revenue.glossaryTerms is not None
    assert [term.urn for term in revenue.glossaryTerms.terms] == [
        "urn:li:glossaryTerm:Revenue"
    ]


def _compound_grid_definition() -> DashboardDefinition:
    """Single-page compound grid: two family datasets plus a combined one,
    column groups named by family, one derived metric per group."""
    return DashboardDefinition.from_api_response(
        object_id="dash-grid",
        object_name="Sales Overview",
        response={
            "definition": {
                "datasets": [
                    {
                        "id": "ds-store",
                        "name": "STORE SALES WTD",
                        "availableObjects": {
                            "metrics": [
                                {"id": "M100", "name": "Net Amount"},
                                {"id": "M200", "name": "Store Plan Amt"},
                            ],
                            "attributes": [
                                {
                                    "id": "A100",
                                    "name": "Region Number",
                                    "forms": [{"id": "F100", "name": "NUMBER"}],
                                }
                            ],
                        },
                    },
                    {
                        "id": "ds-web",
                        "name": "WEB SALES WTD",
                        "availableObjects": {
                            "metrics": [
                                {"id": "M100", "name": "Net Amount"},
                                {"id": "M300", "name": "Web Plan Amt"},
                            ],
                            "attributes": [
                                {
                                    "id": "A100",
                                    "name": "Region Number",
                                    "forms": [{"id": "F100", "name": "NUMBER"}],
                                }
                            ],
                        },
                    },
                    {
                        "id": "ds-combined",
                        "name": "COMBINED TOTALS WTD",
                        "availableObjects": {
                            "metrics": [
                                {"id": "M100", "name": "Net Amount"},
                                {"id": "M200", "name": "Store Plan Amt"},
                                {"id": "M300", "name": "Web Plan Amt"},
                            ],
                            "attributes": [
                                {
                                    "id": "A100",
                                    "name": "Region Number",
                                    "forms": [{"id": "F100", "name": "NUMBER"}],
                                }
                            ],
                        },
                    },
                ],
                "chapters": [
                    {
                        "key": "ch-1",
                        "name": "SALES",
                        "pages": [
                            {
                                "key": "pg-wtd",
                                "name": "WTD",
                                "visualizations": [
                                    {
                                        "key": "viz-wtd",
                                        "name": "Sales WTD",
                                        "visualizationType": "compound_grid",
                                        "runtimeDefinition": {
                                            "definition": {
                                                "grid": {
                                                    "columnSets": [
                                                        {
                                                            "key": "cs-store",
                                                            "name": "STORE",
                                                            "columns": [
                                                                {
                                                                    "type": "templateMetrics",
                                                                    "elements": [
                                                                        {
                                                                            "type": "metric",
                                                                            "id": "M100",
                                                                            "name": "Net Amount",
                                                                        },
                                                                        {
                                                                            "type": "metric",
                                                                            "id": "M200",
                                                                            "name": "Store Plan Amt",
                                                                        },
                                                                        {
                                                                            "type": "metric",
                                                                            "id": "D100",
                                                                            "name": "Pct To Plan",
                                                                            "derived": True,
                                                                            "dataType": "double",
                                                                        },
                                                                    ],
                                                                }
                                                            ],
                                                        },
                                                        {
                                                            "key": "cs-web",
                                                            "name": "WEB",
                                                            "columns": [
                                                                {
                                                                    "type": "templateMetrics",
                                                                    "elements": [
                                                                        {
                                                                            "type": "metric",
                                                                            "id": "M100",
                                                                            "name": "Net Amount",
                                                                        },
                                                                        {
                                                                            "type": "metric",
                                                                            "id": "M300",
                                                                            "name": "Web Plan Amt",
                                                                        },
                                                                        {
                                                                            "type": "metric",
                                                                            "id": "D200",
                                                                            "name": "Pct To Plan",
                                                                            "derived": True,
                                                                            "dataType": "double",
                                                                        },
                                                                    ],
                                                                }
                                                            ],
                                                        },
                                                        {
                                                            "key": "cs-total",
                                                            "name": "COMBINED",
                                                            "columns": [
                                                                {
                                                                    "type": "templateMetrics",
                                                                    "elements": [
                                                                        {
                                                                            "type": "metric",
                                                                            "id": "M100",
                                                                            "name": "Net Amount",
                                                                        },
                                                                        {
                                                                            "type": "metric",
                                                                            "id": "D300",
                                                                            "name": "Pct To Plan",
                                                                            "derived": True,
                                                                            "dataType": "double",
                                                                        },
                                                                    ],
                                                                }
                                                            ],
                                                        },
                                                    ]
                                                }
                                            }
                                        },
                                    }
                                ],
                            }
                        ],
                    }
                ],
            }
        },
    )


def test_derived_metrics_become_tagged_schema_fields() -> None:
    mapper = _mapper()
    dashboard = _compound_grid_definition()
    mapper.attach_derived_metrics(dashboard)
    parent_key = mapper.project_key("project-1")

    store = next(ds for ds in dashboard.datasets if ds.id == "ds-store")
    combined = next(ds for ds in dashboard.datasets if ds.id == "ds-combined")
    assert list(store.derived_metrics) == ["D100"]
    assert list(combined.derived_metrics) == ["D300"]

    workunits = list(
        mapper.gen_dataset_workunits("project-1", dashboard, store, parent_key)
    )
    schema = _aspect(workunits, SchemaMetadataClass)
    fields = {field.fieldPath: field for field in schema.fields}

    derived_field = fields["Pct To Plan"]
    assert _tag_urns(derived_field) == {MEASURE_TAG_URN, DERIVED_TAG_URN}
    assert derived_field.description is not None
    assert "'STORE' column group" in derived_field.description
    assert "'Sales WTD'" in derived_field.description
    derived_props = json.loads(derived_field.jsonProps or "{}")
    assert derived_props["microstrategyObjectType"] == "derivedMetric"
    assert derived_props["microstrategyColumnGroup"] == "STORE"
    assert derived_props["microstrategyObjectId"] == "D100"
    # Catalog members of a bound group carry the group name too.
    catalog_props = json.loads(fields["Store Plan Amt"].jsonProps or "{}")
    assert catalog_props["microstrategyColumnGroup"] == "STORE"
    assert mapper.report.derived_metric_fields_scanned == 1


def test_derived_metric_never_shadows_catalog_object() -> None:
    mapper = _mapper()
    dashboard = _compound_grid_definition()
    # Mark a real catalog metric as derived in the grid payload: the catalog
    # field must win and no derived spec may be attached for that id.
    visualization = dashboard.visualizations[0]
    for column_set in visualization.column_sets:
        for metric in column_set.metrics:
            if metric.id == "M200":
                metric.derived = True
    mapper.attach_derived_metrics(dashboard)

    store = next(ds for ds in dashboard.datasets if ds.id == "ds-store")
    assert "M200" not in store.derived_metrics


def test_chart_input_fields_include_derived_metrics() -> None:
    mapper = _mapper()
    dashboard = _compound_grid_definition()
    mapper.attach_derived_metrics(dashboard)
    parent_key = mapper.project_key("project-1")

    workunits = list(
        mapper.gen_chart_workunits(
            "project-1", dashboard, dashboard.visualizations[0], parent_key
        )
    )
    chart_info = _aspect(workunits, ChartInfoClass)
    assert len(chart_info.inputs or []) == 3

    input_fields = _aspect(workunits, InputFieldsClass)
    field_paths = {
        input_field.schemaField.fieldPath
        for input_field in input_fields.fields
        if input_field.schemaField
    }
    # Displayed names are qualified by column group so the UI never treats
    # the per-group copies of one catalog object as the same column.
    assert "STORE.Pct To Plan" in field_paths
    assert {
        "STORE.Net Amount",
        "WEB.Net Amount",
        "COMBINED.Net Amount",
    } <= field_paths

    # The urn keeps the dataset's real (unqualified) field path so column
    # lineage joins are unaffected by the display renaming.
    store_entry = next(
        input_field
        for input_field in input_fields.fields
        if input_field.schemaField
        and input_field.schemaField.fieldPath == "STORE.Net Amount"
    )
    assert store_entry.schemaFieldUrn.endswith(",Net Amount)")
    assert store_entry.schemaField is not None
    assert store_entry.schemaField.description is not None
    assert store_entry.schemaField.description.startswith("**STORE** - STORE SALES WTD")

    column_groups = {
        prop: value for prop, value in (chart_info.customProperties or {}).items()
    }
    groups = json.loads(column_groups["microstrategyColumnGroups"])
    assert groups["STORE"]["dataset"] == "STORE SALES WTD"
    assert groups["COMBINED"]["dataset"] == "COMBINED TOTALS WTD"
    assert "Pct To Plan" in groups["WEB"]["metrics"]


def test_metric_formula_lineage_is_opt_in_and_emits_sibling_edges() -> None:
    def build_dashboard() -> DashboardDefinition:
        dashboard = DashboardDefinition.from_api_response(
            object_id="dash-1",
            object_name="Growth",
            response={
                "definition": {
                    "datasets": [
                        {
                            "id": "ds-1",
                            "name": "Growth Cube",
                            "availableObjects": {
                                "metrics": [
                                    {"id": "M1", "name": "Net Amount"},
                                    {"id": "M2", "name": "Net Amount LY"},
                                    {"id": "M3", "name": "Growth Pct"},
                                ],
                                "attributes": [],
                            },
                        }
                    ],
                }
            },
        )
        dashboard.datasets[0].metric_enrichments["M3"] = MetricEnrichment(
            expression_text=(
                "(({Net Amount} - {Net Amount LY}) / Abs({Net Amount LY})) "
                "* 100 + {Net Amount PY}"
            )
        )
        return dashboard

    disabled_mapper = _mapper()
    dashboard = build_dashboard()
    workunits = list(
        disabled_mapper.gen_dataset_workunits(
            "project-1",
            dashboard,
            dashboard.datasets[0],
            disabled_mapper.project_key("project-1"),
        )
    )
    assert _maybe_aspect(workunits, UpstreamLineageClass) is None

    enabled_mapper = _mapper(extract_metric_formula_lineage=True)
    dashboard = build_dashboard()
    workunits = list(
        enabled_mapper.gen_dataset_workunits(
            "project-1",
            dashboard,
            dashboard.datasets[0],
            enabled_mapper.project_key("project-1"),
        )
    )
    upstream_lineage = _aspect(workunits, UpstreamLineageClass)
    assert upstream_lineage.upstreams == []
    fine_grained = upstream_lineage.fineGrainedLineages or []
    assert len(fine_grained) == 1
    assert fine_grained[0].downstreams is not None
    assert fine_grained[0].downstreams[0].endswith("Growth Pct)")
    assert fine_grained[0].upstreams is not None
    assert {urn.split(",")[-1] for urn in fine_grained[0].upstreams} == {
        "Net Amount)",
        "Net Amount LY)",
    }
    # {Net Amount PY} resolves to no sibling field and is counted, not guessed.
    assert enabled_mapper.report.metric_formula_refs_unresolved == 1
    assert enabled_mapper.report.metric_formula_lineage_edges == 1


def _three_family_dashboard(
    visualizations: "list[dict]",  # raw viz dicts placed on one page
) -> DashboardDefinition:
    def dataset(dataset_id: str, name: str, plan_metric_id: str) -> dict:
        return {
            "id": dataset_id,
            "name": name,
            "availableObjects": {
                "metrics": [
                    {"id": "M100", "name": "Net Amount"},
                    {"id": plan_metric_id, "name": f"{name} Plan"},
                ],
                "attributes": [],
            },
        }

    return DashboardDefinition.from_api_response(
        object_id="dash-fam",
        object_name="Families",
        response={
            "definition": {
                "datasets": [
                    dataset("ds-alpha", "ALPHA SALES", "M201"),
                    dataset("ds-beta", "BETA SALES", "M202"),
                    dataset("ds-gamma", "GAMMA SALES", "M203"),
                ],
                "chapters": [
                    {
                        "key": "ch-1",
                        "name": "MAIN",
                        "pages": [
                            {
                                "key": "pg-1",
                                "name": "SUMMARY",
                                "visualizations": visualizations,
                            }
                        ],
                    }
                ],
            }
        },
    )


def _grid_viz(key: str, name: str, column_sets: "list[dict]") -> dict:
    return {
        "key": key,
        "name": name,
        "visualizationType": "compound_grid",
        "runtimeDefinition": {"definition": {"grid": {"columnSets": column_sets}}},
    }


def _metrics_column(elements: "list[dict]") -> "list[dict]":
    return [{"type": "templateMetrics", "elements": elements}]


def test_derived_metric_falls_back_to_the_visualizations_only_bound_dataset() -> None:
    # "ALPHA" binds by name; "ZZZ" matches nothing and stays unbound, so its
    # derived metric attaches through the visualization's single bound
    # dataset instead of being dropped.
    mapper = _mapper()
    dashboard = _three_family_dashboard(
        [
            _grid_viz(
                "viz-1",
                "Family Overview",
                [
                    {
                        "key": "cs-alpha",
                        "name": "ALPHA",
                        "columns": _metrics_column(
                            [
                                {"type": "metric", "id": "M201", "name": "ALPHA Plan"},
                            ]
                        ),
                    },
                    {
                        "key": "cs-zzz",
                        "name": "ZZZ",
                        "columns": _metrics_column(
                            [
                                {
                                    "type": "metric",
                                    "id": "D900",
                                    "name": "Mystery Pct",
                                    "derived": True,
                                },
                            ]
                        ),
                    },
                ],
            )
        ]
    )
    mapper.attach_derived_metrics(dashboard)

    alpha = next(ds for ds in dashboard.datasets if ds.id == "ds-alpha")
    assert list(alpha.derived_metrics) == ["D900"]
    assert mapper.report.derived_metrics_unattached == 0


def test_derived_metric_falls_back_to_the_named_dataset_ignoring_case() -> None:
    mapper = _mapper()
    visualization = _grid_viz(
        "viz-1",
        "Family Overview",
        [
            {
                "key": "cs-zzz",
                "name": "ZZZ",
                "columns": _metrics_column(
                    [
                        {
                            "type": "metric",
                            "id": "D900",
                            "name": "Mystery Pct",
                            "derived": True,
                        },
                    ]
                ),
            },
        ],
    )
    visualization["datasets"] = [{"id": "DS-ALPHA"}]
    dashboard = _three_family_dashboard([visualization])
    mapper.attach_derived_metrics(dashboard)

    alpha = next(ds for ds in dashboard.datasets if ds.id == "ds-alpha")
    assert list(alpha.derived_metrics) == ["D900"]


def test_derived_metric_without_any_binding_is_counted_not_dropped() -> None:
    mapper = _mapper()
    dashboard = _three_family_dashboard(
        [
            _grid_viz(
                "viz-1",
                "Family Overview",
                [
                    {
                        "key": "cs-zzz",
                        "name": "ZZZ",
                        "columns": _metrics_column(
                            [
                                {
                                    "type": "metric",
                                    "id": "D900",
                                    "name": "Mystery Pct",
                                    "derived": True,
                                },
                            ]
                        ),
                    },
                ],
            )
        ]
    )
    mapper.attach_derived_metrics(dashboard)

    assert all(not ds.derived_metrics for ds in dashboard.datasets)
    assert mapper.report.derived_metrics_unattached == 1


def test_derived_metric_without_id_is_counted_not_dropped() -> None:
    mapper = _mapper()
    dashboard = _three_family_dashboard(
        [
            _grid_viz(
                "viz-1",
                "Family Overview",
                [
                    {
                        "key": "cs-alpha",
                        "name": "ALPHA",
                        "columns": _metrics_column(
                            [
                                {
                                    "type": "metric",
                                    "name": "No Id Pct",
                                    "derived": True,
                                },
                            ]
                        ),
                    },
                ],
            )
        ]
    )
    mapper.attach_derived_metrics(dashboard)

    assert all(not ds.derived_metrics for ds in dashboard.datasets)
    assert mapper.report.derived_metrics_unattached == 1


def test_duplicate_derived_id_across_visualizations_keeps_first_provenance() -> None:
    column_sets = [
        {
            "key": "cs-alpha",
            "name": "ALPHA",
            "columns": _metrics_column(
                [
                    {"type": "metric", "id": "M201", "name": "ALPHA Plan"},
                    {
                        "type": "metric",
                        "id": "D900",
                        "name": "Alpha Pct",
                        "derived": True,
                    },
                ]
            ),
        }
    ]
    mapper = _mapper()
    dashboard = _three_family_dashboard(
        [
            _grid_viz("viz-1", "First Viz", column_sets),
            _grid_viz("viz-2", "Second Viz", column_sets),
        ]
    )
    mapper.attach_derived_metrics(dashboard)

    alpha = next(ds for ds in dashboard.datasets if ds.id == "ds-alpha")
    assert list(alpha.derived_metrics) == ["D900"]
    assert alpha.derived_metrics["D900"].source_visualization_name == "First Viz"


def test_static_only_column_sets_bind_by_name_without_derived_fields() -> None:
    mapper = _mapper()
    dashboard = _three_family_dashboard(
        [
            {
                "key": "viz-1",
                "name": "Family Overview",
                "visualizationType": "compound_grid",
                "columnSets": [{"key": "cs-alpha", "name": "ALPHA"}],
            }
        ]
    )
    mapper.attach_derived_metrics(dashboard)
    assert all(not ds.derived_metrics for ds in dashboard.datasets)

    inputs = mapper.lineage.visualization_inputs(
        "project-1", dashboard, dashboard.visualizations[0]
    )
    assert len(inputs) == 1
    assert "ds-alpha" in inputs[0]


def test_gen_folder_containers_hides_system_folders() -> None:
    # The project root folder and "Public Objects" never appear in Strategy
    # Web; children re-parent to the nearest kept ancestor.
    mapper = _mapper()
    dashboard_object = MicroStrategyObject.model_validate(
        {
            "id": "dash-1",
            "name": "Sales Dashboard",
            "ancestors": [
                {"id": "project-root-id", "name": "Analytics"},
                {"id": "public-objects-id", "name": "Public Objects"},
                {"id": "reports-folder-id", "name": "Reports"},
                {"id": "finance-folder-id", "name": "Finance"},
            ],
        }
    )
    resolution = PredefinedFolderResolution(
        labels={"REPORTS-FOLDER-ID": "Shared Reports"},
        hidden_ids={"PROJECT-ROOT-ID", "PUBLIC-OBJECTS-ID"},
    )

    workunits = list(
        mapper.gen_folder_containers(
            "project-1", dashboard_object, predefined_folders=resolution
        )
    )
    names = set(_container_names(workunits).values())
    assert names == {"Shared Reports", "Finance"}

    parent_key = mapper.folder_container_for_dashboard(
        "project-1", dashboard_object, predefined_folders=resolution
    )
    assert parent_key == mapper.folder_key("project-1", "Shared Reports/Finance")


def _dataset_object(subtype: str, ancestors: "list[dict]") -> MicroStrategyObject:
    return MicroStrategyObject.model_validate(
        {
            "id": "ds-1",
            "name": "Sales Cube",
            "type": "3",
            "subtype": subtype,
            "owner": {"username": "cube_owner"},
            "ancestors": ancestors,
        }
    )


def test_dataset_external_url_opens_the_dataset_object_for_reports() -> None:
    # A report used as a dossier dataset is its own Library-openable object;
    # "View in MicroStrategy" must land on it, not on the dossier.
    mapper = _mapper()
    dashboard = _definition()
    dataset = dashboard.datasets[0]
    report_backed = _dataset_object("768", [{"id": "f-1", "name": "Shared Reports"}])

    properties = _aspect(
        mapper.gen_dataset_workunits(
            "project-1",
            dashboard,
            dataset,
            mapper.project_key("project-1"),
            dataset_object=report_backed,
        ),
        DatasetPropertiesClass,
    )

    assert properties.externalUrl == (
        "https://mstr.example.com/MicroStrategyLibrary/app/project-1/ds-1"
    )
    assert properties.customProperties["microstrategyObjectSubtype"] == "768"
    assert properties.customProperties["microstrategyOwner"] == "cube_owner"


def test_dataset_external_url_falls_back_to_parent_for_cubes_and_unknowns() -> None:
    # Library has no viewer for intelligent/super cubes, and a dataset whose
    # object info could not be fetched keeps today's behaviour.
    mapper = _mapper()
    dashboard = _definition()
    dataset = dashboard.datasets[0]
    parent_url = "https://mstr.example.com/MicroStrategyLibrary/app/project-1/dash-1"

    cube = _dataset_object("776", [{"id": "f-1", "name": "Shared Reports"}])
    assert (
        mapper.dataset_external_url("project-1", dashboard.id, dataset, cube)
        == parent_url
    )
    assert (
        mapper.dataset_external_url("project-1", dashboard.id, dataset, None)
        == parent_url
    )
    properties = _aspect(
        mapper.gen_dataset_workunits(
            "project-1", dashboard, dataset, mapper.project_key("project-1")
        ),
        DatasetPropertiesClass,
    )
    assert properties.externalUrl == parent_url


@pytest.mark.parametrize(
    ("subtype", "view_media", "expected"),
    [
        ("14081", None, "Document"),
        ("14081", 1073741827, "Document"),
        # A dossier search hit carries the same subtype; its viewMedia flags
        # (bits 30 and 29 set) are what tell it apart.
        ("14081", 1879072805, "Dossier"),
        ("14080", None, "Dossier"),
        ("14080", 1073741827, "Dossier"),
        (None, None, "Dossier"),
    ],
)
def test_dashboard_subtype_follows_microstrategy_object_subtype(
    subtype: Optional[str], view_media: Optional[int], expected: str
) -> None:
    # Documents and dossiers share object type 55 and subtype 14081; the
    # subtype plus the search result's viewMedia is what tells a business
    # user which kind of object they are looking at.
    mapper = _mapper()
    dashboard = _definition()
    dashboard_object = MicroStrategyObject.model_validate(
        {
            "id": dashboard.id,
            "name": dashboard.name,
            "type": "55",
            "subtype": subtype,
            "viewMedia": view_media,
        }
    )

    sub_types = _aspect(
        mapper.gen_dashboard_workunits(
            "project-1",
            dashboard_object,
            dashboard,
            mapper.project_key("project-1"),
        ),
        SubTypesClass,
    )

    assert sub_types.typeNames == [expected]


@pytest.mark.parametrize(
    ("subtype", "expected"),
    [("776", "Cube"), ("779", "Cube"), ("768", "MicroStrategy Dataset")],
)
def test_dataset_subtype_is_cube_for_intelligent_and_super_cubes(
    subtype: str, expected: str
) -> None:
    mapper = _mapper()
    dashboard = _definition()
    dataset_object = _dataset_object(subtype, [{"id": "f-1", "name": "Shared Reports"}])

    sub_types = _aspect(
        mapper.gen_dataset_workunits(
            "project-1",
            dashboard,
            dashboard.datasets[0],
            mapper.project_key("project-1"),
            dataset_object=dataset_object,
        ),
        SubTypesClass,
    )

    assert sub_types.typeNames == [expected]


def test_dataset_subtype_stays_dataset_without_object_info() -> None:
    # Without the subtype a cube and a report cannot be told apart, so the
    # pre-lookup subtype is kept rather than guessed.
    mapper = _mapper()
    dashboard = _definition()

    sub_types = _aspect(
        mapper.gen_dataset_workunits(
            "project-1",
            dashboard,
            dashboard.datasets[0],
            mapper.project_key("project-1"),
        ),
        SubTypesClass,
    )

    assert sub_types.typeNames == ["MicroStrategy Dataset"]


def test_report_source_dataset_subtype_is_cube_when_the_report_reads_a_cube() -> None:
    mapper = _mapper()
    report_object = MicroStrategyObject.model_validate(
        {"id": "report-1", "name": "Sales Report", "type": "3"}
    )
    source_dataset = DatasetObject.model_validate(
        {
            "id": "cube-1",
            "name": "Sales Cube",
            "availableObjects": {"metrics": [{"id": "metric-1", "name": "Revenue"}]},
        }
    )
    cube = _dataset_object("776", [{"id": "f-1", "name": "Shared Reports"}])

    sub_types = _aspect(
        mapper.gen_report_source_dataset_workunits(
            "project-1",
            report_object,
            source_dataset,
            mapper.project_key("project-1"),
            dataset_object=cube,
        ),
        SubTypesClass,
    )

    assert sub_types.typeNames == ["Cube"]


def test_folder_path_is_the_project_then_the_visible_folders() -> None:
    # The path a user navigates in Strategy Web: the project, then the
    # folders the browse path shows. folder_pattern re-parents containers;
    # it must not move an object's path.
    mapper = _mapper(folder_pattern={"deny": ["^Shared Reports$"]})
    filed = _dataset_object(
        "768",
        [
            {"id": "project-root-id", "name": "Sales_Project"},
            {"id": "public-objects-id", "name": "Public Objects"},
            {"id": "reports-folder-id", "name": "Reports"},
            {"id": "f-finance", "name": "Finance"},
            {"id": "f-close", "name": "Monthly Close"},
        ],
    )
    resolution = PredefinedFolderResolution(
        labels={"REPORTS-FOLDER-ID": "Shared Reports"},
        hidden_ids={"PROJECT-ROOT-ID", "PUBLIC-OBJECTS-ID"},
    )

    assert (
        mapper.folder_path("Sales_Project", filed, resolution)
        == "Sales_Project/Shared Reports/Finance/Monthly Close"
    )
    # Without predefined-folder resolution the raw hierarchy is the path,
    # exactly as the browse path then shows it.
    assert (
        mapper.folder_path("Sales_Project", filed, None)
        == "Sales_Project/Sales_Project/Public Objects/Reports/Finance/Monthly Close"
    )
    # Filed in the hidden project root: the bare project name. No ancestry
    # at all: no path, so a caller can tell the two apart.
    in_root = _dataset_object(
        "768", [{"id": "project-root-id", "name": "Sales_Project"}]
    )
    assert mapper.folder_path("Sales_Project", in_root, resolution) == "Sales_Project"
    assert (
        mapper.folder_path("Sales_Project", _dataset_object("768", []), resolution)
        is None
    )


def test_dataset_folder_parent_key_uses_own_ancestors_with_folder_labels() -> None:
    # The dataset's own ancestry (one folder deeper than the dossier) drives
    # its browse path, with the same predefined-folder relabelling and
    # system-folder hiding the dossier path gets.
    mapper = _mapper()
    dossier_key = mapper.folder_key("project-1", "Shared Reports/SALES PLAN VARIANCE")
    dataset_object = _dataset_object(
        "768",
        [
            {"id": "project-root-id", "name": "Sales_Project"},
            {"id": "public-objects-id", "name": "Public Objects"},
            {"id": "reports-folder-id", "name": "Reports"},
            {"id": "f-plan", "name": "SALES PLAN VARIANCE"},
            {"id": "f-retail", "name": "STORE SALES"},
        ],
    )
    resolution = PredefinedFolderResolution(
        labels={"REPORTS-FOLDER-ID": "Shared Reports"},
        hidden_ids={"PROJECT-ROOT-ID", "PUBLIC-OBJECTS-ID"},
    )

    parent_key = mapper.dataset_folder_parent_key(
        "project-1", dataset_object, dossier_key, resolution
    )

    assert parent_key == mapper.folder_key(
        "project-1", "Shared Reports/SALES PLAN VARIANCE/STORE SALES"
    )
    names = set(
        _container_names(
            mapper.gen_folder_containers(
                "project-1", dataset_object, predefined_folders=resolution
            )
        ).values()
    )
    assert names == {"Shared Reports", "SALES PLAN VARIANCE", "STORE SALES"}


def test_dataset_folder_parent_key_falls_back_without_ancestors() -> None:
    mapper = _mapper()
    dossier_key = mapper.folder_key("project-1", "Shared Reports/Finance")

    assert (
        mapper.dataset_folder_parent_key("project-1", None, dossier_key) == dossier_key
    )
    assert (
        mapper.dataset_folder_parent_key(
            "project-1", _dataset_object("768", []), dossier_key
        )
        == dossier_key
    )


def _compound_grid_report_definition() -> DashboardDefinition:
    """Mirror of a live compound grid: two ungrouped row attributes (one with
    a second form the grid does not show), three column groups bound to three
    per-family datasets, one metric renamed in the dossier, one derived."""

    def dataset(dataset_id: str, name: str, plan_id: str, plan_name: str) -> dict:
        return {
            "id": dataset_id,
            "name": name,
            "availableObjects": {
                "metrics": [
                    {"id": "M-NET", "name": "Net Sales Amt"},
                    {"id": plan_id, "name": plan_name},
                ],
                "attributes": [
                    {
                        "id": "A-REGION",
                        "name": "Region Number",
                        "forms": [{"id": "F-REGION-NUM", "name": "NUMBER"}],
                    },
                    {
                        "id": "A-DISTRICT",
                        "name": "District Number",
                        "forms": [
                            {"id": "F-DISTRICT-NUM", "name": "NUMBER"},
                            {"id": "F-DISTRICT-DESC", "name": "DESC"},
                        ],
                    },
                ],
            },
        }

    def attribute_unit(attribute_id: str, name: str, form_id: str) -> dict:
        return {
            "type": "attribute",
            "id": attribute_id,
            "name": name,
            "forms": [{"id": form_id, "name": "NUMBER"}],
        }

    def group(
        key: str, name: str, plan_id: str, plan_header: str, derived_id: str
    ) -> dict:
        return {
            "key": key,
            "name": name,
            "columns": _metrics_column(
                [
                    {"type": "metric", "id": "M-NET", "name": "Net Sales Amt"},
                    {"type": "metric", "id": plan_id, "name": plan_header},
                    {
                        "type": "metric",
                        "id": derived_id,
                        "name": f"{name[:3]} % PLN",
                        "derived": True,
                    },
                ]
            ),
        }

    return DashboardDefinition.from_api_response(
        object_id="dash-compound",
        object_name="Store Sales To Plan",
        response={
            "definition": {
                "datasets": [
                    dataset(
                        "ds-retail",
                        "RETAIL SALES YESTERDAY",
                        "M-RTL-PLAN",
                        "Store Sales % Plan",
                    ),
                    dataset(
                        "ds-service",
                        "SERVICE SALES YESTERDAY",
                        "M-SRVC-PLAN",
                        "SRVC PLAN $",
                    ),
                    dataset(
                        "ds-total",
                        "TOTAL SALES-YESTERDAY",
                        "M-TOT-PLAN",
                        "TOTAL PLAN",
                    ),
                ],
                "chapters": [
                    {
                        "key": "ch-1",
                        "pages": [
                            {
                                "key": "pg-yesterday",
                                "name": "YESTERDAY",
                                "visualizations": [
                                    {
                                        "key": "viz-yesterday",
                                        "name": "Store Sales Yesterday",
                                        "visualizationType": "compound_grid",
                                        "runtimeDefinition": {
                                            "definition": {
                                                "grid": {
                                                    "rows": [
                                                        attribute_unit(
                                                            "A-REGION",
                                                            "Region Number",
                                                            "F-REGION-NUM",
                                                        ),
                                                        attribute_unit(
                                                            "A-DISTRICT",
                                                            "District Number",
                                                            "F-DISTRICT-NUM",
                                                        ),
                                                    ],
                                                    "columns": [],
                                                    "columnSets": [
                                                        # The dossier renamed this metric's header.
                                                        group(
                                                            "cs-retail",
                                                            "RETAIL",
                                                            "M-RTL-PLAN",
                                                            "Store Sales Plan $",
                                                            "D-SALES",
                                                        ),
                                                        group(
                                                            "cs-service",
                                                            "SERVICE",
                                                            "M-SRVC-PLAN",
                                                            "SRVC PLAN $",
                                                            "D-SRVC",
                                                        ),
                                                        group(
                                                            "cs-total",
                                                            "TOTAL SALES",
                                                            "M-TOT-PLAN",
                                                            "TOTAL PLAN",
                                                            "D-TOT",
                                                        ),
                                                    ],
                                                }
                                            }
                                        },
                                    }
                                ],
                            }
                        ],
                    }
                ],
            }
        },
    )


def _compound_grid_input_fields(mapper: MicroStrategyMapper) -> InputFieldsClass:
    dashboard = _compound_grid_report_definition()
    mapper.attach_derived_metrics(dashboard)
    workunits = list(
        mapper.gen_chart_workunits(
            "project-1",
            dashboard,
            dashboard.visualizations[0],
            mapper.project_key("project-1"),
        )
    )
    chart_info = _aspect(workunits, ChartInfoClass)
    assert len(chart_info.inputs or []) == 3
    return _aspect(workunits, InputFieldsClass)


def test_ungrouped_grid_attributes_carry_no_group_prefix_or_form_suffix() -> None:
    # (a) row attributes sit outside every column group, so no "RETAIL."
    # prefix; (b) the grid shows one form, so no ".NUMBER" suffix either.
    input_fields = _compound_grid_input_fields(_mapper())
    by_display = {
        field.schemaField.fieldPath: field
        for field in input_fields.fields
        if field.schemaField
    }

    assert "Region Number" in by_display
    assert "District Number" in by_display
    assert not any(name.endswith(".NUMBER") for name in by_display)
    assert not any(
        name.endswith("Region Number") and name != "Region Number"
        for name in by_display
    )
    # Each ungrouped header is attributed to one dataset (the leftmost
    # group's), and the urn keeps the dataset's real field path - which for a
    # single-form attribute is now the bare name, matching the header.
    assert by_display["Region Number"].schemaFieldUrn.endswith(
        "dash-compound.ds-retail,PROD),Region Number)"
    )
    # Only the displayed form of the two-form attribute is a chart input.
    district_urns = [
        field.schemaFieldUrn
        for field in input_fields.fields
        if "District Number" in field.schemaFieldUrn
    ]
    assert district_urns == [
        by_display["District Number"].schemaFieldUrn,
    ]
    assert district_urns[0].endswith(",District Number.NUMBER)")


def test_grouped_metrics_keep_group_prefix_and_use_grid_header_alias() -> None:
    # (c) the grid header wins over the catalog metric name, with the catalog
    # name retained in the description and jsonProps; genuinely grouped
    # metrics keep the "GROUP.name" style.
    input_fields = _compound_grid_input_fields(_mapper())
    by_display = {
        field.schemaField.fieldPath: field
        for field in input_fields.fields
        if field.schemaField
    }

    assert "RETAIL.Net Sales Amt" in by_display
    assert "SERVICE.Net Sales Amt" in by_display
    assert "TOTAL SALES.Net Sales Amt" in by_display
    aliased = by_display["RETAIL.Store Sales Plan $"]
    assert "RETAIL.Store Sales % Plan" not in by_display
    assert aliased.schemaFieldUrn.endswith(
        "dash-compound.ds-retail,PROD),Store Sales % Plan)"
    )
    assert aliased.schemaField is not None
    assert aliased.schemaField.description is not None
    assert aliased.schemaField.description.startswith(
        "**RETAIL** - RETAIL SALES YESTERDAY\n\nMicroStrategy object: Store Sales % Plan"
    )
    props = json.loads(aliased.schemaField.jsonProps or "{}")
    assert props["microstrategyObjectName"] == "Store Sales % Plan"
    assert props["microstrategyColumnGroup"] == "RETAIL"
    # A header that matches the catalog name carries no alias note.
    net = by_display["RETAIL.Net Sales Amt"]
    assert net.schemaField is not None
    assert "MicroStrategy object:" not in (net.schemaField.description or "")
    assert "microstrategyObjectName" not in (net.schemaField.jsonProps or "")


def test_chart_input_fields_follow_grid_order() -> None:
    # Attributes first as laid out in the rows, then each column group in
    # grid order with its metrics in element order -- not alphabetical.
    input_fields = _compound_grid_input_fields(_mapper())
    display_names = [
        field.schemaField.fieldPath
        for field in input_fields.fields
        if field.schemaField
    ]

    assert display_names == [
        "Region Number",
        "District Number",
        "RETAIL.Net Sales Amt",
        "RETAIL.Store Sales Plan $",
        "RETAIL.RET % PLN",
        "SERVICE.Net Sales Amt",
        "SERVICE.SRVC PLAN $",
        "SERVICE.SER % PLN",
        "TOTAL SALES.Net Sales Amt",
        "TOTAL SALES.TOTAL PLAN",
        "TOTAL SALES.TOT % PLN",
    ]


def test_dataset_schema_field_paths_are_unchanged_by_grid_display_names() -> None:
    # Only the chart's display copies are renamed; the dataset schema (and
    # therefore every schemaField urn) keeps its own paths - form-qualified
    # only where an attribute contributes more than one form.
    mapper = _mapper()
    dashboard = _compound_grid_report_definition()
    mapper.attach_derived_metrics(dashboard)
    retail = dashboard.datasets[0]
    schema = _aspect(
        mapper.gen_dataset_workunits(
            "project-1", dashboard, retail, mapper.project_key("project-1")
        ),
        SchemaMetadataClass,
    )
    paths = [field.fieldPath for field in schema.fields]
    # One form: nothing to disambiguate, so no suffix.
    assert "Region Number" in paths
    assert "Region Number.NUMBER" not in paths
    # Two forms: the suffix is load-bearing and stays.
    assert "District Number.NUMBER" in paths
    assert "District Number.DESC" in paths
    assert "Store Sales % Plan" in paths
    assert "Store Sales Plan $" not in paths


def _report_definitions() -> "list[ReportDerivedMetric]":
    return [
        ReportDerivedMetric(
            id="D-SALES",
            name="SALES PLAN",
            expression_text="([Net Sales Amt]/[Store Sales % Plan])-1",
            source="report",
        ),
        ReportDerivedMetric(
            id="D-QTY-VAR",
            name="Qty Var PY %",
            expression_text="{Net Sales Qty} - 1",
            source="report",
        ),
    ]


def test_report_derived_metrics_upgrade_grid_specs_and_add_missing_ones() -> None:
    mapper = _mapper()
    dashboard = _compound_grid_report_definition()
    mapper.attach_derived_metrics(dashboard)
    retail = dashboard.datasets[0]
    # The grid showed D-SALES under its dossier alias; nothing showed D-QTY-VAR.
    assert retail.derived_metrics["D-SALES"].name == "RET % PLN"
    assert "D-QTY-VAR" not in retail.derived_metrics

    mapper.attach_report_derived_metrics(retail, _report_definitions())

    # Same id: upgraded in place (report object name + formula), not duplicated.
    assert sorted(retail.derived_metrics) == ["D-QTY-VAR", "D-SALES"]
    upgraded = retail.derived_metrics["D-SALES"]
    assert upgraded.name == "SALES PLAN"
    assert upgraded.definition_source == "report"
    assert upgraded.expression_text == "([Net Sales Amt]/[Store Sales % Plan])-1"
    # Grid provenance survives the upgrade.
    assert upgraded.column_set_name == "RETAIL"
    added = retail.derived_metrics["D-QTY-VAR"]
    assert added.source_visualization_key is None
    assert added.expression_text == "{Net Sales Qty} - 1"


def test_report_derived_metrics_match_by_name_when_ids_differ() -> None:
    mapper = _mapper()
    dashboard = _compound_grid_report_definition()
    mapper.attach_derived_metrics(dashboard)
    retail = dashboard.datasets[0]

    mapper.attach_report_derived_metrics(
        retail,
        [ReportDerivedMetric(id="OTHER-ID", name="ret % pln", expression_text="1")],
    )

    assert sorted(retail.derived_metrics) == ["D-SALES"]
    assert retail.derived_metrics["D-SALES"].expression_text == "1"


def test_report_derived_metrics_never_shadow_catalog_objects() -> None:
    mapper = _mapper()
    dashboard = _compound_grid_report_definition()
    retail = dashboard.datasets[0]

    mapper.attach_report_derived_metrics(
        retail,
        [ReportDerivedMetric(id="M-NET", name="Net Sales Amt", expression_text="x")],
    )

    assert retail.derived_metrics == {}


def test_report_derived_metric_fields_carry_formula_and_provenance() -> None:
    mapper = _mapper()
    dashboard = _compound_grid_report_definition()
    mapper.attach_derived_metrics(dashboard)
    retail = dashboard.datasets[0]
    mapper.attach_report_derived_metrics(retail, _report_definitions())

    schema = _aspect(
        mapper.gen_dataset_workunits(
            "project-1", dashboard, retail, mapper.project_key("project-1")
        ),
        SchemaMetadataClass,
    )
    fields = {field.fieldPath: field for field in schema.fields}

    # Named as the report names it, not as the dossier grid aliases it.
    assert "SALES PLAN" in fields
    assert "RET % PLN" not in fields
    rtl = fields["SALES PLAN"]
    assert _tag_urns(rtl) == {MEASURE_TAG_URN, DERIVED_TAG_URN}
    assert rtl.description is not None
    assert rtl.description.startswith(
        "Derived metric defined on report 'RETAIL SALES YESTERDAY'."
    )
    assert rtl.description.endswith(
        "```\n([Net Sales Amt]/[Store Sales % Plan])-1\n```"
    )
    props = json.loads(rtl.jsonProps or "{}")
    assert props["microstrategyObjectType"] == "derivedMetric"
    assert props["microstrategyDerivedMetricSource"] == "report"
    assert (
        props["microstrategyMetricExpressionText"]
        == "([Net Sales Amt]/[Store Sales % Plan])-1"
    )
    assert props["microstrategyColumnGroup"] == "RETAIL"
    # A grid-only derived metric on another dataset keeps visualization provenance
    # and says so, since no definition exposed a formula.
    service = dashboard.datasets[1]
    service_schema = _aspect(
        mapper.gen_dataset_workunits(
            "project-1", dashboard, service, mapper.project_key("project-1")
        ),
        SchemaMetadataClass,
    )
    ser = next(
        field for field in service_schema.fields if field.fieldPath == "SER % PLN"
    )
    assert ser.description is not None
    assert "No report or document definition exposes a formula" in ser.description
    assert json.loads(ser.jsonProps or "{}")["microstrategyDerivedMetricSource"] == (
        "visualization"
    )


def test_report_derived_metric_formulas_join_metric_formula_lineage() -> None:
    mapper = _mapper(extract_metric_formula_lineage=True)
    dashboard = _compound_grid_report_definition()
    mapper.attach_derived_metrics(dashboard)
    retail = dashboard.datasets[0]
    mapper.attach_report_derived_metrics(retail, _report_definitions())

    upstream_lineage = _aspect(
        mapper.gen_dataset_workunits(
            "project-1", dashboard, retail, mapper.project_key("project-1")
        ),
        UpstreamLineageClass,
    )
    edges = {
        lineage.downstreams[0].rsplit(",", 1)[-1]: {
            urn.rsplit(",", 1)[-1] for urn in (lineage.upstreams or [])
        }
        for lineage in upstream_lineage.fineGrainedLineages or []
        if lineage.downstreams
    }

    # [Name] references resolve against the dataset's own fields.
    assert edges["SALES PLAN)"] == {"Net Sales Amt)", "Store Sales % Plan)"}
    # {Net Sales Qty} is not a field of this dataset: counted, not guessed.
    assert "Qty Var PY %)" not in edges
    assert mapper.report.metric_formula_refs_unresolved == 1


def test_chart_input_fields_show_grid_alias_for_report_derived_metric() -> None:
    # The dataset field is "SALES PLAN" (report name); the grid header is the
    # dossier alias, which is what the chart shows, with the object name kept.
    mapper = _mapper()
    dashboard = _compound_grid_report_definition()
    mapper.attach_derived_metrics(dashboard)
    mapper.attach_report_derived_metrics(dashboard.datasets[0], _report_definitions())

    workunits = list(
        mapper.gen_chart_workunits(
            "project-1",
            dashboard,
            dashboard.visualizations[0],
            mapper.project_key("project-1"),
        )
    )
    input_fields = _aspect(workunits, InputFieldsClass)
    entry = next(
        f
        for f in input_fields.fields
        if f.schemaField and f.schemaField.fieldPath == "RETAIL.RET % PLN"
    )
    assert entry.schemaFieldUrn.endswith(",SALES PLAN)")
    assert entry.schemaField is not None
    assert (
        json.loads(entry.schemaField.jsonProps or "{}")["microstrategyObjectName"]
        == "SALES PLAN"
    )


def _paged_definition() -> DashboardDefinition:
    def page(key: str, name: str, viz_key: str) -> dict:
        return {
            "key": key,
            "name": name,
            "visualizations": [
                {"key": viz_key, "name": f"Viz {viz_key}", "datasets": ["ds-1"]}
            ],
        }

    return DashboardDefinition.from_api_response(
        object_id="dash-paged",
        object_name="Paged Dossier",
        response={
            "definition": {
                "datasets": [{"id": "ds-1", "name": "Sales Cube"}],
                "chapters": [
                    {
                        "key": "ch-1",
                        "name": "Overview",
                        "pages": [
                            page("pg-1", "Summary", "viz-a"),
                            page("pg-2", "Trend", "viz-b"),
                        ],
                    },
                    {
                        "key": "ch-2",
                        "name": "Detail",
                        "pages": [
                            page("pg-3", "By Region", "viz-c"),
                            page("pg-4", "By Store", "viz-d"),
                        ],
                    },
                ],
            }
        },
    )


_PLACEMENT_PROPERTY_KEYS = (
    "microstrategyChapter",
    "microstrategyChapterKey",
    "microstrategyChapterIndex",
    "microstrategyPage",
    "microstrategyPageKey",
    "microstrategyPageIndex",
)


def test_chart_properties_record_dossier_chapter_and_page() -> None:
    mapper = _mapper()
    dashboard = _paged_definition()

    placements = {}
    for visualization in dashboard.visualizations:
        chart_info = _aspect(
            mapper.gen_chart_workunits(
                "project-1", dashboard, visualization, mapper.project_key("project-1")
            ),
            ChartInfoClass,
        )
        placements[visualization.key] = tuple(
            chart_info.customProperties.get(key) for key in _PLACEMENT_PROPERTY_KEYS
        )

    assert placements == {
        "viz-a": ("Overview", "ch-1", "1", "Summary", "pg-1", "1"),
        "viz-b": ("Overview", "ch-1", "1", "Trend", "pg-2", "2"),
        "viz-c": ("Detail", "ch-2", "2", "By Region", "pg-3", "1"),
        "viz-d": ("Detail", "ch-2", "2", "By Store", "pg-4", "2"),
    }


def test_chart_properties_omit_placement_for_visualization_without_a_page() -> None:
    dashboard = DashboardDefinition.from_api_response(
        object_id="dash-loose",
        object_name="Loose Dossier",
        response={
            "definition": {
                "datasets": [{"id": "ds-1", "name": "Sales Cube"}],
                "visualizations": [{"key": "viz-1", "name": "Loose"}],
            }
        },
    )

    properties = MicroStrategyMapper._visualization_properties(
        dashboard.visualizations[0]
    )

    assert properties["microstrategyVisualizationKey"] == "viz-1"
    assert not set(_PLACEMENT_PROPERTY_KEYS) & set(properties)


_CHAPTER_PROPERTY_URN = "urn:li:structuredProperty:io.acryl.microstrategy.chapter"
_PAGE_PROPERTY_URN = "urn:li:structuredProperty:io.acryl.microstrategy.page"
_PAGE_POSITION_PROPERTY_URN = (
    "urn:li:structuredProperty:io.acryl.microstrategy.pagePosition"
)


def _chart_structured_properties(
    mapper: MicroStrategyMapper, dashboard: DashboardDefinition
) -> Dict[str, Optional[List[Tuple[str, List[object]]]]]:
    """Visualization key -> (property urn, values) pairs of the chart's
    structuredProperties aspect, or None when the chart has no such aspect."""
    found: Dict[str, Optional[List[Tuple[str, List[object]]]]] = {}
    for visualization in dashboard.visualizations:
        aspect = _maybe_aspect(
            mapper.gen_chart_workunits(
                "project-1", dashboard, visualization, mapper.project_key("project-1")
            ),
            StructuredPropertiesClass,
        )
        found[visualization.key] = (
            None
            if aspect is None
            else [
                (assignment.propertyUrn, list(assignment.values))
                for assignment in aspect.properties
            ]
        )
    return found


def test_chart_structured_properties_are_off_by_default() -> None:
    mapper = _mapper()
    dashboard = _paged_definition()

    assert _chart_structured_properties(mapper, dashboard) == {
        "viz-a": None,
        "viz-b": None,
        "viz-c": None,
        "viz-d": None,
    }
    assert mapper.report.charts_with_chapter_page_structured_properties == 0


def test_chart_structured_properties_record_chapter_page_and_position() -> None:
    mapper = _mapper(emit_chapter_page_structured_properties=True)
    dashboard = _paged_definition()

    assert _chart_structured_properties(mapper, dashboard) == {
        "viz-a": [
            (_CHAPTER_PROPERTY_URN, ["Overview"]),
            (_PAGE_PROPERTY_URN, ["Summary"]),
            (_PAGE_POSITION_PROPERTY_URN, [1.0]),
        ],
        "viz-b": [
            (_CHAPTER_PROPERTY_URN, ["Overview"]),
            (_PAGE_PROPERTY_URN, ["Trend"]),
            (_PAGE_POSITION_PROPERTY_URN, [2.0]),
        ],
        "viz-c": [
            (_CHAPTER_PROPERTY_URN, ["Detail"]),
            (_PAGE_PROPERTY_URN, ["By Region"]),
            (_PAGE_POSITION_PROPERTY_URN, [1.0]),
        ],
        "viz-d": [
            (_CHAPTER_PROPERTY_URN, ["Detail"]),
            (_PAGE_PROPERTY_URN, ["By Store"]),
            (_PAGE_POSITION_PROPERTY_URN, [2.0]),
        ],
    }
    assert mapper.report.charts_with_chapter_page_structured_properties == 4


def test_chart_structured_properties_agree_with_the_custom_properties() -> None:
    # The structured values duplicate the custom properties exactly; in
    # particular pagePosition carries the microstrategyPageIndex number.
    mapper = _mapper(emit_chapter_page_structured_properties=True)
    dashboard = _paged_definition()

    for visualization in dashboard.visualizations:
        workunits = list(
            mapper.gen_chart_workunits(
                "project-1", dashboard, visualization, mapper.project_key("project-1")
            )
        )
        custom = _aspect(workunits, ChartInfoClass).customProperties
        by_urn = {
            assignment.propertyUrn: list(assignment.values)
            for assignment in _aspect(workunits, StructuredPropertiesClass).properties
        }
        assert by_urn == {
            _CHAPTER_PROPERTY_URN: [custom["microstrategyChapter"]],
            _PAGE_PROPERTY_URN: [custom["microstrategyPage"]],
            _PAGE_POSITION_PROPERTY_URN: [float(custom["microstrategyPageIndex"])],
        }


def test_chart_without_a_page_gets_no_structured_properties() -> None:
    mapper = _mapper(emit_chapter_page_structured_properties=True)
    dashboard = DashboardDefinition.from_api_response(
        object_id="dash-loose",
        object_name="Loose Dossier",
        response={
            "definition": {
                "datasets": [{"id": "ds-1", "name": "Sales Cube"}],
                "visualizations": [{"key": "viz-1", "name": "Loose"}],
            }
        },
    )

    assert _chart_structured_properties(mapper, dashboard) == {"viz-1": None}
    assert mapper.report.charts_with_chapter_page_structured_properties == 0


def test_chapter_page_structured_property_definitions_list_chapter_first() -> None:
    definitions = MicroStrategyMapper.chapter_page_structured_property_definitions()

    assert [definition.entityUrn for definition in definitions] == [
        _CHAPTER_PROPERTY_URN,
        _PAGE_PROPERTY_URN,
        _PAGE_POSITION_PROPERTY_URN,
    ]
    aspects: List[StructuredPropertyDefinitionClass] = []
    for definition in definitions:
        assert isinstance(definition.aspect, StructuredPropertyDefinitionClass)
        aspects.append(definition.aspect)
    assert [
        (aspect.qualifiedName, aspect.displayName, aspect.valueType)
        for aspect in aspects
    ] == [
        (
            "io.acryl.microstrategy.chapter",
            "MicroStrategy Chapter",
            "urn:li:dataType:datahub.string",
        ),
        (
            "io.acryl.microstrategy.page",
            "MicroStrategy Page",
            "urn:li:dataType:datahub.string",
        ),
        (
            "io.acryl.microstrategy.pagePosition",
            "MicroStrategy Page Position",
            "urn:li:dataType:datahub.number",
        ),
    ]
    for aspect in aspects:
        assert aspect.cardinality == PropertyCardinalityClass.SINGLE
        assert aspect.entityTypes == ["urn:li:entityType:datahub.chart"]
        assert aspect.description


def _unsorted_objects_definition() -> DashboardDefinition:
    # availableObjects deliberately out of alphabetical order, the way a
    # report definition lists its objects.
    return DashboardDefinition.from_api_response(
        object_id="dash-order",
        object_name="Ordered Dossier",
        response={
            "result": {
                "definition": {
                    "datasets": [
                        {
                            "id": "ds-1",
                            "name": "Sales Cube",
                            "availableObjects": {
                                "metrics": [
                                    {"id": "m-z", "name": "Zeta Amt"},
                                    {"id": "m-a", "name": "Alpha Amt"},
                                ],
                                "attributes": [
                                    {
                                        "id": "a-m",
                                        "name": "Month",
                                        "forms": [{"id": "f-m", "name": "ID"}],
                                    },
                                    {
                                        "id": "a-b",
                                        "name": "Brand",
                                        "forms": [
                                            {"id": "f-b-id", "name": "ID"},
                                            {"id": "f-b-desc", "name": "DESC"},
                                        ],
                                    },
                                ],
                            },
                        }
                    ],
                    "chapters": [],
                }
            }
        },
    )


def _schema_field_paths(
    mapper: MicroStrategyMapper, dashboard: DashboardDefinition, dataset: DatasetObject
) -> "list[str]":
    schema = _aspect(
        mapper.gen_dataset_workunits(
            "project-1", dashboard, dataset, mapper.project_key("project-1")
        ),
        SchemaMetadataClass,
    )
    return [field.fieldPath for field in schema.fields]


def test_dataset_fields_follow_strategy_datasets_panel_order_by_default() -> None:
    # Strategy's Datasets panel shows two alphabetical runs, attributes then
    # metrics. The fixture's availableObjects are deliberately in neither that
    # order nor a flat alphabetical one, so this pins the grouping as well as
    # the sort: "Zeta Amt" must fall behind every attribute despite leading
    # the definition, and "Month" must precede it despite leading nothing.
    dashboard = _unsorted_objects_definition()

    paths = _schema_field_paths(_mapper(), dashboard, dashboard.datasets[0])

    assert paths == ["Brand.DESC", "Brand.ID", "Month", "Alpha Amt", "Zeta Amt"]


def test_dataset_field_order_alphabetical_restores_sorted_fields() -> None:
    dashboard = _unsorted_objects_definition()
    dataset = dashboard.datasets[0]

    report_order = _schema_field_paths(_mapper(), dashboard, dataset)
    alphabetical = _schema_field_paths(
        _mapper(dataset_field_order="alphabetical"), dashboard, dataset
    )

    # Ordering only: the same field paths either way.
    assert sorted(report_order) == sorted(alphabetical)
    assert alphabetical == sorted(report_order)
    assert alphabetical == ["Alpha Amt", "Brand.DESC", "Brand.ID", "Month", "Zeta Amt"]


def _derived_field_paths(
    mapper: MicroStrategyMapper, dashboard: DashboardDefinition, dataset: DatasetObject
) -> "list[str]":
    schema = _aspect(
        mapper.gen_dataset_workunits(
            "project-1", dashboard, dataset, mapper.project_key("project-1")
        ),
        SchemaMetadataClass,
    )
    return [
        field.fieldPath
        for field in schema.fields
        if DERIVED_TAG_URN in _tag_urns(field)
    ]


def test_derived_metrics_sort_in_among_catalog_metrics() -> None:
    mapper = _mapper()
    dashboard = _compound_grid_report_definition()
    mapper.attach_derived_metrics(dashboard)
    retail = dashboard.datasets[0]
    mapper.attach_report_derived_metrics(retail, _report_definitions())

    paths = _schema_field_paths(mapper, dashboard, retail)

    # Strategy's Datasets panel does not segregate derived metrics - they sit
    # among the catalog ones under the name the report displays. So a derived
    # "Qty Var PY %" precedes a catalog "Store Sales % Plan" and follows a
    # catalog "Net Sales Amt", rather than trailing both.
    assert paths.index("Net Sales Amt") < paths.index("Qty Var PY %")
    assert paths.index("Qty Var PY %") < paths.index("Store Sales % Plan")
    # Attributes lead, and the single-form one carries no suffix.
    assert paths[:3] == [
        "District Number.DESC",
        "District Number.NUMBER",
        "Region Number",
    ]


def test_report_definition_order_outranks_grid_order_for_derived_metrics() -> None:
    mapper = _mapper()
    dashboard = _compound_grid_report_definition()
    mapper.attach_derived_metrics(dashboard)
    retail = dashboard.datasets[0]
    # The grid saw D-SALES first; the report lists D-QTY-VAR first.
    assert list(retail.derived_metrics) == ["D-SALES"]

    mapper.attach_report_derived_metrics(retail, list(reversed(_report_definitions())))

    assert list(retail.derived_metrics) == ["D-QTY-VAR", "D-SALES"]
    # The emitted paths agree here, but only incidentally: schema fields are
    # sorted by display name, so this pair would come out the same whatever
    # the definition said. The dict order above is what proves the re-ranking.
    assert _derived_field_paths(mapper, dashboard, retail) == [
        "Qty Var PY %",
        "SALES PLAN",
    ]


def test_dataset_urn_is_dashboard_scoped_by_default_and_report_scoped_per_report() -> (
    None
):
    dataset = DatasetObject.model_validate({"id": "DS-1", "name": "Sales Cube"})

    per_dashboard = _mapper().lineage
    assert per_dashboard.dataset_urn("project-1", "dash-1", dataset) == (
        "urn:li:dataset:(urn:li:dataPlatform:microstrategy,prod.project-1.dash-1.ds-1,PROD)"
    )
    assert (
        per_dashboard.dataset_qualified_name("project-1", "dash-1", dataset)
        == "project-1.dash-1.ds-1"
    )

    per_report = _mapper(dataset_identity="per_report").lineage
    assert per_report.report_dataset_urn("project-1", dataset) == (
        "urn:li:dataset:(urn:li:dataPlatform:microstrategy,prod.project-1.ds-1,PROD)"
    )
    assert (
        per_report.report_dataset_qualified_name("project-1", dataset)
        == "project-1.ds-1"
    )


def test_report_dataset_without_dashboards_links_cube_to_project() -> None:
    mapper = _mapper(dataset_identity="per_report")
    cube = MicroStrategyObject.model_validate(
        {"id": "cube-1", "name": "Sales Cube", "type": "3", "subtype": "776"}
    )
    dataset = DatasetObject.model_validate({"id": "cube-1", "name": "Sales Cube"})

    workunits = list(
        mapper.gen_report_dataset_workunits(
            "project-1",
            dataset,
            mapper.project_key("project-1"),
            dataset_object=cube,
            dashboard_ids=[],
        )
    )

    properties = _aspect(workunits, DatasetPropertiesClass)
    # Nothing embeds it, so the link lands on the project.
    assert properties.externalUrl == (
        "https://mstr.example.com/MicroStrategyLibrary/app/project-1"
    )
    assert properties.customProperties["microstrategyDashboardCount"] == "0"
    assert _aspect(workunits, SubTypesClass).typeNames == ["Cube"]
    assert _maybe_aspect(workunits, OwnershipClass) is None


def test_usage_bucket_for_report_dataset_emits_dataset_usage_statistics() -> None:
    mapper = _mapper(dataset_identity="per_report")
    bucket = UsageBucket(
        object_guid="DS-1",
        project_guid="P-1",
        object_name="Sales Cube",
        bucket_start_ms=1_700_000_000_000,
        view_count=5,
        user_counts={"bob": 3, "alice": 2},
    )

    workunits = list(
        mapper.gen_usage_workunits(UsageTargetKind.DATASET, "urn:li:dataset:x", bucket)
    )

    aspect = _aspect(workunits, DatasetUsageStatisticsClass)
    assert aspect.totalSqlQueries is None
    assert aspect.uniqueUserCount == 2
    assert aspect.userCounts is not None
    assert [(count.user, count.count) for count in aspect.userCounts] == [
        ("urn:li:corpuser:alice", 2),
        ("urn:li:corpuser:bob", 3),
    ]
    assert mapper.report.usage_buckets_emitted == 1


def test_usage_bucket_without_users_emits_no_user_counts() -> None:
    mapper = _mapper(dataset_identity="per_report")
    bucket = UsageBucket(
        object_guid="DS-1",
        project_guid="P-1",
        object_name="Sales Cube",
        bucket_start_ms=1_700_000_000_000,
        view_count=5,
    )

    workunits = list(
        mapper.gen_usage_workunits(UsageTargetKind.DATASET, "urn:li:dataset:x", bucket)
    )

    aspect = _aspect(workunits, DatasetUsageStatisticsClass)
    assert aspect.uniqueUserCount is None
    assert aspect.userCounts is None


def test_per_report_dashboard_dataset_edges_point_at_the_shared_dataset() -> None:
    mapper = _mapper(emit_dashboard_dataset_edges=True, dataset_identity="per_report")
    dashboard = _definition()
    dashboard_object = MicroStrategyObject.model_validate(
        {"id": dashboard.id, "name": dashboard.name}
    )

    dashboard_info = _aspect(
        mapper.gen_dashboard_workunits(
            "project-1",
            dashboard_object,
            dashboard,
            mapper.project_key("project-1"),
        ),
        DashboardInfoClass,
    )

    assert dashboard_info.datasetEdges is not None
    assert [edge.destinationUrn for edge in dashboard_info.datasetEdges] == [
        mapper.lineage.report_dataset_urn("project-1", dashboard.datasets[0])
    ]


@pytest.mark.parametrize("dataset_identity", ["per_report", "per_dashboard"])
@pytest.mark.parametrize("charted", [True, False])
def test_document_drops_the_dataset_edge_its_chart_already_reads(
    charted: bool, dataset_identity: str
) -> None:
    mapper = _mapper(dataset_identity=dataset_identity)
    dashboard = _definition()
    if not charted:
        dashboard.visualizations = []
    document = MicroStrategyObject.model_validate(
        {"id": dashboard.id, "name": dashboard.name, "subtype": "14081"}
    )
    dataset_urn = mapper.lineage.dataset_urn(
        "project-1", dashboard.id, dashboard.datasets[0]
    )

    workunits = list(
        mapper.gen_dashboard_workunits(
            "project-1", document, dashboard, mapper.project_key("project-1")
        )
    )
    dashboard_info = _aspect(workunits, DashboardInfoClass)

    edges = [edge.destinationUrn for edge in dashboard_info.datasetEdges or []]
    # Lineage then reads dataset -> chart -> document, not both ways.
    assert edges == ([] if charted else [dataset_urn])
    assert mapper.report.dashboard_dataset_edges_covered_by_charts == int(charted)


def test_document_uses_the_chart_inputs_it_is_given() -> None:
    mapper = _mapper()
    dashboard = _definition()
    document = MicroStrategyObject.model_validate(
        {"id": dashboard.id, "name": dashboard.name, "subtype": "14081"}
    )
    dataset_urn = mapper.lineage.dataset_urn(
        "project-1", dashboard.id, dashboard.datasets[0]
    )

    with patch.object(
        mapper.lineage, "visualization_inputs", side_effect=AssertionError
    ):
        workunits = list(
            mapper.gen_dashboard_workunits(
                "project-1",
                document,
                dashboard,
                mapper.project_key("project-1"),
                chart_inputs={
                    visualization.key: [dataset_urn]
                    for visualization in dashboard.visualizations
                },
            )
        )

    dashboard_info = _aspect(workunits, DashboardInfoClass)
    assert not dashboard_info.datasetEdges


@pytest.mark.parametrize("semantic_model", [True, False])
def test_unread_report_is_recorded_without_metrics_when_the_semantic_model_is_off(
    semantic_model: bool,
) -> None:
    mapper = _mapper()
    mapper.tracks_metric_consumers = True
    mapper.skips_unread_metric_consumers = semantic_model
    report_object = MicroStrategyObject.model_validate(
        {"id": "report-1", "name": "Sales Report", "type": "3"}
    )

    list(
        mapper.gen_report_workunits(
            "project-1",
            report_object,
            None,
            None,
            mapper.project_key("project-1"),
            definition_read=False,
        )
    )

    consumers = mapper.take_metric_consumers()
    report_urn = mapper.report_urn("project-1", "report-1")
    # With the model on the unread report keeps its links; off, they are cleared.
    assert consumers == ({} if semantic_model else {report_urn: set()})


@pytest.mark.parametrize(
    ("details_unread", "semantic_model", "recorded"),
    [
        (False, True, True),
        (True, True, False),
        # With the model off every write is empty, so the links are cleared.
        (True, False, True),
    ],
)
def test_chart_without_its_runtime_detail_keeps_its_metric_links(
    details_unread: bool, semantic_model: bool, recorded: bool
) -> None:
    mapper = _mapper()
    mapper.tracks_metric_consumers = True
    mapper.skips_unread_metric_consumers = semantic_model
    dashboard = _definition()
    visualization = dashboard.visualizations[0].model_copy(
        update={"object_ids": ["METRIC-1"], "details_unread": details_unread}
    )

    list(
        mapper.gen_chart_workunits(
            "project-1", dashboard, visualization, mapper.project_key("project-1")
        )
    )

    chart_urn = mapper.chart_urn("project-1", dashboard.id, visualization.key)
    assert (chart_urn in mapper.take_metric_consumers()) == recorded
