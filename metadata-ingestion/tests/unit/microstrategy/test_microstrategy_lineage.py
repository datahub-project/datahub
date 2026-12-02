import logging
from typing import Any, Dict, List, NoReturn, Optional
from unittest import mock

import pytest
import sqlglot

from datahub.configuration.common import ConfigurationError
from datahub.ingestion.source.microstrategy.config import (
    ConnectionPlatformConfig,
    MicroStrategyConfig,
)
from datahub.ingestion.source.microstrategy.constants import (
    MSTR_ENGINE_COMMENTARY_RE,
    MSTR_SQLGLOT_SUPPRESSED_PREFIXES,
)
from datahub.ingestion.source.microstrategy.lineage import (
    MicroStrategyLineageExtractor,
    ModelFieldLineage,
    ModelLineageIndex,
    WarehouseLineageContext,
    _physical_table_name,
    bind_visualization_column_sets,
    bind_visualizations_by_derived_objects,
    consolidation_attribute_ids,
    datahub_platform_for_source_type,
    datasource_for_model_table,
    extract_field_names_from_expression,
    metric_attribute_ids_from_model,
    metric_consolidation_ids_from_model,
    metric_fact_ids_from_model,
    metric_formula_references,
    metric_metric_ids_from_model,
    parse_attribute_relationships,
    physical_table_name,
    project_warehouse_contexts,
    qualify_table_name,
    unique_derived_object_owners,
    warehouse_context_from_datasource,
    warehouse_context_from_mapping,
    warehouse_context_with_connection,
)
from datahub.ingestion.source.microstrategy.models import (
    DashboardDefinition,
    Datasource,
    DatasourceConnection,
    DatasourceReference,
    Visualization,
)
from datahub.ingestion.source.microstrategy.report import MicroStrategyReport
from datahub.ingestion.source.microstrategy.spill_cache import SpillConnection
from datahub.ingestion.source.microstrategy.sqlglot_warnings import (
    suppress_sqlglot_warnings,
)
from datahub.metadata.schema_classes import (
    NumberTypeClass,
    OtherSchemaClass,
    SchemaFieldClass,
    SchemaFieldDataTypeClass,
    SchemaMetadataClass,
)
from datahub.sql_parsing.schema_resolver import SchemaResolver
from datahub.sql_parsing.sqlglot_lineage import SqlParsingDebugInfo, SqlParsingResult

_CONTEXT = WarehouseLineageContext(
    platform="snowflake", env="PROD", database="SALES_DB", schema="SALES"
)
_MULTIPASS_SQL = (
    "CREATE VOLATILE TABLE T0SP000 AS\n"
    "select region_number as region, net_sales_amt as revenue "
    "from SALES.fact_sales\n"
    "\n"
    "select region, revenue from T0SP000\n"
)
_FACT_SALES = (
    "urn:li:dataset:(urn:li:dataPlatform:snowflake,sales_db.sales.fact_sales,PROD)"
)


def _extractor() -> MicroStrategyLineageExtractor:
    config = MicroStrategyConfig.model_validate(
        {"base_url": "https://mstr.example.com/MicroStrategyLibrary"}
    )
    return MicroStrategyLineageExtractor(
        config, MicroStrategyReport(), SpillConnection()
    )


def test_maps_microstrategy_source_type_to_datahub_platform() -> None:
    assert datahub_platform_for_source_type("snow_flake") == "snowflake"
    assert datahub_platform_for_source_type("SQL Server") == "mssql"
    assert datahub_platform_for_source_type("postgre_sql") == "postgres"


def test_warehouse_context_from_datasource_reference() -> None:
    datasource = DatasourceReference.model_validate(
        {
            "id": "source-1",
            "name": "Sales Warehouse",
            "database": {
                "type": "snow_flake",
                "name": "SALES_DB",
                "schema": "SALES",
            },
        }
    )

    assert warehouse_context_from_datasource(datasource, "PROD") == (
        WarehouseLineageContext(
            platform="snowflake",
            env="PROD",
            database="SALES_DB",
            schema="SALES",
        )
    )


def _snowflake_datasource() -> DatasourceReference:
    return DatasourceReference.model_validate(
        {
            "id": "source-1",
            "name": "Sales Warehouse",
            "database": {
                "type": "snow_flake",
                "name": "SALES_DB",
                "schema": "SALES",
            },
        }
    )


def test_datasource_platform_mapping_by_datasource_name() -> None:
    context = warehouse_context_from_datasource(
        _snowflake_datasource(),
        "PROD",
        {
            "Sales Warehouse": ConnectionPlatformConfig(
                platform_instance="prod_wh",
                convert_urns_to_lowercase=False,
            )
        },
    )

    assert context is not None
    assert context.platform_instance == "prod_wh"
    assert context.env == "PROD"
    assert context.convert_urns_to_lowercase is False


def test_datasource_platform_mapping_by_connection_name_takes_precedence() -> None:
    datasource = DatasourceReference.model_validate(
        {
            "id": "source-1",
            "name": "Sales Warehouse",
            "connection": {"id": "conn-1", "name": "Snowflake Prod"},
            "database": {"type": "snow_flake", "name": "SALES_DB", "schema": "SALES"},
        }
    )

    context = warehouse_context_from_datasource(
        datasource,
        "PROD",
        {
            "Snowflake Prod": ConnectionPlatformConfig(platform_instance="prod_wh"),
            "Sales Warehouse": ConnectionPlatformConfig(platform_instance="ignored"),
        },
    )

    assert context is not None
    assert context.platform_instance == "prod_wh"


def test_datasource_platform_mapping_platform_override() -> None:
    datasource = DatasourceReference.model_validate(
        {"id": "source-1", "name": "Custom Warehouse"}
    )

    context = warehouse_context_from_datasource(
        datasource,
        "PROD",
        {"Custom Warehouse": ConnectionPlatformConfig(platform="databricks")},
    )

    assert context is not None
    assert context.platform == "databricks"


def test_datasource_platform_mapping_overrides_env() -> None:
    context = warehouse_context_from_datasource(
        _snowflake_datasource(),
        "PROD",
        {"Sales Warehouse": ConnectionPlatformConfig(env="DEV")},
    )

    assert context is not None
    assert context.env == "DEV"


def test_datasource_platform_mapping_unmapped_uses_defaults() -> None:
    context = warehouse_context_from_datasource(_snowflake_datasource(), "PROD")

    assert context is not None
    assert context.platform_instance is None
    assert context.env == "PROD"
    assert context.convert_urns_to_lowercase is True


def test_datasource_platform_mapping_defaults_fill_unnamed_database_and_schema() -> (
    None
):
    datasource = DatasourceReference.model_validate(
        {"id": "source-1", "name": "Oracle Finance", "database": {"type": "oracle"}}
    )
    mapping = {
        "Oracle Finance": ConnectionPlatformConfig(
            default_database="FINDB",
            default_schema="FINANCE",
            convert_urns_to_lowercase=False,
        )
    }

    context = warehouse_context_from_datasource(datasource, "PROD", mapping)

    assert context is not None
    assert context.database == "FINDB"
    assert context.schema == "FINANCE"
    assert context.convert_urns_to_lowercase is False


def test_datasource_platform_mapping_defaults_yield_to_named_schema() -> None:
    context = warehouse_context_from_datasource(
        _snowflake_datasource(),
        "PROD",
        {
            "Sales Warehouse": ConnectionPlatformConfig(
                default_database="OTHER_DB", default_schema="OTHER"
            )
        },
    )

    assert context is not None
    assert context.database == "SALES_DB"
    assert context.schema == "SALES"


def test_connection_platform_mapping_default_schema_fills_connection_gap() -> None:
    datasource = DatasourceReference.model_validate(
        {"id": "source-1", "name": "Oracle Finance", "database": {"type": "oracle"}}
    )
    mapping = {
        "Oracle Finance Connection": ConnectionPlatformConfig(default_schema="FINANCE")
    }
    context = warehouse_context_from_datasource(datasource, "PROD", mapping)
    assert context is not None

    connection = DatasourceConnection.model_validate(
        {"id": "conn-1", "name": "Oracle Finance Connection", "driverType": "odbc"}
    )
    result = warehouse_context_with_connection(context, connection, datasource, mapping)

    assert result.schema == "FINANCE"
    assert result.database is None


def test_connection_platform_mapping_defaults_beat_datasource_mapping_defaults() -> (
    None
):
    datasource = DatasourceReference.model_validate(
        {"id": "source-1", "name": "Oracle Finance", "database": {"type": "oracle"}}
    )
    mapping = {
        "Oracle Finance": ConnectionPlatformConfig(
            default_database="DS_DB", default_schema="DS_SCHEMA"
        ),
        "Oracle Finance Connection": ConnectionPlatformConfig(
            platform_instance="finance",
            default_database="CONN_DB",
            default_schema="CONN_SCHEMA",
        ),
    }
    context = warehouse_context_from_datasource(datasource, "PROD", mapping)
    assert context is not None
    connection = DatasourceConnection.model_validate(
        {"id": "conn-1", "name": "Oracle Finance Connection", "driverType": "odbc"}
    )

    result = warehouse_context_with_connection(context, connection, datasource, mapping)

    assert (result.platform_instance, result.database, result.schema) == (
        "finance",
        "CONN_DB",
        "CONN_SCHEMA",
    )


def test_connection_platform_mapping_default_yields_to_datasource_schema() -> None:
    mapping = {"Sales Connection": ConnectionPlatformConfig(default_schema="OTHER")}
    context = warehouse_context_from_datasource(
        _snowflake_datasource(), "PROD", mapping
    )
    assert context is not None
    connection = DatasourceConnection.model_validate(
        {"id": "conn-1", "name": "Sales Connection", "driverType": "odbc"}
    )

    result = warehouse_context_with_connection(
        context, connection, _snowflake_datasource(), mapping
    )

    assert result.schema == "SALES"
    assert result.database == "SALES_DB"


def test_datasource_platform_mapping_column_lowercase_is_independent_of_table() -> None:
    column_case_kept = warehouse_context_from_datasource(
        _snowflake_datasource(),
        "PROD",
        {
            "Sales Warehouse": ConnectionPlatformConfig(
                convert_urns_to_lowercase=False,
                convert_column_urns_to_lowercase=True,
            )
        },
    )
    unset = warehouse_context_from_datasource(
        _snowflake_datasource(),
        "PROD",
        {"Sales Warehouse": ConnectionPlatformConfig(convert_urns_to_lowercase=False)},
    )

    assert column_case_kept is not None
    assert column_case_kept.convert_urns_to_lowercase is False
    assert column_case_kept.lowercase_columns is True
    assert unset is not None
    assert unset.lowercase_columns is False


def test_unmapped_datasource_type_blocks_a_single_project_warehouse() -> None:
    unknown = DatasourceReference.model_validate(
        {"id": "source-2", "name": "Other", "database": {"type": "unknown_db"}}
    )
    unknown_context = warehouse_context_from_datasource(unknown, "PROD")
    snowflake_context = warehouse_context_from_datasource(
        _snowflake_datasource(), "PROD"
    )

    assert unknown_context is None
    contexts = project_warehouse_contexts([snowflake_context, unknown_context])
    assert contexts.single is None
    assert contexts.has_several


def test_project_warehouse_contexts_single_requires_one_supported_context() -> None:
    first = WarehouseLineageContext(platform="snowflake", env="PROD", database="A")
    second = WarehouseLineageContext(platform="snowflake", env="PROD", database="B")

    assert project_warehouse_contexts([first, first]).single == first
    assert project_warehouse_contexts([first, second]).single is None
    assert project_warehouse_contexts([first, second]).has_several


def test_project_warehouse_contexts_unset_column_casing_matches_the_same_explicit_value() -> (
    None
):
    unset = WarehouseLineageContext(platform="snowflake", env="PROD", database="A")
    explicit = WarehouseLineageContext(
        platform="snowflake",
        env="PROD",
        database="A",
        convert_column_urns_to_lowercase=True,
    )

    assert not project_warehouse_contexts([unset, explicit]).has_several


def test_project_warehouse_contexts_failed_connection_does_not_split_a_warehouse() -> (
    None
):
    resolved = WarehouseLineageContext(platform="snowflake", env="PROD", database="A")
    failed = WarehouseLineageContext(
        platform="snowflake", env="PROD", database="A", connection_unavailable=True
    )

    contexts = project_warehouse_contexts([resolved, failed])
    assert not contexts.has_several
    assert contexts.single == failed


def test_project_warehouse_contexts_unsupported_datasource_blocks_a_single_context() -> (
    None
):
    mapped = WarehouseLineageContext(platform="oracle", env="PROD")

    both = project_warehouse_contexts([mapped, None])
    assert both.single is None
    assert both.has_several

    only_unmapped = project_warehouse_contexts([None])
    assert only_unmapped.single is None
    assert not only_unmapped.supported
    assert not only_unmapped.has_several


def test_qualify_table_name_uses_connection_database_and_schema() -> None:
    assert (
        qualify_table_name("fact_sales", database="SALES_DB", schema="SALES")
        == "SALES_DB.SALES.fact_sales"
    )
    assert (
        qualify_table_name("ORDERS.fact_orders", database="SALES_DB", schema="SALES")
        == "SALES_DB.ORDERS.fact_orders"
    )
    assert (
        qualify_table_name(
            "SALES_DB.SALES.fact_sales", database="OTHER_DB", schema="ORDERS"
        )
        == "SALES_DB.SALES.fact_sales"
    )


def test_warehouse_upstream_urns_from_sql() -> None:
    extractor = _extractor()
    context = WarehouseLineageContext(
        platform="snowflake",
        env="PROD",
        database="SALES_DB",
        schema="SALES",
    )

    upstreams = extractor.warehouse_lineage_from_sql(
        "select * from fact_sales join ORDERS.fact_orders on 1 = 1",
        context,
        [],
    ).upstream_urns

    assert upstreams == [
        "urn:li:dataset:"
        "(urn:li:dataPlatform:snowflake,sales_db.orders.fact_orders,PROD)",
        "urn:li:dataset:(urn:li:dataPlatform:snowflake,sales_db.sales.fact_sales,PROD)",
    ]


def test_warehouse_upstream_urns_from_sql_reports_parse_failures() -> None:
    extractor = _extractor()
    context = WarehouseLineageContext(
        platform="snowflake",
        env="PROD",
        database="SALES_DB",
        schema="SALES",
    )

    with mock.patch(
        "datahub.ingestion.source.microstrategy.lineage.create_lineage_from_sql_statements",
        side_effect=RuntimeError("parser exploded"),
    ):
        upstreams = extractor.warehouse_lineage_from_sql(
            "select * from fact_sales",
            context,
            [],
        ).upstream_urns

    assert upstreams == []
    assert len(extractor.report.sql_parse_failures) == 1
    assert len(extractor.report.warnings) == 1
    # Warning context must stay small — never the full SQL script.
    warning_contexts = "".join(
        "".join(warning.context or []) for warning in extractor.report.warnings
    )
    assert len(warning_contexts) < 500


def test_warehouse_lineage_reports_error_carried_in_parse_result() -> None:
    extractor = _extractor()
    context = WarehouseLineageContext(
        platform="snowflake",
        env="PROD",
        database="SALES_DB",
        schema="SALES",
    )
    parsed = SqlParsingResult(
        in_tables=[],
        out_tables=[],
        debug_info=SqlParsingDebugInfo(table_error=ValueError("cannot parse")),
    )

    with mock.patch(
        "datahub.ingestion.source.microstrategy.lineage.create_lineage_from_sql_statements",
        return_value=parsed,
    ):
        upstreams = extractor.warehouse_lineage_from_sql(
            "select * from fact_sales",
            context,
            [],
        ).upstream_urns

    assert upstreams == []
    assert len(extractor.report.sql_parse_failures) == 1


@pytest.mark.parametrize(
    "closer",
    [
        "\t1.  Perform cross-tabbing\n]\n",
        "\t1.  Perform cross-tabbing]\n",
        "\t1.  Perform cross-tabbing\r\n]\r\n",
        "\t1.  Perform cross-tabbing]\r",
    ],
    ids=["own_line", "after_last_step", "crlf", "cr"],
)
def test_engine_commentary_after_the_last_pass_does_not_hide_its_tables(
    closer: str,
) -> None:
    sql = (
        "select region_number as region from SALES.fact_sales\n"
        "ORDER BY 1\n\n"
        "[Analytical engine calculation steps:\n" + closer
    )

    result = _extractor().warehouse_lineage_from_sql(sql, _CONTEXT, ["Region"])

    assert result.upstream_urns == [_FACT_SALES]
    assert result.field_upstreams["Region"] == [
        f"urn:li:schemaField:({_FACT_SALES},region_number)"
    ]


def test_warehouse_upstream_urns_from_multipass_sql_excludes_intermediates() -> None:
    extractor = _extractor()
    context = WarehouseLineageContext(
        platform="snowflake",
        env="PROD",
        database="RETAIL_DB",
        schema="RETAIL",
    )

    # MicroStrategy multi-pass SQL: statements concatenated with blank lines,
    # no semicolons; later passes read the volatile tables created earlier.
    multipass_sql = (
        "CREATE VOLATILE  TABLE T08Q9Z6Q3SP000 AS \n"
        'select a11.REGION_NUMBER from "SALES_DM"."W_SLS_ITEM_DY_A" a11\n'
        "group by a11.REGION_NUMBER\n"
        "\n"
        "CREATE VOLATILE  TABLE TAWFLXJ4PSP001 AS \n"
        "select * from T08Q9Z6Q3SP000\n"
        "\n"
        "select b.REGION_NUMBER from TAWFLXJ4PSP001 b\n"
        '  join "SALES_DM"."DIM_ITEM_V" c on b.k = c.k'
    )

    upstreams = extractor.warehouse_lineage_from_sql(
        multipass_sql, context, []
    ).upstream_urns

    assert upstreams == [
        "urn:li:dataset:"
        "(urn:li:dataPlatform:snowflake,retail_db.sales_dm.dim_item_v,PROD)",
        "urn:li:dataset:"
        "(urn:li:dataPlatform:snowflake,retail_db.sales_dm.w_sls_item_dy_a,PROD)",
    ]
    assert not extractor.report.warnings


def test_warehouse_upstream_urns_skips_non_lineage_trailers() -> None:
    extractor = _extractor()
    context = WarehouseLineageContext(
        platform="snowflake",
        env="PROD",
        database="SALES_DB",
        schema="SALES",
    )

    # Real MicroStrategy SQL views end with DROPs and non-SQL commentary.
    sql = (
        "select * from fact_sales\n"
        "\n"
        "drop table TN2619RILMD004\n"
        "\n"
        "[Analytical engine calculation steps:\n"
        "\t1.  Calculate WJXBFS1]\n"
        "\n"
        "with parameters:\n\t1"
    )

    upstreams = extractor.warehouse_lineage_from_sql(sql, context, []).upstream_urns

    assert upstreams == [
        "urn:li:dataset:(urn:li:dataPlatform:snowflake,sales_db.sales.fact_sales,PROD)"
    ]
    assert len(extractor.report.sql_parse_failures) == 0
    assert not extractor.report.warnings


def test_warehouse_upstream_urns_drops_only_script_stays_silent() -> None:
    extractor = _extractor()
    context = WarehouseLineageContext(
        platform="snowflake",
        env="PROD",
        database="SALES_DB",
        schema="SALES",
    )

    sql = "drop table T1SP000\n\ndrop table T2SP001\n\n[Analytical engine steps]"

    upstreams = extractor.warehouse_lineage_from_sql(sql, context, []).upstream_urns

    assert upstreams == []
    assert len(extractor.report.sql_parse_failures) == 0
    assert not extractor.report.warnings


def test_warehouse_upstream_urns_keeps_cte_named_parameters() -> None:
    extractor = _extractor()
    context = WarehouseLineageContext(
        platform="snowflake",
        env="PROD",
        database="SALES_DB",
        schema="SALES",
    )

    # A legitimate CTE named "parameters" must not match the trailer skip
    # (the real MicroStrategy trailer is "with parameters:").
    sql = "with parameters as (select * from fact_sales) select * from parameters"

    upstreams = extractor.warehouse_lineage_from_sql(sql, context, []).upstream_urns

    assert upstreams == [
        "urn:li:dataset:(urn:li:dataPlatform:snowflake,sales_db.sales.fact_sales,PROD)"
    ]


def test_warehouse_upstream_urns_keeps_self_referencing_write_reads() -> None:
    extractor = _extractor()
    context = WarehouseLineageContext(
        platform="snowflake",
        env="PROD",
        database="SALES_DB",
        schema="SALES",
    )

    # Only CREATE targets are subtracted: a persistent table written by an
    # INSERT in one pass and read by a later pass remains a genuine upstream
    # (unlike volatile CTAS intermediates).
    sql = (
        "insert into fact_rollup select * from fact_sales\n"
        "\n"
        "select * from fact_rollup join dim_org on 1=1"
    )

    upstreams = extractor.warehouse_lineage_from_sql(sql, context, []).upstream_urns

    assert upstreams == [
        "urn:li:dataset:(urn:li:dataPlatform:snowflake,sales_db.sales.dim_org,PROD)",
        "urn:li:dataset:(urn:li:dataPlatform:snowflake,sales_db.sales.fact_rollup,PROD)",
        "urn:li:dataset:(urn:li:dataPlatform:snowflake,sales_db.sales.fact_sales,PROD)",
    ]


def test_bind_visualizations_ignores_shared_catalog_ids() -> None:
    shared_id = "C" * 32
    derived_id = "A" * 32
    dashboard = DashboardDefinition.model_validate(
        {
            "id": "dash-1",
            "name": "Dash",
            "datasets": [
                {
                    "id": "ds-a",
                    "name": "A",
                    "availableObjects": {"metrics": [{"id": shared_id}]},
                },
                {
                    "id": "ds-b",
                    "name": "B",
                    "availableObjects": {"metrics": [{"id": shared_id}]},
                },
            ],
            "visualizations": [
                # References only the shared-catalog object: must stay unbound
                # even though ds-a's derived expressions also reference it.
                {
                    "key": "viz-shared",
                    "name": "Shared Only",
                    "metrics": [{"id": shared_id, "type": "metric"}],
                },
                {
                    "key": "viz-derived",
                    "name": "Derived",
                    "metrics": [{"id": derived_id, "type": "metric"}],
                },
            ],
        }
    )
    owner_by_derived_id = {shared_id: "ds-a", derived_id: "ds-a"}

    bound = bind_visualizations_by_derived_objects(dashboard, owner_by_derived_id)

    assert bound == 1
    assert dashboard.visualizations[0].datasets == []
    assert dashboard.visualizations[1].datasets == ["ds-a"]


def test_bind_visualizations_matches_owner_ids_ignoring_case() -> None:
    # The Modeling document and the dossier definition can spell a dataset
    # GUID in different case.
    derived_id = "A" * 32
    dashboard = DashboardDefinition.model_validate(
        {
            "id": "dash-1",
            "name": "Dash",
            "datasets": [{"id": "ds-a", "name": "A"}, {"id": "ds-b", "name": "B"}],
            "visualizations": [
                {
                    "key": "viz-derived",
                    "name": "Derived",
                    "metrics": [{"id": derived_id, "type": "metric"}],
                }
            ],
        }
    )

    bound = bind_visualizations_by_derived_objects(dashboard, {derived_id: "DS-A"})

    assert bound == 1
    assert dashboard.visualizations[0].datasets == ["ds-a"]


def test_warehouse_upstream_urns_partial_parse_failure_keeps_good_statements() -> None:
    extractor = _extractor()
    context = WarehouseLineageContext(
        platform="snowflake",
        env="PROD",
        database="SALES_DB",
        schema="SALES",
    )

    sql = "SET ANSI_NULLS ON\n\nselect * from fact_sales"

    upstreams = extractor.warehouse_lineage_from_sql(sql, context, []).upstream_urns

    assert upstreams == [
        "urn:li:dataset:(urn:li:dataPlatform:snowflake,sales_db.sales.fact_sales,PROD)"
    ]
    # The unsupported SET statement is tolerated: lineage is still extracted and
    # no loud warning is raised.
    assert not extractor.report.warnings


def _inference_dashboard(dataset_names: List[str]) -> "DashboardDefinition":
    # All datasets share one object catalog (metric-1), mirroring dashboards
    # built from one cube per time period.
    return DashboardDefinition.model_validate(
        {
            "id": "dash-1",
            "name": "Store Sales To Plan",
            "datasets": [
                {
                    "id": f"ds-{index}",
                    "name": name,
                    "availableObjects": {"metrics": [{"id": "metric-1"}]},
                }
                for index, name in enumerate(dataset_names)
            ],
        }
    )


def _grid_visualization(name: str) -> "Visualization":
    return Visualization.model_validate(
        {
            "key": "viz-1",
            "name": name,
            "visualizationType": "grid",
            "metrics": [{"id": "metric-1", "type": "metric"}],
        }
    )


def test_inference_matching_all_datasets_is_treated_as_unresolved() -> None:
    extractor = _extractor()
    dashboard = _inference_dashboard(
        [
            "Retail Sales Yesterday",
            "Service Sales Yesterday",
            "Total Sales Yesterday",
        ]
    )
    visualization = _grid_visualization("Store Sales Yesterday")

    inputs = extractor.visualization_inputs("project-1", dashboard, visualization)

    # All three datasets share objects and name tokens with the visualization,
    # so the inference has no discriminating signal — no edges, counted as
    # unresolved and attributed to the ambiguity guard.
    assert inputs == []
    assert extractor.report.unresolved_visualizations == 1
    assert extractor.report.visualizations_suppressed_ambiguous == 1


def test_inference_matching_both_datasets_of_a_pair_is_kept() -> None:
    extractor = _extractor()
    dashboard = _inference_dashboard(
        ["Retail Sales Yesterday", "Service Sales Yesterday"]
    )
    visualization = _grid_visualization("Store Sales Yesterday")

    inputs = extractor.visualization_inputs("project-1", dashboard, visualization)

    # Two-dataset dashboards are exempt from the ambiguity guard: a
    # visualization combining both datasets is plausible.
    assert len(inputs) == 2
    assert extractor.report.unresolved_visualizations == 0


def test_inference_matching_a_strict_subset_is_kept() -> None:
    extractor = _extractor()
    dashboard = _inference_dashboard(["Retail Sales Yesterday", "Inventory Snapshot"])
    visualization = _grid_visualization("Retail Sales Yesterday Trend")

    inputs = extractor.visualization_inputs("project-1", dashboard, visualization)

    assert inputs == [
        extractor.dataset_urn("project-1", "dash-1", dashboard.datasets[0])
    ]
    assert extractor.report.unresolved_visualizations == 0


def test_unique_derived_object_owners_maps_ids_and_drops_shared() -> None:
    model_document: Dict[str, Any] = {
        "datasets": [
            {
                "information": {"objectId": "DS-A", "name": "Retail WTD"},
                "derivedMetrics": [
                    {
                        "information": {"objectId": "A" * 32},
                        "embeddedObjects": [{"id": "B" * 32}],
                    }
                ],
                "derivedAttributes": [
                    {"information": {"objectId": "C" * 32}},
                    # Defined in both datasets -> no signal.
                    {"information": {"objectId": "D" * 32}},
                ],
            },
            {
                "information": {"objectId": "DS-B", "name": "Service WTD"},
                "derivedAttributes": [
                    {"information": {"objectId": "D" * 32}},
                    {
                        "information": {"objectId": "E" * 32},
                        # Expression-referenced shared-catalog object: must NOT
                        # be attributed to DS-B.
                        "forms": [
                            {
                                "expressions": [
                                    {
                                        "expression": {
                                            "tree": {"target": {"objectId": "F" * 32}}
                                        }
                                    }
                                ]
                            }
                        ],
                    },
                ],
            },
        ]
    }

    owners = unique_derived_object_owners(model_document)

    assert owners == {
        "A" * 32: "DS-A",
        "B" * 32: "DS-A",
        "C" * 32: "DS-A",
        "E" * 32: "DS-B",
    }
    assert "F" * 32 not in owners


def test_extract_field_names_from_model_expression() -> None:
    assert extract_field_names_from_expression("net_sales_amt") == ["net_sales_amt"]
    assert extract_field_names_from_expression(
        "(net_sales_amt + tax_amt) - discount_amt"
    ) == ["discount_amt", "net_sales_amt", "tax_amt"]


def test_extract_field_names_excludes_function_names() -> None:
    assert extract_field_names_from_expression("SUM(QTY_SOLD * UNIT_PRICE)") == [
        "QTY_SOLD",
        "UNIT_PRICE",
    ]
    # Nested analytic/window functions must not be mistaken for fields.
    assert extract_field_names_from_expression("Sum(Rank(REVENUE))") == ["REVENUE"]
    assert extract_field_names_from_expression(
        "ROW_NUMBER() OVER (PARTITION BY REGION ORDER BY NET_SALES)"
    ) == ["NET_SALES", "REGION"]


def test_extract_field_names_skips_applysimple_template_and_functions() -> None:
    assert extract_field_names_from_expression(
        "ApplySimple(\"ToNumber(#0) || '-' || #1\", CLASS, CLASS_NAME)"
    ) == ["CLASS", "CLASS_NAME"]
    assert extract_field_names_from_expression("ToNumber (DEPT_NBR)") == ["DEPT_NBR"]


def test_metric_fact_ids_from_model_accepts_nested_and_top_level_tokens() -> None:
    nested_model: Dict[str, Any] = {
        "expression": {
            "tokens": [{"target": {"objectId": "fact-1", "subType": "fact"}}]
        }
    }
    top_level_model: Dict[str, Any] = {
        "expression": {"tokens": [{"objectId": "fact-1", "subType": "fact"}]}
    }

    assert metric_fact_ids_from_model(nested_model) == ["FACT-1"]
    assert metric_fact_ids_from_model(top_level_model) == ["FACT-1"]


def test_metric_metric_ids_from_model_accepts_nested_and_top_level_tokens() -> None:
    nested_model: Dict[str, Any] = {
        "expression": {
            "tokens": [{"target": {"objectId": "metric-2", "subType": "metric"}}]
        }
    }
    top_level_model: Dict[str, Any] = {
        "expression": {"tokens": [{"objectId": "metric-2", "subType": "metric"}]}
    }

    assert metric_metric_ids_from_model(nested_model) == ["METRIC-2"]
    assert metric_metric_ids_from_model(top_level_model) == ["METRIC-2"]


def test_metric_attribute_ids_from_model_accepts_nested_and_top_level_tokens() -> None:
    nested_model: Dict[str, Any] = {
        "expression": {
            "tokens": [{"target": {"objectId": "attr-1", "subType": "attribute"}}]
        }
    }
    top_level_model: Dict[str, Any] = {
        "expression": {"tokens": [{"objectId": "attr-1", "subType": "attribute"}]}
    }

    assert metric_attribute_ids_from_model(nested_model) == ["ATTR-1"]
    assert metric_attribute_ids_from_model(top_level_model) == ["ATTR-1"]


def test_metric_consolidation_ids_from_model_accepts_nested_and_top_level_tokens() -> (
    None
):
    nested_model: Dict[str, Any] = {
        "expression": {
            "tokens": [{"target": {"objectId": "consol-1", "subType": "consolidation"}}]
        }
    }
    top_level_model: Dict[str, Any] = {
        "expression": {"tokens": [{"objectId": "consol-1", "subType": "consolidation"}]}
    }

    assert metric_consolidation_ids_from_model(nested_model) == ["CONSOL-1"]
    assert metric_consolidation_ids_from_model(top_level_model) == ["CONSOL-1"]


def test_consolidation_attribute_ids_walks_element_expression_trees() -> None:
    consolidation_model: Dict[str, Any] = {
        "elements": [
            {
                "expression": {
                    "tree": {
                        "type": "elements_object",
                        "elements": [
                            {
                                "attribute": {
                                    "objectId": "attr-1",
                                    "subType": "attribute",
                                }
                            }
                        ],
                    }
                }
            },
            {
                "expression": {
                    "tree": {
                        "type": "operator",
                        "function": "plus",
                        "left": {
                            "type": "elements_object",
                            "elements": [
                                {
                                    "attribute": {
                                        "objectId": "attr-2",
                                        "subType": "attribute",
                                    }
                                }
                            ],
                        },
                        "right": {
                            "type": "elements_object",
                            "elements": [
                                {
                                    "attribute": {
                                        "objectId": "attr-1",
                                        "subType": "attribute",
                                    }
                                }
                            ],
                        },
                    }
                }
            },
        ]
    }

    assert consolidation_attribute_ids(consolidation_model) == ["ATTR-1", "ATTR-2"]


def test_consolidation_attribute_ids_handles_missing_elements() -> None:
    assert consolidation_attribute_ids({}) == []
    assert consolidation_attribute_ids({"elements": "not-a-list"}) == []


def test_parse_attribute_relationships_extracts_parent_child_and_table() -> None:
    response: Dict[str, Any] = {
        "relationships": [
            {
                "parent": {"objectId": "parent-1", "subType": "attribute"},
                "child": {"objectId": "child-1", "subType": "attribute"},
                "relationshipTable": {
                    "objectId": "table-1",
                    "subType": "logical_table",
                    "name": "LU_MONTH",
                },
                "relationshipType": "one_to_many",
            }
        ]
    }

    relationships = parse_attribute_relationships(response)

    assert len(relationships) == 1
    relationship = relationships[0]
    assert relationship.parent_attribute_id == "PARENT-1"
    assert relationship.child_attribute_id == "CHILD-1"
    assert relationship.relationship_table_id == "TABLE-1"
    assert relationship.relationship_type == "one_to_many"


def test_parse_attribute_relationships_skips_entries_missing_parent_or_child() -> None:
    response: Dict[str, Any] = {
        "relationships": [
            {"child": {"objectId": "child-1"}},
            {"parent": {"objectId": "parent-1"}},
            "not-a-dict",
        ]
    }

    assert parse_attribute_relationships(response) == []


def test_physical_table_uses_context_database_over_mstr_namespace() -> None:
    extractor = _extractor()
    # The JDBC connection provides the real warehouse database; MicroStrategy's
    # table "namespace" is a logical namespace (dedup-suffixed) and must lose.
    context = WarehouseLineageContext(
        platform="snowflake",
        env="PROD",
        database="MY_EDW_DB",
        schema="SALES_DM",
    )

    index = extractor.model_lineage_index_from_tables(
        [
            {
                "physicalTable": {
                    "namespace": "SALES_DM_1",
                    "tablePrefix": "SALES_DM.",
                    "tableName": "W_SLS_ITEM_DY_A",
                },
                "facts": [
                    {
                        "information": {"objectId": "fact-1"},
                        # Real modeling responses carry the warehouse's
                        # canonical upper case.
                        "expression": {"text": "NET_SALES_QTY"},
                    }
                ],
                "attributes": [],
            }
        ],
        lambda _: context,
    )

    # Field urns must be lowercased to anchor on the warehouse connector's
    # lowercase schema fieldPaths; schemaField urns match case-sensitively.
    upstreams = index.fact_field_urns(["fact-1"])
    assert upstreams == [
        "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:snowflake,"
        "my_edw_db.sales_dm.w_sls_item_dy_a,PROD),net_sales_qty)"
    ]


def test_convert_urns_to_lowercase_false_preserves_warehouse_case() -> None:
    extractor = _extractor()
    context = WarehouseLineageContext(
        platform="snowflake",
        env="PROD",
        database="MY_DB",
        schema="MY_DM",
        convert_urns_to_lowercase=False,
    )

    index = extractor.model_lineage_index_from_tables(
        [
            {
                "physicalTable": {
                    "namespace": "MY_DM_1",
                    "tablePrefix": "MY_DM.",
                    "tableName": "SALES_ITEM_DAY_FACT",
                },
                "facts": [
                    {
                        "information": {"objectId": "fact-1"},
                        "expression": {"text": "NET_SLS_QTY"},
                    }
                ],
                "attributes": [],
            }
        ],
        lambda _: context,
    )

    assert index.fact_field_urns(["fact-1"]) == [
        "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:snowflake,"
        "MY_DB.MY_DM.SALES_ITEM_DAY_FACT,PROD),NET_SLS_QTY)"
    ]


def test_column_lowercase_false_keeps_column_case_while_table_is_lowercased() -> None:
    extractor = _extractor()
    context = WarehouseLineageContext(
        platform="snowflake",
        env="PROD",
        database="MY_DB",
        schema="MY_DM",
        convert_urns_to_lowercase=True,
        convert_column_urns_to_lowercase=False,
    )

    index = extractor.model_lineage_index_from_tables(
        [
            {
                "physicalTable": {
                    "namespace": "MY_DM_1",
                    "tablePrefix": "MY_DM.",
                    "tableName": "SALES_ITEM_DAY_FACT",
                },
                "facts": [
                    {
                        "information": {"objectId": "fact-1"},
                        "expression": {"text": "NET_SLS_QTY"},
                    }
                ],
                "attributes": [],
            }
        ],
        lambda _: context,
    )

    assert index.fact_field_urns(["fact-1"]) == [
        "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:snowflake,"
        "my_db.my_dm.sales_item_day_fact,PROD),NET_SLS_QTY)"
    ]


def test_warehouse_schema_lookup_failure_is_reported_and_retried() -> None:
    extractor = _extractor()
    urn = "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.tbl,PROD)"
    graph = mock.Mock()
    graph.get_schema_metadata.side_effect = RuntimeError("gms unavailable")

    assert extractor._warehouse_schema(urn, graph).lookup_failed
    assert extractor._warehouse_schema(urn, graph).lookup_failed

    assert graph.get_schema_metadata.call_count == 2
    assert [w.title for w in extractor.report.warnings] == [
        "Failed to fetch warehouse schema from DataHub"
    ]


def test_warehouse_without_schema_is_looked_up_once() -> None:
    extractor = _extractor()
    urn = "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.tbl,PROD)"
    graph = mock.Mock()
    graph.get_schema_metadata.return_value = None

    for _ in range(2):
        schema = extractor._warehouse_schema(urn, graph)
        assert schema.field_by_name is None and not schema.lookup_failed

    assert graph.get_schema_metadata.call_count == 1
    assert not extractor.report.warnings


def test_model_lineage_anchors_columns_to_graph_field_casing() -> None:
    # When the warehouse dataset's schema is in the graph, column urns must adopt
    # its actual casing regardless of what MicroStrategy reports, so edges anchor
    # to real fields even when the two systems disagree on case.
    extractor = _extractor()
    context = WarehouseLineageContext(
        platform="snowflake", env="PROD", database="MY_EDW_DB", schema="SALES_DM"
    )
    field = mock.Mock()
    field.fieldPath = "Net_Sales_Qty"
    schema = mock.Mock()
    schema.fields = [field]
    graph = mock.Mock()
    graph.get_schema_metadata.return_value = schema

    index = extractor.model_lineage_index_from_tables(
        [
            {
                "physicalTable": {"tableName": "W_SLS_ITEM_DY_A"},
                "facts": [
                    {
                        "information": {"objectId": "fact-1"},
                        "expression": {"text": "NET_SALES_QTY"},
                    }
                ],
                "attributes": [],
            }
        ],
        lambda _: context,
        graph=graph,
    )

    assert index.fact_field_urns(["fact-1"]) == [
        "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:snowflake,"
        "my_edw_db.sales_dm.w_sls_item_dy_a,PROD),Net_Sales_Qty)"
    ]


def test_model_lineage_index_maps_facts_and_attribute_forms_to_fields() -> None:
    extractor = _extractor()
    context = WarehouseLineageContext(
        platform="snowflake",
        env="PROD",
        database="SALES_DB",
        schema="SALES",
    )

    index = extractor.model_lineage_index_from_tables(
        [
            {
                "physicalTable": {
                    "namespace": "SALES_DB",
                    "tablePrefix": "ORDERS.",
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
        lambda _: context,
    )

    upstream_dataset_urn = (
        "urn:li:dataset:"
        "(urn:li:dataPlatform:snowflake,sales_db.orders.fact_orders,PROD)"
    )
    assert index.fact_field_urns(["fact-1"]) == [
        f"urn:li:schemaField:({upstream_dataset_urn},net_sales_amt)"
    ]
    assert index.attribute_field_urns("attr-1", "ID") == [
        f"urn:li:schemaField:({upstream_dataset_urn},order_date_id)"
    ]


def test_qualify_table_name_two_part_platform_drops_schema() -> None:
    # MySQL has no schema layer, so its native urn is database.table; the
    # MicroStrategy schema/tablePrefix must not leak in as a third part.
    assert (
        qualify_table_name("orders", database="shop_db", schema="ignored", name_parts=2)
        == "shop_db.orders"
    )
    assert (
        qualify_table_name(
            "shop_db.orders", database="shop_db", schema="ignored", name_parts=2
        )
        == "shop_db.orders"
    )


def test_model_lineage_uses_two_part_names_for_mysql() -> None:
    extractor = _extractor()
    context = WarehouseLineageContext(
        platform="mysql",
        env="PROD",
        database="SHOP_DB",
        schema="SHOP",
    )

    index = extractor.model_lineage_index_from_tables(
        [
            {
                "physicalTable": {"tablePrefix": "SHOP.", "tableName": "fact_orders"},
                "facts": [
                    {
                        "information": {"objectId": "fact-1"},
                        "expression": {"text": "net_sales_amt"},
                    }
                ],
                "attributes": [],
            }
        ],
        lambda _: context,
    )

    assert index.fact_field_urns(["fact-1"]) == [
        "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:mysql,"
        "shop_db.fact_orders,PROD),net_sales_amt)"
    ]


def test_warehouse_field_upstreams_from_sql_through_temp_tables() -> None:
    # Real MicroStrategy multi-pass SQL: base table -> volatile temp table ->
    # final SELECT. Column lineage must flow through the temp table to the base
    # columns, and output columns must match dataset fields case-insensitively.
    extractor = _extractor()
    context = WarehouseLineageContext(
        platform="snowflake",
        env="PROD",
        database="SALES_DB",
        schema="SALES",
    )
    multipass_sql = (
        "CREATE VOLATILE TABLE T0SP000 AS\n"
        "select region_number as region, net_sales_amt as revenue "
        "from SALES.fact_sales\n"
        "\n"
        "select region, revenue from T0SP000\n"
    )

    field_upstreams = extractor.warehouse_lineage_from_sql(
        multipass_sql,
        context,
        dataset_field_paths=["Region", "Revenue"],
    ).field_upstreams

    base = (
        "urn:li:dataset:(urn:li:dataPlatform:snowflake,sales_db.sales.fact_sales,PROD)"
    )
    assert field_upstreams == {
        "Region": [f"urn:li:schemaField:({base},region_number)"],
        "Revenue": [f"urn:li:schemaField:({base},net_sales_amt)"],
    }


def _schema_lookup_graph() -> mock.Mock:
    schema = SchemaMetadataClass(
        schemaName="fact_sales",
        platform="urn:li:dataPlatform:snowflake",
        version=0,
        hash="",
        platformSchema=OtherSchemaClass(rawSchema=""),
        fields=[
            SchemaFieldClass(
                fieldPath=name,
                nativeDataType="NUMBER",
                type=SchemaFieldDataTypeClass(type=NumberTypeClass()),
            )
            for name in ("region_number", "net_sales_amt")
        ],
    )

    def get_entities(
        entity_name: str,
        urns: List[str],
        aspects: List[str],
        with_system_metadata: bool,
    ) -> Dict[str, Dict[str, Any]]:
        return {
            urn: {"schemaMetadata": (schema, None)}
            for urn in urns
            if urn.endswith("sales_db.sales.fact_sales,PROD)")
        }

    graph = mock.Mock()
    graph.get_entities.side_effect = get_entities
    return graph


def test_schema_resolver_with_a_graph_resolves_a_table() -> None:
    lineage = _extractor().warehouse_lineage_from_sql(
        "select * from SALES.fact_sales",
        _CONTEXT,
        ["region_number", "net_sales_amt"],
        graph=_schema_lookup_graph(),
    )

    assert lineage.upstream_urns == [_FACT_SALES]
    assert lineage.field_upstreams == {
        "region_number": [f"urn:li:schemaField:({_FACT_SALES},region_number)"],
        "net_sales_amt": [f"urn:li:schemaField:({_FACT_SALES},net_sales_amt)"],
    }


def test_warehouse_field_upstreams_from_sql_requires_final_select() -> None:
    extractor = _extractor()
    context = WarehouseLineageContext(
        platform="snowflake", env="PROD", database="SALES_DB", schema="SALES"
    )

    # A script whose final statement materializes a table (no trailing SELECT
    # defining the dataset's columns) yields no field-level lineage.
    assert (
        extractor.warehouse_lineage_from_sql(
            "create table SALES.snapshot as select region from SALES.fact_sales",
            context,
            dataset_field_paths=["Region"],
        ).field_upstreams
        == {}
    )


def _compound_grid_dashboard(pages: List[str]) -> DashboardDefinition:
    """A compound-grid dossier structurally mirroring the live shape: one
    dataset per (family x page), one visualization per page whose column sets
    are named by family. Shared metric/dimension ids repeat across every
    dataset; each family's plan metric also appears in the combined dataset,
    so ids discriminate the family but never the page."""
    datasets = []
    visualizations = []
    for page in pages:
        datasets.extend(
            [
                {
                    "id": f"ds-store-{page.lower()}",
                    "name": f"STORE SALES {page}",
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
                    "id": f"ds-web-{page.lower()}",
                    "name": f"WEB SALES {page}",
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
                    "id": f"ds-combined-{page.lower()}",
                    "name": f"COMBINED TOTALS {page}",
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
            ]
        )
        visualizations.append(
            {
                "key": f"viz-{page.lower()}",
                "name": f"Sales {page}",
                "visualizationType": "compound_grid",
                "runtimeDefinition": {
                    "definition": {
                        "grid": {
                            "columnSets": [
                                {
                                    "key": f"cs-store-{page.lower()}",
                                    "name": "STORE",
                                    "columns": [
                                        {
                                            "type": "attribute",
                                            "id": "LBL1",
                                            "name": f"STORE {page}",
                                        },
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
                                                    "id": f"D100-{page}",
                                                    "name": "Pct To Plan",
                                                    "derived": True,
                                                    "dataType": "double",
                                                },
                                            ],
                                        },
                                    ],
                                },
                                {
                                    "key": f"cs-web-{page.lower()}",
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
                                                    "id": f"D200-{page}",
                                                    "name": "Pct To Plan",
                                                    "derived": True,
                                                    "dataType": "double",
                                                },
                                            ],
                                        },
                                    ],
                                },
                                # "TOTAL SALES" never token- or id-matches the
                                # "COMBINED TOTALS" dataset (TOTAL is a stop
                                # word), so it stays unbound.
                                {
                                    "key": f"cs-total-{page.lower()}",
                                    "name": "TOTAL SALES",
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
                                                    "id": f"D300-{page}",
                                                    "name": "Pct To Plan",
                                                    "derived": True,
                                                    "dataType": "double",
                                                },
                                            ],
                                        },
                                    ],
                                },
                            ]
                        }
                    }
                },
            }
        )
    return DashboardDefinition.from_api_response(
        object_id="dash-grid",
        object_name="Sales Overview",
        response={
            "definition": {
                "datasets": datasets,
                "chapters": [
                    {
                        "key": "ch-1",
                        "name": "SALES",
                        "pages": [
                            {
                                "key": f"pg-{page.lower()}",
                                "name": page,
                                "visualizations": [visualization],
                            }
                            for page, visualization in zip(
                                pages, visualizations, strict=True
                            )
                        ],
                    }
                ],
            }
        },
    )


def test_bind_visualization_column_sets_by_page_name_and_ids() -> None:
    dashboard = _compound_grid_dashboard(["WTD", "MTD"])
    visualization = next(
        viz for viz in dashboard.visualizations if viz.key == "viz-wtd"
    )

    binding = bind_visualization_column_sets(dashboard, visualization)

    # "SALES" name-matches the store and web datasets and M100 id-matches all
    # three, so the total group's candidates are ambiguous and it stays
    # unbound, even though one page dataset is left over.
    assert binding.dataset_id_by_column_set == {
        "cs-store-wtd": "ds-store-wtd",
        "cs-web-wtd": "ds-web-wtd",
    }
    assert binding.unbound_column_sets == ["cs-total-wtd"]
    assert binding.dataset_ids == ["ds-store-wtd", "ds-web-wtd"]


def test_bind_visualization_column_sets_ambiguous_group_stays_unbound() -> None:
    dashboard = _compound_grid_dashboard(["WTD", "MTD"])
    visualization = Visualization.model_validate(
        {
            "key": "viz-lone",
            "name": "Sales Summary",
            # No page context and a group name matching several datasets:
            # ambiguous.
            "runtimeDefinition": {
                "definition": {
                    "grid": {
                        "columnSets": [
                            {
                                "key": "cs-lone",
                                "name": "SALES",
                                "columns": [
                                    {
                                        "type": "templateMetrics",
                                        "elements": [
                                            {
                                                "type": "metric",
                                                "id": "M100",
                                                "name": "Net Amount",
                                            }
                                        ],
                                    }
                                ],
                            }
                        ]
                    }
                }
            },
        }
    )

    binding = bind_visualization_column_sets(dashboard, visualization)

    assert binding.dataset_id_by_column_set == {}
    assert binding.unbound_column_sets == ["cs-lone"]


def test_visualization_inputs_bound_by_column_sets() -> None:
    extractor = _extractor()
    dashboard = _compound_grid_dashboard(["WTD", "MTD"])
    visualization = next(
        viz for viz in dashboard.visualizations if viz.key == "viz-wtd"
    )

    inputs = extractor.visualization_inputs("project-1", dashboard, visualization)

    assert [urn.split(",")[1] for urn in inputs] == [
        "project-1.dash-grid.ds-store-wtd",
        "project-1.dash-grid.ds-web-wtd",
    ]
    assert extractor.report.visualizations_bound_by_column_sets == 1
    assert extractor.report.column_sets_unbound == 1


def test_metric_formula_references_parses_and_dedupes() -> None:
    assert metric_formula_references(
        "(({Net Amount} - {Net Amount LY}) / Abs({Net Amount LY})) * 100"
    ) == ["Net Amount", "Net Amount LY"]
    assert metric_formula_references("Sum(NET_AMT)") == []
    assert metric_formula_references("") == []


def test_visualization_inputs_skip_unresolved_explicit_datasets() -> None:
    # Named datasets that are not on the dashboard must not fall through to
    # single-dataset or inferred binding.
    extractor = _extractor()
    dashboard = _inference_dashboard(["Sales"])
    visualization = Visualization.model_validate(
        {"key": "viz-1", "name": "Sales", "datasets": [{"id": "ds-missing"}]}
    )

    assert extractor.visualization_inputs("project-1", dashboard, visualization) == []


def test_visualization_inputs_match_dataset_ids_ignoring_case() -> None:
    extractor = _extractor()
    dashboard = _inference_dashboard(["Sales", "Margin"])
    dataset_id = dashboard.datasets[0].id
    visualization = Visualization.model_validate(
        {"key": "viz-1", "name": "Sales", "datasets": [{"id": dataset_id.upper()}]}
    )

    inputs = extractor.visualization_inputs("project-1", dashboard, visualization)

    assert inputs == [
        extractor.dataset_urn("project-1", dashboard.id, dashboard.datasets[0])
    ]
    dashboard.visualizations = [visualization]
    assert extractor.unresolved_visualization_datasets(dashboard) == {}


def test_column_set_name_match_contradicted_by_member_ids_stays_unbound() -> None:
    dashboard = _compound_grid_dashboard(["WTD"])
    visualization = Visualization.model_validate(
        {
            "key": "viz-1",
            "pageName": "WTD",
            "runtimeDefinition": {
                "definition": {
                    "grid": {
                        "columnSets": [
                            {
                                # Names the store dataset, but its only member
                                # metric lives in none of the page's datasets.
                                "key": "cs-store",
                                "name": "STORE",
                                "columns": [
                                    {
                                        "type": "templateMetrics",
                                        "elements": [
                                            {"type": "metric", "id": "M-OTHER"}
                                        ],
                                    }
                                ],
                            }
                        ]
                    }
                }
            },
        }
    )

    binding = bind_visualization_column_sets(dashboard, visualization)

    assert binding.unbound_column_sets == ["cs-store"]


def test_column_sets_without_dashboard_datasets_are_unbound() -> None:
    dashboard = DashboardDefinition.from_api_response(
        object_id="dash-1",
        object_name="Empty",
        response={"definition": {"datasets": []}},
    )
    visualization = Visualization.model_validate(
        {
            "key": "viz-1",
            "runtimeDefinition": {
                "definition": {"grid": {"columnSets": [{"key": "cs-1", "name": "A"}]}}
            },
        }
    )

    binding = bind_visualization_column_sets(dashboard, visualization)

    assert binding.unbound_column_sets == ["cs-1"]


def test_visualization_inputs_counts_unbound_column_sets() -> None:
    extractor = _extractor()
    dashboard = _compound_grid_dashboard(["WTD", "MTD"])
    visualization = Visualization.model_validate(
        {
            "key": "viz-mixed",
            "name": "Sales Mixed",
            "pageName": "WTD",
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
                                                "id": "M200",
                                                "name": "Store Plan Amt",
                                            }
                                        ],
                                    }
                                ],
                            },
                            # Matches nothing.
                            {"key": "cs-zzz", "name": "ZZZ"},
                        ]
                    }
                }
            },
        }
    )

    inputs = extractor.visualization_inputs("project-1", dashboard, visualization)

    assert len(inputs) == 1
    assert extractor.report.column_sets_unbound == 1
    assert extractor.report.visualizations_bound_by_column_sets == 1


def test_nameless_and_colliding_column_sets_are_unbound_not_guessed() -> None:
    dashboard = _compound_grid_dashboard(["WTD"])
    visualization = Visualization.model_validate(
        {
            "key": "viz-odd",
            "name": "Sales Odd",
            "pageName": "WTD",
            "runtimeDefinition": {
                "definition": {
                    "grid": {
                        "columnSets": [
                            # No key, no name: no join identifier.
                            {"columns": []},
                            # Two groups sharing one name and no keys collide.
                            {"name": "STORE"},
                            {"name": "STORE"},
                        ]
                    }
                }
            },
        }
    )

    binding = bind_visualization_column_sets(dashboard, visualization)

    assert binding.dataset_id_by_column_set == {}
    assert len(binding.unbound_column_sets) == 3


def test_page_name_without_match_falls_back_to_all_datasets() -> None:
    dashboard = _compound_grid_dashboard(["WTD"])
    visualization = Visualization.model_validate(
        {
            "key": "viz-qtd",
            "name": "Sales QTD",
            # No dataset name contains QTD; the page filter must widen to all
            # datasets instead of binding nothing.
            "pageName": "QTD",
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
                                                "id": "M200",
                                                "name": "Store Plan Amt",
                                            }
                                        ],
                                    }
                                ],
                            }
                        ]
                    }
                }
            },
        }
    )

    binding = bind_visualization_column_sets(dashboard, visualization)

    assert binding.dataset_id_by_column_set == {"cs-store": "ds-store-wtd"}


def test_datasource_for_model_table_matches_exact_id_then_unique_name(
    mixed_datasources: List[Datasource],
) -> None:
    datasources = mixed_datasources

    by_id: Dict[str, object] = {
        "primaryDataSource": {"objectId": "bbb222", "name": "other"}
    }
    by_name: Dict[str, object] = {
        "primaryDataSource": {"objectId": "ZZZ999", "name": "oracle_ds"}
    }
    unknown: Dict[str, object] = {
        "primaryDataSource": {"objectId": "ZZZ999", "name": "missing_ds"}
    }

    assert datasource_for_model_table(by_id, datasources) == datasources[1]
    assert datasource_for_model_table(by_name, datasources) == datasources[0]
    assert datasource_for_model_table(unknown, datasources) is None
    assert datasource_for_model_table({}, datasources) is None


def test_datasource_for_model_table_rejects_duplicate_names(
    mixed_datasources: List[Datasource],
) -> None:
    twin = Datasource.model_validate(
        {"id": "CCC333", "name": "oracle_ds", "database": {"type": "oracle"}}
    )
    table: Dict[str, object] = {"primaryDataSource": {"name": "oracle_ds"}}

    assert datasource_for_model_table(table, [*mixed_datasources, twin]) is None


def test_datasource_for_model_table_rejects_duplicate_ids_without_name_fallback(
    mixed_datasources: List[Datasource],
) -> None:
    twin = Datasource.model_validate(
        {"id": "aaa111", "name": "oracle_ds", "database": {"type": "oracle"}}
    )
    table: Dict[str, object] = {
        "primaryDataSource": {"objectId": "AAA111", "name": "snowflake_ds"}
    }

    assert datasource_for_model_table(table, [*mixed_datasources, twin]) is None


def test_model_lineage_index_resolves_each_table_from_its_own_context() -> None:
    contexts = {
        "oracle_table": WarehouseLineageContext(
            platform="oracle", env="PROD", database="ora_db", schema="ora"
        ),
        "snowflake_table": WarehouseLineageContext(
            platform="snowflake", env="PROD", database="snow_db", schema="snow"
        ),
    }

    def table(name: str, fact_id: str) -> Dict[str, object]:
        return {
            "physicalTable": {"tableName": name},
            "facts": [
                {"information": {"objectId": fact_id}, "expression": {"text": "AMOUNT"}}
            ],
            "attributes": [],
        }

    def resolver(table: Dict[str, object]) -> Optional[WarehouseLineageContext]:
        physical = table["physicalTable"]
        assert isinstance(physical, dict)
        return contexts.get(str(physical["tableName"]))

    index = _extractor().model_lineage_index_from_tables(
        [
            table("oracle_table", "fact-1"),
            table("snowflake_table", "fact-2"),
            table("unmapped_table", "fact-3"),
        ],
        resolver,
    )

    assert index.fact_field_urns(["fact-1"]) == [
        "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:oracle,"
        "ora_db.ora.oracle_table,PROD),amount)"
    ]
    assert index.fact_field_urns(["fact-2"]) == [
        "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:snowflake,"
        "snow_db.snow.snowflake_table,PROD),amount)"
    ]
    assert index.fact_field_urns(["fact-3"]) == []


def _generate_volatile_ctas() -> str:
    # sqlglot logs "Unsupported property volatileproperty" while generating this.
    return sqlglot.parse_one(
        "CREATE VOLATILE TABLE t0 AS SELECT a FROM b", dialect="teradata"
    ).sql(dialect="snowflake")


def test_sqlglot_warning_is_suppressed_and_counted_by_matched_prefix(
    caplog: pytest.LogCaptureFixture,
) -> None:
    report = MicroStrategyReport()

    with caplog.at_level(logging.WARNING, logger="sqlglot"):
        with suppress_sqlglot_warnings(report):
            _generate_volatile_ctas()
        assert not [r for r in caplog.records if r.name == "sqlglot"]

        _generate_volatile_ctas()
        assert [r for r in caplog.records if r.name == "sqlglot"]

    assert set(report.sqlglot_warnings_suppressed) == set(
        MSTR_SQLGLOT_SUPPRESSED_PREFIXES
    )
    assert sum(report.sqlglot_warnings_suppressed.values()) > 0


def test_other_sqlglot_warnings_pass_through_the_filter(
    caplog: pytest.LogCaptureFixture,
) -> None:
    report = MicroStrategyReport()

    with caplog.at_level(logging.WARNING, logger="sqlglot"):
        with suppress_sqlglot_warnings(report):
            logging.getLogger("sqlglot").warning("Something else")

    assert [r.getMessage() for r in caplog.records] == ["Something else"]
    assert not report.sqlglot_warnings_suppressed


def test_identical_sql_is_parsed_once_and_matched_per_dataset() -> None:
    extractor = _extractor()

    first = extractor.warehouse_lineage_from_sql(
        _MULTIPASS_SQL, _CONTEXT, ["Region", "Revenue"], label="rep-1"
    )
    # Same report SQL, different field casing, must reuse the parse.
    second = extractor.warehouse_lineage_from_sql(
        _MULTIPASS_SQL, _CONTEXT, ["REVENUE"], label="rep-1"
    )

    assert first.upstream_urns == second.upstream_urns == [_FACT_SALES]
    assert first.field_upstreams == {
        "Region": [f"urn:li:schemaField:({_FACT_SALES},region_number)"],
        "Revenue": [f"urn:li:schemaField:({_FACT_SALES},net_sales_amt)"],
    }
    assert second.field_upstreams == {
        "REVENUE": [f"urn:li:schemaField:({_FACT_SALES},net_sales_amt)"]
    }
    report = extractor.report
    assert report.sql_parses_executed == 1
    assert report.sql_parse_cache_hits == 1
    assert report.sql_views_parsed == 2


def test_column_lineage_request_is_part_of_the_cache_key() -> None:
    extractor = _extractor()

    table_only = extractor.warehouse_lineage_from_sql(_MULTIPASS_SQL, _CONTEXT, [])
    with_fields = extractor.warehouse_lineage_from_sql(
        _MULTIPASS_SQL, _CONTEXT, ["Region"]
    )

    assert table_only.field_upstreams == {}
    assert with_fields.field_upstreams == {
        "Region": [f"urn:li:schemaField:({_FACT_SALES},region_number)"]
    }
    assert extractor.report.sql_parses_executed == 2
    assert extractor.report.sql_parse_cache_hits == 0


def test_warehouse_context_is_part_of_the_cache_key() -> None:
    extractor = _extractor()
    other_context = WarehouseLineageContext(
        platform="snowflake", env="PROD", database="OTHER_DB", schema="SALES"
    )

    sales = extractor.warehouse_lineage_from_sql(
        "select region from fact_sales", _CONTEXT, []
    )
    other = extractor.warehouse_lineage_from_sql(
        "select region from fact_sales", other_context, []
    )

    assert sales.upstream_urns == [_FACT_SALES]
    assert other.upstream_urns == [
        "urn:li:dataset:(urn:li:dataPlatform:snowflake,other_db.sales.fact_sales,PROD)"
    ]
    assert extractor.report.sql_parses_executed == 2
    assert extractor.report.sql_parse_cache_hits == 0


def test_failed_parse_is_reported_once_and_served_from_the_cache() -> None:
    extractor = _extractor()

    with mock.patch(
        "datahub.ingestion.source.microstrategy.lineage.create_lineage_from_sql_statements",
        side_effect=RuntimeError("parser exploded"),
    ) as parse:
        for _ in range(3):
            assert (
                extractor.warehouse_lineage_from_sql(
                    "select * from fact_sales", _CONTEXT, [], label="Sales Cube (ds-1)"
                ).upstream_urns
                == []
            )

    assert parse.call_count == 1
    report = extractor.report
    assert report.sql_parse_failure_count == 1
    assert len(report.warnings) == 1
    assert any(
        context.startswith("Sales Cube (ds-1) (cached failure)")
        for context in report.warnings[0].context or []
    )
    assert report.sql_parse_failure_cache_hits == 2
    assert report.sql_views_parsed == 3


def test_parse_cache_spills_past_its_memory_size_without_losing_entries() -> None:
    with mock.patch(
        "datahub.ingestion.source.microstrategy.lineage.MSTR_CACHE_MEMORY_ENTRIES", 2
    ):
        extractor = _extractor()
    sqls = [f"select * from fact_{index}" for index in range(6)]

    for sql in sqls:
        extractor.warehouse_lineage_from_sql(sql, _CONTEXT, [])
    for sql in sqls:
        extractor.warehouse_lineage_from_sql(sql, _CONTEXT, [])

    # Spilled entries are served from disk, not evicted.
    assert extractor.report.sql_parses_executed == 6
    assert extractor.report.sql_parse_cache_hits == 6
    store = extractor._parsed_sql_views._store
    assert store is not None
    assert len(store._active_object_cache) <= 2
    on_disk = store.sql_query(f"SELECT COUNT(*) FROM {store.tablename}")[0][0]
    assert on_disk >= 4


def test_project_reset_drops_the_parse_cache() -> None:
    extractor = _extractor()
    extractor.warehouse_lineage_from_sql(_MULTIPASS_SQL, _CONTEXT, [])

    extractor.reset_project_caches()
    extractor.warehouse_lineage_from_sql(_MULTIPASS_SQL, _CONTEXT, [])

    assert extractor.report.sql_parses_executed == 2


def test_one_schema_resolver_is_shared_across_parses() -> None:
    extractor = _extractor()
    graph = mock.MagicMock()
    graph.get_entities.return_value = {}
    resolvers: List[object] = []

    def fake_parse(**kwargs: object) -> NoReturn:
        resolvers.append(kwargs["schema_resolver"])
        raise RuntimeError("stop after capturing the resolver")

    with mock.patch(
        "datahub.ingestion.source.microstrategy.lineage.create_lineage_from_sql_statements",
        side_effect=fake_parse,
    ):
        extractor.warehouse_lineage_from_sql(
            "select * from a", _CONTEXT, [], graph=graph
        )
        extractor.warehouse_lineage_from_sql(
            "select * from b", _CONTEXT, [], graph=graph
        )

    assert len(resolvers) == 2
    assert resolvers[0] is resolvers[1]
    extractor.close()


def test_schema_resolver_is_closed_with_the_extractor() -> None:
    extractor = _extractor()
    graph = mock.MagicMock()
    graph.get_entities.return_value = {}

    with mock.patch.object(
        SchemaResolver, "close", autospec=True, side_effect=SchemaResolver.close
    ) as close:
        extractor.warehouse_lineage_from_sql(
            "select region from fact_sales", _CONTEXT, [], graph=graph
        )
        assert close.call_count == 0
        extractor.close()

    assert extractor.report.schema_resolver.num_schema_cache_misses == 1
    assert close.call_count == 1


def _flaky_schema_graph(failures: int) -> mock.Mock:
    graph = _schema_lookup_graph()
    healthy = graph.get_entities.side_effect
    calls: List[int] = []

    def get_entities(**kwargs: Any) -> Dict[str, Dict[str, Any]]:
        calls.append(1)
        if len(calls) <= failures:
            raise ConnectionError("gms unavailable")
        return healthy(**kwargs)

    graph.get_entities.side_effect = get_entities
    return graph


_COLUMN_SQL = "select region_number, net_sales_amt from SALES.fact_sales"
_COLUMNS = ["region_number", "net_sales_amt"]


def test_transient_schema_fetch_failure_is_not_cached_and_skips_column_lineage() -> (
    None
):
    extractor = _extractor()
    graph = _flaky_schema_graph(failures=1)

    first = extractor.warehouse_lineage_from_sql(
        _COLUMN_SQL, _CONTEXT, _COLUMNS, graph=graph
    )

    assert first.upstream_urns == [_FACT_SALES]
    assert first.field_upstreams == {}
    assert extractor.report.warehouse_schema_lookup_failures > 0
    assert [w.title for w in extractor.report.warnings] == [
        "Failed to fetch upstream schemas from DataHub"
    ]

    retried = extractor.warehouse_lineage_from_sql(
        _COLUMN_SQL, _CONTEXT, _COLUMNS, graph=graph
    )

    assert extractor.report.sql_parses_executed == 2
    assert retried.field_upstreams == {
        name: [f"urn:li:schemaField:({_FACT_SALES},{name})"] for name in _COLUMNS
    }


def test_table_without_a_datahub_schema_keeps_the_column_casing_heuristic() -> None:
    extractor = _extractor()
    graph = mock.MagicMock()
    graph.get_entities.return_value = {}

    lineage = extractor.warehouse_lineage_from_sql(
        _COLUMN_SQL, _CONTEXT, _COLUMNS, graph=graph
    )

    assert lineage.field_upstreams
    assert not extractor.report.warnings
    assert extractor.report.warehouse_schema_lookup_failures == 0


def test_missing_sql_parsing_dependency_is_a_configuration_error() -> None:
    extractor = _extractor()

    with mock.patch(
        "datahub.ingestion.source.microstrategy.lineage.create_lineage_from_sql_statements",
        side_effect=ImportError("No module named 'sqlparse'"),
    ) as parse:
        for _ in range(2):
            with pytest.raises(ConfigurationError, match="microstrategy"):
                extractor.warehouse_lineage_from_sql(_COLUMN_SQL, _CONTEXT, [])

    assert parse.call_count == 2
    assert extractor.report.sql_parse_failure_count == 0
    assert extractor.report.sql_views_parsed == 0


def test_ddl_only_sql_has_no_statements_and_is_never_parsed() -> None:
    extractor = _extractor()

    for _ in range(2):
        lineage = extractor.warehouse_lineage_from_sql("drop table t0", _CONTEXT, [])
        assert lineage.upstream_urns == []

    report = extractor.report
    assert report.sql_parses_executed == 0
    assert report.sql_views_parsed == 0
    assert report.sql_parse_cache_hits == 0
    assert not report.warnings


def test_graph_presence_is_part_of_the_cache_key() -> None:
    extractor = _extractor()
    graph = mock.MagicMock()
    graph.get_entities.return_value = {}

    extractor.warehouse_lineage_from_sql(_COLUMN_SQL, _CONTEXT, [])
    extractor.warehouse_lineage_from_sql(_COLUMN_SQL, _CONTEXT, [], graph=graph)

    assert extractor.report.sql_parses_executed == 2
    assert extractor.report.sql_parse_cache_hits == 0


def test_each_warehouse_gets_its_own_schema_resolver_closed_on_reset() -> None:
    extractor = _extractor()
    graph = mock.MagicMock()
    graph.get_entities.return_value = {}
    postgres = WarehouseLineageContext(platform="postgres", env="PROD")

    extractor.warehouse_lineage_from_sql(_COLUMN_SQL, _CONTEXT, [], graph=graph)
    extractor.warehouse_lineage_from_sql("select a from t", postgres, [], graph=graph)
    extractor.warehouse_lineage_from_sql("select b from u", _CONTEXT, [], graph=graph)

    resolvers = list(extractor._schema_resolvers.values())
    assert len(resolvers) == 2
    assert {resolver.platform for resolver in resolvers} == {"snowflake", "postgres"}

    extractor.reset_project_caches()

    assert not extractor._schema_resolvers
    assert all(resolver.closed for resolver in resolvers)


def test_fact_uniqueness_is_checked_per_fact() -> None:
    orders = "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.s.orders,PROD)"
    returns = "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.s.returns,PROD)"
    index = ModelLineageIndex(
        fact_upstreams={
            "FACT-SALES": [
                ModelFieldLineage(orders, [f"urn:li:schemaField:({orders},amount)"])
            ],
            "FACT-RETURNS": [
                ModelFieldLineage(returns, [f"urn:li:schemaField:({returns},amount)"])
            ],
            "FACT-SHARED": [
                ModelFieldLineage(orders, [f"urn:li:schemaField:({orders},qty)"]),
                ModelFieldLineage(returns, [f"urn:li:schemaField:({returns},qty)"]),
            ],
        },
        attribute_upstreams={},
        attribute_form_upstreams={},
    )

    assert index.fact_field_urns(
        ["fact-sales", "fact-returns", "fact-shared"], unambiguous_only=True
    ) == [
        f"urn:li:schemaField:({orders},amount)",
        f"urn:li:schemaField:({returns},amount)",
    ]


def test_model_lineage_skips_a_table_with_a_database_but_no_schema() -> None:
    extractor = _extractor()
    context = WarehouseLineageContext(platform="snowflake", env="PROD", database="DB")
    table: Dict[str, object] = {
        "physicalTable": {"tableName": "orders"},
        "facts": [
            {"information": {"objectId": "fact-1"}, "expression": {"text": "AMOUNT"}}
        ],
        "attributes": [],
    }

    index = extractor.model_lineage_index_from_tables([table], lambda _: context)

    assert index.fact_field_urns(["fact-1"]) == []


def test_datasource_mapping_defaults_apply_alongside_a_connection_entry() -> None:
    datasource = DatasourceReference.model_validate(
        {
            "id": "source-1",
            "name": "Oracle Finance",
            "database": {
                "type": "oracle",
                "connection": {"id": "conn-1", "name": "Oracle Finance Connection"},
            },
        }
    )
    mapping = {
        "Oracle Finance": ConnectionPlatformConfig(
            default_database="FINDB", default_schema="FINANCE"
        ),
        "Oracle Finance Connection": ConnectionPlatformConfig(
            platform_instance="finance"
        ),
    }

    context = warehouse_context_from_datasource(datasource, "PROD", mapping)

    assert context is not None
    assert (context.platform_instance, context.database, context.schema) == (
        "finance",
        "FINDB",
        "FINANCE",
    )


@pytest.mark.parametrize(
    "context, expected",
    [
        (
            WarehouseLineageContext(
                platform="oracle",
                env="PROD",
                schema="FINANCE",
                convert_urns_to_lowercase=False,
            ),
            "urn:li:dataset:(urn:li:dataPlatform:oracle,FINANCE.ORDERS,PROD)",
        ),
        (
            WarehouseLineageContext(platform="snowflake", env="PROD", schema="SALES"),
            None,
        ),
    ],
    ids=["oracle_schema_table", "snowflake_without_database"],
)
def test_model_table_needs_a_database_only_where_native_urns_have_one(
    context: WarehouseLineageContext, expected: Optional[str]
) -> None:
    extractor = _extractor()
    table: Dict[str, object] = {
        "physicalTable": {"tableName": "ORDERS"},
        "facts": [
            {"information": {"objectId": "fact-1"}, "expression": {"text": "AMOUNT"}}
        ],
        "attributes": [],
    }

    index = extractor.model_lineage_index_from_tables([table], lambda _: context)

    upstreams = index.fact_upstreams.get("FACT-1", [])
    assert [lineage.upstream_dataset_urn for lineage in upstreams] == (
        [expected] if expected else []
    )


@pytest.mark.parametrize(
    "platform, sql, expected",
    [
        # A mapped platform with two-part native names keeps schema.table.
        (
            "hive",
            "select * from sales.orders",
            ["urn:li:dataset:(urn:li:dataPlatform:hive,sales.orders,PROD)"],
        ),
        ("snowflake", "select * from sales.orders", []),
        ("db2", "select * from sales.orders", []),
        ("oracle", "select 1 from dual", []),
        (
            "hive",
            "select * from sales.dual",
            ["urn:li:dataset:(urn:li:dataPlatform:hive,sales.dual,PROD)"],
        ),
    ],
)
def test_sql_view_names_need_three_parts_only_on_three_part_platforms(
    platform: str, sql: str, expected: List[str]
) -> None:
    extractor = _extractor()
    context = WarehouseLineageContext(platform=platform, env="PROD")

    lineage = extractor.warehouse_lineage_from_sql(sql, context, [])

    assert sorted(lineage.upstream_urns) == expected


def test_logical_view_parses_are_counted_apart_from_sql_views() -> None:
    extractor = _extractor()

    extractor.warehouse_lineage_from_sql(
        "select * from sales_db.sales.orders", _CONTEXT, [], logical_view=True
    )

    assert extractor.report.logical_views_parsed == 1
    assert extractor.report.sql_views_parsed == 0


@pytest.mark.parametrize("table_name", ["sales..orders", "db..orders"])
def test_table_name_with_an_empty_part_gets_no_lineage(table_name: str) -> None:
    # With a database in the context the qualified name would otherwise look
    # complete ("DB.sales.orders").
    for database in (None, "DB"):
        context = WarehouseLineageContext(
            platform="snowflake", env="PROD", database=database
        )
        assert _physical_table_name({"tableName": table_name}, context) is None


def test_model_table_without_a_full_name_is_counted() -> None:
    extractor = _extractor()
    context = WarehouseLineageContext(platform="snowflake", env="PROD")

    extractor.model_lineage_index_from_tables(
        [{"physicalTable": {"tableName": "orders"}, "facts": []}], lambda _: context
    )

    assert extractor.report.model_tables_without_schema_skipped == 1


@pytest.mark.parametrize("platform", ["athena", "teradata"])
def test_schema_qualified_platforms_never_take_the_default_database(
    platform: str,
) -> None:
    extractor = _extractor()
    context = WarehouseLineageContext(
        platform=platform, env="PROD", database="awsdatacatalog", schema="sales"
    )

    assert extractor.warehouse_dataset_urn(context, "orders") == (
        f"urn:li:dataset:(urn:li:dataPlatform:{platform},sales.orders,PROD)"
    )


def test_engine_commentary_naming_a_bracketed_object_is_removed_whole() -> None:
    sql = (
        "select region_number as region from SALES.fact_sales\n\n"
        "[Analytical engine calculation steps:\n"
        "\t1.  Calculate metric: [Revenue]\n"
        "\t2.  Perform cross-tabbing\n"
        "]\n"
    )

    result = _extractor().warehouse_lineage_from_sql(sql, _CONTEXT, ["Region"])

    assert result.upstream_urns == [_FACT_SALES]


def test_truncated_engine_commentary_never_removes_tsql_brackets() -> None:
    sql = (
        "select a.region from [sales_db].[dbo].[fact_sales] a\n\n"
        "[Analytical engine calculation steps:\n"
        "\t1.  Calculate WJXBFS1\n"
        "select b.region from [sales_db].[dbo].[region_dim]"
    )

    assert MSTR_ENGINE_COMMENTARY_RE.sub("", sql) == sql


@pytest.mark.parametrize("platform", ["athena", "teradata"])
def test_schema_qualified_platforms_agree_across_sql_and_model_paths(
    platform: str,
) -> None:
    extractor = _extractor()
    context = WarehouseLineageContext(
        platform=platform, env="PROD", database="awsdatacatalog", schema="sales"
    )
    expected = f"urn:li:dataset:(urn:li:dataPlatform:{platform},sales.orders,PROD)"

    sql_lineage = extractor.warehouse_lineage_from_sql(
        "select * from orders", context, []
    )
    qualified_sql_lineage = extractor.warehouse_lineage_from_sql(
        "select * from sales.orders join finance.ledger on 1 = 1", context, []
    )
    model_name = physical_table_name({"tableName": "orders"}, context)

    assert sql_lineage.upstream_urns == [expected]
    assert sorted(qualified_sql_lineage.upstream_urns) == [
        f"urn:li:dataset:(urn:li:dataPlatform:{platform},finance.ledger,PROD)",
        expected,
    ]
    assert model_name is not None
    assert extractor.warehouse_dataset_urn(context, model_name) == expected
    # A table prefix is that table's own database there, on both paths.
    prefixed = physical_table_name(
        {"tableName": "orders", "tablePrefix": "finance"}, context
    )
    assert prefixed == "finance.orders"


def test_engine_commentary_before_the_parameters_trailer_is_removed() -> None:
    sql = (
        "select region_number as region from SALES.fact_sales\n\n"
        "[Analytical engine calculation steps:\n"
        "\t1.  Calculate WJXBFS1]\n\n"
        "with parameters:\n\t1"
    )

    result = _extractor().warehouse_lineage_from_sql(sql, _CONTEXT, ["Region"])

    assert result.upstream_urns == [_FACT_SALES]


@pytest.mark.parametrize("platform", ["athena", "teradata"])
def test_two_part_platform_table_takes_its_schema_as_the_database(
    platform: str,
) -> None:
    context = WarehouseLineageContext(
        platform=platform, env="PROD", database="catalog", schema="sales"
    )

    assert _physical_table_name({"tableName": "orders"}, context) == "sales.orders"


def test_teradata_takes_its_default_database_when_no_schema_is_set() -> None:
    extractor = _extractor()
    context = WarehouseLineageContext(
        platform="teradata", env="PROD", database="SALES_DB"
    )
    expected = "urn:li:dataset:(urn:li:dataPlatform:teradata,sales_db.orders,PROD)"

    model_name = physical_table_name({"tableName": "ORDERS"}, context)
    sql_lineage = extractor.warehouse_lineage_from_sql(
        "select * from ORDERS", context, []
    )

    assert model_name is not None
    assert extractor.warehouse_dataset_urn(context, model_name) == expected
    assert sql_lineage.upstream_urns == [expected]


def test_athena_never_takes_its_catalog_as_the_table_database() -> None:
    extractor = _extractor()
    context = WarehouseLineageContext(
        platform="athena", env="PROD", database="awsdatacatalog"
    )

    assert physical_table_name({"tableName": "orders"}, context) is None
    assert (
        extractor.warehouse_lineage_from_sql(
            "select * from orders", context, []
        ).upstream_urns
        == []
    )


@pytest.mark.parametrize("platform", ["athena", "teradata"])
@pytest.mark.parametrize("database", [None, "other_db"])
def test_two_part_platform_table_prefix_is_its_database(
    platform: str, database: Optional[str]
) -> None:
    context = WarehouseLineageContext(platform=platform, env="PROD", database=database)

    assert (
        _physical_table_name({"tableName": "orders", "tablePrefix": "sales"}, context)
        == "sales.orders"
    )


def _model_table_with_fact(table_name: str, database: str) -> Dict[str, Any]:
    return {
        "physicalTable": {"tableName": table_name},
        "primaryDataSource": {"objectId": database},
        "facts": [
            {
                "information": {"objectId": "fact-1"},
                "expression": {"text": "AMOUNT"},
            }
        ],
        "attributes": [],
    }


@pytest.mark.parametrize(
    "second_table, unique",
    [
        # The second table's warehouse is unmapped, so a report may read it.
        pytest.param(_model_table_with_fact("orders_copy", "UNMAPPED"), False),
        # Role-playing logical tables over one physical table are one table.
        pytest.param(_model_table_with_fact("orders", "MAPPED"), True),
    ],
)
def test_field_on_a_table_without_a_warehouse_is_not_unique(
    second_table: Dict[str, Any], unique: bool
) -> None:
    extractor = _extractor()
    mapped = WarehouseLineageContext(
        platform="snowflake", env="PROD", database="sales_db", schema="public"
    )

    index = extractor.model_lineage_index_from_tables(
        [_model_table_with_fact("orders", "MAPPED"), second_table],
        lambda table: (
            mapped
            if table["primaryDataSource"]["objectId"] == "MAPPED"  # type: ignore[index]
            else None
        ),
    )

    assert bool(index.fact_field_urns(["fact-1"], unambiguous_only=True)) == unique
    assert index.fact_field_urns(["fact-1"])


def test_attribute_form_uniqueness_counts_only_tables_with_that_form() -> None:
    extractor = _extractor()
    context = WarehouseLineageContext(
        platform="snowflake", env="PROD", database="sales_db", schema="public"
    )

    def table(name: str, forms: List[str]) -> Dict[str, Any]:
        return {
            "physicalTable": {"tableName": name},
            "facts": [],
            "attributes": [
                {
                    "information": {"objectId": "attr-customer"},
                    "forms": [
                        {"name": form, "expression": {"text": f"CUSTOMER_{form}"}}
                        for form in forms
                    ],
                }
            ],
        }

    index = extractor.model_lineage_index_from_tables(
        [table("orders", ["ID"]), table("customers", ["ID", "DESC"])],
        lambda _: context,
    )

    # The ID form is on two tables, so it is ambiguous; DESC is only on one.
    assert (
        index.attribute_field_urns("attr-customer", "ID", unambiguous_only=True) == []
    )
    assert index.attribute_field_urns("attr-customer", "DESC", unambiguous_only=True)


@pytest.mark.parametrize("platform", ["mysql", "mariadb"])
@pytest.mark.parametrize("schema", [None, "public"])
def test_two_part_database_platforms_parse_sql_like_their_model_tables(
    platform: str, schema: Optional[str]
) -> None:
    extractor = _extractor()
    context = WarehouseLineageContext(
        platform=platform, env="PROD", database="sales_db", schema=schema
    )

    def names(sql: str) -> List[str]:
        return [
            urn.split(",")[1]
            for urn in extractor.warehouse_lineage_from_sql(
                sql, context, []
            ).upstream_urns
        ]

    assert physical_table_name({"tableName": "orders"}, context) == "sales_db.orders"
    assert names("select * from orders") == ["sales_db.orders"]
    assert names("select * from other_db.orders") == ["other_db.orders"]


def test_teradata_named_database_wins_over_a_default_schema() -> None:
    datasource = DatasourceReference.model_validate(
        {"id": "source-1", "name": "Teradata Sales", "database": {"type": "teradata"}}
    )
    mapping = {"Teradata Conn": ConnectionPlatformConfig(default_schema="DEFAULTS")}
    context = warehouse_context_from_datasource(datasource, "PROD", mapping)
    assert context is not None
    connection = DatasourceConnection.model_validate(
        {
            "id": "conn-1",
            "name": "Teradata Conn",
            "driverType": "odbc",
            "databaseName": "SALES_DB",
        }
    )

    result = warehouse_context_with_connection(context, connection, datasource, mapping)

    assert physical_table_name({"tableName": "ORDERS"}, result) == "SALES_DB.ORDERS"


def test_teradata_datasource_database_wins_over_a_default_schema_without_connection() -> (
    None
):
    datasource = DatasourceReference.model_validate(
        {
            "id": "source-1",
            "name": "Teradata Sales",
            "database": {"type": "teradata", "name": "SALES_DB"},
        }
    )
    mapping = {"Teradata Sales": ConnectionPlatformConfig(default_schema="DEFAULTS")}

    context = warehouse_context_from_datasource(datasource, "PROD", mapping)

    assert context is not None
    assert physical_table_name({"tableName": "ORDERS"}, context) == "SALES_DB.ORDERS"


def test_teradata_connection_default_database_wins_over_a_datasource_default_schema() -> (
    None
):
    datasource = DatasourceReference.model_validate(
        {"id": "source-1", "name": "Teradata Sales", "database": {"type": "teradata"}}
    )
    mapping = {
        "Teradata Sales": ConnectionPlatformConfig(default_schema="DEFAULTS"),
        "Teradata Conn": ConnectionPlatformConfig(default_database="SALES_DB"),
    }
    context = warehouse_context_from_datasource(datasource, "PROD", mapping)
    assert context is not None
    connection = DatasourceConnection.model_validate(
        {"id": "conn-1", "name": "Teradata Conn", "driverType": "odbc"}
    )

    result = warehouse_context_with_connection(context, connection, datasource, mapping)

    assert physical_table_name({"tableName": "ORDERS"}, result) == "SALES_DB.ORDERS"


def test_cube_mapping_on_teradata_keeps_the_database_over_a_default_schema() -> None:
    context = warehouse_context_from_mapping(
        ConnectionPlatformConfig(
            platform="teradata", default_database="sales_db", default_schema="stage"
        ),
        "PROD",
    )

    assert context is not None
    assert (context.database, context.schema) == ("sales_db", None)


def test_cube_mapping_with_a_blank_platform_is_rejected() -> None:
    with pytest.raises(ValueError):
        MicroStrategyConfig.model_validate(
            {
                "base_url": "https://mstr.example.com/MicroStrategyLibrary",
                "extract_warehouse_lineage": True,
                "cube_platform_mapping": {"Orders Cube": {"platform": "  "}},
            }
        )
