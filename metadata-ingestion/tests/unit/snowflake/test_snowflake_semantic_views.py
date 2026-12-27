import datetime
import json
from typing import Any, Dict, List, Tuple
from unittest.mock import MagicMock, patch

import pytest

from datahub.ingestion.source.snowflake import snowflake_schema
from datahub.ingestion.source.snowflake.snowflake_report import SnowflakeV2Report
from datahub.ingestion.source.snowflake.snowflake_schema import SnowflakeDataDictionary
from tests.unit.snowflake.conftest import DB, SCHEMA, fake_connection, semantic_view


def test_semantic_join_key_resolves_renamed_dimension() -> None:
    row = {
        "SEMANTIC_VIEW_SCHEMA": SCHEMA,
        "SEMANTIC_VIEW_NAME": "REPORT_VIEW",
        "NAME": "CUSTOMER_KEY",
        "TABLE_NAME": "CHILD",
        "EXPRESSION": '"FK_COL"',
        "DATA_TYPE": "NUMBER",
    }
    dictionary = SnowflakeDataDictionary(
        fake_connection(lambda sql: [row] if "semantic_dimensions" in sql else []),
        SnowflakeV2Report(),
        emit_semantic_model_entities=True,
    )
    view = semantic_view("REPORT_VIEW")
    dictionary._populate_semantic_view_columns(DB, {SCHEMA: [view]})

    assert [item.name for item in view.columns] == ["CUSTOMER_KEY"]
    assert view.dimension_name_for_join_key("FK_COL", "CHILD") == "CUSTOMER_KEY"


@pytest.mark.parametrize(
    ("dimensions", "expected"),
    [
        pytest.param(
            [("CUSTOMER_KEY", "CHILD", " fk_col ")], "CUSTOMER_KEY", id="unquoted"
        ),
        pytest.param(
            [("CUSTOMER_KEY", "CHILD", '"fk_col"')],
            "FK_COL",
            id="different-quoted-column-case",
        ),
        pytest.param(
            [("CUSTOMER_KEY", "CHILD", 'child."FK_COL"')],
            "CUSTOMER_KEY",
            id="qualified",
        ),
        pytest.param(
            [("CUSTOMER_KEY", "CHILD", '"child"."FK_COL"')],
            "FK_COL",
            id="different-quoted-qualifier",
        ),
        pytest.param(
            [
                ("CUSTOMER_KEY", "CHILD", "FK_COL"),
                ("OTHER_KEY", "PARENT", "FK_COL"),
            ],
            "CUSTOMER_KEY",
            id="scoped-to-logical-table",
        ),
        pytest.param(
            [("OTHER_KEY", "PARENT", "FK_COL")],
            "FK_COL",
            id="other-logical-table",
        ),
        pytest.param(
            [("CUSTOMER_KEY", "CHILD", "FK_COL"), ("OTHER_KEY", "CHILD", '"FK_COL"')],
            "FK_COL",
            id="ambiguous",
        ),
        pytest.param(
            [("CUSTOMER_KEY", "CHILD", "COALESCE(FK_COL, 0)")],
            "FK_COL",
            id="computed",
        ),
        pytest.param(
            [("CUSTOMER_KEY", "CHILD", '"FK_COL')],
            "FK_COL",
            id="malformed",
        ),
        pytest.param([], "FK_COL", id="no-dimensions"),
        pytest.param(
            [("CUSTOMER_KEY", "CHILD", "FK_COL"), ("fk_col", "CHILD", "ANOTHER_COL")],
            "fk_col",
            id="direct-name-first",
        ),
    ],
)
def test_semantic_join_key_dimension_expression_fallback(
    dimensions: List[Tuple[str, str, str]], expected: str
) -> None:
    rows = [
        {
            "SEMANTIC_VIEW_SCHEMA": SCHEMA,
            "SEMANTIC_VIEW_NAME": "REPORT_VIEW",
            "NAME": name,
            "TABLE_NAME": table,
            "EXPRESSION": expression,
            "DATA_TYPE": "NUMBER",
        }
        for name, table, expression in dimensions
    ]
    dictionary = SnowflakeDataDictionary(
        fake_connection(lambda sql: rows if "semantic_dimensions" in sql else []),
        SnowflakeV2Report(),
        emit_semantic_model_entities=True,
    )
    view = semantic_view("REPORT_VIEW")
    dictionary._populate_semantic_view_columns(DB, {SCHEMA: [view]})

    assert view.dimension_name_for_join_key("FK_COL", "CHILD") == expected


def test_semantic_join_key_resolution_reuses_parsed_dimension_expression() -> None:
    expression = 'child."fk_col_cache_test"'
    row = {
        "SEMANTIC_VIEW_SCHEMA": SCHEMA,
        "SEMANTIC_VIEW_NAME": "REPORT_VIEW",
        "NAME": "CUSTOMER_KEY",
        "TABLE_NAME": "CHILD",
        "EXPRESSION": expression,
        "DATA_TYPE": "NUMBER",
    }
    dictionary = SnowflakeDataDictionary(
        fake_connection(lambda sql: [row] if "semantic_dimensions" in sql else []),
        SnowflakeV2Report(),
        emit_semantic_model_entities=True,
    )
    view = semantic_view("REPORT_VIEW")
    dictionary._populate_semantic_view_columns(DB, {SCHEMA: [view]})

    dialect = snowflake_schema._SNOWFLAKE_DIALECT
    with patch.object(dialect, "parse", wraps=dialect.parse) as parse:
        assert (
            view.dimension_name_for_join_key("FK_COL_CACHE_TEST", "CHILD")
            == "FK_COL_CACHE_TEST"
        )
        assert (
            view.dimension_name_for_join_key("fk_col_cache_test", "CHILD")
            == "CUSTOMER_KEY"
        )

    parse.assert_called_once_with(expression)


@patch("datahub.ingestion.source.snowflake.snowflake_schema.SnowflakeConnection")
def test_populate_semantic_view_base_tables(mock_connection):
    """Test populating base tables for semantic views from INFORMATION_SCHEMA.SEMANTIC_TABLES."""
    # Mock the connection for semantic views query (INFORMATION_SCHEMA format)
    mock_semantic_views_cursor = MagicMock()
    mock_semantic_views_cursor.__iter__.return_value = [
        {
            "SEMANTIC_VIEW_CATALOG": "TEST_DB",
            "SEMANTIC_VIEW_SCHEMA": "PUBLIC",
            "SEMANTIC_VIEW_NAME": "test_semantic_view",
            "CREATED": datetime.datetime.now(),
            "COMMENT": "Test semantic view",
        },
    ]

    # Mock the connection for semantic tables query
    mock_semantic_tables_cursor = MagicMock()
    mock_semantic_tables_cursor.__iter__.return_value = [
        {
            "SEMANTIC_VIEW_CATALOG": "TEST_DB",
            "SEMANTIC_VIEW_SCHEMA": "PUBLIC",
            "SEMANTIC_VIEW_NAME": "test_semantic_view",
            "SEMANTIC_TABLE_NAME": "customers_table",
            "BASE_TABLE_CATALOG": "TEST_DB",
            "BASE_TABLE_SCHEMA": "PUBLIC",
            "BASE_TABLE_NAME": "CUSTOMERS",
            "PRIMARY_KEYS": None,
            "UNIQUE_KEYS": None,
            "COMMENT": None,
            "SYNONYMS": None,
        },
        {
            "SEMANTIC_VIEW_CATALOG": "TEST_DB",
            "SEMANTIC_VIEW_SCHEMA": "PUBLIC",
            "SEMANTIC_VIEW_NAME": "test_semantic_view",
            "SEMANTIC_TABLE_NAME": "orders_table",
            "BASE_TABLE_CATALOG": "TEST_DB",
            "BASE_TABLE_SCHEMA": "PUBLIC",
            "BASE_TABLE_NAME": "ORDERS",
            "PRIMARY_KEYS": None,
            "UNIQUE_KEYS": None,
            "COMMENT": None,
            "SYNONYMS": None,
        },
    ]

    # Mock DDL query to return empty
    mock_ddl_cursor = MagicMock()
    mock_ddl_cursor.__iter__.return_value = []

    # Mock dimensions query to return empty
    mock_dimensions_cursor = MagicMock()
    mock_dimensions_cursor.__iter__.return_value = []

    # Mock facts query to return empty
    mock_facts_cursor = MagicMock()
    mock_facts_cursor.__iter__.return_value = []

    # Mock metrics query to return empty
    mock_metrics_cursor = MagicMock()
    mock_metrics_cursor.__iter__.return_value = []

    # Mock relationships query to return empty
    mock_relationships_cursor = MagicMock()
    mock_relationships_cursor.__iter__.return_value = []

    mock_connection_instance = MagicMock()

    # Set up query to return different cursors based on the query
    def query_side_effect(query_str):
        query_lower = query_str.lower()
        if "semantic_tables" in query_lower:
            return mock_semantic_tables_cursor
        elif "semantic_dimensions" in query_lower:
            return mock_dimensions_cursor
        elif "semantic_facts" in query_lower:
            return mock_facts_cursor
        elif "semantic_metrics" in query_lower:
            return mock_metrics_cursor
        elif "semantic_relationships" in query_lower:
            return mock_relationships_cursor
        elif "get_ddl" in query_lower:
            return mock_ddl_cursor
        else:
            return mock_semantic_views_cursor

    mock_connection_instance.query.side_effect = query_side_effect

    report = SnowflakeV2Report()
    data_dict = SnowflakeDataDictionary(
        connection=mock_connection_instance,
        report=report,
    )

    semantic_views = data_dict.get_semantic_views_for_database("TEST_DB")

    assert semantic_views is not None
    assert "PUBLIC" in semantic_views
    assert len(semantic_views["PUBLIC"]) == 1

    # Check that base tables were populated
    semantic_view = semantic_views["PUBLIC"][0]
    assert len(semantic_view.base_tables) == 2

    # Check base tables (they are SnowflakeTableIdentifier objects)
    base_table_strs = [str(bt) for bt in semantic_view.base_tables]
    assert "TEST_DB.PUBLIC.CUSTOMERS" in base_table_strs
    assert "TEST_DB.PUBLIC.ORDERS" in base_table_strs


@patch("datahub.ingestion.source.snowflake.snowflake_schema.SnowflakeConnection")
def test_populate_semantic_view_columns_with_dimensions(mock_connection):
    """Test populating semantic view columns with dimensions."""
    # Mock semantic views (INFORMATION_SCHEMA format)
    mock_semantic_views_cursor = MagicMock()
    mock_semantic_views_cursor.__iter__.return_value = [
        {
            "SEMANTIC_VIEW_CATALOG": "TEST_DB",
            "SEMANTIC_VIEW_SCHEMA": "PUBLIC",
            "SEMANTIC_VIEW_NAME": "sales_view",
            "CREATED": datetime.datetime.now(),
            "COMMENT": "Sales semantic view",
        },
    ]

    # Mock dimensions
    mock_dimensions_cursor = MagicMock()
    mock_dimensions_cursor.__iter__.return_value = [
        {
            "SEMANTIC_VIEW_SCHEMA": "PUBLIC",
            "SEMANTIC_VIEW_NAME": "sales_view",
            "NAME": "customer_name",
            "DATA_TYPE": "VARCHAR",
            "COMMENT": "Customer name",
            "TABLE_NAME": "customers",
            "SYNONYMS": '["client_name", "buyer_name"]',
            "EXPRESSION": None,
        },
        {
            "SEMANTIC_VIEW_SCHEMA": "PUBLIC",
            "SEMANTIC_VIEW_NAME": "sales_view",
            "NAME": "product_category",
            "DATA_TYPE": "VARCHAR",
            "COMMENT": "Product category",
            "TABLE_NAME": "products",
            "SYNONYMS": None,
            "EXPRESSION": None,
        },
    ]

    # Mock empty cursors for other queries
    mock_empty_cursor = MagicMock()
    mock_empty_cursor.__iter__.return_value = []
    mock_empty_cursor.fetchone.return_value = None

    mock_connection_instance = MagicMock()

    def query_side_effect(query_str):
        query_lower = query_str.lower()
        if "semantic_dimensions" in query_lower:
            return mock_dimensions_cursor
        elif (
            "semantic_facts" in query_lower
            or "semantic_metrics" in query_lower
            or "semantic_tables" in query_lower
            or "semantic_relationships" in query_lower
            or "get_ddl" in query_lower
        ):
            return mock_empty_cursor
        else:
            return mock_semantic_views_cursor

    mock_connection_instance.query.side_effect = query_side_effect

    report = SnowflakeV2Report()
    # column_occurrences (asserted below) is only populated when
    # emit_semantic_model_entities is enabled - see
    # SnowflakeDataDictionary._process_column_occurrences.
    data_dict = SnowflakeDataDictionary(
        connection=mock_connection_instance,
        report=report,
        emit_semantic_model_entities=True,
    )

    semantic_views = data_dict.get_semantic_views_for_database("TEST_DB")

    assert semantic_views is not None
    assert "PUBLIC" in semantic_views
    semantic_view = semantic_views["PUBLIC"][0]

    # Verify columns were populated
    assert len(semantic_view.columns) == 2
    assert semantic_view.columns[0].name == "customer_name"
    assert semantic_view.columns[0].data_type == "VARCHAR"
    assert semantic_view.columns[1].name == "product_category"

    # Verify column subtypes
    assert semantic_view.column_subtypes["customer_name"] == "DIMENSION"
    assert semantic_view.column_subtypes["product_category"] == "DIMENSION"

    # Verify synonyms were parsed
    assert "customer_name" in semantic_view.column_synonyms
    assert len(semantic_view.column_synonyms["customer_name"]) == 2

    # column_occurrences preserves the raw per-logical-table occurrence, which the
    # semanticModel mapper relies on to group fields by their logical dataset.
    assert semantic_view.column_occurrences["customer_name"][0].table_name == (
        "customers"
    )
    assert semantic_view.column_occurrences["product_category"][0].table_name == (
        "products"
    )


@patch("datahub.ingestion.source.snowflake.snowflake_schema.SnowflakeConnection")
def test_populate_semantic_view_columns_with_duplicates(mock_connection):
    """Test handling of duplicate columns (same column appearing as dimension and fact)."""
    mock_semantic_views_cursor = MagicMock()
    mock_semantic_views_cursor.__iter__.return_value = [
        {
            "SEMANTIC_VIEW_CATALOG": "TEST_DB",
            "SEMANTIC_VIEW_SCHEMA": "PUBLIC",
            "SEMANTIC_VIEW_NAME": "sales_view",
            "CREATED": datetime.datetime.now(),
            "COMMENT": "Sales view",
        },
    ]

    # Mock dimension
    mock_dimensions_cursor = MagicMock()
    mock_dimensions_cursor.__iter__.return_value = [
        {
            "SEMANTIC_VIEW_SCHEMA": "PUBLIC",
            "SEMANTIC_VIEW_NAME": "sales_view",
            "NAME": "amount",
            "DATA_TYPE": "NUMBER",
            "COMMENT": "Amount as dimension",
            "TABLE_NAME": "sales",
            "SYNONYMS": None,
            "EXPRESSION": None,
        },
    ]

    # Mock fact with same name
    mock_facts_cursor = MagicMock()
    mock_facts_cursor.__iter__.return_value = [
        {
            "SEMANTIC_VIEW_SCHEMA": "PUBLIC",
            "SEMANTIC_VIEW_NAME": "sales_view",
            "NAME": "amount",
            "DATA_TYPE": "NUMBER",
            "COMMENT": "Amount as fact",
            "TABLE_NAME": "orders",
            "SYNONYMS": None,
            "EXPRESSION": None,
        },
    ]

    mock_empty_cursor = MagicMock()
    mock_empty_cursor.__iter__.return_value = []
    mock_empty_cursor.fetchone.return_value = None

    mock_connection_instance = MagicMock()

    def query_side_effect(query_str):
        query_lower = query_str.lower()
        if "semantic_dimensions" in query_lower:
            return mock_dimensions_cursor
        elif "semantic_facts" in query_lower:
            return mock_facts_cursor
        elif (
            "semantic_metrics" in query_lower
            or "semantic_tables" in query_lower
            or "semantic_relationships" in query_lower
            or "get_ddl" in query_lower
        ):
            return mock_empty_cursor
        else:
            return mock_semantic_views_cursor

    mock_connection_instance.query.side_effect = query_side_effect

    report = SnowflakeV2Report()
    # column_occurrences (asserted below) is only populated when
    # emit_semantic_model_entities is enabled - see
    # SnowflakeDataDictionary._process_column_occurrences.
    data_dict = SnowflakeDataDictionary(
        connection=mock_connection_instance,
        report=report,
        emit_semantic_model_entities=True,
    )

    semantic_views = data_dict.get_semantic_views_for_database("TEST_DB")

    assert semantic_views is not None
    semantic_view = semantic_views["PUBLIC"][0]

    # Should have only 1 deduplicated column
    assert len(semantic_view.columns) == 1
    assert semantic_view.columns[0].name == "amount"

    # Should have merged subtype
    assert semantic_view.column_subtypes["amount"] == "DIMENSION,FACT"

    # column_occurrences keeps both raw occurrences (unlike the merged columns list
    # above), since the semanticModel mapper needs each one's own table/expression.
    assert len(semantic_view.column_occurrences["amount"]) == 2

    # Should have both table mappings
    assert len(semantic_view.column_table_mappings["amount"]) == 2
    assert "sales" in semantic_view.column_table_mappings["amount"]
    assert "orders" in semantic_view.column_table_mappings["amount"]


@patch("datahub.ingestion.source.snowflake.snowflake_schema.SnowflakeConnection")
def test_semantic_view_with_metrics(mock_connection):
    """Test semantic view with metric columns."""
    mock_semantic_views_cursor = MagicMock()
    mock_semantic_views_cursor.__iter__.return_value = [
        {
            "SEMANTIC_VIEW_CATALOG": "TEST_DB",
            "SEMANTIC_VIEW_SCHEMA": "PUBLIC",
            "SEMANTIC_VIEW_NAME": "metrics_view",
            "CREATED": datetime.datetime.now(),
            "COMMENT": "Metrics view",
        },
    ]

    # Mock metrics
    mock_metrics_cursor = MagicMock()
    mock_metrics_cursor.__iter__.return_value = [
        {
            "SEMANTIC_VIEW_SCHEMA": "PUBLIC",
            "SEMANTIC_VIEW_NAME": "metrics_view",
            "NAME": "total_revenue",
            "DATA_TYPE": "NUMBER",
            "COMMENT": "Total revenue metric",
            "TABLE_NAME": None,
            "SYNONYMS": '["revenue", "sales_total"]',
            "EXPRESSION": "SUM(amount)",
        },
    ]

    mock_empty_cursor = MagicMock()
    mock_empty_cursor.__iter__.return_value = []
    mock_empty_cursor.fetchone.return_value = None

    mock_connection_instance = MagicMock()

    def query_side_effect(query_str):
        query_lower = query_str.lower()
        if "semantic_metrics" in query_lower:
            return mock_metrics_cursor
        elif (
            "semantic_dimensions" in query_lower
            or "semantic_facts" in query_lower
            or "semantic_tables" in query_lower
            or "semantic_relationships" in query_lower
            or "get_ddl" in query_lower
        ):
            return mock_empty_cursor
        else:
            return mock_semantic_views_cursor

    mock_connection_instance.query.side_effect = query_side_effect

    report = SnowflakeV2Report()
    data_dict = SnowflakeDataDictionary(
        connection=mock_connection_instance,
        report=report,
    )

    semantic_views = data_dict.get_semantic_views_for_database("TEST_DB")

    assert semantic_views is not None
    semantic_view = semantic_views["PUBLIC"][0]

    # Verify metric column
    assert len(semantic_view.columns) == 1
    assert semantic_view.columns[0].name == "total_revenue"
    assert semantic_view.columns[0].expression == "SUM(amount)"

    # Verify subtype
    assert semantic_view.column_subtypes["total_revenue"] == "METRIC"

    # Verify synonyms
    assert len(semantic_view.column_synonyms["total_revenue"]) == 2


@patch("datahub.ingestion.source.snowflake.snowflake_schema.SnowflakeConnection")
def test_orphaned_columns_warning(mock_connection):
    """Test that orphaned columns (columns without corresponding semantic view) trigger warnings."""
    # Mock semantic views - only one view (INFORMATION_SCHEMA format)
    mock_semantic_views_cursor = MagicMock()
    mock_semantic_views_cursor.__iter__.return_value = [
        {
            "SEMANTIC_VIEW_CATALOG": "TEST_DB",
            "SEMANTIC_VIEW_SCHEMA": "PUBLIC",
            "SEMANTIC_VIEW_NAME": "existing_view",
            "CREATED": datetime.datetime.now(),
            "COMMENT": "Existing view",
        },
    ]

    # Mock dimensions - includes columns for a non-existent view
    mock_dimensions_cursor = MagicMock()
    mock_dimensions_cursor.__iter__.return_value = [
        {
            "SEMANTIC_VIEW_SCHEMA": "PUBLIC",
            "SEMANTIC_VIEW_NAME": "existing_view",
            "NAME": "valid_column",
            "DATA_TYPE": "VARCHAR",
            "COMMENT": "Valid column",
            "TABLE_NAME": "table1",
            "SYNONYMS": None,
            "EXPRESSION": None,
        },
        {
            "SEMANTIC_VIEW_SCHEMA": "PUBLIC",
            "SEMANTIC_VIEW_NAME": "missing_view",  # This view doesn't exist!
            "NAME": "orphaned_column",
            "DATA_TYPE": "VARCHAR",
            "COMMENT": "Orphaned column",
            "TABLE_NAME": "table2",
            "SYNONYMS": None,
            "EXPRESSION": None,
        },
    ]

    mock_empty_cursor = MagicMock()
    mock_empty_cursor.__iter__.return_value = []
    mock_empty_cursor.fetchone.return_value = None

    mock_connection_instance = MagicMock()

    def query_side_effect(query_str):
        query_lower = query_str.lower()
        if "semantic_dimensions" in query_lower:
            return mock_dimensions_cursor
        elif (
            "semantic_facts" in query_lower
            or "semantic_metrics" in query_lower
            or "semantic_tables" in query_lower
            or "semantic_relationships" in query_lower
            or "get_ddl" in query_lower
        ):
            return mock_empty_cursor
        else:
            return mock_semantic_views_cursor

    mock_connection_instance.query.side_effect = query_side_effect

    report = SnowflakeV2Report()
    data_dict = SnowflakeDataDictionary(
        connection=mock_connection_instance,
        report=report,
    )

    # Should log warning but not crash
    with patch(
        "datahub.ingestion.source.snowflake.snowflake_schema.logger"
    ) as mock_logger:
        semantic_views = data_dict.get_semantic_views_for_database("TEST_DB")

        # Verify warning was logged for orphaned columns
        warning_calls = [
            call
            for call in mock_logger.warning.call_args_list
            if "missing_view" in str(call)
        ]
        assert len(warning_calls) > 0, "Expected warning for orphaned columns"

    # Verify only valid view has columns
    assert semantic_views is not None
    assert "PUBLIC" in semantic_views
    assert len(semantic_views["PUBLIC"]) == 1
    assert semantic_views["PUBLIC"][0].name == "existing_view"
    assert len(semantic_views["PUBLIC"][0].columns) == 1
    assert semantic_views["PUBLIC"][0].columns[0].name == "valid_column"


@patch("datahub.ingestion.source.snowflake.snowflake_schema.SnowflakeConnection")
def test_synonym_case_insensitive_deduplication(mock_connection):
    """Test that synonyms are deduplicated case-insensitively."""
    mock_semantic_views_cursor = MagicMock()
    mock_semantic_views_cursor.__iter__.return_value = [
        {
            "SEMANTIC_VIEW_CATALOG": "TEST_DB",
            "SEMANTIC_VIEW_SCHEMA": "PUBLIC",
            "SEMANTIC_VIEW_NAME": "test_view",
            "CREATED": datetime.datetime.now(),
            "COMMENT": "Test view",
        },
    ]

    # Mock dimension appearing twice with synonyms in different cases
    mock_dimensions_cursor = MagicMock()
    mock_dimensions_cursor.__iter__.return_value = [
        {
            "SEMANTIC_VIEW_SCHEMA": "PUBLIC",
            "SEMANTIC_VIEW_NAME": "test_view",
            "NAME": "customer_id",
            "DATA_TYPE": "NUMBER",
            "COMMENT": "Customer ID as dimension",
            "TABLE_NAME": "customers",
            "SYNONYMS": '["client_id", "BUYER_ID", "Customer_Number"]',
            "EXPRESSION": None,
        },
    ]

    # Mock fact with same column and overlapping synonyms in different cases
    mock_facts_cursor = MagicMock()
    mock_facts_cursor.__iter__.return_value = [
        {
            "SEMANTIC_VIEW_SCHEMA": "PUBLIC",
            "SEMANTIC_VIEW_NAME": "test_view",
            "NAME": "customer_id",
            "DATA_TYPE": "NUMBER",
            "COMMENT": "Customer ID as fact",
            "TABLE_NAME": "orders",
            "SYNONYMS": '["CLIENT_ID", "buyer_id", "cust_id"]',  # CLIENT_ID and buyer_id are duplicates (different case)
            "EXPRESSION": None,
        },
    ]

    mock_empty_cursor = MagicMock()
    mock_empty_cursor.__iter__.return_value = []
    mock_empty_cursor.fetchone.return_value = None

    mock_connection_instance = MagicMock()

    def query_side_effect(query_str):
        query_lower = query_str.lower()
        if "semantic_dimensions" in query_lower:
            return mock_dimensions_cursor
        elif "semantic_facts" in query_lower:
            return mock_facts_cursor
        elif (
            "semantic_metrics" in query_lower
            or "semantic_tables" in query_lower
            or "semantic_relationships" in query_lower
            or "get_ddl" in query_lower
        ):
            return mock_empty_cursor
        else:
            return mock_semantic_views_cursor

    mock_connection_instance.query.side_effect = query_side_effect

    report = SnowflakeV2Report()
    data_dict = SnowflakeDataDictionary(
        connection=mock_connection_instance,
        report=report,
    )

    semantic_views = data_dict.get_semantic_views_for_database("TEST_DB")

    assert semantic_views is not None
    semantic_view = semantic_views["PUBLIC"][0]

    # Verify synonyms were deduplicated case-insensitively
    synonyms = semantic_view.column_synonyms["customer_id"]
    # Should have: client_id, BUYER_ID, Customer_Number, cust_id (4 unique case-insensitive)
    # Not 6 (which would be without deduplication)
    assert len(synonyms) == 4, (
        f"Expected 4 deduplicated synonyms, got {len(synonyms)}: {synonyms}"
    )

    # Verify all expected synonyms are present (case-insensitive check)
    synonyms_upper = [s.upper() for s in synonyms]
    assert "CLIENT_ID" in synonyms_upper
    assert "BUYER_ID" in synonyms_upper
    assert "CUSTOMER_NUMBER" in synonyms_upper
    assert "CUST_ID" in synonyms_upper


@patch("datahub.ingestion.source.snowflake.snowflake_schema.SnowflakeConnection")
def test_semantic_views_query_failure_returns_none(mock_connection):
    """Test that query failure returns None for graceful error handling."""
    mock_connection_instance = MagicMock()
    mock_connection_instance.query.side_effect = Exception("Query failed")

    report = SnowflakeV2Report()
    data_dict = SnowflakeDataDictionary(
        connection=mock_connection_instance,
        report=report,
    )

    result = data_dict.get_semantic_views_for_database("TEST_DB")

    assert result is None, "Expected None when query fails"


@patch("datahub.ingestion.source.snowflake.snowflake_schema.SnowflakeConnection")
def test_ddl_fetch_success(mock_connection):
    """Test successful DDL fetching via GET_DDL."""
    mock_semantic_views_cursor = MagicMock()
    mock_semantic_views_cursor.__iter__.return_value = [
        {
            "SEMANTIC_VIEW_CATALOG": "TEST_DB",
            "SEMANTIC_VIEW_SCHEMA": "PUBLIC",
            "SEMANTIC_VIEW_NAME": "test_view",
            "CREATED": datetime.datetime.now(),
            "COMMENT": "Test view",
        },
    ]

    # Mock successful DDL fetch
    mock_ddl_cursor = MagicMock()
    mock_ddl_cursor.fetchone.return_value = {
        "DDL": "CREATE SEMANTIC VIEW test_view AS SELECT * FROM base_table"
    }

    mock_empty_cursor = MagicMock()
    mock_empty_cursor.__iter__.return_value = []

    mock_connection_instance = MagicMock()

    def query_side_effect(query_str):
        query_lower = query_str.lower()
        if "get_ddl" in query_lower:
            return mock_ddl_cursor
        elif (
            "semantic_dimensions" in query_lower
            or "semantic_facts" in query_lower
            or "semantic_metrics" in query_lower
            or "semantic_tables" in query_lower
            or "semantic_relationships" in query_lower
        ):
            return mock_empty_cursor
        else:
            return mock_semantic_views_cursor

    mock_connection_instance.query.side_effect = query_side_effect

    report = SnowflakeV2Report()
    data_dict = SnowflakeDataDictionary(
        connection=mock_connection_instance,
        report=report,
    )

    semantic_views = data_dict.get_semantic_views_for_database("TEST_DB")

    assert semantic_views is not None
    semantic_view = semantic_views["PUBLIC"][0]
    assert semantic_view.view_definition is not None
    assert "CREATE SEMANTIC VIEW" in semantic_view.view_definition


def _make_relationships_data_dict(
    relationships_rows: List[Dict[str, Any]],
    emit_semantic_model_entities: bool = True,
) -> Tuple[SnowflakeDataDictionary, SnowflakeV2Report, MagicMock]:
    """Build a SnowflakeDataDictionary whose single semantic view's relationships
    come from the given INFORMATION_SCHEMA.SEMANTIC_RELATIONSHIPS rows."""
    mock_semantic_views_cursor = MagicMock()
    mock_semantic_views_cursor.__iter__.return_value = [
        {
            "SEMANTIC_VIEW_CATALOG": "TEST_DB",
            "SEMANTIC_VIEW_SCHEMA": "PUBLIC",
            "SEMANTIC_VIEW_NAME": "sales_view",
            "CREATED": datetime.datetime.now(),
            "COMMENT": "Sales view",
        },
    ]

    mock_relationships_cursor = MagicMock()
    mock_relationships_cursor.__iter__.return_value = relationships_rows

    mock_empty_cursor = MagicMock()
    mock_empty_cursor.__iter__.return_value = []
    mock_empty_cursor.fetchone.return_value = None

    mock_connection_instance = MagicMock()

    def query_side_effect(query_str: str) -> MagicMock:
        query_lower = query_str.lower()
        if "semantic_relationships" in query_lower:
            return mock_relationships_cursor
        elif (
            "semantic_dimensions" in query_lower
            or "semantic_facts" in query_lower
            or "semantic_metrics" in query_lower
            or "semantic_tables" in query_lower
            or "get_ddl" in query_lower
        ):
            return mock_empty_cursor
        else:
            return mock_semantic_views_cursor

    mock_connection_instance.query.side_effect = query_side_effect

    report = SnowflakeV2Report()
    data_dict = SnowflakeDataDictionary(
        connection=mock_connection_instance,
        report=report,
        emit_semantic_model_entities=emit_semantic_model_entities,
    )
    return data_dict, report, mock_connection_instance


@patch("datahub.ingestion.source.snowflake.snowflake_schema.SnowflakeConnection")
def test_populate_semantic_view_relationships_single(mock_connection):
    """A single relationship is parsed into a structured
    SnowflakeSemanticViewRelationship."""
    data_dict, _, _ = _make_relationships_data_dict(
        [
            {
                "SEMANTIC_VIEW_SCHEMA": "PUBLIC",
                "SEMANTIC_VIEW_NAME": "sales_view",
                "NAME": "orders_to_customers",
                "TABLE_NAME": "orders",
                "FOREIGN_KEYS": '["customer_id"]',
                "REF_TABLE_NAME": "customers",
                "REF_KEYS": '["customer_id"]',
            },
        ]
    )

    semantic_views = data_dict.get_semantic_views_for_database("TEST_DB")

    assert semantic_views is not None
    relationships = semantic_views["PUBLIC"][0].relationships
    assert len(relationships) == 1
    relationship = relationships[0]
    assert relationship.name == "orders_to_customers"
    assert relationship.from_table == "orders"
    assert relationship.from_columns == ["customer_id"]
    assert relationship.to_table == "customers"
    assert relationship.to_columns == ["customer_id"]


@patch("datahub.ingestion.source.snowflake.snowflake_schema.SnowflakeConnection")
def test_populate_semantic_view_relationships_multiple(mock_connection):
    """Multiple relationships on the same semantic view are all parsed."""
    data_dict, _, _ = _make_relationships_data_dict(
        [
            {
                "SEMANTIC_VIEW_SCHEMA": "PUBLIC",
                "SEMANTIC_VIEW_NAME": "sales_view",
                "NAME": "orders_to_customers",
                "TABLE_NAME": "orders",
                "FOREIGN_KEYS": '["customer_id"]',
                "REF_TABLE_NAME": "customers",
                "REF_KEYS": '["customer_id"]',
            },
            {
                "SEMANTIC_VIEW_SCHEMA": "PUBLIC",
                "SEMANTIC_VIEW_NAME": "sales_view",
                "NAME": "orders_to_products",
                "TABLE_NAME": "orders",
                "FOREIGN_KEYS": '["product_id"]',
                "REF_TABLE_NAME": "products",
                "REF_KEYS": '["product_id"]',
            },
        ]
    )

    semantic_views = data_dict.get_semantic_views_for_database("TEST_DB")

    assert semantic_views is not None
    relationships = semantic_views["PUBLIC"][0].relationships
    assert {r.name for r in relationships} == {
        "orders_to_customers",
        "orders_to_products",
    }


@patch("datahub.ingestion.source.snowflake.snowflake_schema.SnowflakeConnection")
def test_populate_semantic_view_relationships_multi_column_keys(mock_connection):
    """A composite (multi-column) join key is parsed preserving column order."""
    data_dict, _, _ = _make_relationships_data_dict(
        [
            {
                "SEMANTIC_VIEW_SCHEMA": "PUBLIC",
                "SEMANTIC_VIEW_NAME": "sales_view",
                "NAME": "lineitem_to_partsupp",
                "TABLE_NAME": "lineitem",
                "FOREIGN_KEYS": '["l_partkey", "l_suppkey"]',
                "REF_TABLE_NAME": "partsupp",
                "REF_KEYS": '["ps_partkey", "ps_suppkey"]',
            },
        ]
    )

    semantic_views = data_dict.get_semantic_views_for_database("TEST_DB")

    assert semantic_views is not None
    relationships = semantic_views["PUBLIC"][0].relationships
    assert len(relationships) == 1
    relationship = relationships[0]
    assert relationship.from_columns == ["l_partkey", "l_suppkey"]
    assert relationship.to_columns == ["ps_partkey", "ps_suppkey"]


@patch("datahub.ingestion.source.snowflake.snowflake_schema.SnowflakeConnection")
def test_populate_semantic_view_relationships_malformed_entry_skipped(
    mock_connection,
):
    """A relationship with non-standard join keys (e.g. a range/ASOF join, whose
    ref_keys are JSON objects rather than a flat column list) is skipped with a
    warning, without dropping other, well-formed relationships."""
    data_dict, report, _ = _make_relationships_data_dict(
        [
            {
                "SEMANTIC_VIEW_SCHEMA": "PUBLIC",
                "SEMANTIC_VIEW_NAME": "sales_view",
                "NAME": "orders_to_customers",
                "TABLE_NAME": "orders",
                "FOREIGN_KEYS": '["customer_id"]',
                "REF_TABLE_NAME": "customers",
                "REF_KEYS": '["customer_id"]',
            },
            {
                "SEMANTIC_VIEW_SCHEMA": "PUBLIC",
                "SEMANTIC_VIEW_NAME": "sales_view",
                "NAME": "events_to_sessions_range",
                "TABLE_NAME": "events",
                "FOREIGN_KEYS": '["event_time"]',
                "REF_TABLE_NAME": "sessions",
                "REF_KEYS": '[{"column": "session_start", "operator": ">="}]',
            },
        ]
    )

    semantic_views = data_dict.get_semantic_views_for_database("TEST_DB")

    assert semantic_views is not None
    relationships = semantic_views["PUBLIC"][0].relationships
    assert len(relationships) == 1
    assert relationships[0].name == "orders_to_customers"

    messages = [w.title for w in report.warnings]
    assert any("non-standard or missing join keys" in (m or "") for m in messages)


@patch("datahub.ingestion.source.snowflake.snowflake_schema.SnowflakeConnection")
def test_populate_semantic_view_relationships_string_encoded_object_key_skipped(
    mock_connection,
):
    """Snowflake may serialize a range/ASOF ref_key as a STRING containing JSON
    (not a native object). Such a key survives JSON-array parsing as a non-empty
    string, so an emptiness-only guard would let it through and emit a bogus
    column. It must be rejected as a non-plain identifier."""
    data_dict, report, _ = _make_relationships_data_dict(
        [
            {
                "SEMANTIC_VIEW_SCHEMA": "PUBLIC",
                "SEMANTIC_VIEW_NAME": "sales_view",
                "NAME": "orders_to_customers",
                "TABLE_NAME": "orders",
                "FOREIGN_KEYS": '["customer_id"]',
                "REF_TABLE_NAME": "customers",
                "REF_KEYS": '["customer_id"]',
            },
            {
                "SEMANTIC_VIEW_SCHEMA": "PUBLIC",
                "SEMANTIC_VIEW_NAME": "sales_view",
                "NAME": "events_to_sessions_range",
                "TABLE_NAME": "events",
                "FOREIGN_KEYS": '["event_time"]',
                "REF_TABLE_NAME": "sessions",
                # An array whose single element is a STRING of serialized JSON.
                "REF_KEYS": json.dumps(
                    ['{"column": "session_start", "operator": ">="}']
                ),
            },
        ]
    )

    semantic_views = data_dict.get_semantic_views_for_database("TEST_DB")

    assert semantic_views is not None
    relationships = semantic_views["PUBLIC"][0].relationships
    assert len(relationships) == 1
    assert relationships[0].name == "orders_to_customers"

    messages = [w.title for w in report.warnings]
    assert any("non-standard or missing join keys" in (m or "") for m in messages)


@patch("datahub.ingestion.source.snowflake.snowflake_schema.SnowflakeConnection")
def test_semantic_view_relationships_not_fetched_when_flag_disabled(mock_connection):
    """emit_semantic_model_entities=False (the default, legacy dataset-mode path)
    must not issue the SEMANTIC_RELATIONSHIPS query at all, and relationships must
    stay empty."""
    data_dict, _, mock_connection_instance = _make_relationships_data_dict(
        [
            {
                "SEMANTIC_VIEW_SCHEMA": "PUBLIC",
                "SEMANTIC_VIEW_NAME": "sales_view",
                "NAME": "orders_to_customers",
                "TABLE_NAME": "orders",
                "FOREIGN_KEYS": '["customer_id"]',
                "REF_TABLE_NAME": "customers",
                "REF_KEYS": '["customer_id"]',
            },
        ],
        emit_semantic_model_entities=False,
    )

    semantic_views = data_dict.get_semantic_views_for_database("TEST_DB")

    assert semantic_views is not None
    assert semantic_views["PUBLIC"][0].relationships == []
    issued_queries = [
        call.args[0].lower() for call in mock_connection_instance.query.call_args_list
    ]
    assert not any("semantic_relationships" in q for q in issued_queries)


@patch("datahub.ingestion.source.snowflake.snowflake_schema.SnowflakeConnection")
def test_ddl_fetch_failure(mock_connection):
    """Test graceful handling when DDL fetch fails."""
    mock_semantic_views_cursor = MagicMock()
    mock_semantic_views_cursor.__iter__.return_value = [
        {
            "SEMANTIC_VIEW_CATALOG": "TEST_DB",
            "SEMANTIC_VIEW_SCHEMA": "PUBLIC",
            "SEMANTIC_VIEW_NAME": "test_view",
            "CREATED": datetime.datetime.now(),
            "COMMENT": "Test view",
        },
    ]

    # Mock DDL fetch that returns None
    mock_ddl_cursor = MagicMock()
    mock_ddl_cursor.fetchone.return_value = None

    mock_empty_cursor = MagicMock()
    mock_empty_cursor.__iter__.return_value = []

    mock_connection_instance = MagicMock()

    def query_side_effect(query_str):
        query_lower = query_str.lower()
        if "get_ddl" in query_lower:
            return mock_ddl_cursor
        elif (
            "semantic_dimensions" in query_lower
            or "semantic_facts" in query_lower
            or "semantic_metrics" in query_lower
            or "semantic_tables" in query_lower
            or "semantic_relationships" in query_lower
        ):
            return mock_empty_cursor
        else:
            return mock_semantic_views_cursor

    mock_connection_instance.query.side_effect = query_side_effect

    report = SnowflakeV2Report()
    data_dict = SnowflakeDataDictionary(
        connection=mock_connection_instance,
        report=report,
    )

    # Should log warning but not crash
    with patch(
        "datahub.ingestion.source.snowflake.snowflake_schema.logger"
    ) as mock_logger:
        semantic_views = data_dict.get_semantic_views_for_database("TEST_DB")

        # Verify warning was logged
        warning_calls = [
            call
            for call in mock_logger.warning.call_args_list
            if "get_ddl" in str(call).lower() or "ddl" in str(call).lower()
        ]
        assert len(warning_calls) > 0, "Expected warning for missing DDL"

    assert semantic_views is not None
    semantic_view = semantic_views["PUBLIC"][0]
    # view_definition should remain None
    assert semantic_view.view_definition is None


# ---------------------------------------------------------------------------
# Tests for _parse_base_tables_from_ddl (DDL fallback for cross-DB lineage)
# ---------------------------------------------------------------------------


def test_parse_base_tables_from_ddl_simple():
    """Plain 3-part identifiers with no AS alias."""
    ddl = """
    CREATE SEMANTIC VIEW my_view AS
    TABLES (
        DB1.SCH1.TABLE_A PRIMARY KEY (id),
        DB2.SCH2.TABLE_B PRIMARY KEY (id)
    )
    """
    result = SnowflakeDataDictionary._parse_base_tables_from_ddl(ddl)
    assert result == {
        "TABLE_A": ("DB1", "SCH1", "TABLE_A"),
        "TABLE_B": ("DB2", "SCH2", "TABLE_B"),
    }


def test_parse_base_tables_from_ddl_with_alias():
    """Per Snowflake grammar the alias comes first (`alias AS table`) and is the
    logical key; the physical table is the fully-qualified name after AS."""
    ddl = """
    CREATE SEMANTIC VIEW my_view AS
    TABLES (
        orders AS DB1.SCH1.LONG_PHYSICAL_NAME PRIMARY KEY (id),
        DB2.SCH2.ANOTHER_TABLE PRIMARY KEY (id)
    )
    """
    result = SnowflakeDataDictionary._parse_base_tables_from_ddl(ddl)
    assert result == {
        "ORDERS": ("DB1", "SCH1", "LONG_PHYSICAL_NAME"),
        "ANOTHER_TABLE": ("DB2", "SCH2", "ANOTHER_TABLE"),
    }


def test_parse_base_tables_from_ddl_quoted_identifiers():
    """Quoted identifiers keep their casing as the logical table name.

    With no alias the logical name is the base table's own name. Verified against
    Snowflake: `TABLES ("Db"."Sch"."MyTable")` reports SEMANTIC_TABLES.NAME as
    'MyTable', so stripping the quotes must not also uppercase it.
    """
    ddl = """
    CREATE SEMANTIC VIEW my_view AS
    TABLES (
        "MyDB"."MySchema"."MyTable" PRIMARY KEY (id)
    )
    """
    result = SnowflakeDataDictionary._parse_base_tables_from_ddl(ddl)
    assert result == {
        "MyTable": ("MyDB", "MySchema", "MyTable"),
    }


def test_parse_base_tables_from_ddl_no_tables_clause():
    """DDL without a TABLES clause should return empty dict."""
    ddl = "CREATE SEMANTIC VIEW my_view AS SELECT 1"
    result = SnowflakeDataDictionary._parse_base_tables_from_ddl(ddl)
    assert result == {}


def test_parse_base_tables_from_ddl_empty_string():
    """Empty DDL should return empty dict without raising."""
    result = SnowflakeDataDictionary._parse_base_tables_from_ddl("")
    assert result == {}


def test_parse_base_tables_from_ddl_comment_only_no_primary_key():
    """Regression: real GET_DDL output uses lowercase keywords and a base table
    often carries only COMMENT (no PRIMARY KEY). Both must parse."""
    ddl = (
        "create or replace semantic view REFERENCE_ANALYTICS\n"
        "tables (\n"
        "  DEV_DB.REF_V.CAL_DT comment='Cal Date data',\n"
        "  DEV_DB.REF_V.LKP_MKT_TYP comment='market type, region'\n"
        ")"
    )
    result = SnowflakeDataDictionary._parse_base_tables_from_ddl(ddl)
    assert result == {
        "CAL_DT": ("DEV_DB", "REF_V", "CAL_DT"),
        # COMMENT value contains a comma, which must not be treated as a separator
        "LKP_MKT_TYP": ("DEV_DB", "REF_V", "LKP_MKT_TYP"),
    }


def test_parse_base_tables_from_ddl_all_trailing_clauses():
    """A single entry may carry alias + PRIMARY KEY + WITH SYNONYMS + COMMENT."""
    ddl = (
        "CREATE SEMANTIC VIEW v AS TABLES (\n"
        "  ord AS DB1.SCH1.ORDERS PRIMARY KEY (id, region)\n"
        "    WITH SYNONYMS ('purchases', 'sales') COMMENT='orders, all of them',\n"
        "  DB2.SCH2.CUSTOMERS UNIQUE (email)\n"
        ")"
    )
    result = SnowflakeDataDictionary._parse_base_tables_from_ddl(ddl)
    assert result == {
        "ORD": ("DB1", "SCH1", "ORDERS"),
        "CUSTOMERS": ("DB2", "SCH2", "CUSTOMERS"),
    }


def test_parse_base_tables_from_ddl_skips_sql_query_logical_table():
    """SQL-query logical tables (`alias AS (SELECT ...)`) have no single physical
    base table and must be skipped, while sibling physical tables still parse."""
    ddl = (
        "CREATE SEMANTIC VIEW v AS TABLES (\n"
        "  derived AS (SELECT id, region FROM DB1.SCH1.RAW),\n"
        "  DB2.SCH2.CUSTOMERS PRIMARY KEY (id)\n"
        ")"
    )
    result = SnowflakeDataDictionary._parse_base_tables_from_ddl(ddl)
    assert result == {"CUSTOMERS": ("DB2", "SCH2", "CUSTOMERS")}


def test_parse_base_tables_from_ddl_ignores_non_qualified_names():
    """Two-part (schema.table) names cannot yield a cross-database URN and are
    skipped, without dropping the fully-qualified sibling."""
    ddl = (
        "CREATE SEMANTIC VIEW v AS TABLES (\n"
        "  SCH1.LOCAL_TABLE PRIMARY KEY (id),\n"
        "  DB2.SCH2.CUSTOMERS PRIMARY KEY (id)\n"
        ")"
    )
    result = SnowflakeDataDictionary._parse_base_tables_from_ddl(ddl)
    assert result == {"CUSTOMERS": ("DB2", "SCH2", "CUSTOMERS")}


def test_parse_base_tables_from_ddl_ignores_over_qualified_names():
    """Names with more than three parts are not a valid base-table reference and
    are skipped, without dropping the fully-qualified sibling."""
    ddl = (
        "CREATE SEMANTIC VIEW v AS TABLES (\n"
        "  DB.SCH.TBL.EXTRA PRIMARY KEY (id),\n"
        "  DB2.SCH2.CUSTOMERS PRIMARY KEY (id)\n"
        ")"
    )
    result = SnowflakeDataDictionary._parse_base_tables_from_ddl(ddl)
    assert result == {"CUSTOMERS": ("DB2", "SCH2", "CUSTOMERS")}


def test_parse_base_tables_from_ddl_doubled_quote_escape_in_comment():
    """A '' escape inside a COMMENT string must not break comma/clause scanning."""
    ddl = "CREATE SEMANTIC VIEW v AS TABLES ( DB.S.T comment='it''s, fine' )"
    result = SnowflakeDataDictionary._parse_base_tables_from_ddl(ddl)
    assert result == {"T": ("DB", "S", "T")}


def test_parse_base_tables_from_ddl_malformed_ddl_returns_empty():
    """Malformed DDL (an unterminated quote makes the tokenizer raise) must
    return an empty mapping rather than crash the ingestion run."""
    ddl = "CREATE SEMANTIC VIEW v AS TABLES ( DB.S.T comment='unterminated )"
    result = SnowflakeDataDictionary._parse_base_tables_from_ddl(ddl)
    assert result == {}


@patch("datahub.ingestion.source.snowflake.snowflake_schema.SnowflakeConnection")
def test_populate_semantic_view_base_tables_ddl_fallback(mock_connection):
    """When INFORMATION_SCHEMA.SEMANTIC_TABLES returns 0 rows, base tables
    should be populated from the semantic view's DDL."""
    mock_semantic_views_cursor = MagicMock()
    mock_semantic_views_cursor.__iter__.return_value = [
        {
            "SEMANTIC_VIEW_CATALOG": "SEM_DB",
            "SEMANTIC_VIEW_SCHEMA": "PUBLIC",
            "SEMANTIC_VIEW_NAME": "cross_db_view",
            "CREATED": datetime.datetime.now(),
            "COMMENT": "",
        },
    ]

    # INFORMATION_SCHEMA.SEMANTIC_TABLES returns 0 rows (missing REFERENCES)
    mock_semantic_tables_cursor = MagicMock()
    mock_semantic_tables_cursor.__iter__.return_value = []

    # SEMANTIC_DIMENSIONS/FACTS/METRICS — empty
    mock_empty_cursor = MagicMock()
    mock_empty_cursor.__iter__.return_value = []

    ddl = (
        "CREATE SEMANTIC VIEW cross_db_view AS\n"
        "TABLES (\n"
        "  BASE_DB.BASE_SCHEMA.CUSTOMERS PRIMARY KEY (id),\n"
        "  orders AS BASE_DB.BASE_SCHEMA.ORDERS PRIMARY KEY (id)\n"
        ")"
    )
    mock_ddl_cursor = MagicMock()
    mock_ddl_cursor.fetchone.return_value = {"DDL": ddl}

    connection = mock_connection.return_value
    connection.query.side_effect = [
        mock_semantic_views_cursor,  # get_semantic_views_for_database
        mock_ddl_cursor,  # GET_DDL
        mock_semantic_tables_cursor,  # get_semantic_tables_for_database (0 rows)
        mock_empty_cursor,  # semantic_dimensions
        mock_empty_cursor,  # semantic_facts
        mock_empty_cursor,  # semantic_metrics
    ]

    report = SnowflakeV2Report()
    data_dict = SnowflakeDataDictionary(connection=connection, report=report)

    semantic_views = data_dict.get_semantic_views_for_database("SEM_DB")

    assert semantic_views is not None
    semantic_view = semantic_views["PUBLIC"][0]

    # DDL fallback should have populated base_tables
    assert len(semantic_view.base_tables) == 2
    base_table_strs = [str(bt) for bt in semantic_view.base_tables]
    assert "BASE_DB.BASE_SCHEMA.CUSTOMERS" in base_table_strs
    assert "BASE_DB.BASE_SCHEMA.ORDERS" in base_table_strs

    # logical_to_physical_table should reflect the AS alias for ORDERS
    assert semantic_view.logical_to_physical_table.get("ORDERS") == (
        "BASE_DB",
        "BASE_SCHEMA",
        "ORDERS",
    )
    assert semantic_view.logical_to_physical_table.get("CUSTOMERS") == (
        "BASE_DB",
        "BASE_SCHEMA",
        "CUSTOMERS",
    )
