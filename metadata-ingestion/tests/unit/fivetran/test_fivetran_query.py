from typing import Dict, List, Set, Tuple

import pytest

from datahub.ingestion.source.fivetran.config import Constant
from datahub.ingestion.source.fivetran.fivetran_query import FivetranLogQuery
from tests.unit.fivetran.fivetran_log_duckdb import (
    LOG_SCHEMA,
    LogConnector,
    create_log,
    run_sql,
)

WIDE = LogConnector(
    connection_id="wide_connection_id",
    connection_name="wide_connection",
    index=1,
    num_tables=60,
    columns_per_table=50,
)
NARROW = LogConnector(
    connection_id="narrow_connection_id",
    connection_name="narrow_connection",
    index=2,
    num_tables=3,
    columns_per_table=5,
)


class TestFivetranLogQuery:
    """Unit tests for FivetranLogQuery class."""

    def test_sync_logs_query_uses_configured_limit(self):
        """Test that get_sync_logs_query uses the configured max_jobs_per_connector limit."""
        custom_limit = 999
        query = FivetranLogQuery(max_jobs_per_connector=custom_limit)
        query.set_schema("test_schema")

        sql = query.get_sync_logs_query(
            syncs_interval=7,
            connector_ids=["connector1", "connector2"],
        )

        assert f"WHERE rn <= {custom_limit}" in sql

    def test_table_lineage_query_uses_configured_limit(self):
        """Test that get_table_lineage_query uses the configured max_table_lineage_per_connector limit."""
        custom_limit = 333
        query = FivetranLogQuery(max_table_lineage_per_connector=custom_limit)
        query.set_schema("test_schema")

        sql = query.get_table_lineage_query(
            connector_ids=["connector1", "connector2"],
        )

        assert (
            "QUALIFY ROW_NUMBER() OVER (PARTITION BY connection_id ORDER BY created_at DESC, "
            f"source_table_id, destination_table_id) <= {custom_limit}" in sql
        )

    def test_column_lineage_query_uses_configured_limit(self):
        """Test that get_column_lineage_query uses the configured max_column_lineage_per_connector limit."""
        custom_limit = 5555
        query = FivetranLogQuery(max_column_lineage_per_connector=custom_limit)
        query.set_schema("test_schema")

        sql = query.get_column_lineage_query(
            connector_ids=["connector1", "connector2"],
        )

        assert (
            "QUALIFY ROW_NUMBER() OVER (PARTITION BY connection_id ORDER BY created_at DESC, "
            f"source_column_id, destination_column_id) <= {custom_limit}" in sql
        )

    def test_is_valid_unquoted_identifier_valid_cases(self):
        """Test _is_valid_unquoted_identifier with valid identifiers."""
        valid_identifiers = [
            "test_database",  # lowercase with underscore
            "TEST_DATABASE",  # uppercase with underscore
            "my_schema",  # lowercase
            "schema_123",  # lowercase with numbers
            "SCHEMA_123",  # uppercase with numbers
            "a",  # single letter
            "_private",  # starts with underscore
            "_123",  # starts with underscore, has numbers
            "table_name_123",  # mixed case with underscore and numbers
            "A1B2C3",  # alphanumeric
        ]

        for identifier in valid_identifiers:
            assert FivetranLogQuery._is_valid_unquoted_identifier(identifier), (
                f"Expected {identifier!r} to be a valid unquoted identifier"
            )

    def test_is_valid_unquoted_identifier_invalid_empty(self):
        """Test _is_valid_unquoted_identifier with empty string."""
        assert not FivetranLogQuery._is_valid_unquoted_identifier("")

    def test_is_valid_unquoted_identifier_invalid_already_quoted(self):
        """Test _is_valid_unquoted_identifier with already quoted identifiers."""
        invalid_quoted = [
            '"test_database"',  # fully quoted
            '"test"',  # single word quoted
            '""',  # empty quoted
            '"test_database"extra',  # quoted with extra text
            'extra"test_database"',  # extra text before quoted
        ]

        for identifier in invalid_quoted:
            assert not FivetranLogQuery._is_valid_unquoted_identifier(identifier), (
                f"Expected {identifier!r} to be invalid (already quoted)"
            )

    def test_is_valid_unquoted_identifier_invalid_special_characters(self):
        """Test _is_valid_unquoted_identifier with special characters."""
        invalid_special = [
            "test-database",  # hyphen
            "test.database",  # dot
            "test database",  # space
            "test'database",  # single quote
            'test"database',  # double quote (not fully quoted)
            "test`database",  # backtick
            "test@database",  # at symbol
            "test#database",  # hash
            "test$database",  # dollar
            "test%database",  # percent
            "test&database",  # ampersand
            "test*database",  # asterisk
            "test+database",  # plus
            "test=database",  # equals
            "test[database",  # bracket
            "test]database",  # bracket
            "test{database",  # brace
            "test}database",  # brace
            "test|database",  # pipe
            "test\\database",  # backslash
            "test:database",  # colon
            "test;database",  # semicolon
            "test<database",  # less than
            "test>database",  # greater than
            "test?database",  # question mark
            "test/database",  # slash
            "test,database",  # comma
        ]

        for identifier in invalid_special:
            assert not FivetranLogQuery._is_valid_unquoted_identifier(identifier), (
                f"Expected {identifier!r} to be invalid (contains special characters)"
            )

    def test_is_valid_unquoted_identifier_invalid_starts_with_number(self):
        """Test _is_valid_unquoted_identifier with identifiers starting with numbers."""
        invalid_starts_with_number = [
            "123database",  # starts with number
            "0test",  # starts with zero
            "9schema",  # starts with nine
        ]

        for identifier in invalid_starts_with_number:
            assert not FivetranLogQuery._is_valid_unquoted_identifier(identifier), (
                f"Expected {identifier!r} to be invalid (starts with number)"
            )

    def test_is_valid_unquoted_identifier_valid_with_numbers(self):
        """Test _is_valid_unquoted_identifier with valid identifiers containing numbers."""
        valid_with_numbers = [
            "test123",  # ends with numbers
            "test_123",  # underscore and numbers
            "a1b2c3",  # mixed letters and numbers
            "schema1",  # number at end
            "table_2024",  # underscore and year
        ]

        for identifier in valid_with_numbers:
            assert FivetranLogQuery._is_valid_unquoted_identifier(identifier), (
                f"Expected {identifier!r} to be valid (contains numbers but starts with letter/underscore)"
            )

    def test_is_valid_unquoted_identifier_valid_starts_with_underscore(self):
        """Test _is_valid_unquoted_identifier with identifiers starting with underscore."""
        valid_underscore_start = [
            "_test",  # underscore then letters
            "_123",  # underscore then numbers
            "__double",  # double underscore
            "_test_database",  # underscore, letters, underscore
        ]

        for identifier in valid_underscore_start:
            assert FivetranLogQuery._is_valid_unquoted_identifier(identifier), (
                f"Expected {identifier!r} to be valid (starts with underscore)"
            )

    def test_is_valid_unquoted_identifier_case_insensitive(self):
        """Test _is_valid_unquoted_identifier is case-insensitive for valid identifiers."""
        # All these should be valid regardless of case
        case_variants = [
            "test_database",
            "TEST_DATABASE",
            "Test_Database",
            "tEsT_dAtAbAsE",
        ]

        for identifier in case_variants:
            assert FivetranLogQuery._is_valid_unquoted_identifier(identifier), (
                f"Expected {identifier!r} to be valid (case should not matter)"
            )

    def test_is_valid_unquoted_identifier_edge_cases(self):
        """Test _is_valid_unquoted_identifier with edge cases."""
        # Single character valid cases
        assert FivetranLogQuery._is_valid_unquoted_identifier("a")
        assert FivetranLogQuery._is_valid_unquoted_identifier("A")
        assert FivetranLogQuery._is_valid_unquoted_identifier("_")

        # Single character invalid cases
        assert not FivetranLogQuery._is_valid_unquoted_identifier("1")
        assert not FivetranLogQuery._is_valid_unquoted_identifier("-")
        assert not FivetranLogQuery._is_valid_unquoted_identifier(".")

        # Very long valid identifier
        long_valid = "a" + "_" * 100 + "b"
        assert FivetranLogQuery._is_valid_unquoted_identifier(long_valid)

        # Unicode characters (should be invalid)
        assert not FivetranLogQuery._is_valid_unquoted_identifier("test_数据库")
        assert not FivetranLogQuery._is_valid_unquoted_identifier("test_ñ")

    def test_use_database_properly_quotes_identifier(self):
        """Test that use_database properly quotes the database name."""
        query = FivetranLogQuery()

        # Normal identifier
        result = query.use_database("my_database")
        assert result == 'use database "my_database"'

        # Identifier with special chars that need escaping
        result = query.use_database('my"database')
        assert result == 'use database "my""database"'

        # Uppercase identifier
        result = query.use_database("MY_DATABASE")
        assert result == 'use database "MY_DATABASE"'

    def test_set_schema_properly_quotes_identifier(self):
        """Test that set_schema properly quotes and sets schema clause."""
        query = FivetranLogQuery()

        # Normal schema
        query.set_schema("my_schema")
        assert query.schema_clause == '"my_schema".'

        # Schema with quotes needing escape
        query.set_schema('my"schema')
        assert query.schema_clause == '"my""schema".'

        # Uppercase schema
        query.set_schema("MY_SCHEMA")
        assert query.schema_clause == '"MY_SCHEMA".'

    def test_use_database_with_quoted_identifier(self):
        """Test use_database with an already quoted identifier."""
        query = FivetranLogQuery()

        # If user passes quoted identifier, the quotes should be escaped
        result = query.use_database('"already_quoted"')
        assert result == 'use database """already_quoted"""'

    def test_set_schema_affects_query_output(self):
        """Test that set_schema affects queries generated."""
        query = FivetranLogQuery()

        # Before setting schema
        assert query.schema_clause == ""

        # After setting schema
        query.set_schema("test_schema")
        assert query.schema_clause == '"test_schema".'


# The reader sends the Snowflake SQL as is, or transpiled to these dialects.
@pytest.mark.parametrize("via_dialect", [None, "bigquery", "databricks"])
def test_lineage_queries_report_each_connectors_total_before_the_limit(via_dialect):
    """Every row carries its connector's row count from before the limit
    cut, so truncation and the dropped count are known exactly."""
    con = create_log([WIDE, NARROW])
    query = FivetranLogQuery(
        max_table_lineage_per_connector=40, max_column_lineage_per_connector=1000
    )
    query.set_schema(LOG_SCHEMA)
    connector_ids = [WIDE.connection_id, NARROW.connection_id]

    table_rows = run_sql(con, query.get_table_lineage_query(connector_ids), via_dialect)
    column_rows = run_sql(
        con, query.get_column_lineage_query(connector_ids), via_dialect
    )

    def kept_and_totals(
        rows: List[Dict], total_key: str
    ) -> Dict[str, Tuple[int, Set[int]]]:
        result: Dict[str, Tuple[int, Set[int]]] = {}
        for row in rows:
            kept, totals = result.get(row[Constant.CONNECTOR_ID], (0, set()))
            result[row[Constant.CONNECTOR_ID]] = (kept + 1, totals | {row[total_key]})
        return result

    assert kept_and_totals(table_rows, Constant.TOTAL_TABLE_LINEAGE_ROWS) == {
        WIDE.connection_id: (40, {60}),
        NARROW.connection_id: (3, {3}),
    }
    assert kept_and_totals(column_rows, Constant.TOTAL_COLUMN_LINEAGE_ROWS) == {
        WIDE.connection_id: (1000, {3000}),
        NARROW.connection_id: (15, {15}),
    }


def test_lineage_limit_keeps_the_same_rows_when_created_at_ties():
    """With equal created_at, the same log keeps the same rows whatever
    order the warehouse stores them in."""
    connector = LogConnector(
        connection_id="tied_connection_id",
        connection_name="tied_connection",
        index=1,
        num_tables=6,
        columns_per_table=4,
    )
    query = FivetranLogQuery(
        max_table_lineage_per_connector=3, max_column_lineage_per_connector=7
    )
    query.set_schema(LOG_SCHEMA)

    def survivors(reverse_insert_order: bool) -> Tuple[Set, Set]:
        con = create_log(
            [connector],
            tied_created_at=True,
            reverse_insert_order=reverse_insert_order,
        )
        tables = {
            (r["source_table_id"], r["destination_table_id"])
            for r in run_sql(
                con, query.get_table_lineage_query([connector.connection_id])
            )
        }
        columns = {
            (r["source_column_id"], r["destination_column_id"])
            for r in run_sql(
                con, query.get_column_lineage_query([connector.connection_id])
            )
        }
        return tables, columns

    forward_tables, forward_columns = survivors(reverse_insert_order=False)
    reverse_tables, reverse_columns = survivors(reverse_insert_order=True)

    assert len(forward_tables) == 3 and len(forward_columns) == 7
    assert forward_tables == reverse_tables
    assert forward_columns == reverse_columns
