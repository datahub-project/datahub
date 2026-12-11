"""
Unit tests for _TableName class and MSSQL temp table prefix restoration.

Tests the table name extraction and special handling for MSSQL temp tables.
The temp table prefix restoration is now in sqlglot_lineage.py and is
dialect-aware - only applying to MSSQL dialect.
"""

import pytest
import sqlglot

from datahub.sql_parsing._models import _TableName
from datahub.sql_parsing.sqlglot_lineage import (
    SqlUnderstandingError,
    _restore_mssql_temp_table_prefix,
    _table_name_from_sqlglot_table,
)
from datahub.sql_parsing.sqlglot_utils import get_dialect


class TestRestoreMssqlTempTablePrefix:
    """Tests for the _restore_mssql_temp_table_prefix helper function."""

    def _get_mssql_dialect(self) -> sqlglot.Dialect:
        return get_dialect("mssql")

    def _get_postgres_dialect(self) -> sqlglot.Dialect:
        return get_dialect("postgres")

    def test_mssql_no_flags_returns_unchanged(self):
        """MSSQL: Identifier without temp flags should be returned unchanged."""
        identifier = sqlglot.exp.Identifier(this="regular_table")
        result = _restore_mssql_temp_table_prefix(identifier, self._get_mssql_dialect())
        assert result == "regular_table"

    def test_mssql_local_temp_adds_hash_prefix(self):
        """MSSQL: Identifier with temporary=True should add # prefix."""
        identifier = sqlglot.exp.Identifier(this="temptable", temporary=True)
        result = _restore_mssql_temp_table_prefix(identifier, self._get_mssql_dialect())
        assert result == "#temptable"

    def test_mssql_global_temp_adds_double_hash_prefix(self):
        """MSSQL: Identifier with global=True should add ## prefix."""
        identifier = sqlglot.exp.Identifier(this="globaltemp", **{"global": True})
        result = _restore_mssql_temp_table_prefix(identifier, self._get_mssql_dialect())
        assert result == "##globaltemp"

    def test_mssql_no_double_prefix_local(self):
        """MSSQL: Should not add # if already present."""
        identifier = sqlglot.exp.Identifier(this="#already_prefixed", temporary=True)
        result = _restore_mssql_temp_table_prefix(identifier, self._get_mssql_dialect())
        assert result == "#already_prefixed"

    def test_mssql_no_double_prefix_global(self):
        """MSSQL: Should not add ## if already present."""
        identifier = sqlglot.exp.Identifier(
            this="##already_prefixed", **{"global": True}
        )
        result = _restore_mssql_temp_table_prefix(identifier, self._get_mssql_dialect())
        assert result == "##already_prefixed"

    def test_mssql_global_takes_precedence_over_local(self):
        """MSSQL: If both global and temporary are set, global (##) takes precedence."""
        identifier = sqlglot.exp.Identifier(
            this="temptable", temporary=True, **{"global": True}
        )
        result = _restore_mssql_temp_table_prefix(identifier, self._get_mssql_dialect())
        assert result == "##temptable"

    def test_non_mssql_dialect_returns_unchanged(self):
        """Non-MSSQL dialects should not add # prefix even with temporary flag."""
        identifier = sqlglot.exp.Identifier(this="temptable", temporary=True)
        result = _restore_mssql_temp_table_prefix(
            identifier, self._get_postgres_dialect()
        )
        assert result == "temptable"

    def test_none_dialect_returns_unchanged(self):
        """None dialect should not add # prefix."""
        identifier = sqlglot.exp.Identifier(this="temptable", temporary=True)
        result = _restore_mssql_temp_table_prefix(identifier, None)
        assert result == "temptable"


class TestTableNameFromSqlglotTable:
    """Basic table name extraction."""

    def test_basic_table_extraction(self):
        """Basic table name extraction should work."""
        table = sqlglot.exp.Table(
            this=sqlglot.exp.Identifier(this="my_table"),
        )
        result = _table_name_from_sqlglot_table(table, None)
        assert result.table == "my_table"
        assert result.database is None
        assert result.db_schema is None

    def test_qualified_table_extraction(self):
        """Fully qualified table names should be extracted correctly."""
        table = sqlglot.exp.Table(
            catalog=sqlglot.exp.Identifier(this="my_db"),
            db=sqlglot.exp.Identifier(this="my_schema"),
            this=sqlglot.exp.Identifier(this="my_table"),
        )
        result = _table_name_from_sqlglot_table(table, None)
        assert result.table == "my_table"
        assert result.database == "my_db"
        assert result.db_schema == "my_schema"

    def test_default_db_and_schema(self):
        """Default db and schema should be applied when not present."""
        table = sqlglot.exp.Table(
            this=sqlglot.exp.Identifier(this="my_table"),
        )
        result = _table_name_from_sqlglot_table(
            table, None, default_db="default_db", default_schema="default_schema"
        )
        assert result.table == "my_table"
        assert result.database == "default_db"
        assert result.db_schema == "default_schema"

    def test_explicit_overrides_default(self):
        """Explicit catalog/db should override defaults."""
        table = sqlglot.exp.Table(
            catalog=sqlglot.exp.Identifier(this="explicit_db"),
            db=sqlglot.exp.Identifier(this="explicit_schema"),
            this=sqlglot.exp.Identifier(this="my_table"),
        )
        result = _table_name_from_sqlglot_table(
            table, None, default_db="default_db", default_schema="default_schema"
        )
        assert result.database == "explicit_db"
        assert result.db_schema == "explicit_schema"


def _mark_temporary(node: sqlglot.exp.Expression) -> None:
    for identifier in node.find_all(sqlglot.exp.Identifier):
        identifier.set("temporary", True)


class TestTempPrefixOnLeaf:
    """The MSSQL temp prefix goes on the table's leaf identifier only."""

    def test_prefix_only_on_rightmost_dot_identifier(self):
        stmt = sqlglot.parse_one('SELECT * FROM "a"."b"."c"."d"."leaf"', dialect="tsql")
        table_node = list(stmt.find_all(sqlglot.exp.Table))[0]
        assert isinstance(table_node.this, sqlglot.exp.Dot)
        _mark_temporary(table_node)

        result = _table_name_from_sqlglot_table(table_node, get_dialect("mssql"))

        assert result.table == "c.d.#leaf", result.table
        assert "#" not in (result.database or "") + (result.db_schema or "")

    def test_prefix_through_semantic_view_to_dot_leaf(self):
        stmt = sqlglot.parse_one(
            'SELECT * FROM SEMANTIC_VIEW("a"."b"."c"."d"."leaf")', dialect="snowflake"
        )
        table_node = list(stmt.find_all(sqlglot.exp.Table))[0]
        assert isinstance(table_node.this, sqlglot.exp.SemanticView)
        assert isinstance(table_node.this.this.this, sqlglot.exp.Dot)
        _mark_temporary(table_node)

        result = _table_name_from_sqlglot_table(table_node, get_dialect("mssql"))

        assert result.table == "c.d.#leaf", result.table

    def test_prefix_through_semantic_view_to_simple_identifier(self):
        stmt = sqlglot.parse_one(
            "SELECT * FROM SEMANTIC_VIEW(my_view)", dialect="snowflake"
        )
        table_node = list(stmt.find_all(sqlglot.exp.Table))[0]
        assert isinstance(table_node.this, sqlglot.exp.SemanticView)
        _mark_temporary(table_node)

        result = _table_name_from_sqlglot_table(table_node, get_dialect("mssql"))

        assert result.table == "#my_view"

    def test_semantic_view_bare_identifier_fallback(self):
        """sqlglot always wraps the reference in a Table, so this is built by hand."""
        table_node = sqlglot.exp.Table(
            catalog=sqlglot.exp.Identifier(this="my_db"),
            db=sqlglot.exp.Identifier(this="my_schema"),
            this=sqlglot.exp.SemanticView(
                this=sqlglot.exp.Identifier(this="my_view", temporary=True),
            ),
        )

        result = _table_name_from_sqlglot_table(table_node, get_dialect("mssql"))

        assert result.table == "#my_view"
        assert result.database == "my_db"
        assert result.db_schema == "my_schema"


class TestTableNameFromSqlglotTableWithDialect:
    """Tests for _table_name_from_sqlglot_table() with dialect awareness."""

    def _get_mssql_dialect(self) -> sqlglot.Dialect:
        return get_dialect("mssql")

    def _get_postgres_dialect(self) -> sqlglot.Dialect:
        return get_dialect("postgres")

    def test_mssql_local_temp_gets_prefix(self):
        """MSSQL local temp table should get # prefix."""
        table = sqlglot.exp.Table(
            this=sqlglot.exp.Identifier(this="temptable", temporary=True),
        )
        result = _table_name_from_sqlglot_table(table, self._get_mssql_dialect())
        assert result.table == "#temptable"

    def test_mssql_global_temp_gets_prefix(self):
        """MSSQL global temp table should get ## prefix."""
        table = sqlglot.exp.Table(
            this=sqlglot.exp.Identifier(this="globaltemp", **{"global": True}),
        )
        result = _table_name_from_sqlglot_table(table, self._get_mssql_dialect())
        assert result.table == "##globaltemp"

    def test_postgres_temp_no_prefix(self):
        """PostgreSQL temp table should NOT get # prefix."""
        table = sqlglot.exp.Table(
            this=sqlglot.exp.Identifier(this="temptable", temporary=True),
        )
        result = _table_name_from_sqlglot_table(table, self._get_postgres_dialect())
        assert result.table == "temptable"

    def test_none_dialect_no_prefix(self):
        """None dialect should NOT add # prefix."""
        table = sqlglot.exp.Table(
            this=sqlglot.exp.Identifier(this="temptable", temporary=True),
        )
        result = _table_name_from_sqlglot_table(table, None)
        assert result.table == "temptable"


class TestMSSQLTempTableExtraction:
    """Tests for MSSQL local temporary table handling with real SQL parsing.

    MSSQL uses # prefix for local temp tables and ## for global temp tables.
    SQLGlot strips these prefixes but sets flags on the identifier:
    - Local temp (#): 'temporary' flag
    - Global temp (##): 'global' flag

    We need to restore the prefix for downstream temp table detection.
    """

    def _get_mssql_dialect(self) -> sqlglot.Dialect:
        return get_dialect("mssql")

    def test_mssql_local_temp_select_into(self):
        """MSSQL SELECT INTO #temptable should preserve # prefix."""
        sql = "SELECT key INTO #mytemptable FROM source_table"
        parsed = sqlglot.parse(sql, dialect="tsql")[0]
        assert parsed is not None

        tables = list(parsed.find_all(sqlglot.exp.Table))
        table_names = [
            _table_name_from_sqlglot_table(t, self._get_mssql_dialect()).table
            for t in tables
        ]

        assert "#mytemptable" in table_names, (
            f"Expected #mytemptable, got {table_names}"
        )
        assert "source_table" in table_names

    def test_mssql_local_temp_select_from(self):
        """MSSQL SELECT FROM #temptable should preserve # prefix."""
        sql = "SELECT key FROM #mytemptable"
        parsed = sqlglot.parse(sql, dialect="tsql")[0]
        assert parsed is not None

        tables = list(parsed.find_all(sqlglot.exp.Table))
        table_names = [
            _table_name_from_sqlglot_table(t, self._get_mssql_dialect()).table
            for t in tables
        ]

        assert "#mytemptable" in table_names

    def test_mssql_local_temp_create_table(self):
        """MSSQL CREATE TABLE #temp should preserve # prefix."""
        sql = "CREATE TABLE #mytemptable (id INT)"
        parsed = sqlglot.parse(sql, dialect="tsql")[0]
        assert parsed is not None

        tables = list(parsed.find_all(sqlglot.exp.Table))
        table_names = [
            _table_name_from_sqlglot_table(t, self._get_mssql_dialect()).table
            for t in tables
        ]

        assert "#mytemptable" in table_names

    def test_mssql_global_temp_select_into(self):
        """MSSQL SELECT INTO ##globaltemp should preserve ## prefix."""
        sql = "SELECT key INTO ##globaltemp FROM source_table"
        parsed = sqlglot.parse(sql, dialect="tsql")[0]
        assert parsed is not None

        tables = list(parsed.find_all(sqlglot.exp.Table))
        table_names = [
            _table_name_from_sqlglot_table(t, self._get_mssql_dialect()).table
            for t in tables
        ]

        assert "##globaltemp" in table_names, (
            f"Expected ##globaltemp, got {table_names}"
        )

    def test_mssql_global_temp_select_from(self):
        """MSSQL SELECT FROM ##globaltemp should preserve ## prefix."""
        sql = "SELECT key FROM ##globaltemp"
        parsed = sqlglot.parse(sql, dialect="tsql")[0]
        assert parsed is not None

        tables = list(parsed.find_all(sqlglot.exp.Table))
        table_names = [
            _table_name_from_sqlglot_table(t, self._get_mssql_dialect()).table
            for t in tables
        ]

        assert "##globaltemp" in table_names

    def test_mssql_global_temp_create_table(self):
        """MSSQL CREATE TABLE ##global should preserve ## prefix."""
        sql = "CREATE TABLE ##globaltemp (id INT)"
        parsed = sqlglot.parse(sql, dialect="tsql")[0]
        assert parsed is not None

        tables = list(parsed.find_all(sqlglot.exp.Table))
        table_names = [
            _table_name_from_sqlglot_table(t, self._get_mssql_dialect()).table
            for t in tables
        ]

        assert "##globaltemp" in table_names

    def test_mssql_full_lineage_scenario(self):
        """Test the full lineage scenario from the bug report.

        Query 1: SELECT INTO #mytemptable FROM myrawtable
        Query 2: SELECT INTO myprodtable FROM #mytemptable

        Expected: #mytemptable should be identified as temp in both queries.
        """
        dialect = self._get_mssql_dialect()

        # Query 1: Create temp table from raw table
        sql1 = "SELECT key INTO #mytemptable FROM [mydb].[myschema].myrawtable"
        parsed1 = sqlglot.parse(sql1, dialect="tsql")[0]
        assert parsed1 is not None

        tables1 = {
            _table_name_from_sqlglot_table(t, dialect).table
            for t in parsed1.find_all(sqlglot.exp.Table)
        }
        assert "#mytemptable" in tables1, "Query 1 should have #mytemptable"
        assert "myrawtable" in tables1, "Query 1 should have myrawtable"

        # Query 2: Create prod table from temp table
        sql2 = "SELECT key INTO [mydb].[myschema].myprodtable FROM #mytemptable"
        parsed2 = sqlglot.parse(sql2, dialect="tsql")[0]
        assert parsed2 is not None

        tables2 = {
            _table_name_from_sqlglot_table(t, dialect).table
            for t in parsed2.find_all(sqlglot.exp.Table)
        }
        assert "#mytemptable" in tables2, "Query 2 should have #mytemptable"
        assert "myprodtable" in tables2, "Query 2 should have myprodtable"

    def test_mssql_multipart_local_temp_table(self):
        """MSSQL multi-part temp table names like mydb.dbo.#staging should work."""
        sql = "SELECT * FROM mydb.dbo.#staging"
        parsed = sqlglot.parse(sql, dialect="tsql")[0]
        assert parsed is not None

        tables = list(parsed.find_all(sqlglot.exp.Table))
        assert len(tables) == 1

        table_name = _table_name_from_sqlglot_table(
            tables[0], self._get_mssql_dialect()
        )
        assert table_name.table == "#staging", (
            f"Expected #staging, got {table_name.table}"
        )
        assert table_name.database == "mydb"
        assert table_name.db_schema == "dbo"

    def test_mssql_multipart_global_temp_table(self):
        """MSSQL multi-part global temp table names like mydb.dbo.##staging should work."""
        sql = "SELECT * FROM mydb.dbo.##staging"
        parsed = sqlglot.parse(sql, dialect="tsql")[0]
        assert parsed is not None

        tables = list(parsed.find_all(sqlglot.exp.Table))
        assert len(tables) == 1

        table_name = _table_name_from_sqlglot_table(
            tables[0], self._get_mssql_dialect()
        )
        assert table_name.table == "##staging", (
            f"Expected ##staging, got {table_name.table}"
        )
        assert table_name.database == "mydb"
        assert table_name.db_schema == "dbo"

    def test_mssql_insert_into_multipart_temp(self):
        """MSSQL INSERT INTO mydb.dbo.#staging should preserve # prefix."""
        sql = "INSERT INTO mydb.dbo.#staging SELECT * FROM source_table"
        parsed = sqlglot.parse(sql, dialect="tsql")[0]
        assert parsed is not None

        tables = list(parsed.find_all(sqlglot.exp.Table))
        table_names = {
            _table_name_from_sqlglot_table(t, self._get_mssql_dialect()) for t in tables
        }

        # Find the temp table
        temp_tables = [t for t in table_names if t.table.startswith("#")]
        assert len(temp_tables) == 1
        assert temp_tables[0].table == "#staging"
        assert temp_tables[0].database == "mydb"
        assert temp_tables[0].db_schema == "dbo"

    def test_regular_table_not_affected(self):
        """Regular tables (without temporary flag) should not get # prefix."""
        sql = "SELECT * FROM regular_table"
        parsed = sqlglot.parse(sql, dialect="tsql")[0]
        assert parsed is not None

        tables = list(parsed.find_all(sqlglot.exp.Table))
        assert len(tables) == 1

        table_name = _table_name_from_sqlglot_table(
            tables[0], self._get_mssql_dialect()
        )
        assert table_name.table == "regular_table"
        assert not table_name.table.startswith("#")

    def test_is_temp_table_compatibility(self):
        """Verify is_temp_table() pattern works with restored prefix."""

        def is_temp_table_check(name: str) -> bool:
            parts = name.split(".")
            table_name = parts[-1]
            return table_name.startswith("#")

        dialect = self._get_mssql_dialect()

        # Local temp
        sql = "SELECT key INTO #mytemp FROM source"
        parsed = sqlglot.parse(sql, dialect="tsql")[0]
        assert parsed is not None
        for t in parsed.find_all(sqlglot.exp.Table):
            table_name = _table_name_from_sqlglot_table(t, dialect)
            if table_name.table.startswith("#"):
                assert is_temp_table_check(table_name.table)

        # Global temp
        sql = "SELECT key INTO ##myglobal FROM source"
        parsed = sqlglot.parse(sql, dialect="tsql")[0]
        assert parsed is not None
        for t in parsed.find_all(sqlglot.exp.Table):
            table_name = _table_name_from_sqlglot_table(t, dialect)
            if table_name.table.startswith("##"):
                assert is_temp_table_check(table_name.table)

    def test_mssql_temp_table_in_cte(self):
        """MSSQL temp table referenced in CTE should preserve # prefix."""
        sql = """
        WITH cte AS (
            SELECT * FROM #temp_source
        )
        SELECT * FROM cte JOIN #temp_target ON cte.id = #temp_target.id
        """
        parsed = sqlglot.parse(sql, dialect="tsql")[0]
        assert parsed is not None

        dialect = self._get_mssql_dialect()
        table_names = [
            _table_name_from_sqlglot_table(t, dialect).table
            for t in parsed.find_all(sqlglot.exp.Table)
        ]

        assert "#temp_source" in table_names
        assert "#temp_target" in table_names

    def test_mssql_temp_table_with_alias(self):
        """MSSQL temp table with alias should preserve # prefix."""
        sql = "SELECT t.* FROM #my_temp_table AS t"
        parsed = sqlglot.parse(sql, dialect="tsql")[0]
        assert parsed is not None

        dialect = self._get_mssql_dialect()
        tables = list(parsed.find_all(sqlglot.exp.Table))
        assert len(tables) == 1

        table_name = _table_name_from_sqlglot_table(tables[0], dialect)
        assert table_name.table == "#my_temp_table"

    def test_mssql_temp_table_in_subquery(self):
        """MSSQL temp table in subquery should preserve # prefix."""
        sql = """
        SELECT * FROM regular_table
        WHERE id IN (SELECT id FROM #temp_filter)
        """
        parsed = sqlglot.parse(sql, dialect="tsql")[0]
        assert parsed is not None

        dialect = self._get_mssql_dialect()
        table_names = [
            _table_name_from_sqlglot_table(t, dialect).table
            for t in parsed.find_all(sqlglot.exp.Table)
        ]

        assert "regular_table" in table_names
        assert "#temp_filter" in table_names

    def test_mssql_temp_table_in_join(self):
        """MSSQL temp table in JOIN should preserve # prefix."""
        sql = """
        SELECT a.*, b.*
        FROM permanent_table a
        INNER JOIN #staging_data b ON a.id = b.id
        LEFT JOIN ##global_cache c ON b.cache_id = c.id
        """
        parsed = sqlglot.parse(sql, dialect="tsql")[0]
        assert parsed is not None

        dialect = self._get_mssql_dialect()
        table_names = [
            _table_name_from_sqlglot_table(t, dialect).table
            for t in parsed.find_all(sqlglot.exp.Table)
        ]

        assert "permanent_table" in table_names
        assert "#staging_data" in table_names
        assert "##global_cache" in table_names


class TestRedshiftTempTableExtraction:
    """Tests for Redshift temporary table handling.

    Redshift handles temp tables differently from MSSQL:
    - CREATE TABLE #name: sqlglot preserves # in the name (no temporary flag)
    - CREATE TEMP TABLE name: sqlglot sets TemporaryProperty but no # needed

    Since our prefix restoration only applies to MSSQL, Redshift should work as-is.
    """

    def _get_redshift_dialect(self) -> sqlglot.Dialect:
        return get_dialect("redshift")

    def test_redshift_hash_prefix_table(self):
        """Redshift CREATE TABLE #name preserves # prefix (no flag needed)."""
        sql = "CREATE TABLE #staging AS SELECT * FROM source"
        parsed = sqlglot.parse(sql, dialect="redshift")[0]
        assert parsed is not None

        tables = list(parsed.find_all(sqlglot.exp.Table))
        table_names = [
            _table_name_from_sqlglot_table(t, self._get_redshift_dialect()).table
            for t in tables
        ]

        assert "#staging" in table_names, (
            f"Redshift # prefix should be preserved: {table_names}"
        )

    def test_redshift_temp_keyword_table(self):
        """Redshift CREATE TEMP TABLE name works without # prefix."""
        sql = "CREATE TEMP TABLE staging AS SELECT * FROM source"
        parsed = sqlglot.parse(sql, dialect="redshift")[0]
        assert parsed is not None

        tables = list(parsed.find_all(sqlglot.exp.Table))
        table_names = [
            _table_name_from_sqlglot_table(t, self._get_redshift_dialect()).table
            for t in tables
        ]

        # TEMP keyword creates temp table without # prefix
        assert "staging" in table_names


class TestOtherDialectsTempTables:
    """Tests to ensure other dialects don't get # prefix added.

    Only MSSQL uses the temporary/global flags that we check.
    Other dialects use TEMPORARY keyword which doesn't result in these flags.
    """

    def test_postgresql_temp_table_no_hash(self):
        """PostgreSQL temp tables should NOT get # prefix."""
        sql = "CREATE TEMPORARY TABLE my_temp AS SELECT * FROM source"
        parsed = sqlglot.parse(sql, dialect="postgres")[0]
        assert parsed is not None

        dialect = get_dialect("postgres")
        tables = list(parsed.find_all(sqlglot.exp.Table))
        table_names = [_table_name_from_sqlglot_table(t, dialect).table for t in tables]

        assert not any(t.startswith("#") for t in table_names), (
            f"PostgreSQL should not add # prefix: {table_names}"
        )

    def test_snowflake_temp_table_no_hash(self):
        """Snowflake temp tables should NOT get # prefix."""
        sql = "CREATE TEMPORARY TABLE my_temp AS SELECT * FROM source"
        parsed = sqlglot.parse(sql, dialect="snowflake")[0]
        assert parsed is not None

        dialect = get_dialect("snowflake")
        tables = list(parsed.find_all(sqlglot.exp.Table))
        table_names = [_table_name_from_sqlglot_table(t, dialect).table for t in tables]

        assert not any(t.startswith("#") for t in table_names), (
            f"Snowflake should not add # prefix: {table_names}"
        )

    def test_bigquery_temp_table_no_hash(self):
        """BigQuery temp tables should NOT get # prefix."""
        sql = "CREATE TEMP TABLE my_temp AS SELECT * FROM source"
        parsed = sqlglot.parse(sql, dialect="bigquery")[0]
        assert parsed is not None

        dialect = get_dialect("bigquery")
        tables = list(parsed.find_all(sqlglot.exp.Table))
        table_names = [_table_name_from_sqlglot_table(t, dialect).table for t in tables]

        assert not any(t.startswith("#") for t in table_names), (
            f"BigQuery should not add # prefix: {table_names}"
        )

    def test_hive_temp_table_no_hash(self):
        """Hive temp tables should NOT get # prefix."""
        sql = "CREATE TEMPORARY TABLE my_temp AS SELECT * FROM source"
        parsed = sqlglot.parse(sql, dialect="hive")[0]
        assert parsed is not None

        dialect = get_dialect("hive")
        tables = list(parsed.find_all(sqlglot.exp.Table))
        table_names = [_table_name_from_sqlglot_table(t, dialect).table for t in tables]

        assert not any(t.startswith("#") for t in table_names), (
            f"Hive should not add # prefix: {table_names}"
        )


class TestDotExpressionTableNames:
    """Tests for table names with more than 3 parts (Dot expressions).

    sqlglot represents extra path components as left-nested Dots in table.this
    (a.b.c = Dot(Dot(a, b), c)).
    """

    def _get_mssql_dialect(self) -> sqlglot.Dialect:
        return get_dialect("mssql")

    def _make_left_nested_dot(self, *parts: str) -> sqlglot.exp.Expression:
        """Build a left-nested Dot chain (matches actual sqlglot parser output)."""
        assert len(parts) >= 2
        result: sqlglot.exp.Expression = sqlglot.exp.Identifier(this=parts[0])
        for part in parts[1:]:
            result = sqlglot.exp.Dot(
                this=result,
                expression=sqlglot.exp.Identifier(this=part),
            )
        return result

    def test_multipart_dot_table_name(self):
        """Table with >3 parts should merge all extra parts into table name."""
        dot_expr = self._make_left_nested_dot("a", "b", "tablename")
        table = sqlglot.exp.Table(this=dot_expr)

        result = _table_name_from_sqlglot_table(table, self._get_mssql_dialect())
        assert result.table == "a.b.tablename"

    def test_multipart_dot_local_temp_table(self):
        """Dot expression where the rightmost identifier has temporary=True gets # prefix."""
        dot_expr = sqlglot.exp.Dot(
            this=sqlglot.exp.Dot(
                this=sqlglot.exp.Identifier(this="a"),
                expression=sqlglot.exp.Identifier(this="b"),
            ),
            expression=sqlglot.exp.Identifier(this="temptable", temporary=True),
        )
        table = sqlglot.exp.Table(this=dot_expr)

        result = _table_name_from_sqlglot_table(table, self._get_mssql_dialect())
        assert result.table == "a.b.#temptable", (
            f"Expected a.b.#temptable, got {result.table}"
        )

    def test_multipart_dot_global_temp_table(self):
        """Dot expression where the rightmost identifier has global=True gets ## prefix."""
        dot_expr = sqlglot.exp.Dot(
            this=sqlglot.exp.Dot(
                this=sqlglot.exp.Identifier(this="a"),
                expression=sqlglot.exp.Identifier(this="b"),
            ),
            expression=sqlglot.exp.Identifier(this="globaltemp", **{"global": True}),
        )
        table = sqlglot.exp.Table(this=dot_expr)

        result = _table_name_from_sqlglot_table(table, self._get_mssql_dialect())
        assert result.table == "a.b.##globaltemp", (
            f"Expected a.b.##globaltemp, got {result.table}"
        )

    def test_multipart_dot_no_temp_flags(self):
        """Dot expression without temp flags should not get # prefix."""
        dot_expr = self._make_left_nested_dot("part1", "part2", "regular_table")
        table = sqlglot.exp.Table(this=dot_expr)

        result = _table_name_from_sqlglot_table(table, self._get_mssql_dialect())
        assert result.table == "part1.part2.regular_table"
        assert not result.table.endswith("#regular_table")

    def test_multipart_dot_non_mssql_no_prefix(self):
        """Dot expression with temporary flag but non-MSSQL dialect should not get prefix."""
        dot_expr = sqlglot.exp.Dot(
            this=sqlglot.exp.Dot(
                this=sqlglot.exp.Identifier(this="a"),
                expression=sqlglot.exp.Identifier(this="b"),
            ),
            expression=sqlglot.exp.Identifier(this="temptable", temporary=True),
        )
        table = sqlglot.exp.Table(this=dot_expr)

        postgres_dialect = get_dialect("postgres")
        result = _table_name_from_sqlglot_table(table, postgres_dialect)
        assert result.table == "a.b.temptable", (
            f"Expected a.b.temptable (no # prefix for Postgres), got {result.table}"
        )

    def test_5part_path_preserves_all_components(self):
        """Regression: 5-part paths must not drop middle components.

        The old traversal used exp.this.name on an inner Dot, which returns only
        its leaf — silently dropping one level for every extra nesting depth.
        """
        sql = 'SELECT * FROM "src"."ns"."sub"."schema"."my_table"'
        stmt = sqlglot.parse_one(sql, dialect="dremio")
        table_node = list(stmt.find_all(sqlglot.exp.Table))[0]
        assert isinstance(table_node.this, sqlglot.exp.Dot)

        result = _table_name_from_sqlglot_table(table_node, get_dialect("dremio"))

        assert result.database == "src"
        assert result.db_schema == "ns"
        assert result.table == "sub.schema.my_table"

    def test_deep_path_preserves_all_components(self):
        """Paths of arbitrary depth (10 parts) must all be preserved."""
        parts = [f"p{i}" for i in range(10)]
        sql = "SELECT * FROM " + ".".join(f'"{p}"' for p in parts)
        stmt = sqlglot.parse_one(sql, dialect="dremio")
        table_node = list(stmt.find_all(sqlglot.exp.Table))[0]

        result = _table_name_from_sqlglot_table(table_node, get_dialect("dremio"))

        full_name = ".".join(
            filter(None, [result.database, result.db_schema, result.table])
        )
        assert full_name == ".".join(parts)

    def test_mssql_4part_temp_table_real_sql(self):
        """Test 4-part temp table name with real SQL parsing.

        4-part names (server.database.schema.table) create Dot expressions
        in SQLGlot, which exercises the Dot branch in _table_name_from_sqlglot_table.
        """
        sql = "SELECT * FROM server.mydb.dbo.#staging"
        parsed = sqlglot.parse(sql, dialect="tsql")[0]
        assert parsed is not None

        tables = list(parsed.find_all(sqlglot.exp.Table))
        assert len(tables) == 1

        # Verify this creates a Dot expression (4-part name)
        assert isinstance(tables[0].this, sqlglot.exp.Dot)

        table_name = _table_name_from_sqlglot_table(
            tables[0], self._get_mssql_dialect()
        )
        # The # prefix should be restored in the merged table name
        assert "#staging" in table_name.table, (
            f"Expected #staging in table name, got {table_name.table}"
        )

    def test_mssql_4part_global_temp_table_real_sql(self):
        """Test 4-part global temp table name with real SQL parsing."""
        sql = "SELECT * FROM server.mydb.dbo.##globaltemp"
        parsed = sqlglot.parse(sql, dialect="tsql")[0]
        assert parsed is not None

        tables = list(parsed.find_all(sqlglot.exp.Table))
        assert len(tables) == 1

        # Verify this creates a Dot expression
        assert isinstance(tables[0].this, sqlglot.exp.Dot)

        table_name = _table_name_from_sqlglot_table(
            tables[0], self._get_mssql_dialect()
        )
        # The ## prefix should be restored
        assert "##globaltemp" in table_name.table, (
            f"Expected ##globaltemp in table name, got {table_name.table}"
        )


class TestSnowflakeIdentifierTableNames:
    """Tests for Snowflake's IDENTIFIER('...') construct.

    sqlglot parses IDENTIFIER('a.b.c') into a DynamicIdentifier wrapping the raw
    literal text -- it does not split it into catalog/db/table parts, so
    table.name/db/catalog all come back empty. _table_name_from_sqlglot_table
    must do that splitting itself instead of silently truncating the table name.
    """

    def _get_snowflake_dialect(self) -> sqlglot.Dialect:
        return get_dialect("snowflake")

    def _get_table(self, sql: str) -> sqlglot.exp.Table:
        stmt = sqlglot.parse_one(sql, dialect="snowflake")
        return next(iter(stmt.find_all(sqlglot.exp.Table)))

    def test_three_part_literal(self):
        table = self._get_table("SELECT * FROM IDENTIFIER('db.schema.base_a')")
        result = _table_name_from_sqlglot_table(table, self._get_snowflake_dialect())
        assert result.database == "db"
        assert result.db_schema == "schema"
        assert result.table == "base_a"

    def test_two_part_literal_uses_default_db(self):
        table = self._get_table("SELECT * FROM IDENTIFIER('schema.base_a')")
        result = _table_name_from_sqlglot_table(
            table, self._get_snowflake_dialect(), default_db="default_db"
        )
        assert result.database == "default_db"
        assert result.db_schema == "schema"
        assert result.table == "base_a"

    def test_one_part_literal_uses_defaults(self):
        table = self._get_table("SELECT * FROM IDENTIFIER('base_a')")
        result = _table_name_from_sqlglot_table(
            table,
            self._get_snowflake_dialect(),
            default_db="default_db",
            default_schema="default_schema",
        )
        assert result.database == "default_db"
        assert result.db_schema == "default_schema"
        assert result.table == "base_a"

    def test_non_literal_argument_raises(self):
        """A dynamically-computed IDENTIFIER argument can't be resolved statically."""
        table = self._get_table("SELECT * FROM IDENTIFIER('prefix_' || some_col)")
        with pytest.raises(SqlUnderstandingError):
            _table_name_from_sqlglot_table(table, self._get_snowflake_dialect())

    def test_quoted_three_part_with_dotted_name(self):
        table = self._get_table(
            'SELECT * FROM IDENTIFIER(\'"db"."schema"."tbl.with.dots"\')'
        )
        result = _table_name_from_sqlglot_table(table, self._get_snowflake_dialect())
        assert result.database == "db"
        assert result.db_schema == "schema"
        assert result.table == "tbl.with.dots"

    def test_quoted_three_part_strips_quote_chars(self):
        table = self._get_table(
            'SELECT * FROM IDENTIFIER(\'"MyDb"."MySchema"."MyTable"\')'
        )
        result = _table_name_from_sqlglot_table(table, self._get_snowflake_dialect())
        assert result.database == "MyDb"
        assert result.db_schema == "MySchema"
        assert result.table == "MyTable"

    def test_malformed_literal_raises(self):
        """An IDENTIFIER literal that isn't a parseable table name can't be resolved."""
        table = self._get_table("SELECT * FROM IDENTIFIER('')")
        with pytest.raises(SqlUnderstandingError):
            _table_name_from_sqlglot_table(table, self._get_snowflake_dialect())


class TestTableNameEquality:
    """Tests for _TableName equality and hashing."""

    def test_same_table_names_are_equal(self):
        """Same table names should be equal."""
        t1 = _TableName(database="db", db_schema="schema", table="table")
        t2 = _TableName(database="db", db_schema="schema", table="table")
        assert t1 == t2

    def test_different_table_names_not_equal(self):
        """Different table names should not be equal."""
        t1 = _TableName(database="db", db_schema="schema", table="table1")
        t2 = _TableName(database="db", db_schema="schema", table="table2")
        assert t1 != t2

    def test_temp_table_different_from_regular(self):
        """Temp table (#table) should be different from regular table."""
        temp = _TableName(database="db", db_schema="schema", table="#mytable")
        regular = _TableName(database="db", db_schema="schema", table="mytable")
        assert temp != regular

    def test_table_name_hashable(self):
        """_TableName should be hashable for use in sets/dicts."""
        t1 = _TableName(database="db", db_schema="schema", table="table")
        t2 = _TableName(database="db", db_schema="schema", table="#temptable")

        # Should be able to use in set
        table_set = {t1, t2}
        assert len(table_set) == 2

        # Same table should hash to same value
        t3 = _TableName(database="db", db_schema="schema", table="table")
        assert hash(t1) == hash(t3)


class TestTableNameQualified:
    """Tests for _TableName.qualified() method."""

    def test_qualified_adds_defaults(self):
        """qualified() should add default db/schema if not present."""
        table = _TableName(table="my_table")
        qualified = table.qualified(
            default_db="default_db",
            default_schema="default_schema",
        )
        assert qualified.database == "default_db"
        assert qualified.db_schema == "default_schema"
        assert qualified.table == "my_table"
