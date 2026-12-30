import re
import textwrap
from enum import Enum

import pytest
import sqlglot

from datahub.sql_parsing import sqlglot_utils
from datahub.sql_parsing.fingerprint_utils import generate_hash
from datahub.sql_parsing.query_types import get_query_type_of_sql
from datahub.sql_parsing.schema_resolver import SchemaResolver
from datahub.sql_parsing.sql_parsing_common import QueryType, get_dialect_str
from datahub.sql_parsing.sqlglot_lineage import (
    _UPDATE_ARGS_NOT_SUPPORTED_BY_SELECT,
    sqlglot_lineage,
)
from datahub.sql_parsing.sqlglot_utils import (
    PLACEHOLDER_BACKWARD_FINGERPRINT_NORMALIZATION,
    _sanitize_snowflake_ddl,
    _sanitize_tsql_param_header,
    _sanitize_tsql_temp_tables,
    generalize_query,
    generalize_query_fast,
    get_dialect,
    get_query_fingerprint,
    get_query_shape,
    is_dialect_instance,
    parse_statement,
    parse_statements_and_pick,
)


def test_update_from_select():
    assert {"returning", "this"} == _UPDATE_ARGS_NOT_SUPPORTED_BY_SELECT


def test_glue_and_athena_use_trino_dialect():
    # Glue catalog views are Athena/Presto views (Trino SQL). Without this mapping,
    # Glue/Athena view-SQL parsing silently fails and no lineage is produced.
    assert get_dialect_str("glue") == "trino"
    assert get_dialect_str("athena") == "trino"
    assert is_dialect_instance(get_dialect("glue"), "trino")


def test_informix_uses_postgres_dialect():
    # sqlglot has no Informix dialect; Tableau / query lineage / aggregators
    # resolve platform="informix" via get_dialect_str. Must map to postgres
    # (same shape as HANA) or get_dialect("informix") raises.
    assert get_dialect_str("informix") == "postgres"
    assert is_dialect_instance(get_dialect("informix"), "postgres")


def test_fabricspark_uses_spark_dialect():
    # dbt-fabricspark reports adapter_type "fabricspark", which sqlglot does
    # not know. Map to spark (Spark 3+), not spark2 or sqlglot's "fabric" (T-SQL).
    assert get_dialect_str("fabricspark") == "spark"
    assert is_dialect_instance(get_dialect("fabricspark"), "spark")


def test_is_dialect_instance():
    snowflake = get_dialect("snowflake")

    assert is_dialect_instance(snowflake, "snowflake")
    assert not is_dialect_instance(snowflake, "bigquery")

    redshift = get_dialect("redshift")
    assert is_dialect_instance(redshift, ["redshift", "snowflake"])
    assert is_dialect_instance(redshift, ["postgres", "snowflake"])


def test_is_dialect_instance_builds_dialects_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    snowflake = get_dialect("snowflake")
    redshift = get_dialect("redshift")
    built = []

    def _counting_get_dialect(platform: str) -> sqlglot.Dialect:
        built.append(platform)
        return get_dialect(platform)

    monkeypatch.setattr(sqlglot_utils, "get_dialect", _counting_get_dialect)
    sqlglot_utils._is_dialect_subclass.cache_clear()

    for _ in range(3):
        assert is_dialect_instance(snowflake, "snowflake")
        # A different instance and a different iterable type share the entry.
        assert is_dialect_instance(get_dialect("snowflake"), ["snowflake"])
        assert not is_dialect_instance(redshift, "snowflake")

    assert built == ["snowflake", "snowflake"]


def test_mysql_compatible_dialects():
    # TiDB and MariaDB speak the MySQL wire protocol; they must resolve to the
    # MySQL dialect, otherwise sqlglot raises "Unknown dialect" and view/query
    # lineage parsing silently produces nothing.
    for platform in ["mysql", "mariadb", "tidb"]:
        assert is_dialect_instance(get_dialect(platform), "mysql")


def test_query_types():
    assert get_query_type_of_sql(
        sqlglot.parse_one(
            "create temp table foo as select * from bar", dialect="redshift"
        ),
        dialect="redshift",
    ) == (QueryType.CREATE_TABLE_AS_SELECT, {"kind": "TABLE", "temporary": True})

    assert get_query_type_of_sql(
        sqlglot.parse_one("create table #foo as select * from bar", dialect="redshift"),
        dialect="redshift",
    ) == (QueryType.CREATE_TABLE_AS_SELECT, {"kind": "TABLE", "temporary": True})

    assert get_query_type_of_sql(
        sqlglot.parse_one("create view foo as select * from bar", dialect="redshift"),
        dialect="redshift",
    ) == (QueryType.CREATE_VIEW, {"kind": "VIEW"})

    assert get_query_type_of_sql(
        sqlglot.parse_one("COPY INTO t FROM 'gcs://b/p/'", dialect="snowflake"),
        dialect="snowflake",
    ) == (QueryType.INSERT, {})

    assert get_query_type_of_sql(
        sqlglot.parse_one("COPY INTO @stg/out FROM src", dialect="snowflake"),
        dialect="snowflake",
    ) == (QueryType.UNKNOWN, {})

    assert get_query_type_of_sql(
        sqlglot.parse_one("COPY t TO '/f'", dialect="postgres"),
        dialect="postgres",
    ) == (QueryType.UNKNOWN, {})

    assert get_query_type_of_sql(
        sqlglot.parse_one("GRANT SELECT ON v TO ROLE r", dialect="snowflake"),
        dialect="snowflake",
    ) == (QueryType.UNKNOWN, {})

    assert get_query_type_of_sql(
        sqlglot.parse_one("REVOKE SELECT ON v FROM ROLE r", dialect="snowflake"),
        dialect="snowflake",
    ) == (QueryType.UNKNOWN, {})


class QueryGeneralizationTestMode(Enum):
    FULL = "full"
    FAST = "fast"
    BOTH = "both"


@pytest.mark.parametrize(
    "query, dialect, expected, mode",
    [
        # Basic keyword normalization.
        (
            "select * from foo",
            "redshift",
            "SELECT * FROM foo",
            QueryGeneralizationTestMode.FULL,
        ),
        # Comment removal and whitespace normalization.
        (
            "/* query system = foo, id = asdf */\nSELECT /* inline comment */ *\nFROM foo",
            "redshift",
            "SELECT * FROM foo",
            QueryGeneralizationTestMode.BOTH,
        ),
        (
            "SELECT a\n -- comment--\n,b --another comment\n FROM books",
            "redshift",
            "SELECT a, b FROM books",
            QueryGeneralizationTestMode.BOTH,
        ),
        # Parameter normalization.
        (
            "UPDATE  \"books\" SET page_count = page_count + 1, author_count = author_count + 1 WHERE book_title = 'My New Book'",
            "redshift",
            'UPDATE "books" SET page_count = page_count + %s, author_count = author_count + %s WHERE book_title = %s',
            QueryGeneralizationTestMode.BOTH,
        ),
        (
            "SELECT * FROM foo WHERE date = '2021-01-01'",
            "redshift",
            "SELECT * FROM foo WHERE date = %s",
            QueryGeneralizationTestMode.BOTH,
        ),
        (
            "SELECT * FROM books WHERE category IN ('fiction', 'biography', 'fantasy')",
            "redshift",
            "SELECT * FROM books WHERE category IN (%s)",
            QueryGeneralizationTestMode.BOTH,
        ),
        (
            textwrap.dedent(
                """\
                INSERT INTO MyTable
                (Column1, Column2, Column3)
                VALUES
                ('John', 123, 'Lloyds Office');
                """
            ),
            "mssql",
            "INSERT INTO MyTable (Column1, Column2, Column3) VALUES (?)",
            QueryGeneralizationTestMode.BOTH,
        ),
        (
            # Uneven spacing within the IN clause.
            "SELECT * FROM books WHERE zip_code IN (123,345, 423 )",
            "redshift",
            "SELECT * FROM books WHERE zip_code IN (%s)",
            QueryGeneralizationTestMode.BOTH,
        ),
        # Uneven spacing in the column list.
        # This isn't perfect e.g. we still have issues with function calls inside selects.
        (
            "SELECT a\n  ,b FROM books",
            "redshift",
            "SELECT a, b FROM books",
            QueryGeneralizationTestMode.BOTH,
        ),
        (
            textwrap.dedent(
                """\
                /* Copied from https://stackoverflow.com/a/452934/5004662 */
                INSERT INTO MyTable
                (Column1, Column2, Column3)
                VALUES
                /* multiple value rows */
                ('John', 123, 'Lloyds Office'),
                ('Jane', 124, 'Lloyds Office'),
                ('Billy', 125, 'London Office'),
                ('Miranda', 126, 'Bristol Office');
                """
            ),
            "mssql",
            "INSERT INTO MyTable (Column1, Column2, Column3) VALUES (?), (?), (?), (?)",
            QueryGeneralizationTestMode.FULL,
        ),
        # Test table name normalization.
        # These are only supported with fast normalization.
        (
            "SELECT * FROM datahub_community.fivetran_interval_unconstitutional_staging.datahub_slack_mess-staging-480fd5a7-58f4-4cc9-b6fb-87358788efe6",
            "bigquery",
            "SELECT * FROM datahub_community.fivetran_interval_unconstitutional_staging.datahub_slack_mess-staging-00000000-0000-0000-0000-000000000000",
            QueryGeneralizationTestMode.FAST,
        ),
        (
            "SELECT * FROM datahub_community.maggie.commonroom_slack_members_20240315",
            "bigquery",
            "SELECT * FROM datahub_community.maggie.commonroom_slack_members_YYYYMMDD",
            QueryGeneralizationTestMode.FAST,
        ),
        (
            "SELECT COUNT(*) FROM ge_temp_aa91f1fd",
            "bigquery",
            "SELECT COUNT(*) FROM ge_temp_abcdefgh",
            QueryGeneralizationTestMode.FAST,
        ),
    ],
)
def test_query_generalization(
    query: str, dialect: str, expected: str, mode: QueryGeneralizationTestMode
) -> None:
    if mode in {QueryGeneralizationTestMode.FULL, QueryGeneralizationTestMode.BOTH}:
        assert generalize_query(query, dialect=dialect) == expected
    if mode in {QueryGeneralizationTestMode.FAST, QueryGeneralizationTestMode.BOTH}:
        assert generalize_query_fast(
            query, dialect=dialect, change_table_names=True
        ) == re.sub(PLACEHOLDER_BACKWARD_FINGERPRINT_NORMALIZATION, "?", expected)


def test_generalize_query_leaves_input_tree_untouched() -> None:
    expression = sqlglot.parse_one(
        "SELECT a FROM t WHERE b IN (1, 2, c) AND d IS NOT NULL -- note",
        dialect="postgres",
    )
    before = repr(expression)

    first = generalize_query(expression, dialect="postgres")

    assert repr(expression) == before
    assert generalize_query(expression, dialect="postgres") == first


def test_query_fingerprint():
    assert get_query_fingerprint(
        "select * /* everything */ from foo where ts = 34", platform="redshift"
    ) == get_query_fingerprint("SELECT * FROM foo where ts = 38", platform="redshift")

    assert get_query_fingerprint(
        "select 1 + 1", platform="postgres"
    ) != get_query_fingerprint("select 2", platform="postgres")


@pytest.mark.parametrize(
    "sql, expected",
    [
        pytest.param(
            "INSERT INTO public.active_users SELECT id, email FROM public.users "
            "WHERE deleted_at IS NULL AND email IS NOT NULL",
            "5b074995bf74d4bd7634f63f90f7f2edd18b1985a0a8dc162a70c0567333d49a",
            id="is_not_null",
        ),
        pytest.param(
            # The literal inside the negated IS still becomes a placeholder.
            "SELECT a FROM t WHERE COALESCE(a, 1) IS NOT NULL",
            "7901eee5a53b62eb96c0c1da449aff9ebb33447309524f819a798c1b23f331f1",
            id="is_not_null_over_literal",
        ),
    ],
)
def test_postgres_is_not_null_fingerprint_is_stable(sql: str, expected: str) -> None:
    # The fingerprint is the urn:li:query id for Postgres queries, so a sqlglot
    # upgrade must not change it. These are the values sqlglot 30.12 produced.
    assert get_query_fingerprint(sql, platform="postgres") == expected


def test_redshift_query_fingerprint():
    query1 = "insert into insert_into_table (select * from base_table);"
    query2 = "INSERT INTO insert_into_table (SELECT * FROM base_table)"

    assert get_query_fingerprint(query1, "redshift") == get_query_fingerprint(
        query2, "redshift"
    )
    assert get_query_fingerprint(query1, "redshift", True) != get_query_fingerprint(
        query2, "redshift", True
    )


def test_redshift_copy_credentials_generalization():
    # Regression: `COPY ... CREDENTIALS '<secret>'` used to crash generalization
    # with `TypeError: 'Placeholder' object is not iterable`. The credentials
    # literal was replaced with a Placeholder, which flips sqlglot's
    # credentials_sql dispatch onto the Snowflake key=value path that iterates
    # the node.
    copy_sql = (
        "COPY my_schema.my_table FROM 's3://my-bucket/data' "
        "CREDENTIALS 'aws_access_key_id=EXAMPLE;aws_secret_access_key=EXAMPLESECRET' "
        "FORMAT AS PARQUET"
    )

    generalized = generalize_query(copy_sql, dialect="redshift")

    # The secret must never leak into the generalized (stored) query text.
    assert "EXAMPLESECRET" not in generalized
    assert "CREDENTIALS" in generalized

    # Fingerprinting must succeed and be independent of the actual secret, so
    # two COPYs differing only in credentials share a fingerprint.
    other_creds_sql = (
        "COPY my_schema.my_table FROM 's3://my-bucket/data' "
        "CREDENTIALS 'aws_access_key_id=OTHER;aws_secret_access_key=OTHERSECRET' "
        "FORMAT AS PARQUET"
    )
    assert get_query_fingerprint(copy_sql, "redshift") == get_query_fingerprint(
        other_creds_sql, "redshift"
    )


def test_get_query_fingerprint_survives_generalization_error(monkeypatch):
    # Defense in depth: if generalization raises an unexpected error (e.g. a
    # sqlglot generator bug on an exotic statement), fingerprinting must fall
    # back to the raw text rather than propagating and killing the pipeline.
    def _boom(*args: object, **kwargs: object) -> str:
        raise TypeError("simulated sqlglot generator failure")

    monkeypatch.setattr(sqlglot_utils, "generalize_query", _boom)

    raw_query = "SELECT * FROM my_table"
    fingerprint = get_query_fingerprint(raw_query, "redshift")
    # Pin the fallback path: the fingerprint must be the hash of the raw text,
    # proving generalization was bypassed rather than merely "didn't raise".
    assert fingerprint == generate_hash(raw_query)


def test_query_fingerprint_with_secondary_id():
    query = "SELECT * FROM users WHERE id = 123"

    fingerprint1 = get_query_fingerprint(query, "snowflake")

    fingerprint2 = get_query_fingerprint(
        query, "snowflake", secondary_id="project_id_123"
    )

    fingerprint3 = get_query_fingerprint(
        query, "snowflake", secondary_id="project_id_456"
    )

    assert fingerprint1 and fingerprint2 and fingerprint3, (
        "Fingerprint should not be None"
    )
    assert fingerprint1 != fingerprint2, "Fingerprint should change with secondary_id"
    assert fingerprint2 != fingerprint3, (
        "Different secondary_id should yield different fingerprints"
    )

    fingerprint4 = get_query_fingerprint(
        query, "snowflake", secondary_id="project_id_456"
    )

    assert fingerprint3 == fingerprint4, (
        "Fingerprints are deterministic for the same secondary_id"
    )


@pytest.mark.parametrize(
    "sql, expected",
    [
        # --- Governance syntax that must be stripped ---
        # WITH TAG in column definition list (CREATE TABLE / DYNAMIC TABLE)
        (
            "CREATE TABLE db.s.t (id INT, col VARCHAR WITH TAG (schema.tag='pii'))",
            "CREATE TABLE db.s.t (id INT, col VARCHAR)",
        ),
        # WITH TAG in SELECT body (CREATE VIEW) — breaks sqlglot without this fix
        (
            "CREATE VIEW db.s.v AS SELECT id WITH TAG (schema.tag='pii'), name FROM db.s.src",
            "CREATE VIEW db.s.v AS SELECT id, name FROM db.s.src",
        ),
        # Three-part tag reference
        (
            "CREATE VIEW db.s.v AS SELECT col WITH TAG (MGMT.GOV.PII_TAG='mask') FROM db.s.src",
            "CREATE VIEW db.s.v AS SELECT col FROM db.s.src",
        ),
        # WITH MASKING POLICY without USING
        (
            "CREATE VIEW db.s.v AS SELECT id WITH MASKING POLICY db.s.mp, name FROM db.s.src",
            "CREATE VIEW db.s.v AS SELECT id, name FROM db.s.src",
        ),
        # WITH MASKING POLICY with USING clause
        (
            "CREATE VIEW db.s.v AS SELECT id WITH MASKING POLICY db.s.mp USING (id, name), name FROM db.s.src",
            "CREATE VIEW db.s.v AS SELECT id, name FROM db.s.src",
        ),
        # WITH PROJECTION POLICY
        (
            "CREATE VIEW db.s.v AS SELECT id WITH PROJECTION POLICY db.s.pp, name FROM db.s.src",
            "CREATE VIEW db.s.v AS SELECT id, name FROM db.s.src",
        ),
        # WITH ROW ACCESS POLICY — table-level
        (
            "CREATE TABLE db.s.t (id INT, name VARCHAR) WITH ROW ACCESS POLICY db.s.rap ON (id)",
            "CREATE TABLE db.s.t (id INT, name VARCHAR)",
        ),
        # WITH ROW ACCESS POLICY — multi-column ON list
        (
            "CREATE VIEW db.s.v WITH ROW ACCESS POLICY db.s.rap ON (id, region) AS SELECT id, region FROM db.s.src",
            "CREATE VIEW db.s.v AS SELECT id, region FROM db.s.src",
        ),
        # Multiple governance constructs in one statement
        (
            "CREATE VIEW db.s.v AS SELECT col1 WITH TAG (s.t='v'), col2 WITH MASKING POLICY db.s.mp FROM db.s.src",
            "CREATE VIEW db.s.v AS SELECT col1, col2 FROM db.s.src",
        ),
        # Case-insensitive matching
        (
            "CREATE VIEW db.s.v AS SELECT id with tag (s.t='v') FROM db.s.src",
            "CREATE VIEW db.s.v AS SELECT id FROM db.s.src",
        ),
        # --- SQL that must NOT be modified (false-positive checks) ---
        # Plain DML
        (
            "SELECT id, name FROM db.s.src WHERE id > 0",
            "SELECT id, name FROM db.s.src WHERE id > 0",
        ),
        # CTE named TAG — WITH TAG AS (...) is a CTE, not a governance clause
        (
            "WITH TAG AS (SELECT id FROM t) SELECT * FROM TAG",
            "WITH TAG AS (SELECT id FROM t) SELECT * FROM TAG",
        ),
        # JOIN USING clause must not be touched
        (
            "SELECT a.id FROM a JOIN b USING (id)",
            "SELECT a.id FROM a JOIN b USING (id)",
        ),
        # String literal containing governance keywords must not be touched
        (
            "SELECT id, 'WITH TAG (test)' AS note FROM t",
            "SELECT id, 'WITH TAG (test)' AS note FROM t",
        ),
    ],
)
def test_sanitize_snowflake_ddl(sql: str, expected: str) -> None:
    assert _sanitize_snowflake_ddl(sql) == expected


@pytest.mark.parametrize(
    "sql, expected_in_tables",
    [
        # WITH TAG in SELECT body — parse failure without sanitization
        (
            "CREATE VIEW db.s.v AS SELECT id WITH TAG (schema.tag='pii'), name FROM db.s.src",
            ["urn:li:dataset:(urn:li:dataPlatform:snowflake,db.s.src,PROD)"],
        ),
        # WITH MASKING POLICY in SELECT body
        (
            "CREATE VIEW db.s.v AS SELECT id WITH MASKING POLICY db.s.mp, name FROM db.s.src",
            ["urn:li:dataset:(urn:li:dataPlatform:snowflake,db.s.src,PROD)"],
        ),
        # WITH PROJECTION POLICY in SELECT body
        (
            "CREATE VIEW db.s.v AS SELECT id WITH PROJECTION POLICY db.s.pp FROM db.s.src",
            ["urn:li:dataset:(urn:li:dataPlatform:snowflake,db.s.src,PROD)"],
        ),
        # WITH ROW ACCESS POLICY at table level
        (
            "CREATE VIEW db.s.v WITH ROW ACCESS POLICY db.s.rap ON (id) AS SELECT id FROM db.s.src",
            ["urn:li:dataset:(urn:li:dataPlatform:snowflake,db.s.src,PROD)"],
        ),
        # Dynamic table with column-list WITH TAG — lineage must still be extracted
        (
            "CREATE OR REPLACE DYNAMIC TABLE db.s.t (id, col WITH TAG (MGMT.GOV.TAG='mask')) "
            "target_lag='1 hour' warehouse=wh AS SELECT id, col FROM db.s.src",
            ["urn:li:dataset:(urn:li:dataPlatform:snowflake,db.s.src,PROD)"],
        ),
        # Multiple governance constructs on one statement
        (
            "CREATE VIEW db.s.v WITH ROW ACCESS POLICY db.s.rap ON (id) AS "
            "SELECT id WITH MASKING POLICY db.s.mp, name WITH TAG (t='v') FROM db.s.src",
            ["urn:li:dataset:(urn:li:dataPlatform:snowflake,db.s.src,PROD)"],
        ),
    ],
)
def test_snowflake_governance_ddl_lineage(sql: str, expected_in_tables: list) -> None:
    """Snowflake governance DDL must not prevent lineage extraction."""
    resolver = SchemaResolver(platform="snowflake")
    result = sqlglot_lineage(
        sql,
        schema_resolver=resolver,
        default_db="db",
        default_schema="s",
        override_dialect="snowflake",
    )
    assert result.debug_info.table_error is None, result.debug_info.table_error
    assert sorted(result.in_tables) == sorted(expected_in_tables)


@pytest.mark.parametrize(
    "sql, expected",
    [
        # --- #<digit> temp names: must be bracketed so sqlglot stops lexing the
        # leading digits as a NUMBER (otherwise the whole statement fails to parse) ---
        (
            "SELECT a INTO #63114Actual FROM real_src",
            "SELECT a INTO [#63114Actual] FROM real_src",
        ),
        (
            "SELECT a FROM #2025CourseCompletions",
            "SELECT a FROM [#2025CourseCompletions]",
        ),
        # Global (##) temp table
        ("SELECT a FROM ##2025Global", "SELECT a FROM [##2025Global]"),
        # Bare #<digit>
        ("DROP TABLE #1", "DROP TABLE [#1]"),
        # --- Must NOT be modified ---
        # Letter-leading temp names parse fine already
        ("SELECT a FROM #temp", "SELECT a FROM #temp"),
        # Already bracketed
        ("SELECT a FROM [#63114Actual]", "SELECT a FROM [#63114Actual]"),
        # #<digit> inside a string literal is data, not a table
        ("SELECT '#123 order' AS c FROM t", "SELECT '#123 order' AS c FROM t"),
        # #<digit> inside a line comment
        ("SELECT a FROM t -- ticket #123\n", "SELECT a FROM t -- ticket #123\n"),
        # #<digit> inside a block comment
        ("SELECT a FROM t /* see #123 */", "SELECT a FROM t /* see #123 */"),
        # No temp table at all
        ("SELECT a FROM t WHERE id > 0", "SELECT a FROM t WHERE id > 0"),
    ],
)
def test_sanitize_tsql_temp_tables(sql: str, expected: str) -> None:
    assert _sanitize_tsql_temp_tables(sql) == expected


@pytest.mark.parametrize(
    "sql, expected",
    [
        # SQL Server DMV query text can start with a parameter declaration
        # header containing a single parameter and a parameterized type.
        ("(@Amount numeric(38,10))select 1", "select 1"),
        # Parameter declaration header with a simple type.
        ("(@Id int)select * from dbo.users", "select * from dbo.users"),
        # Parameter declaration header with multiple parameters.
        (
            "(@Id int,@Name nvarchar(50))select * from dbo.users",
            "select * from dbo.users",
        ),
        # Regression case from MSSQL query lineage: the parameter header
        # precedes an INSERT...SELECT statement and must be removed before
        # sqlglot parses the query.
        (
            "(@MinDate date,@Amount numeric(38,10))"
            "insert into dbo.target_table (col1, col2) "
            "select s.col1, s.col2 "
            "from dbo.source_table as s "
            "where s.amount > @Amount",
            "insert into dbo.target_table (col1, col2) "
            "select s.col1, s.col2 "
            "from dbo.source_table as s "
            "where s.amount > @Amount",
        ),
        # SQL without a parameter header must remain unchanged.
        ("SELECT * FROM dbo.users", "SELECT * FROM dbo.users"),
        # Parenthesized SQL is valid T-SQL and must not be mistaken for a
        # parameter declaration header.
        ("(SELECT 1) AS something", "(SELECT 1) AS something"),
    ],
)
def test_sanitize_tsql_param_header(sql: str, expected: str) -> None:
    """SQL Server parameter declaration headers must be stripped before parsing.

    SQL Server DMV and Query Store query text can include a leading parameter
    declaration header that is metadata rather than executable T-SQL. The
    header causes sqlglot to fail to parse the otherwise valid query.
    """
    assert _sanitize_tsql_param_header(sql) == expected


def test_tsql_digit_leading_temp_table_lineage() -> None:
    """A #<digit> temp-table target must not blow up parsing and lose the real source.

    Without the sanitizer, sqlglot raises 'Expected table name but got NUMBER' and the
    whole statement's lineage (including the real FROM source) is lost.
    """
    resolver = SchemaResolver(platform="mssql")
    result = sqlglot_lineage(
        "SELECT a, b INTO #63114Actual FROM mydb.dbo.real_src",
        schema_resolver=resolver,
        override_dialect="mssql",
    )
    assert result.debug_info.table_error is None, result.debug_info.table_error
    assert any("real_src" in t for t in result.in_tables), result.in_tables


@pytest.mark.parametrize(
    "sql, dialect",
    [
        # Semicolon with attached line comment → Block([Create, Semicolon])
        ("CREATE VIEW v AS SELECT 1 FROM t; -- trailing comment", "snowflake"),
        # Semicolon with attached block comment → Block([Create, Semicolon])
        ("CREATE VIEW v AS SELECT 1 FROM t; /* trailing */", "snowflake"),
        # T-SQL BEGIN/END wrapper → Block([Command, EndStatement])
        ("BEGIN SELECT 1; END;", "tsql"),
        # T-SQL BEGIN/END + trailing comment → Block([Command, EndStatement, Semicolon])
        ("BEGIN SELECT 1; END; -- done", "tsql"),
    ],
)
def test_parse_statement_filters_noop_block_nodes(sql: str, dialect: str) -> None:
    """Semicolon and EndStatement nodes in a Block must be filtered.

    A trailing semicolon with an attached comment (e.g. "; -- foo") causes
    sqlglot to produce Block([stmt, Semicolon]). T-SQL BEGIN/END produces
    Block([stmt, EndStatement]). Both are no-op delimiter nodes that must be
    discarded so parse_statement can unwrap to the single real statement.
    """
    result = parse_statement(sql, get_dialect(dialect))
    assert not isinstance(result, sqlglot.exp.Block)
    assert not isinstance(result, (sqlglot.exp.Semicolon, sqlglot.exp.EndStatement))


def test_parse_statement_sanitizes_tsql_param_header() -> None:
    """T-SQL parameter declaration headers must not prevent SQL parsing.

    SQL Server DMV and Query Store query text can contain a leading parameter
    declaration header. Without sanitization, sqlglot raises a ParseError
    before DataHub can extract query lineage from the statement.
    """
    sql = """(@MinDate date,@Amount numeric(38,10))
    insert into dbo.target_table (col1, col2)
    select s.col1, s.col2
    from dbo.source_table as s
    where s.amount > @Amount"""

    result = parse_statement(sql, get_dialect("tsql"))

    assert isinstance(result, sqlglot.exp.Insert)


def test_tsql_param_header_lineage() -> None:
    """A T-SQL parameter declaration header must not prevent lineage extraction.

    SQL Server DMV and Query Store query text can contain a leading parameter
    declaration header. Without sanitization, sqlglot raises a ParseError and
    the statement's lineage is lost, including the real source table.
    """
    resolver = SchemaResolver(platform="mssql")

    sql = """(@MinDate date,@Amount numeric(38,10))
    insert into dbo.target_table (col1, col2)
    select s.col1, s.col2
    from dbo.source_table as s
    where s.amount > @Amount"""

    result = sqlglot_lineage(
        sql,
        schema_resolver=resolver,
        override_dialect="mssql",
    )

    assert result.debug_info.table_error is None, result.debug_info.table_error
    assert any("source_table" in table for table in result.in_tables), result.in_tables
    assert any("target_table" in table for table in result.out_tables), (
        result.out_tables
    )


@pytest.mark.parametrize(
    "sql, dialect",
    [
        # Semicolon with attached comment → parse() returns [Select, Semicolon]
        ("SELECT * FROM t; -- generated by dbt", "snowflake"),
        # CTE + trailing comment → parse() returns [Select, Semicolon]
        ("WITH cte AS (SELECT 1) SELECT * FROM cte; /* end */", "snowflake"),
        # T-SQL BEGIN/END → parse() returns [Command, EndStatement]
        ("BEGIN SELECT 1; END;", "tsql"),
    ],
)
def test_parse_statements_and_pick_filters_noop_nodes(sql: str, dialect: str) -> None:
    """Semicolon and EndStatement must not leak into the picked statement.

    Without filtering, a trailing Semicolon from "SELECT 1; -- comment" would
    be silently picked as the "main query" via statements[-1].
    """
    result = parse_statements_and_pick(sql, dialect)
    assert not isinstance(result, (sqlglot.exp.Semicolon, sqlglot.exp.EndStatement))


def test_query_shape_keeps_syntax_and_numbers_names() -> None:
    assert (
        get_query_shape(
            "SELECT user_id, USER_ID FROM `my_dataset.events` "
            "WHERE email = 'jane.doe@example.com' AND kind = 'DELETE' AND sep = ',' AND (((",
            "bigquery",
        )
        == "SELECT <name1> , <name1> FROM <name2> "
        "WHERE <name3> = ? AND <name4> = ? AND <name5> = ? AND ( ( ("
    )


_VALUES = "select 'secret', 12345678, 1.5e10 from t -- secret\n/* secret */ where c = 'secret'"


@pytest.mark.parametrize(
    "platform, extra",
    [
        ("bigquery", " or c = r'secret' or c = b'secret' or c = \"secret\""),
        ("snowflake", " or c = $$secret$$"),
        ("postgres", " or c = E'secret' or c = $$secret$$"),
        ("redshift", ""),
        ("mysql", ' or c = "secret"'),
        ("mssql", " or c = N'secret'"),
        ("databricks", ' or c = "secret"'),
        ("trino", ""),
    ],
)
def test_query_shape_never_prints_values(platform: str, extra: str) -> None:
    shape = get_query_shape(_VALUES + extra, platform)

    assert shape is not None
    assert "secret" not in shape
    assert "1234" not in shape


def test_query_shape_is_capped() -> None:
    columns = ", ".join(f"c{i}" for i in range(200))

    shape = get_query_shape(f"select {columns} from t", "bigquery")

    assert shape is not None
    assert shape.endswith(" ...")
    assert len(shape) < 310


@pytest.mark.parametrize(
    "sql, platform",
    [("select 'unterminated", "bigquery"), ("select 1", "not_a_dialect")],
)
def test_query_shape_is_none_when_text_does_not_tokenize(
    sql: str, platform: str
) -> None:
    assert get_query_shape(sql, platform) is None
