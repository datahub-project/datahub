"""Each dialect's catalog surface, as its own connector declares it.

Declared per connector, not held centrally by the gate: Oracle and Teradata have no
`information_schema` at all, so a central default refuses every legitimate query
their `sql` command could take. The cases below are drawn from what our own ingestion
code reads -- DBC.TablesV, DBA_TABLES, sys.tables -- and from the query-text
surfaces sitting beside them in the same schemas.
"""

from typing import Any, Dict, Iterator, List, Tuple, Type

import pytest
import sqlglot

from datahub.ingestion.agent.filter_check import check_filters
from datahub.ingestion.agent.probe_methods import (
    _provider_class,
    config_class_for,
    run_probe_method,
)
from datahub.ingestion.agent.sql_gate import (
    INFORMATION_SCHEMA,
    SESSION_TEXT_RELATIONS,
    CatalogScope,
    SqlScopeError,
    check_query_scope,
)
from datahub.ingestion.source.source_registry import source_registry
from datahub.ingestion.source.sql import sqlalchemy_probe
from datahub.ingestion.source.sql.mysql import MySQLConfig
from datahub.ingestion.source.sql.sql_config import SQLCommonConfig
from datahub.ingestion.source.sql.sql_generic import SQLAlchemyGenericConfig
from datahub.ingestion.source.sql.sqlalchemy_probe import (
    SqlAlchemyMetadataProbe,
    sqlglot_dialect_for,
)

# (source_type, sqlglot platform, query, should the gate permit it)
PERMITTED: List[Tuple[str, str, str]] = [
    ("mssql", "mssql", "SELECT name FROM sys.tables"),
    ("mssql", "mssql", "SELECT name FROM sys.columns"),
    ("mssql", "mssql", "SELECT table_name FROM information_schema.tables"),
    ("teradata", "teradata", "SELECT TableName FROM DBC.TablesV"),
    ("teradata", "teradata", "SELECT ColumnName FROM DBC.ColumnsV"),
    ("oracle", "oracle", "SELECT table_name FROM all_tables"),
    ("oracle", "oracle", "SELECT column_name FROM dba_tab_columns"),
    ("clickhouse", "clickhouse", "SELECT name FROM system.tables"),
    ("clickhouse", "clickhouse", "SELECT table_name FROM information_schema.tables"),
    ("postgres", "postgres", "SELECT relname FROM pg_catalog.pg_class"),
    ("redshift", "redshift", "SELECT * FROM pg_catalog.svv_table_info"),
    ("mysql", "mysql", "SELECT table_name FROM information_schema.tables"),
    ("snowflake", "snowflake", "SELECT table_name FROM information_schema.tables"),
    ("snowflake", "snowflake", "SELECT * FROM snowflake.account_usage.tables"),
    # The tags on one object, read in real time: ACCOUNT_USAGE.TAG_REFERENCES lags
    # by up to two hours, which is too late to confirm a tag that was just applied.
    (
        "snowflake",
        "snowflake",
        "SELECT tag_name, tag_value FROM TABLE("
        "my_db.information_schema.tag_references('my_db.my_schema.events', 'table'))",
    ),
    (
        "snowflake",
        "snowflake",
        "SELECT tag_name, column_name FROM TABLE("
        "information_schema.tag_references_all_columns('my_db.my_schema.events', 'table'))",
    ),
    # One column's tags, and a mixed-case database, which can only be written
    # quoted: the quoted database is still in front of the system schema. Names
    # inside the string argument are quoted as Snowflake expects them there.
    (
        "snowflake",
        "snowflake",
        "SELECT tag_name, tag_value FROM TABLE(my_db.information_schema.tag_references("
        "'my_db.my_schema.events.col_a', 'column'))",
    ),
    (
        "snowflake",
        "snowflake",
        'SELECT tag_name, column_name FROM TABLE("My_Db".information_schema.'
        'tag_references_all_columns(\'"My_Db"."My_Schema"."Events"\', \'table\'))',
    ),
    # Joined beside a catalog relation, the function call parses inside a Lateral.
    (
        "snowflake",
        "snowflake",
        "SELECT t.table_name, r.tag_name FROM information_schema.tables AS t "
        "JOIN LATERAL TABLE(information_schema.tag_references("
        "'my_db.my_schema.events', 'table')) AS r",
    ),
    # Emptiness here is how an agent tells Standard edition from Enterprise:
    # the view is never populated on Standard, so lineage and usage come back
    # silently empty while every privilege is present. Verified against both
    # live fixtures -- 0 rows on standard, rows on enterprise -- and it is the
    # only account_usage view that differs between them.
    (
        "snowflake",
        "snowflake",
        "SELECT 1 FROM snowflake.account_usage.access_history LIMIT 1",
    ),
    (
        "snowflake",
        "snowflake",
        "SELECT * FROM snowflake.account_usage.object_dependencies",
    ),
    ("redshift", "redshift", "SELECT * FROM pg_catalog.svv_redshift_schemas"),
    ("redshift", "redshift", "SELECT * FROM pg_catalog.pg_class"),
    ("bigquery", "bigquery", "SELECT * FROM myds.INFORMATION_SCHEMA.TABLES"),
    ("bigquery", "bigquery", "SELECT * FROM myds.INFORMATION_SCHEMA.COLUMNS"),
    ("bigquery", "bigquery", "SELECT * FROM myds.INFORMATION_SCHEMA.TABLE_OPTIONS"),
    # Read by each source's own queries, and refused by the first cut of these
    # declarations. Naming too few relations fails as surely as naming too
    # many: the probe exists to show what the recipe will see.
    ("redshift", "redshift", "SELECT datname FROM pg_catalog.pg_database"),
    ("redshift", "redshift", "SELECT * FROM pg_catalog.svv_redshift_columns"),
    ("redshift", "redshift", "SELECT * FROM pg_catalog.svv_external_tables"),
    ("redshift", "redshift", "SELECT attname FROM pg_catalog.pg_attribute"),
    ("mssql", "mssql", "SELECT * FROM sys.sql_expression_dependencies"),
    ("mssql", "mssql", "SELECT * FROM sys.database_query_store_options"),
    # BigQuery is the one dialect whose parser leaves a dot inside an
    # identifier slot, so it is the only one whose slots get split. These must
    # keep working after that split was narrowed to it.
    ("bigquery", "bigquery", "SELECT * FROM myds.INFORMATION_SCHEMA.VIEWS"),
    # A CTE is still excused where an enclosing WITH declares it, including a
    # later CTE referring to an earlier sibling.
    (
        "postgres",
        "postgres",
        "WITH t AS (SELECT * FROM information_schema.tables) SELECT * FROM t",
    ),
    (
        "postgres",
        "postgres",
        "WITH a AS (SELECT * FROM information_schema.tables), "
        "b AS (SELECT * FROM a) SELECT * FROM b",
    ),
    # Postgres moved from a schema-level pg_catalog allow to named relations;
    # these are what its own query.py/source.py read.
    ("postgres", "postgres", "SELECT * FROM pg_catalog.pg_depend"),
    ("postgres", "postgres", "SELECT * FROM pg_catalog.pg_rewrite"),
    ("postgres", "postgres", "SELECT * FROM pg_catalog.pg_proc"),
    ("postgres", "postgres", "SELECT attname FROM pg_catalog.pg_attribute"),
    ("postgres", "postgres", "SELECT * FROM pg_catalog.pg_views"),
    # A RECURSIVE CTE legitimately references itself, so the sibling-order rule
    # must admit the CTE being defined when the WITH is recursive. Seeded from a
    # catalog relation rather than from a constant: the must-read-a-relation rule
    # counts physical relations only, so a purely arithmetic recursion reads
    # nothing and is refused -- which is the rule working, not a CTE problem.
    (
        "postgres",
        "postgres",
        "WITH RECURSIVE r AS ("
        "SELECT table_name, 1 AS n FROM information_schema.tables "
        "UNION ALL SELECT table_name, n+1 FROM r WHERE n<3) SELECT * FROM r",
    ),
]

# The text-bearing relation that sits in the same catalog as the ones above. Each of
# these is read by our own ingestion for usage or lineage, so none is hypothetical.
REFUSED_QUERY_TEXT: List[Tuple[str, str, str]] = [
    ("mssql", "mssql", "SELECT definition FROM sys.sql_modules"),
    ("mssql", "mssql", "SELECT plan FROM sys.dm_exec_cached_plans"),
    # Query Store's *configuration* is permitted above; its captured text is
    # not, and the two sit one name apart.
    ("mssql", "mssql", "SELECT query_sql_text FROM sys.query_store_query_text"),
    ("teradata", "teradata", "SELECT QueryText FROM DBC.QryLogV"),
    ("oracle", "oracle", "SELECT text FROM dba_source"),
    ("clickhouse", "clickhouse", "SELECT query FROM system.query_log"),
    ("postgres", "postgres", "SELECT query FROM pg_catalog.pg_stat_statements"),
    ("postgres", "postgres", "SELECT query FROM pg_catalog.pg_stat_activity"),
    # BigQuery extends INFORMATION_SCHEMA with JOBS, whose `query` column is the
    # SQL text of every job run in the project. A schema-level allow of
    # information_schema -- which is the framework default -- permits it, so this
    # is the case that forced BigQuery onto a named-relation allowlist.
    ("bigquery", "bigquery", "SELECT query FROM myds.INFORMATION_SCHEMA.JOBS"),
    (
        "bigquery",
        "bigquery",
        "SELECT query, user_email FROM myds.INFORMATION_SCHEMA.JOBS_BY_PROJECT",
    ),
    ("bigquery", "bigquery", "SELECT * FROM myds.INFORMATION_SCHEMA.JOBS_BY_USER"),
    ("snowflake", "snowflake", "SELECT query_text FROM account_usage.query_history"),
    (
        "snowflake",
        "snowflake",
        "SELECT query_text FROM snowflake.account_usage.query_history",
    ),
    # Identity, not schema shape -- matches the pg_user/svv_user_info
    # withholding on Postgres and Redshift. access_history is admitted beside
    # it and does carry USER_NAME; the line is an access record that names a
    # user versus a directory of them.
    ("snowflake", "snowflake", "SELECT name FROM snowflake.account_usage.users"),
    # Redshift keeps its executed SQL in pg_catalog alongside the svv_* metadata
    # views. The first version of this declaration allowed pg_catalog at schema
    # level *and* listed relations, believing the list was what kept these out --
    # but permits() short-circuits on the schema, so all three were readable.
    ("redshift", "redshift", "SELECT querytxt FROM pg_catalog.stl_query"),
    ("redshift", "redshift", "SELECT text FROM pg_catalog.stl_querytext"),
    ("redshift", "redshift", "SELECT text FROM pg_catalog.svl_statementtext"),
    # Postgres holds the text of prepared statements here. pg_stat_statements and
    # pg_stat_activity were excluded; this one was missed.
    (
        "postgres",
        "postgres",
        "SELECT statement FROM pg_catalog.pg_prepared_statements",
    ),
]

# A catalog-qualified relation must pin its catalog. Snowflake's ACCOUNT_USAGE is a
# schema inside the SNOWFLAKE database, but nothing stops a user creating their own
# database with a schema of the same name -- and a scope that only ever compares the
# last two path segments would read that user's tables as though they were the
# system view.
REFUSED_CATALOG_IMPERSONATION: List[Tuple[str, str, str]] = [
    ("snowflake", "snowflake", "SELECT * FROM attacker_db.account_usage.tables"),
    ("snowflake", "snowflake", "SELECT * FROM my_db.ACCOUNT_USAGE.COLUMNS"),
    # Two parts alone cannot be shown to be the system schema either: an
    # unqualified reference resolves against whatever database is current.
    ("snowflake", "snowflake", "SELECT * FROM account_usage.tables"),
    # The same mistake in the other direction, and the one suffix matching
    # introduced: Oracle lists its dictionary views bare, because they are
    # public synonyms read unqualified. Suffix-matching a bare entry licensed
    # the name under every schema, so a user table called all_tables read as
    # catalog metadata. Bare entries belong to permits_unqualified alone.
    ("oracle", "oracle", "SELECT * FROM hr.all_tables"),
    ("oracle", "oracle", "SELECT * FROM my_schema.dba_tables"),
    ("oracle", "oracle", "SELECT * FROM some_db.hr.all_tab_columns"),
    # A quoted identifier is ONE name, even when it contains dots. Splitting
    # every slot on "." -- an accommodation BigQuery needs, applied to every
    # dialect -- let a user table named after a catalog view read as that view,
    # on every dialect at once. The same substitution as the ACCOUNT_USAGE
    # cases above, one level lower down.
    ("postgres", "postgres", 'SELECT * FROM "information_schema.tables"'),
    ("mysql", "mysql", "SELECT * FROM `information_schema.tables`"),
    ("snowflake", "snowflake", 'SELECT * FROM "snowflake.account_usage.tables"'),
    ("mssql", "mssql", 'SELECT * FROM "sys.tables"'),
    # CTE names were collected for the whole statement, so a CTE in an inner,
    # non-enclosing scope licensed its name in an outer FROM -- where SQL
    # itself resolves the name to the real table. Postgres does not make an
    # inner WITH visible to an outer FROM.
    (
        "postgres",
        "postgres",
        "SELECT * FROM customer_pii WHERE 1 IN "
        "(WITH customer_pii AS (SELECT 1 AS a) SELECT a FROM customer_pii)",
    ),
    # A CTE body sees only siblings declared BEFORE it, so 'a' referencing
    # customer_pii resolves to the real table even though a LATER sibling
    # carries that name. Admitting every sibling excused the table read.
    (
        "postgres",
        "postgres",
        "WITH a AS (SELECT * FROM customer_pii), "
        "customer_pii AS (SELECT 1 AS x) SELECT * FROM a",
    ),
]

# Relations that are not query text and not schema shape either: sampled row
# values, raw object bytes, credentials, user identity. Each of these was
# permitted by a schema-level allow whose exclusion list was incomplete -- the
# hazard CatalogScope's own docstring argues against.
REFUSED_NOT_SCHEMA_SHAPE: List[Tuple[str, str, str]] = [
    # most_common_vals / histogram_bounds are literal sampled values out of
    # user columns -- the row values themselves, not values inside a query.
    ("postgres", "postgres", "SELECT most_common_vals FROM pg_catalog.pg_stats"),
    ("postgres", "postgres", "SELECT * FROM pg_catalog.pg_statistic"),
    # Raw bytes of user large objects.
    ("postgres", "postgres", "SELECT data FROM pg_catalog.pg_largeobject"),
    ("postgres", "postgres", "SELECT * FROM pg_catalog.pg_largeobject_metadata"),
    # Role password hashes.
    ("postgres", "postgres", "SELECT passwd FROM pg_catalog.pg_shadow"),
    ("postgres", "postgres", "SELECT rolpassword FROM pg_catalog.pg_authid"),
]

# User identity, withheld consistently across every dialect. Oracle's
# all_users was the one that had been permitted.
REFUSED_USER_IDENTITY: List[Tuple[str, str, str]] = [
    ("oracle", "oracle", "SELECT username FROM all_users"),
    ("postgres", "postgres", "SELECT usename FROM pg_catalog.pg_user"),
    ("postgres", "postgres", "SELECT rolname FROM pg_catalog.pg_roles"),
    ("clickhouse", "clickhouse", "SELECT name FROM system.users"),
    ("teradata", "teradata", "SELECT UserName FROM DBC.UsersV"),
    ("mssql", "mssql", "SELECT name FROM sys.sql_logins"),
]


@pytest.mark.parametrize("source_type,platform,query", REFUSED_NOT_SCHEMA_SHAPE)
def test_a_relation_that_is_not_schema_shape_is_refused(
    source_type: str, platform: str, query: str
) -> None:
    with pytest.raises(SqlScopeError):
        check_query_scope(query, platform=platform, scope=_scope(source_type))


@pytest.mark.parametrize("source_type,platform,query", REFUSED_USER_IDENTITY)
def test_user_identity_is_withheld_on_every_dialect(
    source_type: str, platform: str, query: str
) -> None:
    with pytest.raises(SqlScopeError):
        check_query_scope(query, platform=platform, scope=_scope(source_type))


@pytest.mark.parametrize("source_type,platform,query", REFUSED_CATALOG_IMPERSONATION)
def test_a_lookalike_schema_in_another_catalog_is_refused(
    source_type: str, platform: str, query: str
) -> None:
    with pytest.raises(SqlScopeError):
        check_query_scope(query, platform=platform, scope=_scope(source_type))


REFUSED_USER_DATA: List[Tuple[str, str, str]] = [
    ("mssql", "mssql", "SELECT * FROM dbo.orders"),
    ("postgres", "postgres", "SELECT * FROM public.customers"),
    ("oracle", "oracle", "SELECT * FROM hr.employees"),
    ("teradata", "teradata", "SELECT * FROM retail.orders"),
    ("clickhouse", "clickhouse", "SELECT * FROM analytics.events"),
]


def _sql_config_class(source_type: str) -> Type[SQLCommonConfig]:
    config_cls = config_class_for(source_type)
    assert config_cls is not None and issubclass(config_cls, SQLCommonConfig)
    return config_cls


def _scope(source_type: str) -> CatalogScope:
    """Resolve the scope the way _enforce_gates does, which is off the provider.

    Two homes, because there are two shapes. The SQLAlchemy family declares it on
    the config and for_config primes it onto the instance -- one provider class
    serves ~15 dialects, so the class cannot hold a per-dialect answer. A connector
    with its own provider class (Snowflake, BigQuery) declares it there instead.

    Read from the provider's own __dict__ rather than with getattr, so the base
    class's default does not shadow a config that declares one.
    """

    provider = _provider_class(source_type)
    declared = provider.__dict__.get("catalog_scope") if provider else None
    if isinstance(declared, CatalogScope):
        return declared
    return _sql_config_class(source_type).probe_catalog_scope()


@pytest.mark.parametrize("source_type,platform,query", PERMITTED)
def test_a_dialects_own_catalog_read_is_permitted(
    source_type: str, platform: str, query: str
) -> None:
    check_query_scope(query, platform=platform, scope=_scope(source_type))


@pytest.mark.parametrize("source_type,platform,query", REFUSED_QUERY_TEXT)
def test_query_text_inside_a_catalog_is_still_refused(
    source_type: str, platform: str, query: str
) -> None:
    # The reason relations are named rather than whole schemas: each of these lives
    # in a schema whose other relations are metadata, and carries WHERE-clause
    # literals from user queries.
    with pytest.raises(SqlScopeError):
        check_query_scope(query, platform=platform, scope=_scope(source_type))


@pytest.mark.parametrize("source_type,platform,query", REFUSED_USER_DATA)
def test_user_data_is_refused_whatever_the_dialect(
    source_type: str, platform: str, query: str
) -> None:
    with pytest.raises(SqlScopeError, match="outside the catalog metadata"):
        check_query_scope(query, platform=platform, scope=_scope(source_type))


@pytest.mark.parametrize("platform", ["db2", "vertica"])
def test_dialects_the_gate_cannot_resolve(platform: str) -> None:
    """sqlglot has no dialect for these, so `sql` fails closed on every query.

    Correct -- parsing against a near-enough grammar could clear a reference it had
    misread -- but it means the connector's `sql` command cannot work at all, whatever
    catalog it declares. That is why db2.py deliberately declares no scope. If sqlglot
    gains either dialect, this test fails and the declaration becomes worth adding.
    """
    with pytest.raises(SqlScopeError, match="cannot resolve a SQL dialect"):
        check_query_scope("SELECT tabname FROM syscat.tables", platform=platform)


@pytest.mark.parametrize("platform", ["hana", "informix", "salesforce"])
def test_a_platform_parsed_with_another_engines_grammar_is_refused(
    platform: str,
) -> None:
    # sqlglot has no grammar for these, so DataHub parses them as a near-enough
    # engine for lineage (HANA as Postgres). The gate would then fold names the
    # way that engine does, not the way the platform does, and would trust an
    # information_schema the platform may not reserve.
    with pytest.raises(SqlScopeError, match="cannot resolve a SQL dialect"):
        check_query_scope("SELECT * FROM information_schema.tables", platform=platform)


@pytest.mark.parametrize(
    "platform", ["timescaledb", "mariadb", "tidb", "oceanbase", "mssql"]
)
def test_a_platform_that_speaks_its_parse_dialect_still_resolves(
    platform: str,
) -> None:
    # These map to another sqlglot name because they speak that language, not
    # because sqlglot lacks one: TimescaleDB is Postgres, MariaDB, TiDB and
    # OceanBase are MySQL, and "mssql" is sqlglot's "tsql".
    check_query_scope("SELECT * FROM information_schema.tables", platform=platform)


def test_a_dialect_registered_outside_sqlglot_is_not_trusted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Db2Source registers its own dialect under "db2" in sqlglot's process-wide
    # registry when it is constructed. That must not make the gate start
    # parsing DB2 queries against a scope written for another catalog.
    from datahub.ingestion.source.sql.db2 import CustomDb2SqlGlotDialect

    monkeypatch.setitem(sqlglot.Dialect.classes, "db2", CustomDb2SqlGlotDialect)

    with pytest.raises(SqlScopeError, match="cannot resolve a SQL dialect"):
        check_query_scope("SELECT * FROM information_schema.tables", platform="db2")


def test_cockroachdb_is_parsed_as_postgres_because_that_is_what_it_speaks():
    # Not a near-enough guess: CockroachDB implements the Postgres wire protocol and
    # dialect. Before the mapping its sql command failed closed on every query.

    assert sqlglot_dialect_for("cockroachdb") == "postgres"
    check_query_scope(
        "SELECT relname FROM pg_catalog.pg_class",
        platform=sqlglot_dialect_for("cockroachdb"),
        scope=_scope("cockroachdb"),
    )


# Sources reviewed as safe on a default scope -- a schema-level allow of
# information_schema: the framework's bare CatalogScope(), or the SQL family's
# (SQLCommonConfig.probe_catalog_scope); both withhold the MySQL protocol's
# processlist and innodb_trx. Safe here means: this dialect's
# information_schema holds schema shape only, with no view carrying the text of
# user queries.
#
# The list exists because that judgement cannot be made generically. A sweep
# matching relation names against a global list of text-bearing views was tried
# first and cried wolf: it flagged information_schema.jobs on Athena, where no
# such view exists. Whether a relation is text-bearing is irreducibly per-dialect,
# so the decision is recorded per source instead.
#
# BigQuery is the reason. It sat on this default for the whole of the branch, and
# BigQuery extends INFORMATION_SCHEMA with JOBS -- the SQL text of every job in the
# project. It now declares a named-relation allowlist and is absent from here.
_DEFAULT_SCOPE_REVIEWED = frozenset(
    {
        "athena",
        "db2",
        "doris",
        "druid",
        # The gate refuses HANA's dialect (sqlglot has none; DataHub parses it
        # as Postgres), so this scope is never consulted. HANA's catalog is SYS,
        # and its INFORMATION_SCHEMA is not reserved.
        "hana",
        "hive",
        "hive-metastore",
        "mariadb",
        "mysql",
        # MySQL mode presents the MySQL 5.7 information_schema relation set
        # (checked against 4.3): shape only. Query text lives in
        # oceanbase.GV$OB_SQL_AUDIT, outside this scope.
        "oceanbase",
        "presto",
        "presto-on-hive",
        "sqlalchemy",
        "starburst-trino-usage",
        "starrocks",
        "tidb",
        "trino",
        # Databricks: information_schema is reserved per catalog (users cannot
        # create a lookalike), and holds object shape, tags and DDL only. Query
        # text lives in system.query.history and identity in system.access.*,
        # both outside this scope.
        "unity-catalog",
        "vertica",
    }
)


def _declared_scopes() -> Iterator[Tuple[str, CatalogScope]]:
    """Every source's declared scope, resolved the way _enforce_gates resolves it.

    Two homes, because there are two shapes: the SQLAlchemy family declares it on
    the config, a connector with its own provider class declares it there. Shared
    by the two registry-wide scans below so they cannot drift apart on which
    sources they cover. Sources whose optional deps are absent are skipped -- the
    dialects that matter here load on core deps alone, which the scans assert.
    """

    for source_type in sorted(source_registry.mapping):
        try:
            provider = _provider_class(source_type)
        except Exception:
            continue
        if provider is None:
            continue
        # Read from the provider's own __dict__ rather than with getattr, so the
        # base class's default does not shadow a config that declares one.
        scope = provider.__dict__.get("catalog_scope")
        if not isinstance(scope, CatalogScope):
            try:
                scope = _sql_config_class(source_type).probe_catalog_scope()
            except Exception:
                continue
        if isinstance(scope, CatalogScope):
            yield source_type, scope


def test_a_source_on_the_default_scope_has_been_reviewed_for_it():
    """Force a decision when a connector inherits a default scope.

    Follows the pattern this repo already uses for sensitive config properties:
    rather than guess, require the classification to be explicit, and fail with
    instructions when something new appears.

    A named-relation allowlist is safe by construction -- nothing arrives
    permitted. A schema-level allow is a denylist, so somebody has to have looked
    at that dialect's information_schema and confirmed it carries no query text.
    Both defaults are that denylist: a SQL config inherits the family's, and a
    provider of its own may declare the framework's bare one.
    """
    defaults = {CatalogScope(), SQLCommonConfig.probe_catalog_scope()}
    unreviewed: List[str] = []
    on_a_default: List[str] = []
    scanned = 0
    for source_type, scope in _declared_scopes():
        scanned += 1
        if scope in defaults:
            on_a_default.append(source_type)
            if source_type not in _DEFAULT_SCOPE_REVIEWED:
                unreviewed.append(source_type)

    assert scanned, "scanned no scopes at all, so this proved nothing"
    # mysql inherits the SQL family's default: were it not found on a default,
    # the comparison would match nothing and wave every source through.
    assert "mysql" in on_a_default, "compared against no source's real default"
    assert "mysql" in _DEFAULT_SCOPE_REVIEWED, "the sanity anchor went missing"
    assert not unreviewed, (
        "these sources inherit the bare information_schema default without having "
        "been reviewed for it. Check whether the dialect's information_schema "
        "carries user query text (BigQuery's JOBS does). If it does, declare a "
        "named-relation allowlist on the provider; if it does not, add the source "
        "to _DEFAULT_SCOPE_REVIEWED:\n  " + "\n  ".join(unreviewed)
    )


def test_every_declared_relation_does_work():
    """A scope must not list a relation that changes nothing.

    This is the shape of the original Redshift bug: pg_catalog was allowed at
    schema level *and* relations were listed, with a comment claiming the list
    was what kept the query-text views out. It was not -- the schema allow
    short-circuits first, so every entry in that list was dead code, and
    nothing said so.

    Two checks, and both can actually fire. An earlier version of this test also
    asked whether the matcher could reach each entry, which was tautological: a
    qualified entry always matches its own suffix, so that branch could never
    fail, and the typo detection it advertised was imaginary. Checking the
    entry's shape directly is what catches a malformed one.
    """
    problems: List[str] = []
    checked = 0
    for source_type, scope in _declared_scopes():
        if not scope.relations:
            continue
        allowed_schemas = {s.lower() for s in scope.schemas}
        for entry in sorted(scope.relations):
            checked += 1
            parts = entry.split(".")
            # An empty or padded segment names something no reference can be:
            # "pg_catalog..pg_class", "sys. tables". A non-dot separator
            # collapses the whole entry into one segment holding punctuation.
            if any(part.strip() != part or not part for part in parts):
                problems.append(
                    f"{source_type}: {entry!r} has an empty or padded segment, "
                    f"so no reference can match it"
                )
                continue
            if any(ch in entry for ch in "/\\ \t"):
                problems.append(f"{source_type}: {entry!r} is not dot-separated")
                continue
            # The dead-list check, judged against the scope's own schemas: an
            # entry whose schema is allowed wholesale restricts nothing while
            # reading as though it did.
            if len(parts) >= 2 and parts[-2].lower() in allowed_schemas:
                problems.append(
                    f"{source_type}: {entry} is shadowed by the '{parts[-2]}' "
                    f"schema-level allow, so it restricts nothing"
                )

    assert checked, "checked no relations at all, so this proved nothing"
    assert not problems, (
        "these relations are listed but do no work. Either the entry is "
        "malformed, or its schema is allowed wholesale and the entry only reads "
        "as though it narrowed something:\n  " + "\n  ".join(problems)
    )


def test_the_postgres_declaration_is_inherited_by_its_derivatives():
    # One declaration covers three connectors; CockroachDB and TimescaleDB extend
    # PostgresConfig rather than restating it. Asserted on the named relations
    # and on what they withhold, since pg_catalog is not allowed at schema
    # level -- the derivatives must inherit the narrowing, not just the allowing.
    for source_type in ("postgres", "cockroachdb", "timescaledb"):
        scope = _scope(source_type)
        assert "pg_catalog.pg_class" in scope.relations
        assert "pg_catalog" not in scope.schemas
        assert not scope.permits_path(["pg_catalog", "pg_shadow"])
        assert scope.permits_path(["pg_catalog", "pg_class"])


def test_the_default_is_information_schema_and_nothing_else():
    # What a connector that declares nothing gets: enough for a standard
    # dialect, minus the MySQL protocol's session-text views, so a provider
    # outside the SQL family on a MySQL-protocol server cannot read them.
    scope = CatalogScope()
    assert scope.schemas == frozenset({INFORMATION_SCHEMA})
    assert scope.relations == frozenset()
    assert scope.excluded_relations == SESSION_TEXT_RELATIONS
    assert not scope.permits_path([INFORMATION_SCHEMA, "processlist"])
    assert not scope.permits_path([INFORMATION_SCHEMA, "INNODB_TRX"])
    assert scope.permits_path([INFORMATION_SCHEMA, "tables"])
    assert not scope.split_dotted_identifiers


# Reviewed to split a dotted identifier slot into path parts: the dialect's
# parser leaves a path's dots inside one slot, and its identifiers cannot
# contain a dot. Anywhere else the split turns a quoted user table named
# "information_schema.tables" into a permitted path.
_SPLITS_DOTTED_IDENTIFIERS_REVIEWED = frozenset({"bigquery"})


def test_only_a_reviewed_source_splits_dotted_identifiers():
    splitting = {
        source_type
        for source_type, scope in _declared_scopes()
        if scope.split_dotted_identifiers
    }
    assert "bigquery" in splitting, "BigQuery's catalog queries would be refused"
    assert splitting <= _SPLITS_DOTTED_IDENTIFIERS_REVIEWED, (
        "these sources split dotted identifiers without review. Declare "
        "split_dotted_identifiers only where the dialect's identifiers cannot "
        "contain a dot, then add the source to "
        f"_SPLITS_DOTTED_IDENTIFIERS_REVIEWED: "
        f"{sorted(splitting - _SPLITS_DOTTED_IDENTIFIERS_REVIEWED)}"
    )


_SESSION_TEXT_QUERIES = [
    "SELECT info FROM information_schema.processlist",
    "SELECT trx_query FROM information_schema.INNODB_TRX",
]


def test_every_config_on_the_sql_familys_default_withholds_session_text():
    """The MySQL protocol keeps other sessions' SQL text in processlist and
    innodb_trx. The SQL family's default withholds them, so every config
    inheriting it does, whichever dialect its URL names. A provider declaring
    its own scope (Snowflake, BigQuery) is not on it, whatever its config
    inherits."""
    inheriting: List[str] = []
    for source_type, scope in _declared_scopes():
        if scope != SQLCommonConfig.probe_catalog_scope():
            continue
        inheriting.append(source_type)
        for query in _SESSION_TEXT_QUERIES:
            with pytest.raises(SqlScopeError, match="outside the catalog metadata"):
                check_query_scope(query, platform="mysql", scope=scope)
    assert {"mysql", "mariadb", "sqlalchemy"} <= set(inheriting)


@pytest.mark.parametrize(
    "source_type, config_cls, config",
    [
        (
            "mysql",
            MySQLConfig,
            {"host_port": "localhost:3306", "username": "u", "password": "p"},
        ),
        (
            "sqlalchemy",
            SQLAlchemyGenericConfig,
            {"platform": "mysql", "connect_uri": "mysql+pymysql://u:p@localhost/db"},
        ),
    ],
)
@pytest.mark.parametrize("query", _SESSION_TEXT_QUERIES)
def test_a_mysql_protocol_probe_refuses_session_text(
    monkeypatch: pytest.MonkeyPatch,
    source_type: str,
    config_cls: Type[SQLCommonConfig],
    config: Dict[str, Any],
    query: str,
) -> None:
    """Through the provider the probe builds (for_config), the generic
    source on a mysql:// URL included."""
    # The Inspector connects as it is built; the gate refuses before any query.
    monkeypatch.setattr(sqlalchemy_probe, "inspect", lambda target: object())
    probe = SqlAlchemyMetadataProbe.for_config(config_cls.model_validate(config))
    assert probe.sql_dialect == "mysql"
    with pytest.raises(SqlScopeError, match="outside the catalog metadata"):
        run_probe_method(source_type, config, "sql", {"query": query})


# Not redshift: its provider dials host_port through redshift_connector, as
# ingestion does, and never the sqlalchemy_uri.
@pytest.mark.parametrize("source_type", ["postgres", "mssql", "clickhouse"])
def test_a_config_declaring_its_own_scope_withholds_session_text_on_a_mysql_url(
    monkeypatch: pytest.MonkeyPatch, source_type: str
) -> None:
    """These configs declare their own scope, with information_schema whole,
    and their own dialects keep no session text there. But a config's URL can
    name a MySQL-protocol server whatever its type, so the SQL family withholds
    the session-text relations from every scope it builds the provider with."""
    monkeypatch.setattr(sqlalchemy_probe, "inspect", lambda target: object())
    config: Dict[str, object] = {
        "host_port": "probe-test.invalid:3306",
        "username": "u",
        "password": "p",
        "sqlalchemy_uri": "mysql+pymysql://u:p@probe-test.invalid/db",
    }
    for query in _SESSION_TEXT_QUERIES:
        with pytest.raises(SqlScopeError, match="outside the catalog metadata"):
            run_probe_method(source_type, config, "sql", {"query": query})


def test_a_relation_outside_a_permitted_schema_needs_naming_individually():
    scope = CatalogScope(relations=frozenset({"sys.tables"}))
    assert scope.permits("sys", "tables")
    assert not scope.permits("sys", "sql_modules")
    # And schema-level allow still covers everything inside it.
    assert scope.permits(INFORMATION_SCHEMA, "anything_at_all")


def test_matching_ignores_case_because_dialects_disagree_about_it():
    scope = CatalogScope(schemas=frozenset(), relations=frozenset({"DBC.TablesV"}))
    assert scope.permits("dbc", "tablesv")
    assert scope.permits("DBC", "TABLESV")


def test_only_a_listed_bare_name_may_go_unqualified():
    scope = CatalogScope(relations=frozenset({"all_tables", "sys.tables"}))
    assert scope.permits_unqualified("all_tables")
    # A schema-qualified entry does not license the bare relation name, or every
    # `FROM tables` would read as sys.tables.
    assert not scope.permits_unqualified("tables")


def test_the_refusal_says_what_this_source_does_permit():
    # A refusal is the caller's only signal for how to rewrite.
    scope = CatalogScope(relations=frozenset({"sys.tables", "sys.columns"}))
    with pytest.raises(SqlScopeError, match="information_schema.*2 individually"):
        check_query_scope("SELECT * FROM dbo.orders", platform="mssql", scope=scope)


def test_declared_scopes_carry_no_user_schema():
    """No declaration may open a schema where user tables live.

    The exposure this mechanism creates: pushing the catalog surface to connectors
    means a careless declaration can widen it. A schema like `public` or `dbo` holds
    user tables by convention, so naming one turns the gate into theatre.
    """
    forbidden = {"public", "dbo", "main", "default", "user", "sys", "system", "dbc"}
    offenders: Dict[str, Any] = {}
    for source_type in (
        "postgres",
        "redshift",
        "mssql",
        "oracle",
        "teradata",
        "clickhouse",
        "mysql",
        "snowflake",
        "bigquery",
    ):
        named = {s.lower() for s in _scope(source_type).schemas} & forbidden
        if named:
            offenders[source_type] = sorted(named)
    assert offenders == {}, (
        "these declarations allow a whole schema that holds user tables (or a vendor "
        f"catalog that holds query text); name relations instead: {offenders}"
    )


def test_a_redshift_schema_verdict_reports_the_string_that_decided_it():
    """`target` must be what the pattern was matched against, or it misleads.

    Redshift matches "database.schema" once match_fully_qualified_names is on.
    Reported as the bare name, target='analytics' excluded by '^analytics$'
    contradicts its own explanation, and a caller would "fix" the pattern in
    the wrong direction. `target` is the one field probe filter exists to get
    right.
    """

    base: Dict[str, Any] = {
        "host_port": "h:5439",
        "database": "dev",
        "username": "u",
        "password": "p",
        "match_fully_qualified_names": True,
    }

    matched = check_filters(
        source_type="redshift",
        config_dict={**base, "schema_pattern": {"allow": [r"^dev\.analytics$"]}},
        kind="Schema",
        parent_path=[],
        names=["analytics"],
    ).results[0]
    assert matched.target == "dev.analytics"
    assert matched.included

    # The bare name does not match, and the report says so against the same target.
    missed = check_filters(
        source_type="redshift",
        config_dict={**base, "schema_pattern": {"allow": ["^analytics$"]}},
        kind="Schema",
        parent_path=[],
        names=["analytics"],
    ).results[0]
    assert missed.target == "dev.analytics"
    assert not missed.included
    assert missed.excluded_by == "schema_pattern"


def test_without_the_flag_redshift_matches_the_bare_schema_name():

    result = check_filters(
        source_type="redshift",
        config_dict={
            "host_port": "h:5439",
            "database": "dev",
            "username": "u",
            "password": "p",
            "schema_pattern": {"allow": ["^analytics$"]},
        },
        kind="Schema",
        parent_path=[],
        names=["analytics"],
    ).results[0]
    assert result.target == "analytics"
    assert result.included


# Where a dialect folds unquoted identifiers to one case, a quoted identifier is
# case-sensitive: quoted in any other case it names a different object from the
# catalog one, which a user can create. Matching ignores case, so such a name has
# to be kept from matching a scope entry at all.
REFUSED_QUOTED_OTHER_CASE: List[Tuple[str, str, str]] = [
    ("snowflake", "snowflake", 'SELECT * FROM my_db."information_schema".t'),
    ("snowflake", "snowflake", 'SELECT * FROM "information_schema".t'),
    ("snowflake", "snowflake", 'SELECT * FROM snowflake."account_usage".tables'),
    ("snowflake", "snowflake", 'SELECT * FROM "snowflake".account_usage.tables'),
    ("postgres", "postgres", 'SELECT * FROM "INFORMATION_SCHEMA".t'),
    ("postgres", "postgres", 'SELECT relname FROM "PG_CATALOG".pg_class'),
    # The relation side too, under a schema admitted whole.
    ("postgres", "postgres", 'SELECT * FROM information_schema."TABLES"'),
    ("snowflake", "snowflake", 'SELECT * FROM information_schema."tables"'),
    ("redshift", "redshift", 'SELECT * FROM "INFORMATION_SCHEMA".tables'),
    # The generic source declares no folding, but the dialect it resolves to
    # still decides how a quoted name resolves.
    ("sqlalchemy", "postgres", 'SELECT * FROM "INFORMATION_SCHEMA".tables'),
    (
        "sqlalchemy",
        "postgres",
        'WITH "EVENTS" AS (SELECT * FROM information_schema.tables) '
        "SELECT * FROM events",
    ),
    ("sqlalchemy", "redshift", 'SELECT * FROM "INFORMATION_SCHEMA".tables'),
    (
        "sqlalchemy",
        "redshift",
        'WITH "EVENTS" AS (SELECT * FROM information_schema.tables) '
        "SELECT * FROM events",
    ),
    ("sqlalchemy", "snowflake", 'SELECT * FROM "information_schema".tables'),
    (
        "sqlalchemy",
        "snowflake",
        'WITH "events" AS (SELECT * FROM information_schema.tables) '
        "SELECT * FROM events",
    ),
    ("sqlalchemy", "oracle", 'SELECT * FROM "information_schema".tables'),
    (
        "sqlalchemy",
        "oracle",
        'WITH "events" AS (SELECT * FROM information_schema.tables) '
        "SELECT * FROM events",
    ),
    ("oracle", "oracle", 'SELECT * FROM "all_tables"'),
    # Python's case mapping is not ASCII-only: the Kelvin sign is its own upper
    # case, but lower-cases to an ASCII "k", so it must not pass as folded.
    ("snowflake", "snowflake", 'SELECT * FROM "SNOWFLA\u212aE".account_usage.tables'),
]

# The same names quoted in the folded case are the catalog's own, and a quoted
# user database in front of a catalog schema is still that database's catalog.
PERMITTED_QUOTED_FOLDED_CASE: List[Tuple[str, str, str]] = [
    ("snowflake", "snowflake", 'SELECT * FROM my_db."INFORMATION_SCHEMA"."TABLES"'),
    ("snowflake", "snowflake", 'SELECT * FROM "SNOWFLAKE"."ACCOUNT_USAGE"."TABLES"'),
    ("snowflake", "snowflake", 'SELECT * FROM "my_db".information_schema.tables'),
    ("postgres", "postgres", 'SELECT relname FROM "pg_catalog"."pg_class"'),
    ("redshift", "redshift", 'SELECT * FROM "information_schema"."tables"'),
    ("oracle", "oracle", 'SELECT * FROM "ALL_TABLES"'),
]


@pytest.mark.parametrize("source_type,platform,query", REFUSED_QUOTED_OTHER_CASE)
def test_a_quoted_name_in_another_case_is_not_the_catalog(
    source_type: str, platform: str, query: str
) -> None:
    with pytest.raises(SqlScopeError):
        check_query_scope(query, platform=platform, scope=_scope(source_type))


@pytest.mark.parametrize("source_type,platform,query", PERMITTED_QUOTED_FOLDED_CASE)
def test_a_quoted_name_in_the_folded_case_is_the_catalog(
    source_type: str, platform: str, query: str
) -> None:
    check_query_scope(query, platform=platform, scope=_scope(source_type))


@pytest.mark.parametrize(
    "source_type,platform,query",
    [
        # A lookalike of an excluded relation: Python lower-cases the dotted
        # capital I to "i" plus a combining dot, so the exclusion list misses it.
        ("mysql", "mysql", "SELECT * FROM information_schema.`PROCESSL\u0130ST`"),
        ("mssql", "mssql", "SELECT name FROM sys.[\u212aEY_CONSTRAINTS]"),
    ],
)
def test_a_non_ascii_name_never_matches_the_catalog(
    source_type: str, platform: str, query: str
) -> None:
    # Every catalog name these dialects expose is ASCII; Python's case mapping
    # is wider than SQL's, so a non-ASCII name is kept from matching at all.
    with pytest.raises(SqlScopeError):
        check_query_scope(query, platform=platform, scope=_scope(source_type))


# A CTE name resolves like any identifier: where quoting makes `"T"` and `"t"`
# different objects, a reference in the other case is the physical table, and
# the catalog read inside the CTE must not vouch for it.
_CATALOG_CTE_BODY = "SELECT table_name FROM information_schema.tables"


@pytest.mark.parametrize(
    "source_type,cte,reference",
    [
        ("snowflake", '"T"', '"t"'),
        ("snowflake", '"t"', '"T"'),
        ("snowflake", '"t"', "t"),
        ("postgres", '"t"', '"T"'),
        ("postgres", '"T"', '"t"'),
        ("postgres", '"T"', "t"),
        # Postgres folds only ASCII letters in an unquoted name, so a non-ASCII
        # name in another case is a different object, and is compared as written.
        ("postgres", "\u00c4", "\u00e4"),
    ],
)
def test_a_cte_name_in_another_quoted_case_is_a_physical_table(
    source_type: str, cte: str, reference: str
) -> None:
    with pytest.raises(SqlScopeError):
        check_query_scope(
            f"WITH {cte} AS ({_CATALOG_CTE_BODY}) SELECT * FROM {reference}",
            platform=source_type,
            scope=_scope(source_type),
        )


@pytest.mark.parametrize(
    "source_type,cte,reference",
    [
        ("snowflake", '"t"', '"t"'),
        ("snowflake", '"T"', "t"),
        ("snowflake", "t", '"T"'),
        ("snowflake", "t", "T"),
        ("postgres", '"T"', '"T"'),
        ("postgres", '"t"', "T"),
        ("postgres", "T", '"t"'),
        ("postgres", "t", "T"),
        ("postgres", "\u00e4", "\u00e4"),
        ("mysql", "\u00c4", "\u00c4"),
    ],
)
def test_a_cte_name_resolving_to_the_cte_is_the_cte(
    source_type: str, cte: str, reference: str
) -> None:
    check_query_scope(
        f"WITH {cte} AS ({_CATALOG_CTE_BODY}) SELECT * FROM {reference}",
        platform=source_type,
        scope=_scope(source_type),
    )


def test_a_dialect_that_does_not_fold_matches_quoted_names_as_before() -> None:
    # MySQL and MSSQL resolve these names case-insensitively, quoted or not.
    check_query_scope(
        "SELECT table_name FROM `INFORMATION_SCHEMA`.`TABLES`",
        platform="mysql",
        scope=_scope("mysql"),
    )


# A listed table function is admitted in one shape only. Each case below is a way
# the same name could run something other than Snowflake's own catalog function,
# or read something other than the object it was given.
REFUSED_TABLE_FUNCTION_SHAPE: List[Tuple[str, str]] = [
    # Unqualified, the name resolves through the session's search path, where a
    # user function of the same name in the current schema comes first.
    ("unqualified", "SELECT * FROM TABLE(tag_references('t', 'table'))"),
    # Qualified with a user schema: a user function, whatever its name.
    (
        "user schema",
        "SELECT * FROM TABLE(my_db.my_schema.tag_references('t', 'table'))",
    ),
    # A quoted qualifier keeps its case on Snowflake, so "information_schema"
    # names a schema other than the system one.
    (
        "quoted qualifier",
        "SELECT * FROM TABLE(my_db.\"information_schema\".tag_references('t', 'table'))",
    ),
    # A quoted function name is case-sensitive too.
    (
        "quoted function name",
        "SELECT * FROM TABLE(my_db.information_schema.\"tag_references\"('t', 'table'))",
    ),
    # Arguments must be literals: a column or a subquery feeds it what another
    # relation holds.
    (
        "column argument",
        "SELECT r.tag_name FROM information_schema.tables AS t, "
        "TABLE(information_schema.tag_references(t.table_name, 'table')) AS r",
    ),
    (
        "lateral column argument",
        "SELECT r.tag_name FROM information_schema.tables AS t JOIN LATERAL "
        "TABLE(information_schema.tag_references(t.table_name, 'table')) AS r",
    ),
    (
        "subquery argument",
        "SELECT * FROM TABLE(information_schema.tag_references("
        "(SELECT MAX(table_name) FROM information_schema.tables), 'table'))",
    ),
    # String literals only: a number is not an object name or domain.
    (
        "number argument",
        "SELECT * FROM TABLE(information_schema.tag_references(1, 'table'))",
    ),
    (
        "named arguments",
        "SELECT * FROM TABLE(information_schema.tag_references("
        "object_name => 't', object_domain => 'table'))",
    ),
    # Outside TABLE(...) in FROM it is not a table-function read.
    (
        "select list",
        "SELECT information_schema.tag_references('t', 'table') "
        "FROM information_schema.tables",
    ),
    (
        "without TABLE()",
        "SELECT * FROM information_schema.tag_references('t', 'table')",
    ),
    (
        "TABLE() in the select list",
        "SELECT TABLE(information_schema.tag_references('t', 'table')) "
        "FROM information_schema.tables",
    ),
    # A database given by a session variable can name any database's schema.
    (
        "variable database",
        "SELECT * FROM TABLE($db.information_schema.tag_references('t', 'table'))",
    ),
    # Listed by name: the schema's other table functions stay refused.
    ("unlisted function", "SELECT * FROM TABLE(information_schema.query_history())"),
    (
        "unlisted function in a lateral join",
        "SELECT * FROM information_schema.tables AS t "
        "JOIN LATERAL TABLE(information_schema.query_history()) AS r",
    ),
    (
        "unlisted function with arguments",
        "SELECT * FROM TABLE(my_db.information_schema.query_history_by_user('u'))",
    ),
    (
        "unlisted function joined to a listed one",
        "SELECT * FROM TABLE(my_db.information_schema.tag_references('t', 'table')) "
        "AS a JOIN TABLE(my_db.information_schema.query_history()) AS b ON TRUE",
    ),
]


@pytest.mark.parametrize(
    "query",
    [query for _, query in REFUSED_TABLE_FUNCTION_SHAPE],
    ids=[case for case, _ in REFUSED_TABLE_FUNCTION_SHAPE],
)
def test_a_table_function_is_admitted_in_one_shape_only(query: str) -> None:
    with pytest.raises(SqlScopeError):
        check_query_scope(query, platform="snowflake", scope=_scope("snowflake"))


@pytest.mark.parametrize(
    "query",
    [
        "SELECT * FROM TABLE(tag_references('t', 'table'))",
        "SELECT * FROM TABLE('my_db.my_schema.events') "
        "JOIN information_schema.tables ON true",
    ],
    ids=["listed function", "table literal"],
)
def test_a_refusal_suggests_a_database_qualified_call(query: str) -> None:
    # A probe session may have no current database, where Snowflake rejects
    # information_schema.<function> unqualified, so the suggested shape names one.
    with pytest.raises(
        SqlScopeError, match=r"(?i)TABLE\(<database>\.information_schema\."
    ):
        check_query_scope(query, platform="snowflake", scope=_scope("snowflake"))


def test_no_dialect_admits_a_table_function_it_does_not_list() -> None:
    scope = CatalogScope()
    assert not scope.permits_table_function([INFORMATION_SCHEMA, "tag_references"])
    listed = CatalogScope(
        table_functions=frozenset({"information_schema.tag_references"})
    )
    assert listed.permits_table_function(
        ["my_db", "INFORMATION_SCHEMA", "TAG_REFERENCES"]
    )
    # A bare entry could never be shown to be the system function.
    assert not CatalogScope(
        table_functions=frozenset({"tag_references"})
    ).permits_table_function(["my_schema", "tag_references"])


def test_a_non_ascii_name_never_matches_a_listed_function() -> None:
    # Python's case mapping is wider than SQL's: the Kelvin sign lower-cases to
    # an ASCII "k", so it would match an entry spelled with one.
    scope = CatalogScope(table_functions=frozenset({"information_schema.key_fn"}))
    assert scope.permits_table_function([INFORMATION_SCHEMA, "key_fn"])
    assert not scope.permits_table_function([INFORMATION_SCHEMA, "\u212aey_fn"])
    # A non-ASCII database in front of the listed suffix is not matched itself.
    assert scope.permits_table_function(["caf\u00e9", INFORMATION_SCHEMA, "key_fn"])
