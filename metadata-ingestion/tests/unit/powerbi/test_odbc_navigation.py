"""ODBC hierarchical navigation: per-platform upstream URN shapes, built end to end
through the M-Query parser. Pure parsing, so these run as unit tests."""

from typing import Dict, List, Optional, Tuple

import pytest

import datahub.ingestion.source.powerbi.rest_api_wrapper.data_classes as powerbi_data_classes
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.source.powerbi.config import (
    PowerBiDashboardSourceConfig,
    PowerBiDashboardSourceReport,
)
from datahub.ingestion.source.powerbi.dataplatform_instance_resolver import (
    AbstractDataPlatformInstanceResolver,
    create_dataplatform_instance_resolver,
)
from datahub.ingestion.source.powerbi.m_query import parser
from datahub.ingestion.source.powerbi.m_query.data_classes import (
    DataPlatformTable,
    Lineage,
)


def get_default_instances(
    override_config: Optional[dict] = None,
) -> Tuple[
    PipelineContext, PowerBiDashboardSourceConfig, AbstractDataPlatformInstanceResolver
]:
    config = PowerBiDashboardSourceConfig.model_validate(
        {
            "tenant_id": "fake",
            "client_id": "foo",
            "client_secret": "bar",
            "enable_advance_lineage_sql_construct": False,
            "extract_column_level_lineage": False,
            **(override_config or {}),
        }
    )
    return (
        PipelineContext(run_id="fake"),
        config,
        create_dataplatform_instance_resolver(config),
    )


def combine_upstreams_from_lineage(lineage: List[Lineage]) -> List[DataPlatformTable]:
    return [upstream for item in lineage for upstream in item.upstreams]


# MySQL ODBC navigation exposing Database + Table.
_ODBC_MYSQL_NAV_DATABASE_TABLE = (
    'let\n    Source = Odbc.DataSource("driver={MySQL ODBC 9.2 Unicode Driver};'
    'server=10.1.10.1;database=employees;dsn=testdb01", [HierarchicalNavigation=true]),\n'
    '    employees_Database = Source{[Name="employees",Kind="Database"]}[Data],\n'
    '    employees_Table = employees_Database{[Name="employees",Kind="Table"]}[Data]\n'
    "in\n    employees_Table"
)


# BigQuery ODBC hierarchical navigation that surfaces only dataset.table. The
# Simba driver maps projects to catalogs, so its navigation normally starts at
# Kind="Database"; this covers a driver that reports no catalog. A 3-tier
# project.dataset.table URN cannot be built from navigation alone.
_ODBC_BIGQUERY_NAV_MISSING_PROJECT = (
    'let\n    Source = Odbc.DataSource("driver={Simba ODBC Driver};dsn=bq_analytics", '
    "[HierarchicalNavigation=true]),\n"
    '    analytics_ds_Schema = Source{[Name="analytics_ds",Kind="Schema"]}[Data],\n'
    '    events_Table = analytics_ds_Schema{[Name="events",Kind="Table"]}[Data]\n'
    "in\n    events_Table"
)

# BigQuery ODBC navigation that surfaces only the leaf table (no dataset, no
# project). Both higher levels must come from dsn_to_database_schema.
_ODBC_BIGQUERY_NAV_TABLE_ONLY = (
    'let\n    Source = Odbc.DataSource("driver={Simba ODBC Driver};dsn=bq_events", '
    "[HierarchicalNavigation=true]),\n"
    '    events_Table = Source{[Name="events",Kind="Table"]}[Data]\n'
    "in\n    events_Table"
)

# MySQL (database.table fallback) ODBC navigation that surfaces only the leaf
# table. A two-segment dsn_to_database_schema value must not splice a spurious
# schema tier: only the database level is backfilled, keeping the URN two-part.
_ODBC_MYSQL_NAV_TABLE_ONLY = (
    'let\n    Source = Odbc.DataSource("driver={MySQL ODBC 9.2 Unicode Driver};'
    'server=10.1.10.1;dsn=testdb01", [HierarchicalNavigation=true]),\n'
    '    employees_Table = Source{[Name="employees",Kind="Table"]}[Data]\n'
    "in\n    employees_Table"
)

# BigQuery (three-tier) ODBC navigation that surfaces the Kind=Database node
# (project) and the leaf table but omits the Schema (dataset) level. The dataset
# must be backfilled from dsn_to_database_schema even though the database tier is
# already populated, otherwise no project.dataset.table URN can be built.
_ODBC_BIGQUERY_NAV_DATABASE_NO_SCHEMA = (
    'let\n    Source = Odbc.DataSource("driver={Simba ODBC Driver};dsn=bq_analytics", '
    "[HierarchicalNavigation=true]),\n"
    '    my_project_Database = Source{[Name="my_project",Kind="Database"]}[Data],\n'
    '    events_Table = my_project_Database{[Name="events",Kind="Table"]}[Data]\n'
    "in\n    events_Table"
)

# Hive (two-tier) ODBC navigation that surfaces only the leaf table; the schema
# level must be backfilled from dsn_to_database_schema.
_ODBC_HIVE_NAV_MISSING_SCHEMA = (
    'let\n    Source = Odbc.DataSource("driver={Cloudera ODBC Driver for Apache Hive};'
    'server=hive.example.com;dsn=hive_prod", [HierarchicalNavigation=true]),\n'
    '    user_profile_Table = Source{[Name="user_profile",Kind="Table"]}[Data]\n'
    "in\n    user_profile_Table"
)

# Real-world Hive (two-tier) ODBC navigation: it surfaces the Kind=Database
# pseudo-catalog ("HIVE") but no Schema level. The schema must still be backfilled
# from dsn_to_database_schema even though the database tier is already populated.
_ODBC_HIVE_NAV_DATABASE_NO_SCHEMA = (
    'let\n    Source = Odbc.DataSource("driver={Cloudera ODBC Driver for Apache Hive};'
    'server=hive.example.com;dsn=hive_prod", [HierarchicalNavigation=true]),\n'
    '    HIVE_Database = Source{[Name="HIVE",Kind="Database"]}[Data],\n'
    '    user_profile_Table = HIVE_Database{[Name="user_profile",Kind="Table"]}[Data]\n'
    "in\n    user_profile_Table"
)

# Oracle (two-tier) ODBC navigation that surfaces Schema + Table. Oracle URNs are
# schema.table (OracleSource defaults add_database_name_to_urn=False), so no
# database tier is prepended.
_ODBC_ORACLE_NAV_SCHEMA_TABLE = (
    'let\n    Source = Odbc.DataSource("driver={Oracle in OraClient19Home1};'
    'dsn=oracle_prod", [HierarchicalNavigation=true]),\n'
    '    SALES_Schema = Source{[Name="SALES",Kind="Schema"]}[Data],\n'
    '    ORDERS_Table = SALES_Schema{[Name="ORDERS",Kind="Table"]}[Data]\n'
    "in\n    ORDERS_Table"
)

# The same Oracle table reached through Odbc.Query. Its URN must follow the same
# default_database rule as navigation, so both paths emit one URN per table.
_ODBC_ORACLE_QUERY_SCHEMA_TABLE = (
    'let\n    Source = Odbc.Query("driver={Oracle in OraClient19Home1};'
    'dsn=oracle_prod", "select * from SALES.ORDERS")\n'
    "in\n    Source"
)

# Oracle Odbc.Query with an unqualified table: the schema must come from config
# (dsn_to_database_schema or default_schema), as for native Oracle SQL.
_ODBC_ORACLE_QUERY_UNQUALIFIED_TABLE = (
    'let\n    Source = Odbc.Query("driver={Oracle in OraClient19Home1};'
    'dsn=oracle_prod", "select * from ORDERS")\n'
    "in\n    Source"
)

# Oracle (two-tier) ODBC navigation that surfaces a Kind=Database pseudo-catalog
# and the leaf table but omits Schema. With no dsn_to_database_schema mapping the
# schema cannot be resolved, so lineage must warn and skip rather than emit a
# truncated database.table URN.
_ODBC_ORACLE_NAV_DATABASE_NO_SCHEMA = (
    'let\n    Source = Odbc.DataSource("driver={Oracle in OraClient19Home1};'
    'dsn=oracle_prod", [HierarchicalNavigation=true]),\n'
    '    ORCLPDB_Database = Source{[Name="ORCLPDB",Kind="Database"]}[Data],\n'
    '    ORDERS_Table = ORCLPDB_Database{[Name="ORDERS",Kind="Table"]}[Data]\n'
    "in\n    ORDERS_Table"
)

# Oracle ODBC navigation that surfaces Database + Schema + Table. When the user
# opts into 3-part URNs via server_to_platform_instance default_database, the
# navigation-supplied database (ORCLPDB) must win over the configured
# default_database (MYDB) — matching OracleLineage's effective_db precedence and
# the "navigation always wins" contract.
_ODBC_ORACLE_NAV_DATABASE_SCHEMA_TABLE = (
    'let\n    Source = Odbc.DataSource("driver={Oracle in OraClient19Home1};'
    'dsn=oracle_prod", [HierarchicalNavigation=true]),\n'
    '    ORCLPDB_Database = Source{[Name="ORCLPDB",Kind="Database"]}[Data],\n'
    '    SALES_Schema = ORCLPDB_Database{[Name="SALES",Kind="Schema"]}[Data],\n'
    '    ORDERS_Table = SALES_Schema{[Name="ORDERS",Kind="Table"]}[Data]\n'
    "in\n    ORDERS_Table"
)

# Athena ODBC navigation that surfaces only the leaf table; the database
# (which occupies Athena's schema slot) is backfilled from a one-part
# dsn_to_database_schema value. extract_server resolves the DSN as the server
# name, so a server_to_platform_instance mapping keyed on the DSN applies — the
# resulting two-part database.table URN must keep its platform_instance prefix
# (the pre-fix bug stripped the instance because make_urn embeds it as the
# leading name segment).
_ODBC_ATHENA_NAV_TABLE_ONLY = (
    'let\n    Source = Odbc.DataSource("driver={Simba Amazon Athena ODBC Driver};'
    'dsn=athena_prod", [HierarchicalNavigation=true]),\n'
    '    accounts_Table = Source{[Name="accounts",Kind="Table"]}[Data]\n'
    "in\n    accounts_Table"
)

# Athena ODBC navigation that surfaces the Kind=Database catalog, the Schema
# (Athena's real database) and the leaf table. The catalog is left out to match
# the standalone Athena connector; with a server_to_platform_instance mapping the
# platform_instance prefix must be kept.
_ODBC_ATHENA_NAV_CATALOG_SCHEMA_TABLE = (
    'let\n    Source = Odbc.DataSource("driver={Simba Amazon Athena ODBC Driver};'
    'dsn=athena_prod", [HierarchicalNavigation=true]),\n'
    '    awsdatacatalog_Database = Source{[Name="awsdatacatalog",Kind="Database"]}[Data],\n'
    '    mydb_Schema = awsdatacatalog_Database{[Name="mydb",Kind="Schema"]}[Data],\n'
    '    accounts_Table = mydb_Schema{[Name="accounts",Kind="Table"]}[Data]\n'
    "in\n    accounts_Table"
)

# Athena federated catalogs (e.g. DynamoDB) allow dots in table names. Navigation
# already builds database.table without the catalog, so the dotted table must
# not be mistaken for a catalog.database.table name.
_ODBC_ATHENA_NAV_DOTTED_TABLE = (
    'let\n    Source = Odbc.DataSource("driver={Simba Amazon Athena ODBC Driver};'
    'dsn=athena_prod", [HierarchicalNavigation=true]),\n'
    '    dynamo_Database = Source{[Name="dynamo_catalog",Kind="Database"]}[Data],\n'
    '    default_Schema = dynamo_Database{[Name="default",Kind="Schema"]}[Data],\n'
    '    orders_Table = default_Schema{[Name="orders.v2",Kind="Table"]}[Data]\n'
    "in\n    orders_Table"
)

# Athena reached through Odbc.Query rather than navigation. sqlglot lowercases the
# whole URN, platform_instance included, so the configured instance casing must be
# restored to match navigation and the standalone Athena source.
_ODBC_ATHENA_QUERY_CATALOG_TABLE = (
    'let\n    Source = Odbc.Query("driver={Simba Amazon Athena ODBC Driver};'
    'dsn=athena_prod", "SELECT * FROM awsdatacatalog.mydb.orders")\n'
    "in\n    Source"
)

# Federated (e.g. DynamoDB) table names may contain dots; with a catalog in the
# SQL, only the catalog is stripped and the dotted table name is kept.
_ODBC_ATHENA_QUERY_DOTTED_TABLE_WITH_CATALOG = (
    'let\n    Source = Odbc.Query("driver={Simba Amazon Athena ODBC Driver};'
    'dsn=athena_prod", "SELECT * FROM ""dyn"".""default"".""orders.v2""")\n'
    "in\n    Source"
)

# The same dotted table without a catalog in the SQL (only valid when the
# connection's default catalog is the federated one).
_ODBC_ATHENA_QUERY_DOTTED_TABLE_NO_CATALOG = (
    'let\n    Source = Odbc.Query("driver={Simba Amazon Athena ODBC Driver};'
    'dsn=athena_prod", "SELECT * FROM ""default"".""orders.v2""")\n'
    "in\n    Source"
)

# The same query without the catalog: nothing to strip, but the instance casing
# must still be restored.
_ODBC_ATHENA_QUERY_DATABASE_TABLE = (
    'let\n    Source = Odbc.Query("driver={Simba Amazon Athena ODBC Driver};'
    'dsn=athena_prod", "SELECT * FROM mydb.orders")\n'
    "in\n    Source"
)


# Db2 (three-tier: the standalone Db2Source emits database.schema.object) ODBC
# navigation that surfaces a Database node and the leaf table but omits Schema.
# Before Db2 was classified three-tier this emitted a truncated
# database.table URN; it must now backfill the schema from dsn_to_database_schema,
# or warn and skip when no mapping supplies it.
_ODBC_DB2_NAV_DATABASE_NO_SCHEMA = (
    'let\n    Source = Odbc.DataSource("driver={IBM DB2 ODBC DRIVER};'
    'dsn=db2_prod", [HierarchicalNavigation=true]),\n'
    '    SAMPLE_Database = Source{[Name="SAMPLE",Kind="Database"]}[Data],\n'
    '    ORDERS_Table = SAMPLE_Database{[Name="ORDERS",Kind="Table"]}[Data]\n'
    "in\n    ORDERS_Table"
)


# Each case exercises a distinct ODBC navigation / dsn_to_database_schema backfill
# branch: (expression, table name, full_name, override_config, expected_urn).
_ODBC_NAV_SUCCESS_CASES = [
    pytest.param(
        _ODBC_BIGQUERY_NAV_MISSING_PROJECT,
        "events",
        "analytics.events",
        {
            "dsn_to_platform_name": {"bq_analytics": "bigquery"},
            "dsn_to_database_schema": {"bq_analytics": "my_project"},
        },
        "urn:li:dataset:(urn:li:dataPlatform:bigquery,my_project.analytics_ds.events,PROD)",
        id="bigquery-project-from-dsn-mapping",
    ),
    pytest.param(
        _ODBC_BIGQUERY_NAV_MISSING_PROJECT,
        "events",
        "analytics.events",
        {
            # Windows ODBC DSNs are case-insensitive: a key that differs from the
            # connection string's dsn=bq_analytics only in case still applies.
            "dsn_to_platform_name": {"BQ_Analytics": "bigquery"},
            "dsn_to_database_schema": {"bq_analytics": "my_project"},
        },
        "urn:li:dataset:(urn:li:dataPlatform:bigquery,my_project.analytics_ds.events,PROD)",
        id="bigquery-dsn-to-platform-name-matches-case-insensitively",
    ),
    pytest.param(
        _ODBC_BIGQUERY_NAV_TABLE_ONLY,
        "events",
        "analytics.events",
        {
            "dsn_to_platform_name": {"bq_events": "bigquery"},
            "dsn_to_database_schema": {"bq_events": "my_project.analytics_ds"},
        },
        "urn:li:dataset:(urn:li:dataPlatform:bigquery,my_project.analytics_ds.events,PROD)",
        id="bigquery-project-and-dataset-from-dsn-mapping",
    ),
    pytest.param(
        _ODBC_BIGQUERY_NAV_MISSING_PROJECT,
        "events",
        "analytics.events",
        {
            "dsn_to_platform_name": {"bq_analytics": "bigquery"},
            "dsn_to_database_schema": {"bq_analytics": "my_project.wrong_dataset"},
        },
        "urn:li:dataset:(urn:li:dataPlatform:bigquery,my_project.analytics_ds.events,PROD)",
        id="bigquery-navigation-wins-over-dsn-mapping",
    ),
    pytest.param(
        _ODBC_BIGQUERY_NAV_DATABASE_NO_SCHEMA,
        "events",
        "analytics.events",
        {
            "dsn_to_platform_name": {"bq_analytics": "bigquery"},
            "dsn_to_database_schema": {"bq_analytics": "wrong_project.analytics_ds"},
        },
        "urn:li:dataset:(urn:li:dataPlatform:bigquery,my_project.analytics_ds.events,PROD)",
        id="bigquery-database-node-backfills-schema",
    ),
    pytest.param(
        _ODBC_HIVE_NAV_MISSING_SCHEMA,
        "user_profile",
        "product_analytics.user_profile",
        {"dsn_to_database_schema": {"hive_prod": "product_analytics"}},
        "urn:li:dataset:(urn:li:dataPlatform:hive,product_analytics.user_profile,PROD)",
        id="hive-single-segment-dsn-backfills-schema",
    ),
    pytest.param(
        _ODBC_HIVE_NAV_MISSING_SCHEMA,
        "user_profile",
        "product_analytics.user_profile",
        {"dsn_to_database_schema": {"hive_prod": "hive_catalog.product_analytics"}},
        "urn:li:dataset:(urn:li:dataPlatform:hive,product_analytics.user_profile,PROD)",
        id="hive-two-part-dsn-backfills-schema",
    ),
    pytest.param(
        _ODBC_HIVE_NAV_DATABASE_NO_SCHEMA,
        "user_profile",
        "product_analytics.user_profile",
        {"dsn_to_database_schema": {"hive_prod": "hive_catalog.product_analytics"}},
        "urn:li:dataset:(urn:li:dataPlatform:hive,product_analytics.user_profile,PROD)",
        id="hive-database-node-still-backfills-schema",
    ),
    pytest.param(
        _ODBC_ORACLE_NAV_SCHEMA_TABLE,
        "ORDERS",
        "SALES.ORDERS",
        {},
        "urn:li:dataset:(urn:li:dataPlatform:oracle,sales.orders,PROD)",
        id="oracle-schema-table-two-tier",
    ),
    # End-to-end opt-in: driven from a real server_to_platform_instance entry (not
    # an injected resolver), keyed on the server that extract_server derives from
    # the ODBC connect string — the DSN "oracle_prod" for this DSN-only string, not
    # a TNS alias. Pins that the key resolves on this path so default_database
    # actually prepends the database tier (a wrong key would silently stay 2-part).
    pytest.param(
        _ODBC_ORACLE_NAV_SCHEMA_TABLE,
        "ORDERS",
        "SALES.ORDERS",
        {"server_to_platform_instance": {"oracle_prod": {"default_database": "MYDB"}}},
        "urn:li:dataset:(urn:li:dataPlatform:oracle,mydb.sales.orders,PROD)",
        id="oracle-default-database-opt-in-resolves-from-config",
    ),
    # End-to-end precedence: with a nav Database node present, the opt-in
    # default_database is only a fallback — navigation (ORCLPDB) wins over the
    # configured MYDB, mirroring OracleLineage's effective_db. Pins that the
    # documented "navigation always wins" contract holds on the real-config path,
    # not just the injected-resolver unit test.
    pytest.param(
        _ODBC_ORACLE_NAV_DATABASE_SCHEMA_TABLE,
        "ORDERS",
        "SALES.ORDERS",
        {"server_to_platform_instance": {"oracle_prod": {"default_database": "MYDB"}}},
        "urn:li:dataset:(urn:li:dataPlatform:oracle,orclpdb.sales.orders,PROD)",
        id="oracle-nav-database-wins-over-default-database",
    ),
    pytest.param(
        _ODBC_ORACLE_QUERY_SCHEMA_TABLE,
        "ORDERS",
        "SALES.ORDERS",
        {"dsn_to_database_schema": {"oracle_prod": "ORCLPDB.SALES"}},
        "urn:li:dataset:(urn:li:dataPlatform:oracle,sales.orders,PROD)",
        id="oracle-query-mapped-database-needs-default-database",
    ),
    pytest.param(
        _ODBC_ORACLE_QUERY_SCHEMA_TABLE,
        "ORDERS",
        "SALES.ORDERS",
        {"server_to_platform_instance": {"oracle_prod": {"default_database": "MYDB"}}},
        "urn:li:dataset:(urn:li:dataPlatform:oracle,mydb.sales.orders,PROD)",
        id="oracle-query-default-database-opt-in",
    ),
    pytest.param(
        _ODBC_ORACLE_QUERY_SCHEMA_TABLE,
        "ORDERS",
        "SALES.ORDERS",
        {
            "dsn_to_database_schema": {"oracle_prod": "ORCLPDB.SALES"},
            "server_to_platform_instance": {
                "oracle_prod": {"default_database": "MYDB"}
            },
        },
        "urn:li:dataset:(urn:li:dataPlatform:oracle,orclpdb.sales.orders,PROD)",
        id="oracle-query-mapped-database-wins-over-default-database",
    ),
    pytest.param(
        _ODBC_ORACLE_QUERY_UNQUALIFIED_TABLE,
        "ORDERS",
        "SALES.ORDERS",
        {
            "server_to_platform_instance": {
                "oracle_prod": {"default_database": "MYDB", "default_schema": "SALES"}
            }
        },
        "urn:li:dataset:(urn:li:dataPlatform:oracle,mydb.sales.orders,PROD)",
        id="oracle-query-unqualified-falls-back-to-default-schema",
    ),
    # A braced DSN must key server_to_platform_instance and dsn_to_database_schema
    # with the same unbraced spelling.
    pytest.param(
        'let\n    Source = Odbc.DataSource("driver={Oracle in OraClient19Home1};'
        'dsn={Oracle Prod}", [HierarchicalNavigation=true]),\n'
        '    EMPLOYEES_Table = Source{[Name="EMPLOYEES",Kind="Table"]}[Data]\n'
        "in\n    EMPLOYEES_Table",
        "EMPLOYEES",
        "HR.EMPLOYEES",
        {
            "server_to_platform_instance": {
                "Oracle Prod": {"platform_instance": "ora", "default_database": "ORCL"}
            },
            "dsn_to_database_schema": {"Oracle Prod": "ORCL.HR"},
        },
        "urn:li:dataset:(urn:li:dataPlatform:oracle,ora.orcl.hr.employees,PROD)",
        id="oracle-braced-dsn-one-key-for-both-mappings",
    ),
    pytest.param(
        _ODBC_MYSQL_NAV_DATABASE_TABLE,
        "employees",
        "employees.employees",
        {"dsn_to_database_schema": {"testdb01": "warehouse.sales"}},
        "urn:li:dataset:(urn:li:dataPlatform:mysql,employees.employees,PROD)",
        id="mysql-database-table-two-part-dsn-no-schema-tier",
    ),
    pytest.param(
        _ODBC_MYSQL_NAV_TABLE_ONLY,
        "employees",
        "employees.employees",
        {"dsn_to_database_schema": {"testdb01": "warehouse.sales"}},
        "urn:li:dataset:(urn:li:dataPlatform:mysql,warehouse.employees,PROD)",
        id="mysql-table-only-two-part-stays-two-part",
    ),
    pytest.param(
        _ODBC_ATHENA_NAV_TABLE_ONLY,
        "accounts",
        "mydb.accounts",
        {
            "dsn_to_database_schema": {"athena_prod": "mydb"},
            "server_to_platform_instance": {
                "athena_prod": {
                    "platform_instance": "my_instance",
                    "env": "PROD",
                }
            },
        },
        "urn:li:dataset:(urn:li:dataPlatform:athena,my_instance.mydb.accounts,PROD)",
        id="athena-table-only-preserves-platform-instance",
    ),
    pytest.param(
        _ODBC_ATHENA_NAV_CATALOG_SCHEMA_TABLE,
        "accounts",
        "mydb.accounts",
        {
            "server_to_platform_instance": {
                "athena_prod": {
                    "platform_instance": "my_instance",
                    "env": "PROD",
                }
            },
        },
        "urn:li:dataset:(urn:li:dataPlatform:athena,my_instance.mydb.accounts,PROD)",
        id="athena-catalog-level-preserves-platform-instance",
    ),
    # dataset_type_mapping resolves on the PowerBI platform name, so the instance
    # only applies if ODBC resolves with the runtime pair (Athena), not ODBC's own.
    pytest.param(
        _ODBC_ATHENA_NAV_CATALOG_SCHEMA_TABLE,
        "accounts",
        "mydb.accounts",
        {
            "dataset_type_mapping": {
                "Amazon Athena": {"platform_instance": "my_instance"}
            }
        },
        "urn:li:dataset:(urn:li:dataPlatform:athena,my_instance.mydb.accounts,PROD)",
        id="athena-platform-instance-from-dataset-type-mapping",
    ),
    pytest.param(
        _ODBC_ATHENA_NAV_DOTTED_TABLE,
        "orders.v2",
        "default.orders.v2",
        {},
        "urn:li:dataset:(urn:li:dataPlatform:athena,default.orders.v2,PROD)",
        id="athena-dotted-table-keeps-database",
    ),
    pytest.param(
        _ODBC_ATHENA_NAV_DOTTED_TABLE,
        "orders.v2",
        "default.orders.v2",
        {
            "athena_table_platform_override": [
                {"database": "default", "table": "orders.v2", "platform": "mysql"}
            ]
        },
        "urn:li:dataset:(urn:li:dataPlatform:mysql,default.orders.v2,PROD)",
        id="athena-dotted-table-override-applies",
    ),
    # The URN percent-encodes "(" and ")"; the override names the raw table.
    pytest.param(
        _ODBC_ATHENA_NAV_DOTTED_TABLE.replace("orders.v2", "orders(v2)"),
        "orders(v2)",
        "default.orders(v2)",
        {
            "athena_table_platform_override": [
                {"database": "default", "table": "orders(v2)", "platform": "mysql"}
            ]
        },
        "urn:li:dataset:(urn:li:dataPlatform:mysql,default.orders%28v2%29,PROD)",
        id="athena-override-matches-url-encoded-table",
    ),
    pytest.param(
        _ODBC_ATHENA_QUERY_CATALOG_TABLE,
        "orders",
        "mydb.orders",
        {
            "server_to_platform_instance": {
                "athena_prod": {"platform_instance": "My_Inst", "env": "PROD"}
            }
        },
        "urn:li:dataset:(urn:li:dataPlatform:athena,My_Inst.mydb.orders,PROD)",
        id="athena-odbc-query-mixed-case-instance-strips-catalog",
    ),
    pytest.param(
        _ODBC_ATHENA_QUERY_DATABASE_TABLE,
        "orders",
        "mydb.orders",
        {
            "server_to_platform_instance": {
                "athena_prod": {"platform_instance": "My_Inst", "env": "PROD"}
            }
        },
        "urn:li:dataset:(urn:li:dataPlatform:athena,My_Inst.mydb.orders,PROD)",
        id="athena-odbc-query-mixed-case-instance-without-catalog",
    ),
    pytest.param(
        _ODBC_ATHENA_QUERY_DOTTED_TABLE_WITH_CATALOG,
        "orders.v2",
        "default.orders.v2",
        {},
        "urn:li:dataset:(urn:li:dataPlatform:athena,default.orders.v2,PROD)",
        id="athena-odbc-query-dotted-table-with-catalog",
    ),
    pytest.param(
        _ODBC_ATHENA_QUERY_DOTTED_TABLE_NO_CATALOG,
        "orders.v2",
        "default.orders.v2",
        {},
        "urn:li:dataset:(urn:li:dataPlatform:athena,default.orders.v2,PROD)",
        id="athena-odbc-query-dotted-table-without-catalog",
        marks=pytest.mark.xfail(
            strict=True,
            reason=(
                "Known limitation, unchanged from master: the catalog strip sees "
                "only the parsed URN name, so default.orders.v2 (no catalog) looks "
                "like catalog.database.table and loses its database (orders.v2)."
            ),
        ),
    ),
    pytest.param(
        _ODBC_DB2_NAV_DATABASE_NO_SCHEMA,
        "ORDERS",
        "SAMPLE.ORDERS",
        {"dsn_to_database_schema": {"db2_prod": "ignored_db.myschema"}},
        "urn:li:dataset:(urn:li:dataPlatform:db2,sample.myschema.orders,PROD)",
        id="db2-database-node-backfills-schema",
    ),
]

# (expression, table name, full_name, override_config, expected_warning_title) for
# navigation that cannot build a fully-qualified name and must warn and skip.
_ODBC_NAV_WARN_CASES = [
    pytest.param(
        _ODBC_BIGQUERY_NAV_MISSING_PROJECT,
        "events",
        "analytics.events",
        {"dsn_to_platform_name": {"bq_analytics": "bigquery"}},
        "Can not determine qualified table name",
        id="bigquery-missing-project",
    ),
    pytest.param(
        _ODBC_BIGQUERY_NAV_TABLE_ONLY,
        "events",
        "analytics.events",
        {
            "dsn_to_platform_name": {"bq_events": "bigquery"},
            "dsn_to_database_schema": {"bq_events": "my_project"},
        },
        "Can not determine qualified table name",
        id="bigquery-table-only-single-segment-mapping",
    ),
    pytest.param(
        _ODBC_ORACLE_NAV_DATABASE_NO_SCHEMA,
        "ORDERS",
        "SALES.ORDERS",
        {},
        "Cannot build two-tier ODBC table name",
        id="oracle-missing-schema",
    ),
    pytest.param(
        _ODBC_DB2_NAV_DATABASE_NO_SCHEMA,
        "ORDERS",
        "SAMPLE.ORDERS",
        {},
        "Can not determine qualified table name",
        id="db2-missing-schema-warns-instead-of-truncated-urn",
    ),
    pytest.param(
        _ODBC_MYSQL_NAV_TABLE_ONLY,
        "employees",
        "employees.employees",
        {},
        "Can not determine qualified table name",
        id="mysql-table-only-without-mapping-warns-instead-of-none-database",
    ),
]


@pytest.mark.parametrize(
    "expression, name, full_name, override_config, expected_urn",
    _ODBC_NAV_SUCCESS_CASES,
)
def test_odbc_navigation_builds_expected_urn(
    expression, name, full_name, override_config, expected_urn
):
    """ODBC hierarchical navigation (plus optional dsn_to_database_schema backfill)
    builds the expected upstream URN. Each param id names the platform-shape /
    backfill branch being exercised."""
    table: powerbi_data_classes.Table = powerbi_data_classes.Table(
        columns=[],
        measures=[],
        expression=expression,
        name=name,
        full_name=full_name,
    )

    reporter = PowerBiDashboardSourceReport()
    ctx, config, platform_instance_resolver = get_default_instances(override_config)

    data_platform_tables: List[DataPlatformTable] = parser.get_upstream_tables(
        table,
        reporter,
        ctx=ctx,
        config=config,
        platform_instance_resolver=platform_instance_resolver,
    )[0].upstreams

    assert len(data_platform_tables) == 1
    assert data_platform_tables[0].urn == expected_urn


@pytest.mark.parametrize(
    "expression, name, full_name, override_config, expected_warning_title",
    _ODBC_NAV_WARN_CASES,
)
def test_odbc_navigation_warns_and_skips(
    expression, name, full_name, override_config, expected_warning_title
):
    """ODBC hierarchical navigation that cannot build a fully-qualified name for a
    platform whose standalone connector requires it must warn and skip rather than
    emit a truncated URN. Each param id names the scenario."""
    table: powerbi_data_classes.Table = powerbi_data_classes.Table(
        columns=[],
        measures=[],
        expression=expression,
        name=name,
        full_name=full_name,
    )

    reporter = PowerBiDashboardSourceReport()
    ctx, config, platform_instance_resolver = get_default_instances(override_config)

    lineages: List[Lineage] = parser.get_upstream_tables(
        table,
        reporter,
        ctx=ctx,
        config=config,
        platform_instance_resolver=platform_instance_resolver,
    )

    assert combine_upstreams_from_lineage(lineages) == []
    warning_titles = [entry.title for entry in reporter.warnings]
    assert expected_warning_title in warning_titles, (
        f"Expected warning '{expected_warning_title}'; got: {warning_titles}"
    )


@pytest.mark.parametrize(
    "step, dsn_mapping",
    [
        pytest.param('[Name="sales"]', {"d1": "other_db"}, id="no-kind-with-mapping"),
        pytest.param('[Name="sales"]', {}, id="no-kind-without-mapping"),
        pytest.param('[Name="sales",Kind="Folder"]', {}, id="unknown-kind"),
    ],
)
def test_odbc_navigation_step_without_known_kind_warns_and_skips(
    step: str, dsn_mapping: Dict[str, str]
) -> None:
    """A step without a recognised Kind names a level we cannot place, so the
    table is skipped rather than backfilling that level from the DSN mapping,
    which could point at another database on the same DSN."""
    table = powerbi_data_classes.Table(
        columns=[],
        measures=[],
        expression=(
            'let\n    Source = Odbc.DataSource("driver={SnowflakeDSIIDriver};'
            'dsn=d1", [HierarchicalNavigation=true]),\n'
            f"    db = Source{{{step}}}[Data],\n"
            '    s = db{[Name="dbo",Kind="Schema"]}[Data],\n'
            '    t = s{[Name="orders",Kind="Table"]}[Data]\nin\n    t'
        ),
        name="orders",
        full_name="sales.dbo.orders",
    )
    reporter = PowerBiDashboardSourceReport()
    ctx, config, platform_instance_resolver = get_default_instances(
        {"dsn_to_database_schema": dsn_mapping}
    )

    lineages = parser.get_upstream_tables(
        table,
        reporter,
        ctx=ctx,
        config=config,
        platform_instance_resolver=platform_instance_resolver,
    )

    assert combine_upstreams_from_lineage(lineages) == []
    assert [w.title for w in reporter.warnings] == [
        "ODBC navigation level not recognised"
    ]


@pytest.mark.parametrize(
    "sql_argument",
    [
        pytest.param("SqlParam", id="parameter"),
        pytest.param('"SELECT * FROM " & TableName', id="expression"),
    ],
)
def test_odbc_query_unresolved_sql_warns_and_skips(sql_argument: str) -> None:
    table = powerbi_data_classes.Table(
        columns=[],
        measures=[],
        expression=(
            'let\n    Source = Odbc.Query("driver={MySQL ODBC 9.2 Unicode Driver};'
            f'dsn=testdb01", {sql_argument})\nin\n    Source'
        ),
        name="transactions",
        full_name="bank.transactions",
    )
    reporter = PowerBiDashboardSourceReport()
    ctx, config, platform_instance_resolver = get_default_instances({})

    lineages = parser.get_upstream_tables(
        table,
        reporter,
        ctx=ctx,
        config=config,
        platform_instance_resolver=platform_instance_resolver,
    )

    assert combine_upstreams_from_lineage(lineages) == []
    assert [w.title for w in reporter.warnings] == ["ODBC Query SQL not resolved"]
    assert "dsn=testdb01" in str(reporter.warnings[0].context)


def test_odbc_braced_dsn_keys_still_match():
    """Recipes keyed "{My DSN}" for dsn={My DSN} matched before extract_dsn
    stripped the braces, and must keep getting their platform and levels."""
    table = powerbi_data_classes.Table(
        columns=[],
        measures=[],
        expression=(
            'let\n    Source = Odbc.DataSource("dsn={My DSN}", '
            "[HierarchicalNavigation=true]),\n"
            '    T = Source{[Name="orders",Kind="Table"]}[Data]\nin\n    T'
        ),
        name="orders",
        full_name="sales.dbo.orders",
    )
    reporter = PowerBiDashboardSourceReport()
    ctx, config, platform_instance_resolver = get_default_instances(
        {
            "dsn_to_platform_name": {"{My DSN}": "snowflake"},
            "dsn_to_database_schema": {"{My DSN}": "sales.dbo"},
        }
    )

    lineages = parser.get_upstream_tables(
        table,
        reporter,
        ctx=ctx,
        config=config,
        platform_instance_resolver=platform_instance_resolver,
    )

    assert [t.urn for t in combine_upstreams_from_lineage(lineages)] == [
        "urn:li:dataset:(urn:li:dataPlatform:snowflake,sales.dbo.orders,PROD)"
    ]


def test_odbc_oracle_query_unqualified_without_schema_warns():
    """A DSN mapped to a database only gives Oracle no schema, so an unqualified
    Odbc.Query keeps its table-only URN and warns so the user can map the DSN."""
    table = powerbi_data_classes.Table(
        columns=[],
        measures=[],
        expression=_ODBC_ORACLE_QUERY_UNQUALIFIED_TABLE,
        name="ORDERS",
        full_name="SALES.ORDERS",
    )
    reporter = PowerBiDashboardSourceReport()
    ctx, config, platform_instance_resolver = get_default_instances(
        {"dsn_to_database_schema": {"oracle_prod": "SALES"}}
    )

    lineages = parser.get_upstream_tables(
        table,
        reporter,
        ctx=ctx,
        config=config,
        platform_instance_resolver=platform_instance_resolver,
    )

    assert [t.urn for t in combine_upstreams_from_lineage(lineages)] == [
        "urn:li:dataset:(urn:li:dataPlatform:oracle,orders,PROD)"
    ]
    assert "Oracle ODBC query lineage missing schema" in [
        entry.title for entry in reporter.warnings
    ]


@pytest.mark.parametrize(
    "driver, dsn, sql, expected_urn",
    [
        pytest.param(
            "MySQL ODBC 9.2 Unicode Driver",
            "testdb01",
            "SELECT * FROM bank.transactions",
            "urn:li:dataset:(urn:li:dataPlatform:mysql,bank.transactions,PROD)",
            id="mysql-qualified-sql-keeps-its-database",
        ),
        pytest.param(
            "MySQL ODBC 9.2 Unicode Driver",
            "testdb01",
            "SELECT * FROM transactions",
            "urn:li:dataset:(urn:li:dataPlatform:mysql,employees.transactions,PROD)",
            id="mysql-unqualified-sql-takes-mapped-database",
        ),
        pytest.param(
            "Teradata Database ODBC Driver 17.20",
            "testdb01",
            "SELECT * FROM bank.transactions",
            "urn:li:dataset:(urn:li:dataPlatform:teradata,bank.transactions,PROD)",
            id="teradata-qualified-sql-keeps-its-database",
        ),
        pytest.param(
            "Cloudera ODBC Driver for Apache Hive",
            "testdb01",
            "SELECT * FROM bank.transactions",
            "urn:li:dataset:(urn:li:dataPlatform:hive,bank.transactions,PROD)",
            id="hive-qualified-sql-keeps-its-database",
        ),
        pytest.param(
            "Cloudera ODBC Driver for Apache Hive",
            "testdb01",
            "SELECT * FROM transactions",
            "urn:li:dataset:(urn:li:dataPlatform:hive,employees.transactions,PROD)",
            id="hive-unqualified-sql-takes-mapped-database",
        ),
    ],
)
def test_odbc_query_database_table_platform_maps_one_part_value_to_database(
    driver: str, dsn: str, sql: str, expected_urn: str
) -> None:
    """For database.table platforms a one-part dsn_to_database_schema value only
    fills unqualified SQL; it must not prefix SQL that already names a database.
    The upper-case key also pins the case-insensitive DSN lookup."""
    table = powerbi_data_classes.Table(
        columns=[],
        measures=[],
        expression=(
            f'let\n    Source = Odbc.Query("driver={{{driver}}};dsn={dsn}", '
            f'"{sql}")\nin\n    Source'
        ),
        name="transactions",
        full_name="bank.transactions",
    )
    reporter = PowerBiDashboardSourceReport()
    ctx, config, platform_instance_resolver = get_default_instances(
        {"dsn_to_database_schema": {dsn.upper(): "employees"}}
    )

    lineages = parser.get_upstream_tables(
        table,
        reporter,
        ctx=ctx,
        config=config,
        platform_instance_resolver=platform_instance_resolver,
    )

    assert [t.urn for t in combine_upstreams_from_lineage(lineages)] == [expected_urn]


@pytest.mark.parametrize(
    "driver, expected_urn",
    [
        pytest.param(
            "MySQL ODBC 9.2 Unicode Driver",
            "urn:li:dataset:(urn:li:dataPlatform:mysql,employees.transactions,PROD)",
            id="mysql-uses-database-part",
        ),
        pytest.param(
            "Teradata Database ODBC Driver 17.20",
            "urn:li:dataset:(urn:li:dataPlatform:teradata,employees.transactions,PROD)",
            id="teradata-uses-database-part",
        ),
        pytest.param(
            "Cloudera ODBC Driver for Apache Hive",
            "urn:li:dataset:(urn:li:dataPlatform:hive,hr.transactions,PROD)",
            id="hive-uses-schema-part",
        ),
    ],
)
def test_odbc_query_database_table_platform_two_part_value_matches_navigation(
    driver: str, expected_urn: str
) -> None:
    """A two-part dsn_to_database_schema value gives unqualified Odbc.Query SQL the
    same part navigation uses, not a three-part name these platforms never emit."""
    table = powerbi_data_classes.Table(
        columns=[],
        measures=[],
        expression=(
            f'let\n    Source = Odbc.Query("driver={{{driver}}};dsn=testdb01", '
            f'"SELECT * FROM transactions")\nin\n    Source'
        ),
        name="transactions",
        full_name="employees.transactions",
    )
    reporter = PowerBiDashboardSourceReport()
    ctx, config, platform_instance_resolver = get_default_instances(
        {"dsn_to_database_schema": {"testdb01": "employees.hr"}}
    )

    lineages = parser.get_upstream_tables(
        table,
        reporter,
        ctx=ctx,
        config=config,
        platform_instance_resolver=platform_instance_resolver,
    )

    assert [t.urn for t in combine_upstreams_from_lineage(lineages)] == [expected_urn]


@pytest.mark.parametrize(
    "sql, metastore, expected_name",
    [
        pytest.param(
            "SELECT * FROM main.sales.orders",
            "my_ms",
            "dbx.my_ms.main.sales.orders",
            id="catalog-schema-table",
        ),
        # Lowercased like the rest of the name, as make_urn does for navigation.
        pytest.param(
            "SELECT * FROM main.sales.orders",
            "My_MS",
            "dbx.my_ms.main.sales.orders",
            id="mixed-case-metastore",
        ),
        # Without a catalog there is nothing to put the metastore in front of.
        pytest.param(
            "SELECT * FROM sales.orders", "my_ms", "dbx.sales.orders", id="no-catalog"
        ),
    ],
)
def test_odbc_query_databricks_prefixes_metastore(
    sql: str, metastore: str, expected_name: str
) -> None:
    """Odbc.Query must emit the same Databricks URN as ODBC navigation, which
    prefixes a configured metastore like Databricks.Catalogs."""
    expression = (
        'let\n    Source = Odbc.Query("driver={Simba Spark ODBC Driver};'
        f'host=adb-1.azuredatabricks.net;dsn=spark_dsn", "{sql}")\nin\n    Source'
    )
    table = powerbi_data_classes.Table(
        columns=[], measures=[], expression=expression, name="t", full_name="t"
    )
    ctx, config, platform_instance_resolver = get_default_instances(
        {
            "server_to_platform_instance": {
                "adb-1.azuredatabricks.net": {
                    "platform_instance": "dbx",
                    "metastore": metastore,
                }
            }
        }
    )

    lineages = parser.get_upstream_tables(
        table,
        PowerBiDashboardSourceReport(),
        ctx=ctx,
        config=config,
        platform_instance_resolver=platform_instance_resolver,
    )

    assert [u.urn for u in combine_upstreams_from_lineage(lineages)] == [
        f"urn:li:dataset:(urn:li:dataPlatform:databricks,{expected_name},PROD)"
    ]


@pytest.mark.parametrize(
    "sql, expected_urns",
    [
        pytest.param(
            "SELECT id FROM sales.public.orders "
            "UNION ALL SELECT id FROM sales.public.returns",
            [
                "urn:li:dataset:(urn:li:dataPlatform:postgres,sales.public.orders,PROD)",
                "urn:li:dataset:(urn:li:dataPlatform:postgres,sales.public.returns,PROD)",
            ],
            id="union",
        ),
        pytest.param("CALL refresh_orders()", [], id="not-a-select"),
    ],
)
def test_odbc_query_is_never_treated_as_navigation(
    sql: str, expected_urns: List[str]
) -> None:
    """Odbc.Query always carries SQL, so anything other than a bare SELECT must
    still be parsed as SQL rather than reported as navigation with no table."""
    expression = (
        'let\n    Source = Odbc.Query("driver={PostgreSQL Unicode};'
        f'dsn=pg_prod", "{sql}")\nin\n    Source'
    )
    table = powerbi_data_classes.Table(
        columns=[], measures=[], expression=expression, name="t", full_name="t"
    )
    reporter = PowerBiDashboardSourceReport()
    ctx, config, platform_instance_resolver = get_default_instances()

    lineages = parser.get_upstream_tables(
        table,
        reporter,
        ctx=ctx,
        config=config,
        platform_instance_resolver=platform_instance_resolver,
    )

    assert sorted(u.urn for u in combine_upstreams_from_lineage(lineages)) == (
        expected_urns
    )
    assert "ODBC navigation has no table" not in [w.title for w in reporter.warnings]


@pytest.mark.parametrize(
    "driver, sql",
    [
        pytest.param(
            "SQL Server Native Client 11.0",
            "{call dbo.get_orders(1)}",
            id="mssql-call-escape",
        ),
        pytest.param(
            "IBM DB2 ODBC DRIVER",
            "SELECT * FROM sch.orders FETCH FIRST 10 ROWS ONLY WITH UR",
            id="db2-isolation-clause",
        ),
        pytest.param(
            "Simba Amazon Athena ODBC Driver",
            "SELEC * FROM sales.orders",
            id="athena-typo",
        ),
    ],
)
def test_odbc_query_with_no_parsed_tables_warns(driver: str, sql: str) -> None:
    """SQL the parser cannot read yields no upstreams; the table must still get
    a warning rather than silently lose its lineage."""
    expression = (
        f'let\n    Source = Odbc.Query("driver={{{driver}}};dsn=my_dsn", '
        f'"{sql}")\nin\n    Source'
    )
    table = powerbi_data_classes.Table(
        columns=[], measures=[], expression=expression, name="t", full_name="t"
    )
    reporter = PowerBiDashboardSourceReport()
    ctx, config, platform_instance_resolver = get_default_instances()

    lineages = parser.get_upstream_tables(
        table,
        reporter,
        ctx=ctx,
        config=config,
        platform_instance_resolver=platform_instance_resolver,
    )

    assert combine_upstreams_from_lineage(lineages) == []
    assert "No upstream tables found in native SQL" in [
        w.title for w in reporter.warnings
    ]


@pytest.mark.parametrize(
    "dataset_type_mapping, expect_warning",
    [
        pytest.param({"Amazon Athena": {}}, True, id="target-missing-from-mapping"),
        pytest.param({"Amazon Athena": {}, "MySQL": {}}, False, id="target-in-mapping"),
    ],
)
def test_athena_override_warns_when_target_not_in_dataset_type_mapping(
    dataset_type_mapping: Dict[str, dict], expect_warning: bool
) -> None:
    """A matched override hands the upstream to its target platform, which the
    dataset_type_mapping filter then judges. If the mapping lacks that platform
    the upstream is dropped, so the user must be told which key is missing."""
    table = powerbi_data_classes.Table(
        columns=[],
        measures=[],
        expression=_ODBC_ATHENA_NAV_DOTTED_TABLE,
        name="t",
        full_name="t",
    )
    reporter = PowerBiDashboardSourceReport()
    ctx, config, platform_instance_resolver = get_default_instances(
        {
            "dataset_type_mapping": dataset_type_mapping,
            "athena_table_platform_override": [
                {"database": "default", "table": "orders.v2", "platform": "mysql"}
            ],
        }
    )

    parser.get_upstream_tables(
        table,
        reporter,
        ctx=ctx,
        config=config,
        platform_instance_resolver=platform_instance_resolver,
    )

    warnings = [
        w
        for w in reporter.warnings
        if w.title == "Athena platform override target not in dataset_type_mapping"
    ]
    if expect_warning:
        assert len(warnings) == 1
        assert "missing-dataset-type-mapping-key=MySQL" in str(warnings[0].context)
    else:
        assert warnings == []


def test_odbc_athena_query_catalog_strip_dedupes_upstreams() -> None:
    """A catalog-qualified and a catalog-less reference to one table become the
    same URN once the Athena catalog is stripped; the table and each column
    reference must be listed once."""
    expression = (
        'let\n    Source = Odbc.Query("driver={Simba Amazon Athena ODBC Driver};'
        'dsn=athena_prod", "SELECT a FROM awsdatacatalog.db1.t UNION ALL '
        'SELECT a FROM db1.t")\nin\n    Source'
    )
    table = powerbi_data_classes.Table(
        columns=[], measures=[], expression=expression, name="t", full_name="t"
    )
    reporter = PowerBiDashboardSourceReport()
    ctx, config, platform_instance_resolver = get_default_instances(
        {
            "extract_column_level_lineage": True,
            "native_query_parsing": True,
            "enable_advance_lineage_sql_construct": True,
            "extract_lineage": True,
            "extract_dataset_schema": True,
        }
    )

    lineages = parser.get_upstream_tables(
        table,
        reporter,
        ctx=ctx,
        config=config,
        platform_instance_resolver=platform_instance_resolver,
    )

    table_urn = "urn:li:dataset:(urn:li:dataPlatform:athena,db1.t,PROD)"
    assert [u.urn for lineage in lineages for u in lineage.upstreams] == [table_urn]
    assert [
        [(ref.table, ref.column) for ref in column.upstreams]
        for lineage in lineages
        for column in lineage.column_lineage
    ] == [[(table_urn, "a")]]
