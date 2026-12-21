import pytest

from datahub.ingestion.source.azure_analysis_services import constants
from datahub.ingestion.source.azure_analysis_services.connection_string import (
    ConnectionTarget,
    redact_credentials,
    resolve_connection_target,
)

_DBX = (
    "Host=adb-1.azuredatabricks.net;HTTPPath=/sql/1.0/warehouses/abc;"
    "UID=token;PWD={sek;ret};Catalog=prod;Schema=finance"
)


def test_databricks_connection_yields_catalog_and_schema() -> None:
    assert resolve_connection_target(_DBX, {}) == ConnectionTarget(
        platform="databricks",
        server="adb-1.azuredatabricks.net",
        database="prod",
        schema_name="finance",
    )


def test_databricks_database_key_is_the_schema() -> None:
    target = resolve_connection_target(
        "Provider=Databricks;Host=adb-1.azuredatabricks.net;Catalog=prod;Database=finance",
        {},
    )
    assert (target.platform, target.database, target.schema_name) == (
        "databricks",
        "prod",
        "finance",
    )


def test_sql_server_connection_resolves_to_mssql() -> None:
    target = resolve_connection_target(
        "Provider=SQLNCLI11;Data Source=sql.example;Initial Catalog=salesdb;PWD=secret",
        {},
    )
    assert target == ConnectionTarget(
        platform="mssql", server="sql.example", database="salesdb", schema_name=None
    )


def test_trino_catalog_and_schema_is_not_databricks() -> None:
    # Catalog plus Schema is also Trino's shape; only a product signal decides.
    target = resolve_connection_target(
        "Driver={Starburst ODBC Driver};Host=trino.example;Catalog=hive;Schema=sales",
        {},
    )
    assert (target.platform, target.database, target.schema_name) == (
        "trino",
        "hive",
        "sales",
    )


def test_dsn_connection_needs_a_platform_mapping() -> None:
    # A DSN-only string names no product; dsn_to_platform_name supplies it.
    connection = "DSN=warehouse;Catalog=prod;Schema=finance"
    assert resolve_connection_target(connection, {}).platform is None
    target = resolve_connection_target(connection, {"Warehouse": "databricks"})
    assert target == ConnectionTarget(
        platform="databricks",
        server="warehouse",
        database="prod",
        schema_name="finance",
    )


@pytest.mark.parametrize(
    "text, expected",
    [
        ("Data Source=db;Pwd={ab;c}}d};User ID=u", "Data Source=db;Pwd={R};User ID=u"),
        (
            'Data Source=db;Password="ab""c;d";User ID=u',
            "Data Source=db;Password={R};User ID=u",
        ),
        (
            "Data Source=db;Password='ab''c;d';User ID=u",
            "Data Source=db;Password={R};User ID=u",
        ),
        (
            '{"connectionString": "Data Source=db;Password=\\"ab;c\\";User ID=u"}',
            '{"connectionString": "Data Source=db;Password={R};User ID=u"}',
        ),
        (
            "Data Source=db;Password=&quot;ab;c&quot;;User ID=u",
            "Data Source=db;Password={R};User ID=u",
        ),
        (
            "Data Source=db;Password=hun&amp;ter&lt;2;User ID=u",
            "Data Source=db;Password={R};User ID=u",
        ),
        (
            '{"credential": {"AuthenticationKind": "UsernamePassword", "Username": "u", "password": "ab\\"c"}}',
            '{"credential": {"AuthenticationKind": "UsernamePassword", "Username": "u", "password": "{R}"}}',
        ),
        (
            '{"credential": {"AuthenticationKind": "Key", "Key": "abc123"}}',
            '{"credential": {"AuthenticationKind": "Key", "Key": "{R}"}}',
        ),
        (
            "DefaultEndpointsProtocol=https;AccountName=acct;AccountKey=abc+/==;EndpointSuffix=core.windows.net",
            "DefaultEndpointsProtocol=https;AccountName=acct;AccountKey={R};EndpointSuffix=core.windows.net",
        ),
        (
            "Endpoint=sb://ns.example/;SharedAccessKeyName=root;SharedAccessKey=abc123=;EntityPath=q",
            "Endpoint=sb://ns.example/;SharedAccessKeyName=root;SharedAccessKey={R};EntityPath=q",
        ),
        (
            "BlobEndpoint=https://acct.example;SharedAccessSignature=sv=1&sig=abc%2B",
            "BlobEndpoint=https://acct.example;SharedAccessSignature={R}",
        ),
        (
            "Host=h;Auth_AccessToken=dapi123;Catalog=c",
            "Host=h;Auth_AccessToken={R};Catalog=c",
        ),
        (
            "Host=h;Auth_Client_Secret=abc123;Catalog=c",
            "Host=h;Auth_Client_Secret={R};Catalog=c",
        ),
        (
            'Source = Odbc.Query("dsn=x;pwd=abc123", "select 1")',
            'Source = Odbc.Query("dsn=x;pwd={R}", "select 1")',
        ),
        (
            # An unquoted secret holding a quote, serialized to JSON.
            '{"connectionString": "Data Source=db;Password=ab\\"cd;User ID=u"}',
            '{"connectionString": "Data Source=db;Password={R};User ID=u"}',
        ),
        (
            # The same M expression serialized to JSON: the escaped quote
            # closes the M string.
            '{"expression": "Odbc.Query(\\"dsn=x;pwd=abc123\\", \\"select 1\\")"}',
            '{"expression": "Odbc.Query(\\"dsn=x;pwd={R}\\", \\"select 1\\")"}',
        ),
        (
            "Data Source=db;Password=ab&quot;cd;User ID=u",
            "Data Source=db;Password={R};User ID=u",
        ),
        (
            "Data Source=db;Password=ab&quot;&quot;cd;User ID=u",
            "Data Source=db;Password={R};User ID=u",
        ),
        (
            # A quoted value inside an M string has doubled quotes.
            'Source = Odbc.Query("dsn=x;pwd=""abc"";uid=u", "select 1")',
            'Source = Odbc.Query("dsn=x;pwd={R};uid=u", "select 1")',
        ),
        (
            "<ImpersonationInfo><Password>abc123</Password></ImpersonationInfo>",
            "<ImpersonationInfo><Password></Password></ImpersonationInfo>",
        ),
    ],
)
def test_redact_credentials_removes_whole_secret(text: str, expected: str) -> None:
    # Each case is a shape that leaked before: braces, doubled or escaped
    # quotes, entities, JSON credentials and non-password secret keys.
    assert redact_credentials(text) == expected.replace("{R}", constants.REDACTED)


def test_redact_credentials_keeps_non_secret_parts() -> None:
    redacted = redact_credentials("Data Source=db;Pwd={ab;c};User ID=u")
    assert redacted == f"Data Source=db;Pwd={constants.REDACTED};User ID=u"
    m_query = 'Source = Odbc.Query("dsn=x;pwd=abc123", "select 1")'
    assert redact_credentials(m_query) == (
        f'Source = Odbc.Query("dsn=x;pwd={constants.REDACTED}", "select 1")'
    )


def test_dsn_mapping_beats_host_heuristics_and_is_normalised() -> None:
    # "petrino" in the host would otherwise read as Trino; the recipe's
    # Power BI-style "SQL Server" value names the platform as mssql.
    target = resolve_connection_target(
        "DSN=Warehouse;Server=petrino-sql.example.com;Database=sales",
        {"warehouse": "SQL Server"},
    )
    assert target.platform == "mssql"


def test_quote_inside_value_is_literal() -> None:
    target = resolve_connection_target(
        "Provider=MSOLEDBSQL;Password=ab'c;Data Source=srv;Initial Catalog=db", {}
    )
    assert (target.server, target.database) == ("srv", "db")


@pytest.mark.parametrize(
    "text",
    ["x-api-key=abc123secret;Host=h", '{"Authorization": "Bearer abc123secret"}'],
)
def test_api_key_and_authorization_are_redacted(text: str) -> None:
    assert "abc123secret" not in redact_credentials(text)
