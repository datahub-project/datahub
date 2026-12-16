import logging
from dataclasses import dataclass, field
from typing import List, Mapping, Optional, Sequence, Union

import pytest

from datahub.configuration.source_common import PlatformDetail
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.source.common.m_query import parser
from datahub.ingestion.source.common.m_query.config import (
    BigQueryExternalQueryPlatformDetail,
    DataBricksPlatformDetail,
    DataPlatformPair,
    OraclePlatformDetail,
    SupportedDataPlatform,
)
from datahub.ingestion.source.common.m_query.instance_resolver import (
    ServerToPlatformInstanceResolver,
)
from datahub.ingestion.source.common.m_query.interfaces import (
    AthenaTableOverride,
    MQueryColumn,
)
from datahub.ingestion.source.common.m_query.report import MQueryLineageReport

# Deliberately imports nothing from datahub.ingestion.source.powerbi: these
# stand-ins carry only what the engine's Protocols declare, so the test fails
# if the engine starts reading an attribute only Power BI's types provide.


@dataclass
class _Config:
    server_to_platform_instance: Mapping[
        str, Union[OraclePlatformDetail, DataBricksPlatformDetail, PlatformDetail]
    ]
    native_query_parsing: bool = True
    m_query_parse_timeout: int = 60
    enable_advance_lineage_sql_construct: bool = False
    convert_lineage_urns_to_lowercase: bool = True
    dsn_to_platform_name: Mapping[str, str] = field(default_factory=dict)
    dsn_to_database_schema: Mapping[str, str] = field(default_factory=dict)
    bigquery_external_query_connection_to_platform: Mapping[
        str, BigQueryExternalQueryPlatformDetail
    ] = field(default_factory=dict)
    athena_table_platform_override: Sequence[AthenaTableOverride] = ()
    extract_dataflows: bool = False
    extract_fabric_endpoint_lineage: bool = False

    def is_upstream_platform_in_dataset_type_mapping(
        self, platform_pair: DataPlatformPair
    ) -> bool:
        return True


@dataclass
class _Table:
    name: str
    full_name: str
    expression: Optional[str]
    columns: Optional[List[MQueryColumn]] = None


def test_engine_resolves_lineage_from_non_powerbi_objects() -> None:
    config = _Config(
        server_to_platform_instance={
            "my-account.snowflakecomputing.com": PlatformDetail(
                platform_instance="my_instance", env="DEV"
            )
        }
    )
    table = _Table(
        name="events",
        full_name="my_model.events",
        expression=(
            "let\n"
            '    Source = Snowflake.Databases("my-account.snowflakecomputing.com",'
            '"MY_WAREHOUSE"),\n'
            '    MY_DB_Database = Source{[Name="MY_DB",Kind="Database"]}[Data],\n'
            '    MY_SCHEMA_Schema = MY_DB_Database{[Name="MY_SCHEMA",Kind="Schema"]}[Data],\n'
            '    EVENTS_Table = MY_SCHEMA_Schema{[Name="EVENTS",Kind="Table"]}[Data]\n'
            "in\n"
            "    EVENTS_Table"
        ),
    )
    reporter = MQueryLineageReport()

    lineage = parser.get_upstream_tables(
        table=table,
        reporter=reporter,
        platform_instance_resolver=ServerToPlatformInstanceResolver(config),
        ctx=PipelineContext(run_id="m-query-engine-contract"),
        config=config,
    )

    assert [upstream.urn for entry in lineage for upstream in entry.upstreams] == [
        "urn:li:dataset:(urn:li:dataPlatform:snowflake,"
        "my_instance.my_db.my_schema.events,DEV)"
    ]
    assert reporter.m_query_parse_successes == 1
    assert reporter.m_query_resolver_successes == 1


def test_native_sql_entry_point_cleans_tsql_and_prefixes_metastore() -> None:
    config = _Config(
        server_to_platform_instance={
            "my-sql-server": PlatformDetail(env="DEV"),
            "my-workspace.azuredatabricks.net": DataBricksPlatformDetail(
                metastore="my_metastore"
            ),
        }
    )
    table = _Table(name="events", full_name="my_model.events", expression=None)
    reporter = MQueryLineageReport()
    resolver = ServerToPlatformInstanceResolver(config)
    ctx = PipelineContext(run_id="m-query-engine-contract")

    # SET ... ON and GO are not valid inside one statement for the SQL parser;
    # the engine strips them, as it does for Value.NativeQuery.
    mssql = parser.get_native_sql_lineage(
        table=table,
        reporter=reporter,
        platform_instance_resolver=resolver,
        ctx=ctx,
        config=config,
        query="SET NOCOUNT ON\nGO\nSELECT col_a FROM my_schema.events",
        platform_pair=SupportedDataPlatform.MS_SQL.value,
        server="my-sql-server",
        database="my_db",
        schema="dbo",
    )
    assert [u.urn for u in mssql.upstreams] == [
        "urn:li:dataset:(urn:li:dataPlatform:mssql,my_db.my_schema.events,DEV)"
    ]

    # The metastore goes ahead of three-part names only.
    databricks = parser.get_native_sql_lineage(
        table=table,
        reporter=reporter,
        platform_instance_resolver=resolver,
        ctx=ctx,
        config=config,
        query="SELECT * FROM my_catalog.my_schema.events JOIN my_schema.other",
        platform_pair=SupportedDataPlatform.DATABRICKS_SQL.value,
        server="my-workspace.azuredatabricks.net",
        database=None,
        schema=None,
    )
    assert sorted(u.urn for u in databricks.upstreams) == [
        "urn:li:dataset:(urn:li:dataPlatform:databricks,"
        "my_metastore.my_catalog.my_schema.events,PROD)",
        "urn:li:dataset:(urn:li:dataPlatform:databricks,my_schema.other,PROD)",
    ]


def test_unparseable_expression_is_not_logged_at_info(
    caplog: pytest.LogCaptureFixture,
) -> None:
    secret = "PlaceholderSecretValue123"
    config = _Config(server_to_platform_instance={})
    table = _Table(
        name="events",
        full_name="my_model.events",
        # No `let`, and an unbalanced bracket: skipped as non-M at INFO.
        expression=f'Odbc.Query("dsn=my_dsn;PWD={secret}", "SELECT 1" [',
    )
    reporter = MQueryLineageReport()

    with caplog.at_level(logging.INFO):
        lineage = parser.get_upstream_tables(
            table=table,
            reporter=reporter,
            platform_instance_resolver=ServerToPlatformInstanceResolver(config),
            ctx=PipelineContext(run_id="m-query-engine-contract"),
            config=config,
        )

    assert lineage == []
    assert reporter.m_query_non_mquery_expressions == 1
    assert "my_model.events" in caplog.text
    assert secret not in caplog.text
