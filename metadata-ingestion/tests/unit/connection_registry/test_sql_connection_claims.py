from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.source.redshift.config import RedshiftConfig
from datahub.ingestion.source.sql.hive.hive_metastore_config import HiveMetastore
from datahub.ingestion.source.sql.mssql.source import SQLServerConfig, SQLServerSource
from datahub.ingestion.source.sql.mysql import MySQLConfig, MySQLSource
from datahub.ingestion.source.sql.postgres.source import PostgresConfig, PostgresSource
from datahub.ingestion.source.sql.sql_connection_claims import (
    build_sql_connection_claims,
)
from tests.unit.connection_registry.test_claims import _FakeGraph


def test_claim_is_the_server_with_instance_and_env() -> None:
    config = MySQLConfig(host_port="DB.internal", platform_instance="core", env="DEV")

    [claim] = build_sql_connection_claims(config, "mysql", scope=None)

    assert claim.key.namespace == "mysql://db.internal:3306"
    assert claim.key.scope is None
    assert (claim.instance, claim.env) == ("core", "DEV")


def test_sqlalchemy_uri_host_wins_over_host_port() -> None:
    config = PostgresConfig(
        host_port="unused:5432",
        sqlalchemy_uri="postgresql+psycopg2://etl_user:pw@pg.internal:6432/app",
    )
    source = PostgresSource(config, PipelineContext(run_id="t"))

    [claim] = build_sql_connection_claims(
        config, "postgres", source.get_connection_claim_scope()
    )

    assert claim.key.namespace == "postgres://pg.internal:6432"
    assert claim.key.scope == "app"


def test_postgres_claims_the_server_when_it_reads_every_database() -> None:
    source = PostgresSource(
        PostgresConfig(host_port="pg.internal:5432"), PipelineContext(run_id="t")
    )
    assert source.get_connection_claim_scope() is None

    source = PostgresSource(
        PostgresConfig(host_port="pg.internal:5432", database="App"),
        PipelineContext(run_id="t"),
    )
    assert source.get_connection_claim_scope() == "App"


def test_mssql_scopes_a_single_database_recipe() -> None:
    def scope(**kwargs: str) -> object:
        # Descriptions are read in the constructor, which would connect.
        config = SQLServerConfig(
            host_port="sql.internal:1433", include_descriptions=False, **kwargs
        )
        return SQLServerSource(
            config, PipelineContext(run_id="t")
        ).get_connection_claim_scope()

    assert scope() is None
    assert scope(database="sales") == "sales"


def test_redshift_claims_the_cluster_and_its_database() -> None:
    config = RedshiftConfig(
        host_port="main.abc123xyz.us-east-1.redshift.amazonaws.com:5439",
        database="dev",
    )

    [claim] = build_sql_connection_claims(config, "redshift", scope=config.database)

    assert claim.key.namespace == "redshift://main.us-east-1:5439"
    assert claim.key.scope == "dev"


def test_hive_metastore_does_not_claim_its_backing_database() -> None:
    config = HiveMetastore(host_port="metastore-db.internal:3306")

    assert config.claim_platform_instance_connections is False


def test_source_run_claims_its_connection() -> None:
    graph = _FakeGraph()
    config = MySQLConfig(
        host_port="db.internal:3306", database="shop", platform_instance="core"
    )
    source = MySQLSource(
        config, PipelineContext(run_id="t", pipeline_name="mysql-core")
    )
    # Attached after construction, so stateful ingestion does not start using it.
    source.ctx.graph = graph  # type: ignore[assignment]

    source._claim_platform_instance_connections()

    [(info, _)] = graph.store.values()
    assert info.connectionNamespace == "mysql://db.internal:3306"
    assert info.scope == "shop"
    assert info.claimedBy == ["mysql-core"]
    assert len(source.report.platform_instance_claims.claims_written) == 1


def test_source_run_without_datahub_connection_skips_claims() -> None:
    source = MySQLSource(
        MySQLConfig(host_port="db.internal:3306"), PipelineContext(run_id="t")
    )

    source._claim_platform_instance_connections()

    assert source.report.platform_instance_claims.claims_skipped is not None
