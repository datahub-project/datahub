from unittest import mock

from sqlalchemy import create_engine
from sqlalchemy.engine.url import make_url

from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.source.snowflake.snowflake_report import SnowflakeV2Report
from datahub.ingestion.source.snowflake.snowflake_v2 import SnowflakeV2Source
from datahub.ingestion.source.sql.cockroachdb import (
    CockroachDBConfig,
    CockroachDBSource,
)
from datahub.ingestion.source.sql.mariadb import MariaDBSource
from datahub.ingestion.source.sql.mysql import MySQLConfig, MySQLSource
from datahub.ingestion.source.sql.postgres import PostgresConfig, PostgresSource
from datahub.ingestion.source.sql.sql_connection_claims import (
    FingerprintQuery,
    read_fingerprint,
)
from tests.unit.connection_registry.test_claims import _FakeGraph


def test_fingerprint_is_read_on_its_own_connection() -> None:
    engine = create_engine("sqlite://")
    query = FingerprintQuery(kind="test:id", sql="SELECT 'AbC-1'", hint="")

    assert read_fingerprint(engine, query) == "test:id:abc-1"


def test_failed_fingerprint_query_claims_without_it() -> None:
    source = PostgresSource(
        PostgresConfig(host_port="db.internal:5432", platform_instance="core"),
        PipelineContext(run_id="t", pipeline_name="postgres-core"),
    )
    graph = _FakeGraph()
    source.ctx.graph = graph  # type: ignore[assignment]
    # SQLite has no pg_control_system(), so the query fails like a missing grant would. The
    # engine stands in for a connection to the recipe's server, whose host the claim
    # is taken from.
    engine = create_engine("sqlite://")
    engine.url = make_url("postgresql+psycopg2://db.internal:5432")
    inspector = mock.MagicMock(engine=engine)

    source._claim_platform_instance_connections(inspector)

    assert graph.reported["postgres://db.internal:5432"].fingerprints == ()
    assert source.report.platform_instance_claims.fingerprint_unavailable is not None


def test_servers_without_a_deployment_wide_id_have_no_fingerprint_query() -> None:
    ctx = PipelineContext(run_id="t")
    # @@server_uuid names one node, so two replicas behind one endpoint would look like
    # two servers.
    mysql = MySQLSource(MySQLConfig(host_port="db.internal:3306"), ctx)
    mariadb = MariaDBSource(MySQLConfig(host_port="db.internal:3306"), ctx)
    cockroach = CockroachDBSource(CockroachDBConfig(host_port="crdb.internal"), ctx)

    assert mysql.get_connection_fingerprint_query() is None
    assert mariadb.get_connection_fingerprint_query() is None
    assert cockroach.get_connection_fingerprint_query() is None


def test_snowflake_with_claiming_off_releases_its_snowflake_claims() -> None:
    graph = _FakeGraph()
    source = mock.MagicMock(spec=SnowflakeV2Source)
    source.ctx = PipelineContext(run_id="t", pipeline_name="sf-prod")
    source.ctx.graph = graph  # type: ignore[assignment]
    source.config = mock.MagicMock(claim_platform_instance_connections=False)
    source.report = SnowflakeV2Report()

    SnowflakeV2Source._claim_platform_instance_connections(source)

    assert [run.platforms for run in graph.runs] == [["snowflake"]]
