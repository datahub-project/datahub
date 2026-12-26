import pytest
from sqlalchemy.engine.url import make_url

from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.connection_registry.claim_report import (
    ConnectionClaimReport,
)
from datahub.ingestion.connection_registry.claims import is_local_address
from datahub.ingestion.connection_registry.namespace import make_connection_key
from datahub.ingestion.source.redshift.config import RedshiftConfig
from datahub.ingestion.source.sql.mysql import MySQLConfig, MySQLSource
from datahub.ingestion.source.sql.postgres.source import PostgresConfig
from datahub.ingestion.source.sql.sql_connection_claims import (
    build_sql_connection_claims,
)
from datahub.ingestion.source_report.ingestion_stage import PLATFORM_INSTANCE_CLAIMS
from tests.unit.connection_registry.test_claims import _FakeGraph


def test_claim_is_the_server_with_instance_and_env() -> None:
    config = MySQLConfig(host_port="DB.internal", platform_instance="core", env="DEV")

    [claim] = build_sql_connection_claims(config, "mysql", ConnectionClaimReport())

    assert claim.key.namespace == "mysql://db.internal:3306"
    assert (claim.instance, claim.env) == ("core", "DEV")


@pytest.mark.parametrize(
    "host_port",
    [
        "localhost:5432",
        "127.0.0.1:5432",
        "[::1]:5432",
        # Python before 3.11 does not see the IPv4 address inside these.
        "[::ffff:127.0.0.1]:5432",
        "[::ffff:0.0.0.0]:5432",
        "host.docker.internal:5432",
    ],
)
def test_a_local_address_is_not_claimed(host_port: str) -> None:
    report = ConnectionClaimReport()

    claims = build_sql_connection_claims(
        PostgresConfig(host_port=host_port), "postgres", report
    )

    assert claims == []
    assert len(report.addresses_not_claimed) == 1


@pytest.mark.parametrize(
    "address, local",
    [
        ("host.docker.internal\\reporting:1433", True),
        ("sql.internal\\reporting:1433", False),
    ],
)
def test_a_named_instance_is_as_local_as_its_host(address: str, local: bool) -> None:
    key = make_connection_key(address, platform="mssql")
    assert key is not None

    assert is_local_address(key.namespace) is local


def test_a_single_label_host_is_claimed() -> None:
    # Bare hostnames are how many on-prem servers are reached on a corporate network.
    report = ConnectionClaimReport()

    [claim] = build_sql_connection_claims(
        PostgresConfig(host_port="SQLPROD01:5432"), "postgres", report
    )

    assert claim.key.namespace == "postgres://sqlprod01:5432"
    assert not report.addresses_not_claimed


def _claim_connected(uri: str, report: ConnectionClaimReport) -> list:
    config = PostgresConfig(host_port="unused.example.com:5432", sqlalchemy_uri=uri)
    claims = build_sql_connection_claims(
        config, "postgres", report, connected_url=make_url(uri)
    )
    return [c.key.namespace for c in claims]


def test_the_connected_host_wins_over_host_port() -> None:
    namespaces = _claim_connected(
        "postgresql+psycopg2://etl_user:pw@pg.internal:6432/app",
        ConnectionClaimReport(),
    )

    assert namespaces == ["postgres://pg.internal:6432"]


@pytest.mark.parametrize(
    "uri, namespace",
    [
        ("postgresql://[2001:db8::1]:6432/app", "postgres://[2001:db8::1]:6432"),
        ("postgresql://[2001:db8::1]/app", "postgres://[2001:db8::1]:5432"),
    ],
)
def test_a_connected_ipv6_host_is_claimed(uri: str, namespace: str) -> None:
    assert _claim_connected(uri, ConnectionClaimReport()) == [namespace]


def test_a_sqlalchemy_uri_without_a_connection_is_not_claimed() -> None:
    report = ConnectionClaimReport()

    claims = build_sql_connection_claims(
        PostgresConfig(
            host_port="fallback.example.com:5432",
            sqlalchemy_uri="postgresql://db.example.com/app",
        ),
        "postgres",
        report,
    )

    assert claims == []
    assert "example.com" not in repr(list(report.addresses_not_claimed))
    assert report.claims_incomplete


def test_an_address_that_cannot_be_keyed_is_reported() -> None:
    report = ConnectionClaimReport()

    claims = build_sql_connection_claims(
        PostgresConfig(host_port="2001:db8::1:5432"), "postgres", report
    )

    assert claims == []
    assert list(report.addresses_not_claimed) == ["2001:db8::1:5432"]
    # Nothing is retired on a run that cannot tell which server it presents.
    assert report.claims_incomplete


def test_a_host_that_cannot_be_keyed_is_reported() -> None:
    report = ConnectionClaimReport()
    # A host SQLAlchemy reads but the registry cannot key.
    _claim_connected("postgresql://db_ex+ample.com/db", report)

    assert list(report.addresses_not_claimed) == ["db_ex+ample.com"]
    assert report.claims_incomplete


def test_single_database_recipe_claims_the_whole_server() -> None:
    every_database = PostgresConfig(host_port="pg.internal:5432")
    one_database = PostgresConfig(host_port="pg.internal:5432", database="App")

    [all_claim] = build_sql_connection_claims(
        every_database, "postgres", ConnectionClaimReport()
    )
    [one_claim] = build_sql_connection_claims(
        one_database, "postgres", ConnectionClaimReport()
    )

    assert one_claim.key == all_claim.key


def test_redshift_claims_the_cluster() -> None:
    config = RedshiftConfig(
        host_port="main.abc123xyz.us-east-1.redshift.amazonaws.com:5439",
        database="dev",
    )

    claims = build_sql_connection_claims(config, "redshift", ConnectionClaimReport())

    # The endpoint, unique per account, and the OpenLineage spelling jobs report.
    assert [c.key.namespace for c in claims] == [
        "redshift://main.abc123xyz.us-east-1.redshift.amazonaws.com:5439",
        "redshift://main.us-east-1:5439",
    ]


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

    [run] = graph.runs
    assert run.pipeline == "mysql-core"
    assert list(graph.reported) == ["mysql://db.internal:3306"]
    assert graph.reported["mysql://db.internal:3306"].instance == "core"
    assert len(source.report.platform_instance_claims.claims_written) == 1
    assert any(
        PLATFORM_INSTANCE_CLAIMS in stage
        for stage in source.report.ingestion_stage_durations
    )


def test_source_run_without_datahub_connection_skips_claims() -> None:
    source = MySQLSource(
        MySQLConfig(host_port="db.internal:3306"), PipelineContext(run_id="t")
    )

    source._claim_platform_instance_connections()

    assert source.report.platform_instance_claims.claims_skipped is not None


def test_a_run_through_localhost_notes_that_nothing_was_claimed() -> None:
    graph = _FakeGraph()
    source = MySQLSource(
        MySQLConfig(host_port="localhost:3306"),
        PipelineContext(run_id="t", pipeline_name="mysql-local"),
    )
    source.ctx.graph = graph  # type: ignore[assignment]

    source._claim_platform_instance_connections()

    # Nothing is claimed; the run still reports, so the pipeline's old claims are
    # released.
    assert graph.runs[0].claims == []
    # Expected for a local server, so the run is not marked with a warning.
    assert len(source.report.warnings) == 0
    assert len(source.report.infos) == 1


def test_dry_run_neither_claims_nor_retires() -> None:
    graph = _FakeGraph()
    source = MySQLSource(
        MySQLConfig(host_port="db.internal:3306", platform_instance="core"),
        PipelineContext(run_id="t", pipeline_name="mysql-core", dry_run=True),
    )
    source.ctx.graph = graph  # type: ignore[assignment]

    source._claim_platform_instance_connections()

    assert graph.runs == []
    assert source.report.platform_instance_claims.claims_skipped is not None


def test_turning_claims_off_retires_the_pipelines_claims() -> None:
    graph = _FakeGraph()
    claiming = MySQLSource(
        MySQLConfig(host_port="db.internal:3306", platform_instance="core"),
        PipelineContext(run_id="t", pipeline_name="mysql-core"),
    )
    claiming.ctx.graph = graph  # type: ignore[assignment]
    claiming._claim_platform_instance_connections()

    turned_off = MySQLSource(
        MySQLConfig(
            host_port="db.internal:3306",
            platform_instance="core",
            claim_platform_instance_connections=False,
        ),
        PipelineContext(run_id="t2", pipeline_name="mysql-core"),
    )
    turned_off.ctx.graph = graph  # type: ignore[assignment]
    turned_off._claim_platform_instance_connections()

    # The second run presents nothing, so the server releases the pipeline's claims.
    assert [run.claims for run in graph.runs][1] == []
    assert graph.runs[1].complete is True


def test_a_failed_release_with_claiming_turned_off_is_no_warning() -> None:
    # Claiming is often turned off because the registry fails; the option must not
    # leave every run with warnings.
    graph = _FakeGraph()
    claiming = MySQLSource(
        MySQLConfig(host_port="db.internal:3306", platform_instance="core"),
        PipelineContext(run_id="t", pipeline_name="mysql-core"),
    )
    claiming.ctx.graph = graph  # type: ignore[assignment]
    claiming._claim_platform_instance_connections()
    graph.error = RuntimeError("registry unavailable")

    turned_off = MySQLSource(
        MySQLConfig(
            host_port="db.internal:3306",
            platform_instance="core",
            claim_platform_instance_connections=False,
        ),
        PipelineContext(run_id="t2", pipeline_name="mysql-core"),
    )
    turned_off.ctx.graph = graph  # type: ignore[assignment]
    turned_off._claim_platform_instance_connections()

    assert not turned_off.report.warnings
    assert [i.title for i in turned_off.report.infos] == [
        "Platform instance claims not released"
    ]


def test_failed_claim_write_is_a_warning() -> None:
    graph = _FakeGraph(error=RuntimeError("registry unavailable"))
    source = MySQLSource(
        MySQLConfig(host_port="db.internal:3306", platform_instance="core"),
        PipelineContext(run_id="t", pipeline_name="mysql-core"),
    )
    source.ctx.graph = graph  # type: ignore[assignment]

    source._claim_platform_instance_connections()

    assert [w.title for w in source.report.warnings] == [
        "Platform instance claim failed"
    ]
