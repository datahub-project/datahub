from typing import Dict, Iterator, Optional
from unittest.mock import MagicMock, patch

import pytest
from confluent_kafka.admin import BrokerMetadata, ClusterMetadata
from sqlalchemy import create_engine, inspect

from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.connection_registry.claims import (
    claim_platform_instance_connections,
)
from datahub.ingestion.source.aws.glue import GlueSource, GlueSourceConfig
from datahub.ingestion.source.kafka.kafka_config import KafkaSourceConfig
from datahub.ingestion.source.kafka.kafka_connection_claims import (
    build_kafka_connection_claims,
)
from datahub.ingestion.source.redshift.config import RedshiftConfig
from datahub.ingestion.source.redshift.redshift import RedshiftSource
from datahub.ingestion.source.sql.cockroachdb import (
    CockroachDBConfig,
    CockroachDBSource,
)
from datahub.ingestion.source.sql.mariadb import MariaDBSource
from datahub.ingestion.source.sql.mysql import MySQLConfig, MySQLSource
from datahub.ingestion.source.sql.sql_connection_claims import (
    FingerprintQuery,
    read_fingerprint,
)
from datahub.ingestion.source.unity.config import UnityCatalogSourceConfig
from datahub.ingestion.source.unity.source import UnityCatalogSource
from datahub.metadata.schema_classes import DataPlatformConnectionInfoClass
from tests.unit.connection_registry.test_claims import _FakeGraph


def _stored(graph: _FakeGraph) -> Dict[str, DataPlatformConnectionInfoClass]:
    return {info.connectionNamespace: info for info, _ in graph.store.values()}


def test_fingerprint_is_read_on_its_own_connection() -> None:
    engine = create_engine("sqlite://")
    query = FingerprintQuery(kind="test:id", sql="SELECT 'AbC-1'", hint="")

    assert read_fingerprint(engine, query) == "test:id:abc-1"


def test_failed_fingerprint_query_claims_without_it() -> None:
    source = MySQLSource(
        MySQLConfig(host_port="db.internal:3306"), PipelineContext(run_id="t")
    )
    graph = _FakeGraph()
    source.ctx.graph = graph  # type: ignore[assignment]
    # SQLite has no @@server_uuid, so the query fails like a missing grant would.
    inspector = inspect(create_engine("sqlite://"))

    source._claim_platform_instance_connections(inspector)

    assert _stored(graph)["mysql://db.internal:3306"].fingerprints == []
    assert source.report.platform_instance_claims.fingerprint_unavailable is not None


def test_protocol_compatible_servers_have_no_fingerprint_query() -> None:
    ctx = PipelineContext(run_id="t")
    mariadb = MariaDBSource(MySQLConfig(host_port="db.internal:3306"), ctx)
    cockroach = CockroachDBSource(CockroachDBConfig(host_port="crdb.internal"), ctx)

    assert mariadb.get_connection_fingerprint_query() is None
    assert cockroach.get_connection_fingerprint_query() is None


def _broker(host: str, port: int) -> BrokerMetadata:
    # The confluent-kafka stubs type these attributes as None, so a spec'd mock.
    return MagicMock(spec=BrokerMetadata, host=host, port=port)


def test_kafka_claims_every_broker_once_with_the_cluster_id() -> None:
    config = KafkaSourceConfig.model_validate(
        {
            "connection": {"bootstrap": "b1.internal:9092,b2.internal:9092"},
            "platform_instance": "events",
        }
    )
    metadata = MagicMock(spec=ClusterMetadata, cluster_id="Xk2qLmN0")
    metadata.brokers = {
        1: _broker("B1.internal", 9092),
        3: _broker("b3.internal", 9093),
    }

    claims = build_kafka_connection_claims(config, metadata)

    assert sorted(c.key.namespace for c in claims) == [
        "kafka://b1.internal:9092",
        "kafka://b2.internal:9092",
        "kafka://b3.internal:9093",
    ]
    assert {c.fingerprints for c in claims} == {("kafka:cluster.id:Xk2qLmN0",)}
    assert {c.instance for c in claims} == {"events"}


def _glue_source(catalog_id: Optional[str]) -> GlueSource:
    config = GlueSourceConfig(
        aws_region="eu-west-1", catalog_id=catalog_id, platform_instance="lake"
    )
    source = GlueSource(config=config, ctx=PipelineContext(run_id="t"))
    source.ctx.graph = _FakeGraph()  # type: ignore[assignment]
    return source


def test_glue_claims_its_catalog_with_the_arn_as_fingerprint() -> None:
    source = _glue_source(catalog_id="123456789012")

    [claim] = source._build_catalog_claims()

    assert claim.key.namespace == "glue://eu-west-1:123456789012"
    assert claim.fingerprints == (
        "glue:catalog:arn:aws:glue:eu-west-1:123456789012:catalog",
    )
    assert claim.instance == "lake"


def test_glue_without_a_known_account_claims_nothing() -> None:
    source = _glue_source(catalog_id=None)
    with patch.object(
        GlueSourceConfig, "get_sts_client", side_effect=Exception("no credentials")
    ):
        assert source._build_catalog_claims() == []
    assert source.report.platform_instance_claims.claims_skipped is not None


@pytest.fixture
def unity_source() -> Iterator[UnityCatalogSource]:
    with patch("datahub.ingestion.source.unity.source.create_workspace_client"):
        source = UnityCatalogSource(
            ctx=PipelineContext(run_id="t", pipeline_name="uc-prod"),
            config=UnityCatalogSourceConfig.model_validate(
                {
                    "workspace_url": "https://Adb-1234.azuredatabricks.net",
                    "token": "test-token",
                    "platform_instance": "uc",
                }
            ),
        )
    source.ctx.graph = _FakeGraph()  # type: ignore[assignment]
    yield source


def test_unity_claims_the_workspace_with_the_metastore_id(
    unity_source: UnityCatalogSource,
) -> None:
    proxy = MagicMock()
    proxy.assigned_metastore.return_value = MagicMock(metastore_id="MS-1")
    unity_source.unity_catalog_api_proxy = proxy

    claim_platform_instance_connections(
        unity_source.ctx,
        unity_source.report,
        unity_source._build_workspace_claims,
        "Databricks workspace",
    )

    graph = unity_source.ctx.graph
    assert isinstance(graph, _FakeGraph)
    info = _stored(graph)["databricks://adb-1234.azuredatabricks.net"]
    assert info.fingerprints == ["databricks:metastore:ms-1"]
    assert info.claimedBy == ["uc-prod"]


def test_redshift_records_its_namespace_id() -> None:
    config = RedshiftConfig.model_validate(
        {
            "host_port": "main.abc123xyz.us-east-1.redshift.amazonaws.com:5439",
            "database": "dev",
        }
    )
    source = RedshiftSource(config, ctx=PipelineContext(run_id="t"))
    graph = _FakeGraph()
    source.ctx.graph = graph  # type: ignore[assignment]
    connection = MagicMock()
    connection.cursor.return_value.fetchone.return_value = ("NS-1",)

    claim_platform_instance_connections(
        source.ctx,
        source.report,
        lambda: source._build_connection_claims(connection),
        "Redshift",
    )

    info = _stored(graph)["redshift://main.us-east-1:5439"]
    assert info.scope == "dev"
    assert info.fingerprints == ["redshift:namespace:ns-1"]
