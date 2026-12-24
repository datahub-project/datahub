from typing import Callable, Dict, Iterator, Optional, Sequence, Union
from unittest import mock
from unittest.mock import MagicMock, patch

import pytest
from confluent_kafka.admin import BrokerMetadata, ClusterMetadata
from pyathena.connection import Connection as AthenaConnection
from sqlalchemy import create_engine
from sqlalchemy.engine import Connection
from sqlalchemy.engine.url import make_url

from datahub.emitter.mce_builder import (
    make_dataset_urn_with_platform_instance,
)
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.connection_registry.claim_report import ConnectionClaimReport
from datahub.ingestion.connection_registry.claims import (
    ConnectionClaim,
    claim_platform_instance_connections,
)
from datahub.ingestion.source.aws.glue import GlueSource, GlueSourceConfig
from datahub.ingestion.source.kafka.kafka_config import KafkaSourceConfig
from datahub.ingestion.source.kafka.kafka_connection_claims import (
    build_kafka_connection_claims,
)
from datahub.ingestion.source.redshift.config import RedshiftConfig
from datahub.ingestion.source.redshift.redshift import RedshiftSource
from datahub.ingestion.source.snowflake.snowflake_report import SnowflakeV2Report
from datahub.ingestion.source.snowflake.snowflake_v2 import SnowflakeV2Source
from datahub.ingestion.source.sql.athena import AthenaConfig, AthenaSource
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
from datahub.ingestion.source.unity.config import UnityCatalogSourceConfig
from datahub.ingestion.source.unity.proxy import UnityCatalogApiProxy
from datahub.ingestion.source.unity.report import UnityCatalogReport
from datahub.ingestion.source.unity.source import UnityCatalogSource
from tests.unit.connection_registry.test_claims import _FakeGraph


def _stored(graph: _FakeGraph) -> Dict[str, ConnectionClaim]:
    """The claims the last run reported, by namespace; none before any run."""
    return graph.reported if graph.runs else {}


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

    assert list(_stored(graph)["postgres://db.internal:5432"].fingerprints) == []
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


def _broker(host: str, port: int) -> BrokerMetadata:
    # The confluent-kafka stubs type these attributes as None, so a spec'd mock.
    return MagicMock(spec=BrokerMetadata, host=host, port=port)


def _cluster(cluster_id: Optional[str], *brokers: BrokerMetadata) -> ClusterMetadata:
    metadata = MagicMock(spec=ClusterMetadata, cluster_id=cluster_id)
    metadata.brokers = dict(enumerate(brokers))
    return metadata


def _kafka_config(bootstrap: str) -> KafkaSourceConfig:
    return KafkaSourceConfig.model_validate(
        {"connection": {"bootstrap": bootstrap}, "platform_instance": "events"}
    )


def test_kafka_claims_every_broker_once_with_the_cluster_id() -> None:
    report = ConnectionClaimReport()
    metadata = _cluster(
        "Xk2qLmN0", _broker("B1.internal", 9092), _broker("b3.internal", 9093)
    )

    claims = build_kafka_connection_claims(
        _kafka_config("b1.internal:9092,b2.internal:9092"), metadata, report
    )

    assert sorted(c.key.namespace for c in claims) == [
        "kafka://b1.internal:9092",
        "kafka://b2.internal:9092",
        "kafka://b3.internal:9093",
    ]
    assert {c.fingerprints for c in claims} == {("kafka:cluster.id:Xk2qLmN0",)}
    assert {c.instance for c in claims} == {"events"}
    assert report.fingerprint_unavailable is None


def test_kafka_skips_local_broker_addresses() -> None:
    report = ConnectionClaimReport()
    metadata = _cluster(
        "Xk2qLmN0",
        _broker("kafka", 9092),
        _broker("127.0.0.1", 9092),
        _broker("10.0.0.7", 9092),
    )

    claims = build_kafka_connection_claims(
        _kafka_config("localhost:9092,b1.internal:9092"), metadata, report
    )

    # A single-label host is claimed: it names one broker on a corporate network.
    assert sorted(c.key.namespace for c in claims) == [
        "kafka://10.0.0.7:9092",
        "kafka://b1.internal:9092",
        "kafka://kafka:9092",
    ]
    assert sorted(report.addresses_not_claimed) == [
        "kafka://127.0.0.1:9092",
        "kafka://localhost:9092",
    ]
    assert report.claims_skipped is None


def test_kafka_claims_a_broker_that_advertises_an_ipv6_host() -> None:
    report = ConnectionClaimReport()
    metadata = _cluster("Xk2qLmN0", _broker("2001:db8::5", 9092))

    claims = build_kafka_connection_claims(
        _kafka_config("b1.internal:9092"), metadata, report
    )

    assert sorted(c.key.namespace for c in claims) == [
        "kafka://[2001:db8::5]:9092",
        "kafka://b1.internal:9092",
    ]
    assert report.claims_incomplete is None


def test_kafka_claims_an_unbracketed_ipv6_bootstrap_address_as_the_client_reads_it() -> (
    None
):
    # librdkafka reads an unbracketed entry with several colons as one IPv6 host on the
    # default port, so that is the server this recipe connects to and claims.
    report = ConnectionClaimReport()

    claims = build_kafka_connection_claims(
        _kafka_config("2001:db8::5:9092"), _cluster("Xk2qLmN0"), report
    )

    assert [c.key.namespace for c in claims] == ["kafka://[2001:db8::5:9092]:9092"]
    assert report.claims_incomplete is None


@pytest.mark.parametrize(
    "bootstrap, namespace",
    [
        ("[2001:db8::5]:19092", "kafka://[2001:db8::5]:19092"),
        ("2001:db8::abcd", "kafka://[2001:db8::abcd]:9092"),
    ],
)
def test_kafka_claims_an_ipv6_bootstrap_entry_in_each_form_the_client_reads(
    bootstrap: str, namespace: str
) -> None:
    report = ConnectionClaimReport()

    claims = build_kafka_connection_claims(
        _kafka_config(bootstrap), _cluster("Xk2qLmN0"), report
    )

    assert [c.key.namespace for c in claims] == [namespace]
    assert report.claims_incomplete is None


def test_kafka_claims_the_bootstrap_the_consumer_uses() -> None:
    # consumer_config overrides connection.bootstrap for the consumer, so the claim
    # follows it: the fingerprint read is that cluster's.
    report = ConnectionClaimReport()
    config = KafkaSourceConfig.model_validate(
        {
            "connection": {
                "bootstrap": "old.internal:9092",
                "consumer_config": {"bootstrap.servers": "new.internal:9092"},
            },
            "platform_instance": "events",
        }
    )

    claims = build_kafka_connection_claims(config, _cluster("Xk2qLmN0"), report)

    assert [c.key.namespace for c in claims] == ["kafka://new.internal:9092"]


def _kafka_config_with(consumer_config: Dict[str, str]) -> KafkaSourceConfig:
    return KafkaSourceConfig.model_validate(
        {
            "connection": {
                "bootstrap": "old.internal:9092",
                "consumer_config": consumer_config,
            },
            "platform_instance": "events",
        }
    )


def test_kafka_claims_the_metadata_broker_list_alias() -> None:
    # librdkafka reads metadata.broker.list as bootstrap.servers, and the consumer
    # sets it after connection.bootstrap, so it is the cluster the run reads.
    report = ConnectionClaimReport()
    config = _kafka_config_with({"metadata.broker.list": "alias.internal:9092"})

    claims = build_kafka_connection_claims(config, _cluster("Xk2qLmN0"), report)

    assert [c.key.namespace for c in claims] == ["kafka://alias.internal:9092"]


def test_kafka_claims_the_bootstrap_spelling_the_consumer_sets_last() -> None:
    # bootstrap.servers keeps its place first in the consumer's settings even when
    # consumer_config repeats it, so the alias set after it wins.
    report = ConnectionClaimReport()
    config = _kafka_config_with(
        {
            "metadata.broker.list": "alias.internal:9092",
            "bootstrap.servers": "override.internal:9092",
        }
    )

    claims = build_kafka_connection_claims(config, _cluster("Xk2qLmN0"), report)

    assert [c.key.namespace for c in claims] == ["kafka://alias.internal:9092"]


def test_kafka_drops_a_seed_the_client_cannot_read_and_keeps_the_rest() -> None:
    report = ConnectionClaimReport()
    config = _kafka_config_with(
        {"bootstrap.servers": "b1.internal:9092,[2001:db8::65535]:9092"}
    )
    metadata = _cluster("Xk2qLmN0", _broker("b2.internal", 9092))

    claims = build_kafka_connection_claims(config, metadata, report)

    assert sorted(c.key.namespace for c in claims) == [
        "kafka://b1.internal:9092",
        "kafka://b2.internal:9092",
    ]
    assert report.claims_incomplete is not None


def test_kafka_does_not_claim_broker_9092_for_an_empty_port() -> None:
    # librdkafka reads "broker:" as port 0 and fails to connect, so the run's
    # fingerprint is valid-seed's cluster: claiming broker:9092 would name a server
    # the run never reached. The entry also ends the list the claims read.
    report = ConnectionClaimReport()
    config = _kafka_config_with({"bootstrap.servers": "broker:,valid-seed:9092"})

    claims = build_kafka_connection_claims(config, _cluster("Xk2qLmN0"), report)

    assert claims == []
    assert report.claims_incomplete is not None


@pytest.mark.parametrize(
    "rest",
    [
        "broker:,other.internal:9092",  # a seed the parser rejects
        "PLAINTEXT:// other.internal:9092",  # a space after a matching prefix
        "bad\x00:9092,other.internal:9092",  # librdkafka ignores what follows a NUL
    ],
)
def test_kafka_claims_nothing_after_a_seed_not_in_the_strict_form(rest: str) -> None:
    # Claims read only the strict form, so they can claim less than the client
    # uses but never a server it reads differently or never adds.
    report = ConnectionClaimReport()
    config = _kafka_config_with({"bootstrap.servers": f"good.internal:9092,{rest}"})

    claims = build_kafka_connection_claims(config, _cluster("Xk2qLmN0"), report)

    assert [c.key.namespace for c in claims] == ["kafka://good.internal:9092"]
    assert report.claims_incomplete is not None


def test_kafka_reads_no_prefix_when_the_protocol_setting_is_not_a_plain_name() -> None:
    # librdkafka trims the setting before comparing; the claims don't guess.
    report = ConnectionClaimReport()
    config = _kafka_config_with(
        {
            "bootstrap.servers": "good.internal:9092,PLAINTEXT://other.internal:9092",
            "security.protocol": "plaintext\t",
        }
    )

    claims = build_kafka_connection_claims(config, _cluster("Xk2qLmN0"), report)

    assert [c.key.namespace for c in claims] == ["kafka://good.internal:9092"]
    assert report.claims_incomplete is not None


def test_kafka_drops_a_seed_with_whitespace_the_client_keeps() -> None:
    # librdkafka skips spaces before an entry but keeps them after the host or port,
    # so "b2.internal:9092 " is not the server b2.internal:9092.
    report = ConnectionClaimReport()
    config = _kafka_config_with(
        {"bootstrap.servers": "valid-seed:9092, b2.internal:9092 ,b3.internal :9092"}
    )

    claims = build_kafka_connection_claims(config, _cluster("Xk2qLmN0"), report)

    assert [c.key.namespace for c in claims] == ["kafka://valid-seed:9092"]
    assert report.claims_incomplete is not None


def test_kafka_claims_a_seed_after_a_comma_and_space() -> None:
    report = ConnectionClaimReport()
    config = _kafka_config_with(
        {"bootstrap.servers": "b1.internal:9092, b2.internal:9092"}
    )

    claims = build_kafka_connection_claims(config, _cluster("Xk2qLmN0"), report)

    assert [c.key.namespace for c in claims] == [
        "kafka://b1.internal:9092",
        "kafka://b2.internal:9092",
    ]
    assert report.claims_incomplete is None


@pytest.mark.parametrize(
    "other",
    [
        "\tother.internal:9092",  # librdkafka skips only ASCII spaces after a comma
        "other.internal:\uff19\uff10\uff19\uff12",  # non-ASCII digits: port 0
        "other.internal:0",  # an explicit port 0 is not the default
        "other.internal:65536",
    ],
)
def test_kafka_drops_a_seed_the_client_does_not_connect_to(other: str) -> None:
    report = ConnectionClaimReport()
    config = _kafka_config_with({"bootstrap.servers": f"good.internal:9092,{other}"})

    claims = build_kafka_connection_claims(config, _cluster("Xk2qLmN0"), report)

    assert [c.key.namespace for c in claims] == ["kafka://good.internal:9092"]
    assert report.claims_incomplete is not None


def test_kafka_stops_at_a_seed_whose_protocol_the_consumer_does_not_use() -> None:
    # librdkafka stops reading the list at such an entry, so the seeds after it are
    # never tried and must not be claimed with the cluster's fingerprint.
    report = ConnectionClaimReport()
    config = _kafka_config_with(
        {
            "bootstrap.servers": "good.internal:9092,SSL://bad.internal:9092,other.internal:9092"
        }
    )

    claims = build_kafka_connection_claims(config, _cluster("Xk2qLmN0"), report)

    assert [c.key.namespace for c in claims] == ["kafka://good.internal:9092"]
    assert report.claims_incomplete is not None


def test_kafka_reads_a_seed_whose_protocol_the_consumer_uses() -> None:
    report = ConnectionClaimReport()
    config = _kafka_config_with(
        {
            "bootstrap.servers": "SASL_SSL://good.internal:9093,other.internal:9093",
            "security.protocol": "sasl_ssl",
        }
    )

    claims = build_kafka_connection_claims(config, _cluster("Xk2qLmN0"), report)

    assert [c.key.namespace for c in claims] == [
        "kafka://good.internal:9093",
        "kafka://other.internal:9093",
    ]
    assert report.claims_incomplete is None


def test_kafka_claims_a_broker_named_jdbc_under_its_own_name() -> None:
    # The key is built from the parsed host and port, so the shared normalizer's
    # jdbc: handling never reads "jdbc" as a URL prefix.
    report = ConnectionClaimReport()
    metadata = _cluster("Xk2qLmN0", _broker("jdbc", 9093))

    claims = build_kafka_connection_claims(_kafka_config("jdbc:9092"), metadata, report)

    assert sorted(c.key.namespace for c in claims) == [
        "kafka://jdbc:9092",
        "kafka://jdbc:9093",
    ]


def test_kafka_claims_nothing_after_a_seed_longer_than_the_client_reads() -> None:
    # librdkafka cuts host:port at 255 bytes, so it would connect on another port.
    report = ConnectionClaimReport()
    long_host = "b" * 245 + ".internal"
    config = _kafka_config_with(
        {
            "bootstrap.servers": f"good.internal:9092,{long_host}:19092,other.internal:9092"
        }
    )

    claims = build_kafka_connection_claims(config, _cluster("Xk2qLmN0"), report)

    assert [c.key.namespace for c in claims] == ["kafka://good.internal:9092"]
    assert report.claims_incomplete is not None


@pytest.mark.parametrize(
    ("last_label", "claimed"),
    [("d" * 58, True), ("d" * 59, False)],
    ids=["255-bytes-with-default-port", "256-bytes-with-default-port"],
)
def test_kafka_counts_the_default_port_against_the_client_limit(
    last_label: str, claimed: bool
) -> None:
    # A seed with no port reaches librdkafka as host:9092, and that is what it cuts at
    # 255 bytes; a 251-byte host would connect on port 909.
    host = ".".join(["a" * 63, "b" * 63, "c" * 63, last_label])
    report = ConnectionClaimReport()
    config = _kafka_config_with({"bootstrap.servers": f"good.internal:9092,{host}"})

    claims = build_kafka_connection_claims(config, _cluster("Xk2qLmN0"), report)

    namespaces = sorted(c.key.namespace for c in claims)
    if claimed:
        assert namespaces == sorted(
            ["kafka://good.internal:9092", f"kafka://{host}:9092"]
        )
        assert report.claims_incomplete is None
    else:
        assert namespaces == ["kafka://good.internal:9092"]
        assert report.claims_incomplete is not None


@pytest.mark.parametrize(
    "setting",
    [
        {"client.dns.lookup": "resolve_canonical_bootstrap_servers_only"},
        {"broker.address.family": "v4"},
    ],
)
def test_kafka_claims_no_seed_when_the_client_resolves_seeds_differently(
    setting: Dict[str, str],
) -> None:
    # The client may connect to another name for a seed, or skip it, so only the
    # brokers the cluster advertises are claimed.
    report = ConnectionClaimReport()
    config = _kafka_config_with({"bootstrap.servers": "seed.internal:9092", **setting})
    metadata = _cluster("Xk2qLmN0", _broker("b1.internal", 9092))

    claims = build_kafka_connection_claims(config, metadata, report)

    assert [c.key.namespace for c in claims] == ["kafka://b1.internal:9092"]
    # The setting holds on every run, so the run is complete: marking it incomplete
    # would stop this recipe from ever releasing a broker that left the cluster.
    assert report.claims_incomplete is None
    assert list(report.addresses_not_claimed) == ["kafka://seed.internal:9092"]


def test_kafka_claims_seeds_with_the_default_resolution_settings() -> None:
    report = ConnectionClaimReport()
    config = _kafka_config_with(
        {
            "bootstrap.servers": "seed.internal:9092",
            "client.dns.lookup": "use_all_dns_ips",
            "broker.address.family": "any",
        }
    )

    claims = build_kafka_connection_claims(config, _cluster("Xk2qLmN0"), report)

    assert [c.key.namespace for c in claims] == ["kafka://seed.internal:9092"]
    assert report.claims_incomplete is None


def test_kafka_marks_the_run_incomplete_when_a_broker_has_no_key() -> None:
    # A broker the run cannot key is a key it did not present: releasing on this run
    # would take that broker's claim away from the cluster.
    report = ConnectionClaimReport()
    metadata = _cluster("Xk2qLmN0", _broker("not a host", 9092))

    build_kafka_connection_claims(_kafka_config("b1.internal:9092"), metadata, report)

    assert report.claims_incomplete is not None


def test_kafka_without_a_cluster_id_claims_without_a_fingerprint() -> None:
    report = ConnectionClaimReport()

    [claim] = build_kafka_connection_claims(
        _kafka_config("b1.internal:9092"), _cluster(None), report
    )

    assert claim.fingerprints == ()
    assert report.fingerprint_unavailable is not None


def _glue_source(catalog_id: Optional[str]) -> GlueSource:
    config = GlueSourceConfig(
        aws_region="eu-west-1",
        catalog_id=catalog_id,
        platform_instance="lake",
        extract_transforms=False,
    )
    source = GlueSource(
        config=config, ctx=PipelineContext(run_id="t", pipeline_name="glue-lake")
    )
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


@pytest.mark.parametrize("catalog_id", ["123456789012", None])
def test_glue_claims_a_mapped_catalog_as_its_tables_are_emitted(
    catalog_id: Optional[str],
) -> None:
    # The catalog is mapped to another instance and env than the recipe's own. Without
    # catalog_id, the recipe ingests the catalog of the account STS reports.
    source = GlueSource(
        config=GlueSourceConfig(
            aws_region="eu-west-1",
            catalog_id=catalog_id,
            platform_instance="ingestion_lake",
            catalog_to_platform_instance={
                "arn:aws:glue:eu-west-1:123456789012": {
                    "platform_instance": "owner_lake",
                    "env": "DEV",
                }
            },
            extract_transforms=False,
        ),
        ctx=PipelineContext(run_id="t"),
    )
    sts = MagicMock(**{"get_caller_identity.return_value": {"Account": "123456789012"}})
    with patch.object(GlueSourceConfig, "get_sts_client", return_value=sts):
        [claim] = source._build_catalog_claims()
    table = {
        "Name": "orders",
        "DatabaseName": "sales",
        "CatalogId": "123456789012",
        "StorageDescriptor": {"Columns": [{"Name": "id", "Type": "int"}]},
    }

    emitted = {
        wu.metadata.entityUrn
        for wu in source._gen_table_wu(table)
        if isinstance(wu.metadata, MetadataChangeProposalWrapper)
        and wu.metadata.entityUrn
        and wu.metadata.entityUrn.startswith("urn:li:dataset:")
    }

    assert claim.key.namespace == "glue://eu-west-1:123456789012"
    assert claim.env is not None
    assert emitted == {
        make_dataset_urn_with_platform_instance(
            platform="glue",
            name="sales.orders",
            platform_instance=claim.instance,
            env=claim.env,
        )
    }
    assert (claim.instance, claim.env) == ("owner_lake", "DEV")


def test_glue_keeps_its_claim_when_the_account_cannot_be_read() -> None:
    graph = _FakeGraph()

    def run(sts: MagicMock) -> GlueSource:
        source = _glue_source(catalog_id=None)
        source.ctx = PipelineContext(run_id="t", pipeline_name="glue-lake")
        source.ctx.graph = graph  # type: ignore[assignment]
        with patch.object(GlueSourceConfig, "get_sts_client", return_value=sts):
            claim_platform_instance_connections(
                source.ctx,
                source.report,
                source._build_catalog_claims,
                "Glue catalog",
                enabled=True,
            )
        return source

    run(MagicMock(**{"get_caller_identity.return_value": {"Account": "123456789012"}}))
    failed = run(
        MagicMock(**{"get_caller_identity.side_effect": Exception("throttled")})
    )

    # The failed run reports itself incomplete, so the server releases nothing.
    assert [run.complete for run in graph.runs] == [True, False]
    assert graph.runs[0].pipeline == "glue-lake"
    assert failed.report.platform_instance_claims.claims_incomplete is not None


@pytest.mark.parametrize("failure", ["build", "graph"])
def test_a_failed_claim_does_not_stop_ingestion(failure: str) -> None:
    source = _glue_source(catalog_id="123456789012")
    build = MagicMock(side_effect=RuntimeError("boom"))
    graph = MagicMock(
        **{"report_platform_instance_claims.side_effect": RuntimeError("boom")}
    )
    if failure == "build":
        source._build_catalog_claims = build  # type: ignore[method-assign]
    else:
        source.ctx.graph = graph  # type: ignore[assignment]
    database = {"Name": "sales", "CatalogId": "123456789012"}
    with patch.object(
        GlueSource, "get_all_databases_and_tables", return_value=([database], [])
    ):
        workunits = list(source.get_workunits_internal())

    assert workunits
    claims = source.report.platform_instance_claims
    assert claims.claims_failed
    assert claims.claims_skipped is None
    if failure == "build":
        build.assert_called_once()
    else:
        graph.report_platform_instance_claims.assert_called_once()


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


def _claim(
    source: Union[UnityCatalogSource, RedshiftSource],
    build: Callable[[], Sequence[ConnectionClaim]],
    name: str,
) -> None:
    claim_platform_instance_connections(
        source.ctx, source.report, build, name, enabled=True
    )


def _unity_proxy(read_metastore: MagicMock) -> UnityCatalogApiProxy:
    """The real proxy over a stub SDK client: a bare mock of the proxy would accept a
    method that it no longer has."""
    client = MagicMock()
    client.metastores.summary = read_metastore
    return UnityCatalogApiProxy(client, report=UnityCatalogReport())


def test_unity_claims_the_workspace_with_the_metastore_id(
    unity_source: UnityCatalogSource,
) -> None:
    unity_source.unity_catalog_api_proxy = _unity_proxy(
        MagicMock(return_value=MagicMock(metastore_id="MS-1"))
    )

    _claim(unity_source, unity_source._build_workspace_claims, "Databricks workspace")

    graph = unity_source.ctx.graph
    assert isinstance(graph, _FakeGraph)
    info = _stored(graph)["databricks://adb-1234.azuredatabricks.net"]
    assert list(info.fingerprints) == ["databricks:metastore:ms-1"]
    assert graph.runs[-1].pipeline == "uc-prod"


def test_unity_claims_the_workspace_when_the_metastore_cannot_be_read(
    unity_source: UnityCatalogSource,
) -> None:
    unity_source.unity_catalog_api_proxy = _unity_proxy(
        MagicMock(side_effect=RuntimeError("PERMISSION_DENIED"))
    )

    _claim(unity_source, unity_source._build_workspace_claims, "Databricks workspace")

    graph = unity_source.ctx.graph
    assert isinstance(graph, _FakeGraph)
    assert (
        list(_stored(graph)["databricks://adb-1234.azuredatabricks.net"].fingerprints)
        == []
    )
    claims = unity_source.report.platform_instance_claims
    assert claims.fingerprint_unavailable is not None


def _redshift_source() -> RedshiftSource:
    config = RedshiftConfig.model_validate(
        {
            "host_port": "main.abc123xyz.us-east-1.redshift.amazonaws.com:5439",
            "database": "dev",
            "platform_instance": "main",
        }
    )
    source = RedshiftSource(
        config, ctx=PipelineContext(run_id="t", pipeline_name="redshift-main")
    )
    source.ctx.graph = _FakeGraph()  # type: ignore[assignment]
    return source


def test_redshift_reads_its_namespace_id_on_a_connection_of_its_own() -> None:
    source = _redshift_source()
    connection = MagicMock()
    connection.cursor.return_value.fetchone.return_value = ("NS-1",)

    with patch.object(
        RedshiftSource, "get_redshift_connection", return_value=connection
    ):
        _claim(source, source._build_connection_claims, "Redshift")

    connection.close.assert_called_once()
    graph = source.ctx.graph
    assert isinstance(graph, _FakeGraph)
    stored = _stored(graph)
    # The account-unique endpoint, and the cluster.region form OpenLineage reports.
    assert set(stored) == {
        "redshift://main.abc123xyz.us-east-1.redshift.amazonaws.com:5439",
        "redshift://main.us-east-1:5439",
    }
    assert all(
        list(info.fingerprints) == ["redshift:namespace:ns-1"]
        for info in stored.values()
    )


def test_redshift_claims_the_host_port_it_connects_to_not_sqlalchemy_uri() -> None:
    # The Redshift source connects to host_port and ignores sqlalchemy_uri, so the
    # namespace id it reads belongs to the host_port server.
    config = RedshiftConfig.model_validate(
        {
            "host_port": "main.abc123xyz.us-east-1.redshift.amazonaws.com:5439",
            "sqlalchemy_uri": "redshift+redshift_connector://u:p@other.example.com:5439/dev",
            "database": "dev",
            "platform_instance": "main",
        }
    )
    source = RedshiftSource(
        config, ctx=PipelineContext(run_id="t", pipeline_name="redshift-main")
    )
    source.ctx.graph = _FakeGraph()  # type: ignore[assignment]
    connection = MagicMock()
    connection.cursor.return_value.fetchone.return_value = ("NS-1",)

    with patch.object(
        RedshiftSource, "get_redshift_connection", return_value=connection
    ):
        _claim(source, source._build_connection_claims, "Redshift")

    graph = source.ctx.graph
    assert isinstance(graph, _FakeGraph)
    assert set(_stored(graph)) == {
        "redshift://main.abc123xyz.us-east-1.redshift.amazonaws.com:5439",
        "redshift://main.us-east-1:5439",
    }


def test_redshift_claims_without_a_namespace_id_when_the_query_fails() -> None:
    source = _redshift_source()
    connection = MagicMock()
    connection.cursor.return_value.execute.side_effect = RuntimeError("denied")

    with patch.object(
        RedshiftSource, "get_redshift_connection", return_value=connection
    ):
        _claim(source, source._build_connection_claims, "Redshift")

    connection.close.assert_called_once()
    graph = source.ctx.graph
    assert isinstance(graph, _FakeGraph)
    assert list(_stored(graph)["redshift://main.us-east-1:5439"].fingerprints) == []
    assert source.report.platform_instance_claims.fingerprint_unavailable is not None


def _athena_source(
    role_arn: Optional[str] = None,
    region: str = "eu-west-1",
    catalog_name: str = "awsdatacatalog",
    platform_instance: Optional[str] = "analytics",
) -> AthenaSource:
    config = AthenaConfig(
        aws_region=region,
        catalog_name=catalog_name,
        aws_role_arn=role_arn,
        query_result_location="s3://results/",
        work_group="primary",
        platform_instance=platform_instance,
    )
    source = AthenaSource(
        config=config, ctx=PipelineContext(run_id="t", pipeline_name="athena-analytics")
    )
    source.ctx.graph = _FakeGraph()  # type: ignore[assignment]
    return source


def _athena_claims(
    source: AthenaSource, inspector: Optional[MagicMock] = None
) -> Dict[str, ConnectionClaim]:
    source._claim_platform_instance_connections(inspector)  # type: ignore[arg-type]
    graph = source.ctx.graph
    assert isinstance(graph, _FakeGraph)
    return _stored(graph)


def test_athena_claims_its_account_and_the_region_endpoint() -> None:
    # The ARN key is what a consumer with an Athena ARN builds; the endpoint key is what
    # one with only a JDBC URL or OpenLineage namespace builds.
    source = _athena_source(role_arn="arn:aws:iam::123456789012:role/ingest")

    stored = _athena_claims(source)

    assert set(stored) == {
        "athena://eu-west-1:123456789012",
        "athena://athena.eu-west-1.amazonaws.com",
    }
    for claim in stored.values():
        assert claim.instance == "analytics"
        assert list(claim.fingerprints) == ["aws:account:123456789012"]


def test_athena_reads_the_account_from_sts_without_a_role() -> None:
    source = _athena_source()

    with patch.object(AthenaSource, "_read_account_id", return_value="210987654321"):
        stored = _athena_claims(source)

    assert "athena://eu-west-1:210987654321" in stored


def _athena_inspector(
    account: str,
    region_name: Optional[str] = None,
    catalog_name: Optional[str] = None,
) -> MagicMock:
    sts = MagicMock(**{"get_caller_identity.return_value": {"Account": account}})
    athena_connection = MagicMock(spec=AthenaConnection)
    athena_connection.region_name = region_name
    athena_connection.catalog_name = catalog_name
    athena_connection.session.region_name = None
    athena_connection.session.client.return_value = sts
    inspector = MagicMock()
    inspector.bind = MagicMock(spec=Connection)
    inspector.bind.connection.dbapi_connection = athena_connection
    return inspector


def test_athena_claims_the_region_its_connection_queries_in() -> None:
    # options.connect_args.region_name overrides aws_region for the queries.
    source = _athena_source(region="us-east-1")

    stored = _athena_claims(source, _athena_inspector("123456789012", "us-west-2"))

    assert set(stored) == {
        "athena://us-west-2:123456789012",
        "athena://athena.us-west-2.amazonaws.com",
    }


def test_athena_claims_the_china_endpoint_under_its_own_suffix() -> None:
    source = _athena_source(
        role_arn="arn:aws-cn:iam::123456789012:role/ingest", region="cn-north-1"
    )

    stored = _athena_claims(source)

    assert "athena://athena.cn-north-1.amazonaws.com.cn" in stored


def test_athena_on_an_s3_tables_catalog_claims_nothing() -> None:
    # Its platform instance defaults to the catalog name, which does not name the account.
    source = _athena_source(
        role_arn="arn:aws:iam::123456789012:role/ingest",
        catalog_name="s3tablescatalog/my-bucket",
    )

    stored = _athena_claims(source)

    assert stored == {}
    assert source.report.platform_instance_claims.claims_skipped is not None


def test_athena_on_an_s3_tables_catalog_from_connect_args_claims_nothing() -> None:
    # options.connect_args.catalog_name overrides catalog_name for the queries.
    source = _athena_source()

    stored = _athena_claims(
        source,
        _athena_inspector("123456789012", catalog_name="s3tablescatalog/my-bucket"),
    )

    assert stored == {}
    assert source.report.platform_instance_claims.claims_skipped is not None


def test_athena_with_an_s3_tables_recipe_catalog_claims_nothing_on_another() -> None:
    # The recipe's S3 Tables catalog became its platform_instance; connect_args then
    # points the queries at the account's Glue catalog. That instance names a bucket,
    # so it must not be claimed for the account.
    source = _athena_source(
        catalog_name="s3tablescatalog/my-bucket", platform_instance=None
    )
    assert source.config.platform_instance == "s3tablescatalog/my-bucket"

    stored = _athena_claims(
        source, _athena_inspector("123456789012", catalog_name="AwsDataCatalog")
    )

    assert stored == {}


def test_athena_claims_the_account_its_connection_session_reads_from() -> None:
    # The role comes from connect_args, not aws_role_arn: only the session PyAthena opened
    # knows which account the tables are read from.
    source = _athena_source(role_arn="arn:aws:iam::123456789012:role/ingest")
    stored = _athena_claims(source, _athena_inspector("333333333333"))

    assert "athena://eu-west-1:333333333333" in stored
    assert "athena://eu-west-1:123456789012" not in stored


def test_athena_claims_nothing_when_the_account_cannot_be_read() -> None:
    # A claim on the shared endpoint alone could not be told apart from another
    # account's, so nothing is claimed and the run says why.
    source = _athena_source()

    with patch.object(
        AthenaSource, "_read_account_id", side_effect=Exception("no credentials")
    ):
        stored = _athena_claims(source)

    assert stored == {}
    assert source.report.platform_instance_claims.claims_incomplete is not None


def test_two_accounts_in_a_region_report_the_endpoint_with_their_own_account() -> None:
    # Each run names its own account as the endpoint's server, which is what lets the
    # server tell two accounts behind one region endpoint apart and turn the claim off.
    graph = _FakeGraph()
    for account, instance, pipeline in [
        ("111111111111", "finance", "athena-finance"),
        ("222222222222", "marketing", "athena-marketing"),
    ]:
        source = AthenaSource(
            config=AthenaConfig(
                aws_region="eu-west-1",
                aws_role_arn=f"arn:aws:iam::{account}:role/ingest",
                query_result_location="s3://results/",
                work_group="primary",
                platform_instance=instance,
            ),
            ctx=PipelineContext(run_id="t", pipeline_name=pipeline),
        )
        source.ctx.graph = graph  # type: ignore[assignment]
        source._claim_platform_instance_connections()

    endpoint = "athena://athena.eu-west-1.amazonaws.com"
    reported = [
        {claim.key.namespace: claim for claim in run.claims} for run in graph.runs
    ]
    assert reported[0]["athena://eu-west-1:111111111111"].instance == "finance"
    assert reported[1]["athena://eu-west-1:222222222222"].instance == "marketing"
    assert [list(claims[endpoint].fingerprints) for claims in reported] == [
        ["aws:account:111111111111"],
        ["aws:account:222222222222"],
    ]
