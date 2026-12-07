"""Connection claims for a Kafka cluster: every broker address a client may list."""

import ipaddress
from typing import Dict, List, Tuple
from urllib.parse import urlsplit

from confluent_kafka.admin import ClusterMetadata

from datahub.ingestion.connection_registry.claims import (
    ConnectionClaim,
    ConnectionClaimReport,
)
from datahub.ingestion.connection_registry.namespace import make_connection_key
from datahub.ingestion.source.kafka.kafka_config import KafkaSourceConfig


def build_kafka_connection_claims(
    config: KafkaSourceConfig,
    metadata: ClusterMetadata,
    report: ConnectionClaimReport,
) -> List[ConnectionClaim]:
    """One claim per broker: the bootstrap servers this recipe lists and every broker
    the cluster advertises. A producer or consumer job may list any of them, and looks
    each one up."""
    addresses = [a.strip() for a in config.connection.bootstrap.split(",")]
    addresses.extend(
        f"{broker.host}:{broker.port}" for broker in metadata.brokers.values()
    )
    fingerprints: Tuple[str, ...] = ()
    if metadata.cluster_id:
        # Cluster ids are case-sensitive base64, so this fingerprint keeps its case.
        fingerprints = (f"kafka:cluster.id:{metadata.cluster_id}",)
    else:
        report.fingerprint_unavailable = (
            "The cluster reported no cluster.id (brokers older than Kafka 0.10.1, or "
            "a proxy in front of them), so the claim has no fingerprint."
        )
    claims: Dict[str, ConnectionClaim] = {}
    skipped: List[str] = []
    for address in addresses:
        key = make_connection_key(address, platform="kafka")
        if key is None or key.id in claims:
            continue
        if not _names_one_cluster(key.namespace):
            skipped.append(key.namespace)
            continue
        claims[key.id] = ConnectionClaim(
            key=key,
            instance=config.platform_instance,
            env=config.env,
            fingerprints=fingerprints,
        )
    if skipped:
        report.claims_skipped = (
            "Not claimed, because these addresses name a different cluster on each "
            f"network (loopback or a single-label host): {', '.join(sorted(skipped))}"
        )
    return list(claims.values())


def _names_one_cluster(namespace: str) -> bool:
    """Whether an address means the same broker to every client. ``localhost:9092``
    and a container name like ``kafka:9092`` are reused by every local and
    docker-compose cluster; claiming them would point unrelated jobs at this
    cluster's instance."""
    host = urlsplit(namespace).hostname
    if not host:
        return False
    try:
        ip = ipaddress.ip_address(host)
    except ValueError:
        return "." in host and host != "localhost" and not host.endswith(".localhost")
    return not (ip.is_loopback or ip.is_unspecified)
