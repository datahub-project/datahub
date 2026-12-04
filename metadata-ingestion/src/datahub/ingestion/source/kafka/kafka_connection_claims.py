"""Connection claims for a Kafka cluster: every broker address a client may list."""

from typing import Dict, List

from confluent_kafka.admin import ClusterMetadata

from datahub.ingestion.connection_registry.claims import ConnectionClaim
from datahub.ingestion.connection_registry.namespace import make_connection_key
from datahub.ingestion.source.kafka.kafka_config import KafkaSourceConfig


def build_kafka_connection_claims(
    config: KafkaSourceConfig, metadata: ClusterMetadata
) -> List[ConnectionClaim]:
    """One claim per broker: the bootstrap servers this recipe lists and every broker
    the cluster advertises. A producer or consumer job may list any of them, and looks
    each one up."""
    addresses = [a.strip() for a in config.connection.bootstrap.split(",")]
    addresses.extend(
        f"{broker.host}:{broker.port}" for broker in metadata.brokers.values()
    )
    # Cluster ids are case-sensitive base64, so this fingerprint keeps its case.
    fingerprints = (
        (f"kafka:cluster.id:{metadata.cluster_id}",) if metadata.cluster_id else ()
    )
    claims: Dict[str, ConnectionClaim] = {}
    for address in addresses:
        key = make_connection_key(address, platform="kafka")
        if key is not None and key.id not in claims:
            claims[key.id] = ConnectionClaim(
                key=key,
                instance=config.platform_instance,
                env=config.env,
                fingerprints=fingerprints,
            )
    return list(claims.values())
