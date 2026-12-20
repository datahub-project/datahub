"""Connection claims for a Kafka cluster: every broker address a client may list."""

from typing import Dict, List, Optional, Tuple

from confluent_kafka.admin import ClusterMetadata

from datahub.configuration.kafka import (
    KAFKA_DEFAULT_PORT,
    parse_kafka_bootstrap_entry,
)
from datahub.ingestion.connection_registry.claims import (
    ConnectionClaim,
    ConnectionClaimReport,
    drop_local_addresses,
    make_fingerprint,
)
from datahub.ingestion.connection_registry.namespace import make_connection_key
from datahub.ingestion.source.kafka.kafka_config import (
    KafkaSourceConfig,
    kafka_consumer_settings,
)

# librdkafka reads both names as one setting, and the one set last wins.
_BOOTSTRAP_SETTINGS = ("bootstrap.servers", "metadata.broker.list")


def build_kafka_connection_claims(
    config: KafkaSourceConfig,
    metadata: ClusterMetadata,
    report: ConnectionClaimReport,
) -> List[ConnectionClaim]:
    """One claim per broker: the bootstrap servers this recipe lists and every broker
    the cluster advertises. A producer or consumer job may list any of them, and looks
    each one up. Local addresses (localhost, loopback IPs) are not claimed."""
    settings = kafka_consumer_settings(config.connection)
    protocol = str(settings.get("security.protocol", "plaintext")).lower()
    addresses = []
    for entry in _effective_bootstrap(config).split(","):
        scheme, sep, rest = entry.lstrip(" ").partition("://")
        if sep:
            if scheme.lower() != protocol:
                # librdkafka stops reading the list here, so the seeds after this
                # one are never tried and their keys are not this run's to claim.
                report.claims_incomplete = report.claims_incomplete or (
                    f"The bootstrap entry {entry.strip()!r} names a protocol the "
                    "consumer does not use, so the entries after it were not "
                    "claimed and no claim was released."
                )
                break
            entry = rest
        address = _bootstrap_address(entry)
        if address is None:
            # Not presenting this seed's key would release its claim on this run.
            if not report.claims_incomplete:
                report.claims_incomplete = (
                    f"The bootstrap entry {entry.strip()!r} could not be read, so "
                    "no claim was released."
                )
            continue
        addresses.append(address)
    addresses.extend(
        _broker_address(broker.host, broker.port)
        for broker in metadata.brokers.values()
    )
    fingerprints: Tuple[str, ...] = ()
    if metadata.cluster_id:
        # Cluster ids are case-sensitive base64, so this fingerprint keeps its case.
        fingerprints = (
            make_fingerprint("kafka:cluster.id", metadata.cluster_id, keep_case=True),
        )
    else:
        report.fingerprint_unavailable = (
            "The cluster reported no cluster.id (brokers older than Kafka 0.10.1, or "
            "a proxy in front of them), so the claim has no fingerprint."
        )
    claims: Dict[str, ConnectionClaim] = {}
    for address in addresses:
        key = make_connection_key(address, platform="kafka")
        if key is None:
            # Not presenting a broker's key would release its claim on this run.
            if not report.claims_incomplete:
                report.claims_incomplete = (
                    f"The broker address {address!r} could not be read, so no claim "
                    "was released."
                )
            continue
        if key.id not in claims:
            claims[key.id] = ConnectionClaim(
                key=key,
                instance=config.platform_instance,
                env=config.env,
                fingerprints=fingerprints,
            )
    return drop_local_addresses(list(claims.values()), report)


def _broker_address(host: Optional[str], port: int) -> str:
    """host:port, with an IPv6 host bracketed so its port stays readable."""
    # confluent_kafka declares the host as None until librdkafka fills it in; a
    # missing host gives an address with no key, which marks the run incomplete.
    host = host or ""
    if ":" in host and not host.startswith("["):
        return f"[{host}]:{port}"
    return f"{host}:{port}"


def _effective_bootstrap(config: KafkaSourceConfig) -> str:
    """The bootstrap list the consumer connects with, so the claim names the cluster
    whose metadata and fingerprint this run reads: consumer_config can replace
    connection.bootstrap under either name librdkafka accepts."""
    bootstrap = config.connection.bootstrap
    for name, value in kafka_consumer_settings(config.connection).items():
        if name in _BOOTSTRAP_SETTINGS:
            bootstrap = str(value)
    return bootstrap


def _bootstrap_address(entry: str) -> Optional[str]:
    """A bootstrap entry as the Kafka client reads it, or None for one it can't read."""
    try:
        host, port = parse_kafka_bootstrap_entry(entry)
    except ValueError:
        return None
    if ":" in host:
        return _broker_address(host, KAFKA_DEFAULT_PORT if port is None else port)
    return host if port is None else f"{host}:{port}"
