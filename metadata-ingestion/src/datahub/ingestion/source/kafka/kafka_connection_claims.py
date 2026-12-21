"""Connection claims for a Kafka cluster: every broker address a client may list."""

from typing import Any, Dict, List, Optional, Tuple

from confluent_kafka.admin import ClusterMetadata

from datahub.configuration.kafka import (
    KAFKA_DEFAULT_PORT,
    parse_kafka_bootstrap_entry,
)
from datahub.ingestion.connection_registry.claim_report import ConnectionClaimReport
from datahub.ingestion.connection_registry.claims import (
    ConnectionClaim,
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
    protocol = _plain_protocol(settings)
    addresses = []
    seeds = _effective_bootstrap(config).split(",")
    altered = _seed_resolution_settings(settings)
    if altered:
        # The client may connect to another name for a seed, or skip one it can't
        # resolve, so only the brokers the cluster advertises are claimed. The setting
        # holds on every run, so the run is still complete: marking it incomplete would
        # stop this recipe from ever releasing a broker that left the cluster.
        for entry in seeds:
            entry = entry.strip(" ")
            if entry:
                report.addresses_not_claimed.append(f"kafka://{entry}")
        seeds = []
    for entry in seeds:
        # librdkafka skips spaces between entries and empty entries.
        entry = entry.lstrip(" ")
        if not entry:
            continue
        address = _strict_bootstrap_address(entry, protocol)
        if address is None:
            # Claims read only the strict form, and the first entry outside it ends
            # the list: a run can claim fewer seeds than the client tries, never one
            # the client reads differently or never adds. Not presenting the rest
            # would release their claims on this run.
            report.claims_incomplete = report.claims_incomplete or (
                f"The bootstrap entry {entry!r} is not host[:port] with an optional "
                "prefix for the consumer's protocol, so it and the entries after it "
                "were not claimed and no claim was released."
            )
            break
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
        # A full namespace, so the shared normalizer reads the parsed host and port
        # as they are (a host named "jdbc" is not a JDBC URL prefix).
        key = make_connection_key(f"kafka://{address}", platform="kafka")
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


def _plain_protocol(settings: Dict[str, Any]) -> Optional[str]:
    """security.protocol lowercased, or None when it is not a plain name: then no
    prefixed entry is read, rather than guessing how the client compares it."""
    protocol = str(settings.get("security.protocol", "plaintext"))
    if protocol.isascii() and protocol.replace("_", "").isalnum():
        return protocol.lower()
    return None


# librdkafka settings that change which address a bootstrap entry connects to, with
# the defaults under which an entry connects to the host it names.
_SEED_RESOLUTION_DEFAULTS = {
    "client.dns.lookup": "use_all_dns_ips",
    "broker.address.family": "any",
}

# librdkafka keeps at most this many bytes of an entry's host:port.
_MAX_ENTRY_BYTES = 255


def _seed_resolution_settings(settings: Dict[str, Any]) -> str:
    """The settings, as name=value, that change how bootstrap entries resolve."""
    return ", ".join(
        f"{name}={settings[name]}"
        for name, default in _SEED_RESOLUTION_DEFAULTS.items()
        if name in settings and str(settings[name]).lower() != default
    )


def _strict_bootstrap_address(entry: str, protocol: Optional[str]) -> Optional[str]:
    """The address an entry names in the strict form, or None: an optional prefix for
    the consumer's protocol, then host[:port] with no whitespace or control
    characters anywhere."""
    if any(c.isspace() or not c.isprintable() for c in entry):
        return None
    scheme, sep, rest = entry.partition("://")
    if sep:
        if protocol is None or scheme.lower() != protocol:
            return None
        entry = rest
    address = _bootstrap_address(entry)
    if (
        address is None
        or len(_as_the_client_renders(address).encode()) > _MAX_ENTRY_BYTES
    ):
        return None
    return address


def _as_the_client_renders(address: str) -> str:
    """host:port as librdkafka stores it, which its byte limit applies to. An address
    with a colon already carries its port (an IPv6 host comes back bracketed with
    one); any other gets the default port."""
    return address if ":" in address else f"{address}:{KAFKA_DEFAULT_PORT}"


def _bootstrap_address(entry: str) -> Optional[str]:
    """A bootstrap entry as the Kafka client reads it, or None for one it can't read."""
    try:
        host, port = parse_kafka_bootstrap_entry(entry)
    except ValueError:
        return None
    if ":" in host:
        return _broker_address(host, KAFKA_DEFAULT_PORT if port is None else port)
    return host if port is None else f"{host}:{port}"
