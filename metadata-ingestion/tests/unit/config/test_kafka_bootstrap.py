import pytest
from pydantic import ValidationError

from datahub.configuration.kafka import KafkaConsumerConnectionConfig


@pytest.mark.parametrize(
    "bootstrap",
    [
        "broker1:9092,broker2:9093",
        "broker1",
        "[2001:db8::5]:19092",
        "[2001:db8::5]",
        "2001:db8::abcd",
        # Accepted before the Kafka-specific parser existed; the sink, the emitter,
        # Actions and Airflow share this validator, so they stay accepted.
        "broker:9092\u00b2",
        "2001:db8::65535",
    ],
)
def test_bootstrap_accepts_what_the_kafka_client_reads(bootstrap: str) -> None:
    KafkaConsumerConnectionConfig.model_validate({"bootstrap": bootstrap})


@pytest.mark.parametrize(
    "bootstrap",
    [
        "[2001:db8::5",
        "[not-ipv6]:9092",
        "broker1:port",
        "bad host:9092",
        "broker :9092",
        # Rejected before the IPv6 forms were added, so still rejected: an empty
        # port, and entries with stray spaces.
        "broker:",
        "broker1:9092, broker2:9092",
        " broker1:9092",
        "[2001:db8::5]:",
    ],
)
def test_bootstrap_rejects_what_the_kafka_client_cannot_read(bootstrap: str) -> None:
    with pytest.raises(ValidationError):
        KafkaConsumerConnectionConfig.model_validate({"bootstrap": bootstrap})
