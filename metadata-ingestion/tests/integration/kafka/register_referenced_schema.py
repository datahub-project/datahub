"""Register an Avro topic schema that uses a referenced record twice.

The referenced record is registered under its own subject and the topic's value
schema names it through a schema reference, once by full name and once by the
short name the registry keeps for a type in the root's namespace.
"""

import json
from argparse import ArgumentParser

from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka.schema_registry import (
    Schema,
    SchemaReference,
    SchemaRegistryClient,
)

TOPIC = "referenced_record_topic"
ADDRESS_SUBJECT = "io.acryl.Address"

ADDRESS = {
    "type": "record",
    "name": "Address",
    "namespace": "io.acryl",
    "doc": "A postal address.",
    "fields": [
        {"name": "street", "type": "string"},
        {"name": "city", "type": "string"},
    ],
}

CUSTOMER = {
    "type": "record",
    "name": "Customer",
    "namespace": "io.acryl",
    "doc": "A customer with a billing and a shipping address.",
    "fields": [
        {"name": "id", "type": "long"},
        {"name": "billing", "type": "io.acryl.Address"},
        {"name": "shipping", "type": "Address"},
    ],
}


def main() -> None:
    parser = ArgumentParser()
    parser.add_argument("--bootstrap-servers", required=True)
    parser.add_argument("--schema-registry", required=True)
    args = parser.parse_args()

    registry = SchemaRegistryClient({"url": args.schema_registry})
    address = Schema(json.dumps(ADDRESS), schema_type="AVRO")
    registry.register_schema(ADDRESS_SUBJECT, address)
    address_version = registry.lookup_schema(ADDRESS_SUBJECT, address).version
    registry.register_schema(
        f"{TOPIC}-value",
        Schema(
            json.dumps(CUSTOMER),
            schema_type="AVRO",
            references=[
                SchemaReference(
                    name="io.acryl.Address",
                    subject=ADDRESS_SUBJECT,
                    version=address_version,
                )
            ],
        ),
    )

    admin = AdminClient({"bootstrap.servers": args.bootstrap_servers})
    for future in admin.create_topics([NewTopic(TOPIC, num_partitions=1)]).values():
        future.result()
    print(f"Created {TOPIC}")


if __name__ == "__main__":
    main()
