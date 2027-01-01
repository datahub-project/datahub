### Overview

The `kafka` module ingests metadata from Kafka into DataHub. It is intended for production ingestion workflows and module-specific capabilities are documented below.

Extract Topics & Schemas from Apache Kafka or Confluent Cloud.

This plugin extracts the following:

- Topics from the Kafka broker
- Schemas associated with each topic from the schema registry (Avro, Protobuf and JSON schemas are supported)
- Descriptions, tags, owners, glossary terms and structured properties from schema annotations: Avro properties, JSON Schema keywords and Protobuf comments and custom options. See [Enriching DataHub metadata with automated meta mapping](#enriching-datahub-metadata-with-automated-meta-mapping).
- On Confluent Cloud, optionally the tags and business metadata curated for each topic in the Stream Catalog
- On Confluent Cloud, optionally topic-to-topic lineage from Flink SQL statements

### Prerequisites

Before running ingestion, ensure network connectivity to the source, valid authentication credentials, and read permissions for metadata APIs required by this module.
