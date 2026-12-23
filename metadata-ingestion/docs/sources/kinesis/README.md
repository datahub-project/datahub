## Overview

AWS Kinesis is a real-time streaming and data-delivery service. See the [official AWS Kinesis page](https://aws.amazon.com/kinesis/) for product details.

This connector covers both AWS streaming services with one recipe and one IAM policy:

- **Amazon Kinesis Data Streams (KDS)** — emitted under the `kinesis` platform (display name: _Amazon Kinesis Data Streams_) as **Datasets** (`Stream` subtype).
- **Amazon Data Firehose** (formerly _Amazon Kinesis Data Firehose / KDF_) — each Firehose stream is emitted under the `kinesis-firehose` platform (display name: _Amazon Data Firehose_) as its own **DataFlow** (`Firehose Stream` subtype) containing a single **DataJob** (`Delivery` subtype) that carries cross-platform lineage edges to the destination (S3, Redshift, OpenSearch, Snowflake, Apache Iceberg, MongoDB).

AWS resource tags become DataHub tags (and can be turned into ownership via the `extract_ownership_from_tags` transformer). Glue Schema Registry can be opted in to attach Avro / JSON / Protobuf schemas to streams.

:::info Looking specifically for Amazon Data Firehose?

Firehose streams are ingested by this same connector — see the [Concept Mapping](#concept-mapping) table below or the [Limitations](#limitations) section for cross-platform lineage configuration.
:::

## Concept Mapping

| Source Concept                                                               | DataHub Concept                                                                | Notes                                                                                                                                                        |
| ---------------------------------------------------------------------------- | ------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `"kinesis"` / `"kinesis-firehose"`                                           | [Data Platform](../../metamodel/entities/dataPlatform.md) (subtype: —)         | Two platforms, mirroring AWS's own service split                                                                                                             |
| AWS Region                                                                   | [Container](../../metamodel/entities/container.md) (subtype: `Region`)         | One per recipe; parent of the Kinesis Data Streams                                                                                                           |
| Kinesis Data Stream                                                          | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Stream`)             | Requires `include_streams` (default `true`)                                                                                                                  |
| Glue Schema Registry schema (per stream)                                     | `schemaMetadata` aspect                                                        | Avro / JSON / Protobuf. Opt-in via `glue_schema_registry.enabled` (default `false`); attached when a schema is resolved for the stream                       |
| Firehose stream                                                              | [Data Flow](../../metamodel/entities/dataFlow.md) (subtype: `Firehose Stream`) | One per Firehose stream (the pipeline). Requires `include_firehose` (default `true`)                                                                         |
| Firehose delivery (the stream's data movement)                               | [Data Job](../../metamodel/entities/dataJob.md) (subtype: `Delivery`)          | The single Data Job inside each Firehose stream's Data Flow; carries the lineage and tags                                                                    |
| Firehose destination (S3, Redshift, OpenSearch, Snowflake, Iceberg, MongoDB) | [Dataset](../../metamodel/entities/dataset.md) (subtype: —)                    | Referenced as a Delivery output only; its subtype is set by that platform's own source                                                                       |
| Glue table used by Firehose format conversion                                | [Dataset](../../metamodel/entities/dataset.md) (subtype: —)                    | Platform `glue`; referenced as a Delivery input only when an S3 destination converts records with a Glue table schema; its subtype is set by the Glue source |
| Firehose source stream and destinations                                      | Lineage (`dataJobInputOutput`)                                                 | Upstream is the source Kinesis Data Stream when `DeliveryStreamType=KinesisStreamAsSource`. Requires `include_table_lineage` (default `true`)                |
| AWS resource tag (`Key=Value`)                                               | [Tag](../../metamodel/entities/tag.md) (subtype: —)                            | On streams and Delivery Data Jobs as `urn:li:tag:Key:Value`. Requires `extract_tags` (default `true`)                                                        |
| AWS resource tag (via the `extract_ownership_from_tags` transformer)         | Ownership                                                                      | Derived from the emitted tags by the transformer, not by this source directly                                                                                |

### Compatibility

Six Firehose destination platforms are supported: S3, Redshift, OpenSearch/Elasticsearch, Snowflake, Apache Iceberg, and MongoDB. Firehose streams targeting other destinations (HTTP, Datadog, Splunk, New Relic, etc.) are still emitted (as a DataFlow + Delivery DataJob) but without lineage output edges, and surface a warning in the ingestion report. See [Limitations](#limitations) for the `destination_platform_map` configuration required when destination platforms were ingested with a non-default `platform_instance`.
