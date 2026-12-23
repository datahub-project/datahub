## Overview

OpenSearch is an open-source search and analytics engine, also offered as Amazon OpenSearch Service.

The DataHub integration for OpenSearch covers metadata entities and operational objects relevant to this connector. It also captures stateful deletion detection.

The `opensearch` source is the [`elasticsearch`](/docs/generated/ingestion/sources/elasticsearch.md) source emitting under the `opensearch` data platform: configuration, authentication (including AWS IAM for Amazon OpenSearch Service) and extraction are shared.

## Concept Mapping

| Source Concept                | DataHub Concept                                                            | Notes                                                                  |
| ----------------------------- | -------------------------------------------------------------------------- | ---------------------------------------------------------------------- |
| `"opensearch"`                | [Data Platform](../../metamodel/entities/dataPlatform.md) (subtype: —)     |                                                                        |
| Index                         | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Index`)          | Aliases, shard and replica counts as properties.                       |
| Data stream                   | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Datastream`)     | Backing indices are collapsed into one dataset with a partition count. |
| Index template                | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Index Template`) | When `ingest_index_templates` is enabled.                              |
| Mapping field                 | [Schema Field](../../metamodel/entities/schemaField.md) (subtype: —)       | Nested `properties` become record fields with child fields.            |
| Index document count and size | Dataset profile                                                            | When `profiling.enabled` is set.                                       |
