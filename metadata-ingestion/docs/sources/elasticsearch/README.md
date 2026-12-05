## Overview

Elasticsearch is a DataHub utility or metadata-focused integration.

The DataHub integration for Elasticsearch covers metadata entities and operational objects relevant to this connector. It also captures stateful deletion detection.

## Concept Mapping

| Elasticsearch Concept         | DataHub Concept                                           | Notes                                                                                        |
| ----------------------------- | --------------------------------------------------------- | -------------------------------------------------------------------------------------------- |
| `"elasticsearch"`             | [Data Platform](../../metamodel/entities/dataPlatform.md) | Also used for OpenSearch clusters.                                                           |
| Index                         | [Dataset](../../metamodel/entities/dataset.md)            | Subtype `Index`; aliases, shard and replica counts as properties.                            |
| Data stream                   | [Dataset](../../metamodel/entities/dataset.md)            | Subtype `Datastream`; backing indices are collapsed into one dataset with a partition count. |
| Index template                | [Dataset](../../metamodel/entities/dataset.md)            | Subtype `Index Template`; when `ingest_index_templates` is enabled.                          |
| Mapping field                 | [SchemaField](../../metamodel/entities/schemaField.md)    | Nested `properties` become record fields with child fields.                                  |
| Index document count and size | Dataset profile                                           | When `profiling.enabled` is set.                                                             |
