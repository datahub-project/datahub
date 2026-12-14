## Overview

Pulsar is a streaming or integration platform. Learn more in the [official Pulsar documentation](https://pulsar.apache.org/).

The DataHub integration for Pulsar covers streaming/integration entities such as topics, connectors, pipelines, or jobs. It also captures stateful deletion detection.

## Concept Mapping

| Source Concept                    | DataHub Concept                                                        | Notes                                                                                       |
| --------------------------------- | ---------------------------------------------------------------------- | ------------------------------------------------------------------------------------------- |
| `pulsar`                          | [Data Platform](../../metamodel/entities/dataPlatform.md) (subtype: —) |                                                                                             |
| Pulsar Topic                      | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Topic`)      | One per topic; partitions are skipped when `exclude_individual_partitions` (default `true`) |
| Pulsar Schema                     | `schemaMetadata` aspect                                                | Fields parsed from `AVRO` or `JSON` schemas; other schema types get no fields               |
| Schema description and properties | `datasetProperties` aspect                                             | Adds `schema_version`, `schema_type` and `partitioned` custom properties                    |
| Domain pattern match              | [Domain](../../metamodel/entities/domain.md) (subtype: —)              | Assigned to matching topics via `domain` (default empty); the domain is not created         |
