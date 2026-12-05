## Overview

Datahub is a DataHub utility or metadata-focused integration. Learn more in the [official Datahub documentation](https://datahub.com/).

The DataHub integration for Datahub covers metadata entities and operational objects relevant to this connector. It also captures stateful deletion detection.

## Concept Mapping

| Source DataHub Concept                                                 | DataHub Concept                                                      | Notes                                                                                                                                             |
| ---------------------------------------------------------------------- | -------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------- |
| Entity (any type)                                                      | The same entity and URN                                              | Entities are copied as-is; `urn_pattern` filters them and by default excludes ingestion sources, secrets, global settings and execution requests. |
| Versioned aspect in the `metadata_aspect_v2` table                     | The same aspect                                                      | Read through `database_connection` in `createdon` order; only the latest version unless `include_all_versions` is enabled.                        |
| Timeseries aspect in the `MetadataChangeLog_Timeseries_v1` Kafka topic | The same timeseries aspect                                           | Read through `kafka_connection`; deletions are dropped.                                                                                           |
| Structured property definitions                                        | [StructuredProperty](../../metamodel/entities/structuredProperty.md) | Copied from the database before all other aspects.                                                                                                |
| Soft-deleted entity (Status `removed: true`)                           | The same entity, still soft-deleted                                  | Skipped, including its timeseries aspects, when `include_soft_deleted_entities` is disabled.                                                      |
| Aspects in `exclude_aspects`                                           | Not copied                                                           | Defaults to `datahubIngestionRunSummary`, `datahubIngestionCheckpoint` and `testResults`.                                                         |
| System metadata                                                        | System metadata                                                      | Versioned aspects keep their system metadata when `preserve_system_metadata` is enabled (default); timeseries aspects from Kafka always keep it.  |

Stateful ingestion is enabled by default, so each run resumes from the last copied database row (`createdon`) and Kafka offset and copies only what changed since the previous run.
