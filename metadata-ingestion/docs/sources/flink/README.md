## Overview

Apache Flink is a distributed stream and batch processing framework. Learn more in the [official Flink documentation](https://flink.apache.org/).

The DataHub integration for Flink extracts job metadata, operator topology, and dataset lineage by connecting to the Flink JobManager REST API and optionally the SQL Gateway. It resolves table references to their actual platforms (Kafka, Postgres, Iceberg, etc.) via catalog introspection, and tracks job execution history as DataProcessInstances. Stateful ingestion is supported for stale entity removal.

## Concept Mapping

| Source Concept | DataHub Concept | Notes |
| --- | --- | --- |
| Flink Job | [Data Flow](../../metamodel/entities/dataFlow.md) (subtype: —) | One Data Flow per Flink job |
| Flink Operator | [Data Job](../../metamodel/entities/dataJob.md) (subtype: —) | One coalesced Data Job per Flink job, or one per execution-plan vertex, depending on `operator_granularity` (default `job`) |
| Job Execution | [Data Process Instance](../../metamodel/entities/dataProcessInstance.md) (subtype: —) | Requires `include_run_history` (default `true`); attached to the job's Data Job (the first vertex Data Job in `vertex` mode) |
| Kafka Topic | [Dataset](../../metamodel/entities/dataset.md) (subtype: —) | Referenced as a lineage source or sink (DataStream or SQL/Table API) and written with only its key and status; its subtype is set by the Kafka source. Requires `include_lineage` (default `true`) |
| JDBC Table | [Dataset](../../metamodel/entities/dataset.md) (subtype: —) | Resolved via SQL Gateway catalog introspection; referenced only, its subtype is set by that platform's own source. Requires `include_lineage` (default `true`) |
| Iceberg Table | [Dataset](../../metamodel/entities/dataset.md) (subtype: —) | Resolved via SQL Gateway or `catalog_platform_map`; referenced only, its subtype is set by that platform's own source. Requires `include_lineage` (default `true`) |
| Other connector or catalog tables (e.g. Paimon, Hive, Elasticsearch, MongoDB, filesystem) | [Dataset](../../metamodel/entities/dataset.md) (subtype: —) | Platform resolved from the catalog type or the table's `connector` option via SQL Gateway, or `catalog_platform_map`; referenced only, subtype set by that platform's own source |
| Source and sink tables of a job | Lineage (`dataJobInputOutput`) | Inputs and outputs of the Data Job and Data Process Instance. Requires `include_lineage` (default `true`) |
