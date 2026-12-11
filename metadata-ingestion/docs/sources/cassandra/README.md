## Overview

Cassandra is a data platform used to store and query analytical or operational data. Learn more in the [official Cassandra documentation](https://cassandra.apache.org/).

The DataHub integration for Cassandra covers core metadata entities such as datasets/tables/views, schema fields, and containers. It also captures stateful deletion detection.

## Concept Mapping

| Source Concept               | DataHub Concept                                                                         | Notes                                                                                                                                                                        |
| ---------------------------- | --------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Keyspace                     | [Container](../../metamodel/entities/container.md) (subtype: `Keyspace`)                | One container per keyspace; `durable_writes` and `replication` are stored as custom properties. System keyspaces are skipped; filter with `keyspace_pattern`.                |
| Table                        | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Table`)                       | Named `<keyspace>.<table>`; the table comment becomes the description and table options (compaction, caching, TTL, …) become custom properties. Filter with `table_pattern`. |
| Materialized view            | [Dataset](../../metamodel/entities/dataset.md) (subtype: `View`)                        | `viewProperties` is set with `materialized: true`, the view's `WHERE` clause as logic and `CQL` as language. Filtered by `table_pattern`.                                    |
| Columns                      | SchemaField                                                                             | Read from `system_schema.columns`; CQL types are mapped to DataHub types.                                                                                                    |
| Materialized view base table | Lineage edges (`upstreamLineage`)                                                       | Table-level lineage from the base table to the view, plus column-level lineage matched by column name.                                                                       |
| Platform instance            | [Data Platform Instance](../../metamodel/entities/dataPlatformInstance.md) (subtype: —) | Set via `platform_instance` (default: none); applied to keyspace containers and datasets.                                                                                    |
| Table statistics             | `datasetProfile` aspect                                                                 | Row/column counts and per-column stats for tables (not views). Requires `profiling.enabled` (default `false`); filter with `profile_pattern`.                                |
