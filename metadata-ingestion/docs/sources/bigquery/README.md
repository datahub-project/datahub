## Overview

BigQuery is a data platform used to store and query analytical or operational data. Learn more in the [official BigQuery documentation](https://cloud.google.com/bigquery).

The DataHub integration for BigQuery covers core metadata entities such as datasets/tables/views, schema fields, and containers. It also captures table- and column-level lineage, usage statistics, data profiling, and stateful deletion detection.

## Concept Mapping

| BigQuery Concept           | DataHub Entity (Subtype)            | Notes                                                                                                                                                                           |
| -------------------------- | ----------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| GCP Project                | Container (`Project`)               | Top-level container. The project ID is also set as the platform instance only when `include_data_platform_instance: true` (default `false`).                                    |
| Dataset                    | Container (`Dataset`)               | Nested under its Project container. Includes location and labels.                                                                                                               |
| Linked Dataset (Sharing)   | Container (`Linked Dataset`)        | Replaces the `Dataset` subtype when `include_linked_dataset_lineage: true` (default `false`); each linked table gets lineage to the publisher's same-named table.               |
| Table                      | Dataset (`Table`)                   | Regular and partitioned tables. Schema, descriptions, PKs/FKs, partition keys, clustering columns, and labels are extracted. Controlled by `include_tables`.                    |
| Sharded Table              | Dataset (`Sharded Table`, `Table`)  | Tables with a `_yyyymmdd` suffix pattern; grouped under a shared URN prefix.                                                                                                    |
| External Table             | Dataset (`External Table`, `Table`) | Includes source format, URIs, and compression properties. GCS-backed tables get upstream lineage to the GCS dataset.                                                            |
| Table Snapshot             | Dataset (`Bigquery Table Snapshot`) | Identified by name pattern `{table}@{timestamp_ms}`. Controlled by `include_table_snapshots`.                                                                                   |
| View                       | Dataset (`View`)                    | SQL definition captured in ViewProperties. `materialized=false`. Controlled by `include_views`.                                                                                 |
| Materialized View          | Dataset (`View`)                    | SQL definition captured. `materialized=true` in ViewProperties. Controlled by `include_views`.                                                                                  |
| Column / field             | SchemaField                         | Includes partition key, clustering key, PKs, FKs, and policy tags where available.                                                                                              |
| Label                      | Tag                                 | Table, view, and dataset labels captured as tags when `capture_table_label_as_tag` / `capture_view_label_as_tag` / `capture_dataset_label_as_tag` is enabled (default `false`). |
| Policy tag (Data Catalog)  | Tag                                 | Column-level policy tags extracted when `extract_policy_tags_from_catalog` is enabled (default `false`).                                                                        |
| Table / column lineage     | Lineage edges                       | From view definitions and audit log query history. Controlled by `include_table_lineage`. Data Catalog lineage requires `extract_lineage_from_catalog: true` (default `false`). |
| Query (from audit logs)    | Query                               | Query entities linked to lineage edges. Controlled by `include_queries`.                                                                                                        |
| Query operations and usage | DatasetUsageStatistics, Operation   | Per-dataset and per-column access counts extracted from audit logs. Controlled by `include_usage_statistics`.                                                                   |
