## Overview

Postgres is a data platform used to store and query analytical or operational data. Learn more in the [official Postgres documentation](https://www.postgresql.org/).

The DataHub integration for Postgres covers core metadata entities such as datasets/tables/views, schema fields, and containers. It also captures table- and column-level lineage, data profiling, and stateful deletion detection.

## Concept Mapping

| PostgreSQL Concept                  | DataHub Entity (Subtype)     | Notes                                                                                                                                                                                      |
| ----------------------------------- | ---------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Database                            | Container (`Database`)       | Top-level namespace. Multiple databases can be ingested in one run.                                                                                                                        |
| Schema                              | Container (`Schema`)         | Nested under its Database container.                                                                                                                                                       |
| Table                               | Dataset (`Table`)            | Includes regular, foreign, temporary, and unlogged tables. Partitions of declaratively partitioned tables are separate datasets unless `include_table_partitions: false` (default `true`). |
| View / Materialized View            | Dataset (`View`)             | View definition is captured. No subtype distinction between standard and materialized views.                                                                                               |
| Stored Procedure                    | DataJob (`Stored Procedure`) | Grouped into a DataFlow (`Procedures Container`) per schema. Extracted via `pg_proc`. Controlled by `include_stored_procedures` (default `true`).                                          |
| Column / field                      | SchemaField                  | Column type, nullability, and comments (as descriptions) are extracted.                                                                                                                    |
| Query executor (pg_stat_statements) | CorpUser                     | User attribution for lineage and usage statistics. Requires `pg_stat_statements` extension.                                                                                                |
| View / query lineage                | Lineage edges                | View-based lineage via `pg_depend`; query-based lineage via `pg_stat_statements` (requires PostgreSQL 13+ and `pg_read_all_stats` role).                                                   |
| Query (pg_stat_statements)          | Query                        | Query entities linked to query-based lineage edges. Requires `include_query_lineage` (default `false`).                                                                                    |
| Query operations and usage          | DatasetUsageStatistics       | From `pg_stat_statements`. Requires `include_query_lineage` and `include_usage_statistics` (both default `false`). Operation aspects are not emitted.                                      |
