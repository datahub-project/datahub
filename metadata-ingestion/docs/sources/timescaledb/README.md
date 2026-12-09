## Overview

TimescaleDB is an open-source time-series database packaged as a PostgreSQL extension. See the [official TimescaleDB documentation](https://docs.tigerdata.com/).

This connector extends the Postgres source with TimescaleDB-specific metadata: hypertables, continuous aggregates, compression and retention policies, and optionally TimescaleDB background jobs. Both self-hosted TimescaleDB and Tiger Cloud are supported.

## Concept Mapping

| Source Concept | DataHub Concept | Notes |
| --- | --- | --- |
| Database | [Container](../../metamodel/entities/container.md) (subtype: `Database`) | |
| Schema | [Container](../../metamodel/entities/container.md) (subtype: `Schema`) | Nested under its Database container. |
| Table | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Table`) | Partitions of declaratively partitioned tables are separate datasets unless `include_table_partitions: false` (default `true`). |
| Hypertable | [Dataset](../../metamodel/entities/dataset.md) (subtypes: `Hypertable`, `Table`) | Dimensions, chunk count, compression flag, and retention policy are custom properties when `emit_timescaledb_metadata` (default `true`). |
| Continuous Aggregate | [Dataset](../../metamodel/entities/dataset.md) (subtypes: `Continuous Aggregate`, `View`) | Refresh policy and source hypertable are custom properties when `emit_timescaledb_metadata` (default `true`); upstream lineage to the source hypertable is emitted. |
| View / Materialized View | [Dataset](../../metamodel/entities/dataset.md) (subtype: `View`) | View definition is captured. |
| `hypertable` / `continuous_aggregate` tag | [Tag](../../metamodel/entities/tag.md) (subtype: —) | Applied to hypertables / continuous aggregates via `tag_hypertables` / `tag_continuous_aggregates` (both default `true`). |
| Stored Procedure | [Data Job](../../metamodel/entities/dataJob.md) (subtype: `Stored Procedure`) + [Data Flow](../../metamodel/entities/dataFlow.md) (subtype: `Procedures Container`) | One Data Flow per schema; TimescaleDB policy procedures are filtered out. Requires `include_stored_procedures` (default `true`). |
| Background Job | [Data Job](../../metamodel/entities/dataJob.md) (subtype: `Background Job`) + [Data Flow](../../metamodel/entities/dataFlow.md) (subtype: `Background Jobs`) | One Data Flow per schema; job inputs/outputs link to the target hypertable or continuous aggregate. Opt-in via `include_background_jobs` (default `false`). |
| Job execution | [Data Process Instance](../../metamodel/entities/dataProcessInstance.md) (subtype: —) | Latest run of a background job from `timescaledb_information.job_stats`. Opt-in via `include_background_jobs` (default `false`). |
| Column | SchemaField | Column type, nullability, and comments (as descriptions) are extracted. |
| View / query lineage | Lineage edges (`upstreamLineage`) | From view definitions (`include_view_lineage`, default `true`) and from `pg_stat_statements` when `include_query_lineage` (default `false`) is enabled. |
| Query | [Query](../../metamodel/entities/query.md) (subtype: —) | Query entities linked to lineage edges, including `pg_stat_statements` queries when `include_query_lineage` (default `false`) is enabled. |
| Query executor (pg_stat_statements) | [Corp User](../../metamodel/entities/corpuser.md) (subtype: —) | Referenced only, as the user of mined queries. Requires `include_query_lineage` (default `false`). |
| Query usage | DatasetUsageStatistics | From `pg_stat_statements`. Requires `include_query_lineage` and `include_usage_statistics` (both default `false`). |
