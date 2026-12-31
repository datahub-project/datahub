## Overview

[StarRocks](https://www.starrocks.io/) is a high-performance analytical database that supports real-time, multi-dimensional analytics. It features a multi-catalog architecture that enables federated queries across internal tables and external data sources such as Hive, Iceberg, Hudi, and Delta Lake.

This integration extracts metadata for databases, tables, and views across all catalogs (internal and external). It also supports optional data profiling and stateful ingestion for automatic stale entity removal.

## Concept Mapping

This ingestion source maps the following Source System Concepts to DataHub Concepts:

| Source Concept    | DataHub Concept                                                          | Notes                                                                                                                                           |
| ----------------- | ------------------------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------- |
| `StarRocks`       | [Data Platform](../../metamodel/entities/dataPlatform.md) (subtype: —)   |                                                                                                                                                 |
| Catalog           | [Container](../../metamodel/entities/container.md) (subtype: `Catalog`)  | Top-level container. External catalogs (Hive, Iceberg, etc.) require `include_external_catalogs` (default `true`).                              |
| Database          | [Container](../../metamodel/entities/container.md) (subtype: `Database`) | Child of its Catalog container.                                                                                                                 |
| Table             | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Table`)        | Custom properties include `catalog` and `catalog_type`. Requires `include_tables` (default `true`).                                             |
| View              | [Dataset](../../metamodel/entities/dataset.md) (subtype: `View`)         | Requires `include_views` (default `true`); the view definition is captured.                                                                     |
| Column            | SchemaField                                                              | Included through schema extraction.                                                                                                             |
| View dependencies | Lineage edges (`upstreamLineage`)                                        | Table- and column-level lineage parsed from view definitions. Requires `include_view_lineage` / `include_view_column_lineage` (default `true`). |
| View definition   | [Query](../../metamodel/entities/query.md) (subtype: —)                  | Query entities linked to view lineage edges. Requires `include_view_lineage` (default `true`).                                                  |
