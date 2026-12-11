## Overview

Doris is a data platform used to store and query analytical or operational data. Learn more in the [official Doris documentation](https://doris.apache.org/).

The DataHub integration for Doris covers core metadata entities such as datasets/tables/views, schema fields, and containers. It also captures table- and column-level lineage, data profiling, and stateful deletion detection.

## Concept Mapping

| Source Concept                          | DataHub Concept                                                                         | Notes                                                                                                                                                              |
| --------------------------------------- | --------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Catalog (internal / Iceberg / Hive / …) | [Data Platform Instance](../../metamodel/entities/dataPlatformInstance.md) (subtype: —) | Not emitted as its own entity; set `catalog` (default: session catalog) and usually `platform_instance` to the catalog name for non-default catalogs.              |
| Database                                | [Container](../../metamodel/entities/container.md) (subtype: `Database`)                | Two-tier model; no schema layer.                                                                                                                                   |
| Table                                   | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Table`)                       | Requires `include_tables` (default `true`).                                                                                                                        |
| View                                    | [Dataset](../../metamodel/entities/dataset.md) (subtype: `View`)                        | Requires `include_views` (default `true`); the view definition is captured.                                                                                        |
| Columns                                 | SchemaField                                                                             | Via table reflection, with Doris-specific types and comments.                                                                                                      |
| View SQL                                | Lineage edges (`upstreamLineage`)                                                       | Table- and column-level lineage; catalog prefixes are stripped for URN matching. Requires `include_view_lineage` / `include_view_column_lineage` (default `true`). |
| View definition                         | [Query](../../metamodel/entities/query.md) (subtype: —)                                 | Query entities linked to view lineage edges. Requires `include_view_lineage` (default `true`).                                                                     |
