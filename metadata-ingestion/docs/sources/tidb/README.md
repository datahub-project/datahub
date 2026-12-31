## Overview

TiDB is an open-source, distributed SQL database that is compatible with the MySQL protocol and MySQL ecosystem. Learn more in the [official TiDB documentation](https://docs.pingcap.com/tidb/stable/overview/).

The DataHub integration for TiDB covers core relational metadata entities such as databases, schemas, tables, views, and schema fields. It also captures table- and column-level lineage, data profiling, and stateful deletion detection.

## Concept Mapping

| Source Concept             | DataHub Concept                                                                         | Notes                                                                                                                                           |
| -------------------------- | --------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------- |
| TiDB cluster or deployment | [Data Platform Instance](../../metamodel/entities/dataPlatformInstance.md) (subtype: —) | Added to URNs when `platform_instance` is set (no default).                                                                                     |
| Database                   | [Container](../../metamodel/entities/container.md) (subtype: `Database`)                | Groups tables and views; there is no separate schema level.                                                                                     |
| Table                      | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Table`)                       | Requires `include_tables` (default `true`).                                                                                                     |
| View                       | [Dataset](../../metamodel/entities/dataset.md) (subtype: `View`)                        | Requires `include_views` (default `true`); the view definition is captured.                                                                     |
| Column                     | SchemaField                                                                             | Included through schema extraction, along with primary and foreign keys.                                                                        |
| View dependencies          | Lineage edges (`upstreamLineage`)                                                       | Table- and column-level lineage parsed from view definitions. Requires `include_view_lineage` / `include_view_column_lineage` (default `true`). |
| View definition            | [Query](../../metamodel/entities/query.md) (subtype: —)                                 | Query entities linked to view lineage edges. Requires `include_view_lineage` (default `true`).                                                  |
