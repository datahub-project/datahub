## Overview

IBM Informix is a relational database management system used for transactional and analytical workloads. Learn more in the [official Informix documentation](https://www.ibm.com/docs/en/informix-servers).

The DataHub integration for Informix covers tables, views, schema fields, and containers (database/schema hierarchy). It also extracts foreign-key relationships, table- and column-level lineage for views, ownership, and approximate row counts, and supports stateful deletion detection. It connects via JDBC, so provisioning the IBM Informix JDBC driver is required before ingestion can run.

## Concept Mapping

| Source Concept    | DataHub Concept                                                          | Notes                                                                                                                                      |
| ----------------- | ------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------ |
| Database          | [Container](../../metamodel/entities/container.md) (subtype: `Database`) | Top-level container.                                                                                                                       |
| Owner (schema)    | [Container](../../metamodel/entities/container.md) (subtype: `Schema`)   | Nested under the database container.                                                                                                       |
| Table             | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Table`)        | `tabtype` `'T'` in `systables`. Requires `include_tables` (default `true`).                                                                |
| View              | [Dataset](../../metamodel/entities/dataset.md) (subtype: `View`)         | `tabtype` `'V'` in `systables`; view text is captured. Requires `include_views` (default `true`).                                          |
| Column            | SchemaField                                                              | Mapped from `syscolumns.coltype`.                                                                                                          |
| `systables.owner` | [Corp User](../../metamodel/entities/corpuser.md) (subtype: —)           | Ownership (`DATAOWNER`) on schema containers and datasets; the database user, not a person. Requires `include_ownership` (default `true`). |
| Foreign key       | ForeignKeyConstraint                                                     | From `sysconstraints` / `sysreferences`; tables only. Requires `include_foreign_keys` (default `true`).                                    |
| View text         | Lineage edges (`upstreamLineage`)                                        | `sysviews.viewtext`, parsed for table- and column-level lineage. Requires `include_view_lineage` (default `true`).                         |
| `nrows`           | Dataset profile (`datasetProfile`)                                       | Approximate row count from `systables`, not a row scan. Requires `include_row_counts` (default `true`).                                    |
