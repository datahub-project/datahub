## Overview

[AlloyDB for PostgreSQL](https://cloud.google.com/alloydb/docs) is Google Cloud's managed, PostgreSQL-compatible database. The `alloydb` source is the [Postgres source](../postgres/README.md) with AlloyDB defaults: the same extraction (databases, schemas, tables, views, columns, view lineage, optional profiling), emitted on the `alloydb` platform, with AlloyDB's internal databases, schemas and extension views left out.

## Concept Mapping

| Source Concept | DataHub Concept                                                          | Notes                                                                                                                                             |
| -------------- | ------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------- |
| Instance       | Platform instance                                                        | One recipe per AlloyDB instance; set `platform_instance` to tell instances apart.                                                                 |
| Database       | [Container](../../metamodel/entities/container.md) (subtype: `Database`) | Every database on the instance unless `database` is set, filtered by `database_pattern`. `alloydbadmin` and `alloydbmetadata` are always skipped. |
| Schema         | [Container](../../metamodel/entities/container.md) (subtype: `Schema`)   | AlloyDB's extension schemas (`google_*`, `ai`, `pgsnap`, `perfsnap`, `helpobj`) are denied by the default `schema_pattern`.                       |
| Table / view   | [Dataset](../../metamodel/entities/dataset.md)                           | Extension views AlloyDB installs in `public` (`g_columnar_*`, `google_db_advisor_*`, `hypopg_*`, ...) are denied by the default `table_pattern`.  |
| Column         | SchemaField                                                              | From the Postgres system catalogs.                                                                                                                |
| View SQL       | Lineage edges (`upstreamLineage`)                                        | Parsed with the PostgreSQL dialect.                                                                                                               |
