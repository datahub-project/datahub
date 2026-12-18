## Overview

[AlloyDB for PostgreSQL](https://cloud.google.com/alloydb/docs) is Google Cloud's managed, PostgreSQL-compatible database. The `alloydb` source is the [Postgres source](postgres.md) with AlloyDB defaults: the same extraction (databases, schemas, tables, views, columns, view lineage, optional profiling) with AlloyDB's internal databases, schemas and extension views left out.

Datasets are emitted on the `alloydb` platform, so they show as AlloyDB in DataHub. Set `platform_instance` to tell AlloyDB instances apart.

If you ingested AlloyDB with `type: postgres` before, switching a recipe to `type: alloydb` moves its datasets from `postgres` URNs to `alloydb` URNs: with stateful ingestion on, the next run soft-deletes the old `postgres` datasets. Tools that reach AlloyDB through a Postgres connection, such as Power BI, dbt or Looker, report their lineage against `postgres` URNs unless that tool's source maps the connection to the `alloydb` platform.

## Concept Mapping

| Source Concept | DataHub Concept                                                          | Notes                                                                                                                                                                                        |
| -------------- | ------------------------------------------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Instance       | Platform instance                                                        | One recipe per AlloyDB instance; set `platform_instance` to tell instances apart.                                                                                                            |
| Database       | [Container](../../metamodel/entities/container.md) (subtype: `Database`) | Every database on the instance unless `database` is set, filtered by `database_pattern`. `alloydbadmin` and `alloydbmetadata` are skipped when databases are listed.                         |
| Schema         | [Container](../../metamodel/entities/container.md) (subtype: `Schema`)   | AlloyDB's extension schemas (`google_columnar_engine`, `google_db_advisor`, `google_hypopg`, `google_ml`, `ai`, `pgsnap`, `perfsnap`, `helpobj`) are denied by the default `schema_pattern`. |
| Table / view   | [Dataset](../../metamodel/entities/dataset.md)                           | Extension views AlloyDB installs in `public` (`g_columnar_*`, `google_db_advisor_*`, `hypopg_*`, ...) are denied by the default `table_pattern`.                                             |
| Column         | SchemaField                                                              | From the Postgres system catalogs.                                                                                                                                                           |
| View SQL       | Lineage edges (`upstreamLineage`)                                        | Parsed with the PostgreSQL dialect.                                                                                                                                                          |
