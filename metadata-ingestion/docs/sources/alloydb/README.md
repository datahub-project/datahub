## Overview

[AlloyDB for PostgreSQL](https://cloud.google.com/alloydb/docs) is Google Cloud's managed, PostgreSQL-compatible database. The `alloydb` source is the [Postgres source](postgres.md) with AlloyDB defaults: the same extraction (databases, schemas, tables, views, columns, view lineage, optional profiling) with AlloyDB's internal databases, schemas and extension views left out.

Datasets are emitted on the `alloydb` platform, so they show as AlloyDB in DataHub. Set `platform_instance` to tell AlloyDB instances apart.

If you ingested AlloyDB with `type: postgres` before, switching the recipe to `type: alloydb` creates new entities on the `alloydb` platform: datasets, database and schema containers, stored procedures and queries. The old `postgres` entities are not removed, because stateful ingestion keeps a separate state per platform, and tags, terms, owners and documentation added to them do not carry over. Once the `alloydb` run has finished, remove the old entities with [`datahub delete`](https://docs.datahub.com/docs/how/delete-metadata), filtered to that server only: `--platform postgres` on its own also removes every other Postgres server's datasets.

Lineage from other tools to AlloyDB lands on these datasets only when that tool's source maps its AlloyDB connection to the `alloydb` platform. Hex does this for its AlloyDB connection type. Tools that reach AlloyDB through a plain Postgres connection report lineage against `postgres` URNs; see **Lineage from other tools** below for the option to set in each source.

## Concept Mapping

| Source Concept | DataHub Concept                                                          | Notes                                                                                                                                                                                        |
| -------------- | ------------------------------------------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Instance       | Platform instance                                                        | One recipe per AlloyDB instance; set `platform_instance` to tell instances apart.                                                                                                            |
| Database       | [Container](../../metamodel/entities/container.md) (subtype: `Database`) | Every database on the instance unless `database` is set, filtered by `database_pattern`. `alloydbadmin` and `alloydbmetadata` are skipped when databases are listed.                         |
| Schema         | [Container](../../metamodel/entities/container.md) (subtype: `Schema`)   | AlloyDB's extension schemas (`google_columnar_engine`, `google_db_advisor`, `google_hypopg`, `google_ml`, `ai`, `pgsnap`, `perfsnap`, `helpobj`) are denied by the default `schema_pattern`. |
| Table / view   | [Dataset](../../metamodel/entities/dataset.md)                           | Extension views AlloyDB installs in `public` (`g_columnar_*`, `google_db_advisor_*`, `hypopg_*`, ...) are denied by the default `table_pattern`.                                             |
| Column         | SchemaField                                                              | From the Postgres system catalogs.                                                                                                                                                           |
| View SQL       | Lineage edges (`upstreamLineage`)                                        | Parsed with the PostgreSQL dialect.                                                                                                                                                          |
