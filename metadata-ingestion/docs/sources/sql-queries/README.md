## Overview

SQL Queries is a DataHub utility or metadata-focused integration. Learn more in the [official SQL Queries documentation](https://datahub.com/docs/).

The DataHub integration for SQL Queries covers metadata entities and operational objects relevant to this connector. It also captures table- and column-level lineage.

## Concept Mapping

| Source Concept                           | DataHub Concept                                                        | Notes                                                                                                                                          |
| ---------------------------------------- | ---------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------- |
| Value of `platform`                      | [Data Platform](../../metamodel/entities/dataPlatform.md) (subtype: —) | Table URNs use `platform`, `platform_instance` and `env`.                                                                                      |
| Table referenced by a query              | [Dataset](../../metamodel/entities/dataset.md) (subtype: —)            | Only lineage, usage and operation aspects are written; the dataset's schema and properties are not.                                            |
| Query in the query file                  | [Query](../../metamodel/entities/query.md) (subtype: —)                | Query text, the tables and columns it touches, and per-query usage counts.                                                                     |
| `INSERT`, `CREATE ... AS`, `UPDATE`, ... | Table- and column-level lineage                                        | Parsed from the SQL, or table-level from `upstream_tables`/`downstream_tables` in the file.                                                    |
| Tables read by queries                   | Usage statistics                                                       | Dataset usage statistics (needs a query `timestamp`) bucketed by `usage.bucket_duration`, with top queries and per-user and per-column counts. |
| Non-`SELECT` query                       | Operations                                                             | Operation aspect with the operation type, timestamp and `user`.                                                                                |
