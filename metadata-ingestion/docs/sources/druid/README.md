## Overview

Apache Druid is a data platform used to store and query analytical or operational data. Learn more in the [official Apache Druid documentation](https://druid.apache.org/).

The DataHub integration for Apache Druid covers core metadata entities such as datasets/tables/views, schema fields, and containers. It also captures table- and column-level lineage and stateful deletion detection.

## Concept Mapping

| Source Concept                      | DataHub Concept                                                          | Notes                                                                                                                     |
| ----------------------------------- | ------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------- |
| Druid SQL endpoint                  | [Container](../../metamodel/entities/container.md) (subtype: `Database`) | A single container named after the SQLAlchemy URL path, `druid/v2/sql/`.                                                  |
| Schema (for example `druid`, `sys`) | [Container](../../metamodel/entities/container.md) (subtype: `Schema`)   | Child of the database container; schemas matching `^(lookup\|sysgit\|view).*` are denied by the default `schema_pattern`. |
| Datasource / system table           | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Table`)        | Requires `include_tables` (default `true`). The dataset name is the table name only, without the schema.                  |
| Column                              | SchemaField                                                              | Column names, types and nullability from `INFORMATION_SCHEMA.COLUMNS`; Druid reports no primary or foreign keys.          |
| Table statistics                    | `datasetProfile` aspect                                                  | Requires `profiling.enabled` (default `false`); uses the generic SQLAlchemy profiler.                                     |
| Column classification               | `glossaryTerms` on SchemaField                                           | Requires `classification.enabled` (default `false`).                                                                      |

The pydruid dialect lists no views, so no `View` datasets or view lineage are emitted.
