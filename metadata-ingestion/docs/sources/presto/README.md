## Overview

Presto is a data platform used to store and query analytical or operational data. Learn more in the [official Presto documentation](https://prestodb.io/).

The DataHub integration for Presto covers core metadata entities such as datasets/tables/views, schema fields, and containers. It also captures table- and column-level lineage, data profiling, and stateful deletion detection.

## Concept Mapping

| Source Concept  | DataHub Concept                                                          | Notes                                                                      |
| --------------- | ------------------------------------------------------------------------ | -------------------------------------------------------------------------- |
| `"presto"`      | [Data Platform](../../metamodel/entities/dataPlatform.md) (subtype: —)   |                                                                            |
| Catalog         | [Container](../../metamodel/entities/container.md) (subtype: `Database`) | The catalog set in `database`.                                             |
| Schema          | [Container](../../metamodel/entities/container.md) (subtype: `Schema`)   |                                                                            |
| Table           | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Table`)        | Named `<catalog>.<schema>.<table>`.                                        |
| View            | [Dataset](../../metamodel/entities/dataset.md) (subtype: `View`)         | With the view SQL from `SHOW CREATE VIEW` in `viewProperties`.             |
| Column          | [Schema Field](../../metamodel/entities/schemaField.md) (subtype: —)     | `ROW`, `ARRAY` and `MAP` columns are expanded into nested fields.          |
| View definition | Table- and column-level lineage                                          | Parsed from the view SQL when `include_view_lineage` is enabled (default). |
| View definition | [Query](../../metamodel/entities/query.md) (subtype: —)                  | Emitted together with the parsed view lineage.                             |
| Table profile   | Dataset profile                                                          | When `profiling.enabled` is set.                                           |
