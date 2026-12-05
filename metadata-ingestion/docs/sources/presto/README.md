## Overview

Presto is a data platform used to store and query analytical or operational data. Learn more in the [official Presto documentation](https://prestodb.io/).

The DataHub integration for Presto covers core metadata entities such as datasets/tables/views, schema fields, and containers. It also captures table- and column-level lineage, data profiling, and stateful deletion detection.

## Concept Mapping

| Presto Concept  | DataHub Concept                                           | Notes                                                                          |
| --------------- | --------------------------------------------------------- | ------------------------------------------------------------------------------ |
| `"presto"`      | [Data Platform](../../metamodel/entities/dataPlatform.md) |                                                                                |
| Catalog         | [Container](../../metamodel/entities/container.md)        | Subtype `Database`; the catalog set in `database`.                             |
| Schema          | [Container](../../metamodel/entities/container.md)        | Subtype `Schema`.                                                              |
| Table           | [Dataset](../../metamodel/entities/dataset.md)            | Subtype `Table`, named `<catalog>.<schema>.<table>`.                           |
| View            | [Dataset](../../metamodel/entities/dataset.md)            | Subtype `View`, with the view SQL from `SHOW CREATE VIEW` in `viewProperties`. |
| Column          | [SchemaField](../../metamodel/entities/schemaField.md)    | `ROW`, `ARRAY` and `MAP` columns are expanded into nested fields.              |
| View definition | Table- and column-level lineage                           | Parsed from the view SQL when `include_view_lineage` is enabled (default).     |
| View definition | [Query](../../metamodel/entities/query.md)                | Emitted together with the parsed view lineage.                                 |
| Table profile   | Dataset profile                                           | When `profiling.enabled` is set.                                               |
