## Overview

SQLAlchemy is a data platform used to store and query analytical or operational data. Learn more in the [official SQLAlchemy documentation](https://www.sqlalchemy.org/).

The DataHub integration for SQLAlchemy covers core metadata entities such as datasets/tables/views, schema fields, and containers. It also captures table- and column-level lineage, data profiling, and stateful deletion detection.

## Concept Mapping

| Source Concept      | DataHub Concept                                                          | Notes                                                                      |
| ------------------- | ------------------------------------------------------------------------ | -------------------------------------------------------------------------- |
| Value of `platform` | [Data Platform](../../metamodel/entities/dataPlatform.md) (subtype: —)   | URNs use the platform name set in `platform`.                              |
| Database            | [Container](../../metamodel/entities/container.md) (subtype: `Database`) | Named after the database in `connect_uri`.                                 |
| Schema              | [Container](../../metamodel/entities/container.md) (subtype: `Schema`)   |                                                                            |
| Table               | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Table`)        | Named `<schema>.<table>`.                                                  |
| View                | [Dataset](../../metamodel/entities/dataset.md) (subtype: `View`)         | With the view SQL in `viewProperties`.                                     |
| Column              | [Schema Field](../../metamodel/entities/schemaField.md) (subtype: —)     | Primary and foreign keys are recorded when the dialect reports them.       |
| View definition     | Table- and column-level lineage                                          | Parsed from the view SQL when `include_view_lineage` is enabled (default). |
| View definition     | [Query](../../metamodel/entities/query.md) (subtype: —)                  | Emitted together with the parsed view lineage.                             |
| Table profile       | Dataset profile                                                          | When `profiling.enabled` is set.                                           |
