## Overview

Mariadb is a data platform used to store and query analytical or operational data. Learn more in the [official Mariadb documentation](https://mariadb.org/).

The DataHub integration for Mariadb covers core metadata entities such as datasets/tables/views, schema fields, and containers. It also captures table- and column-level lineage, data profiling, and stateful deletion detection.

## Concept Mapping

| Source Concept                                        | DataHub Concept                                                                     | Notes                                                                                                                                    |
| ----------------------------------------------------- | ----------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------- |
| `"mariadb"`                                           | [Data Platform](../../metamodel/entities/dataPlatform.md) (subtype: —)              |                                                                                                                                          |
| Database (schema)                                     | [Container](../../metamodel/entities/container.md) (subtype: `Database`)            | Two-tier source: tables and views sit directly under the database, with no schema container.                                             |
| Table                                                 | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Table`)                   |                                                                                                                                          |
| View                                                  | [Dataset](../../metamodel/entities/dataset.md) (subtype: `View`)                    | The view's SQL is stored in its view properties.                                                                                         |
| Column                                                | [SchemaField](../../metamodel/entities/schemaField.md) (subtype: —)                 | Includes type, column comment, and primary-key flag; foreign keys are recorded on the table's schema.                                    |
| Stored procedures of a database                       | [Data Flow](../../metamodel/entities/dataFlow.md) (subtype: `Procedures Container`) | Named `<database>.stored_procedures`. When `include_stored_procedures` is enabled (default).                                             |
| Stored procedure                                      | [Data Job](../../metamodel/entities/dataJob.md) (subtype: `Stored Procedure`)       | Procedure body kept as transform logic, and input/output datasets parsed from it. When `include_stored_procedures` is enabled (default). |
| View definition                                       | Table- and column-level lineage                                                     | Parsed from the view SQL when `include_view_lineage` is enabled (default).                                                               |
| View definition / query history SQL                   | [Query](../../metamodel/entities/query.md) (subtype: —)                             | Emitted for parsed view definitions, and for queries from history when `include_usage_statistics` is enabled.                            |
| Query history (`performance_schema` or `general_log`) | Usage statistics, table- and column-level lineage                                   | When `include_usage_statistics` is enabled; per-user counts only with `usage_source: general_log`.                                       |
| Table profile                                         | Dataset profile                                                                     | When `profiling.enabled` is set.                                                                                                         |
