## Overview

Oracle is a data platform used to store and query analytical or operational data. Learn more in the [official Oracle documentation](https://www.oracle.com/database/).

The DataHub integration for Oracle covers core metadata entities such as datasets/tables/views, schema fields, and containers. It also captures table- and column-level lineage, usage statistics, and stateful deletion detection.

## Concept Mapping

| Oracle Concept                         | DataHub Concept                                           | Notes                                                                                                                                                        |
| -------------------------------------- | --------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `"oracle"`                             | [Data Platform](../../metamodel/entities/dataPlatform.md) |                                                                                                                                                              |
| Database (or PDB)                      | [Container](../../metamodel/entities/container.md)        | Subtype `Database`. The database name is only part of dataset URNs when `add_database_name_to_urn` is enabled.                                               |
| Schema (owner)                         | [Container](../../metamodel/entities/container.md)        | Subtype `Schema`, nested under the database.                                                                                                                 |
| Table                                  | [Dataset](../../metamodel/entities/dataset.md)            | Subtype `Table`.                                                                                                                                             |
| View                                   | [Dataset](../../metamodel/entities/dataset.md)            | Subtype `View`; the view's SQL is stored in its view properties.                                                                                             |
| Materialized view                      | [Dataset](../../metamodel/entities/dataset.md)            | Subtype `View`, marked as materialized in its view properties. When `include_materialized_views` is enabled (default).                                       |
| Column                                 | [SchemaField](../../metamodel/entities/schemaField.md)    | Includes type, column comment, and primary-key flag; foreign keys are recorded on the table's schema.                                                        |
| Stored procedures of a schema          | [Data Flow](../../metamodel/entities/dataFlow.md)         | Subtype `Procedures Container`, named `<database>.<schema>.stored_procedures`. When `include_stored_procedures` is enabled (default).                        |
| Procedure or package                   | [Data Job](../../metamodel/entities/dataJob.md)           | Subtype `Stored Procedure`; source code kept as transform logic.                                                                                             |
| Function                               | [Data Job](../../metamodel/entities/dataJob.md)           | Subtype `Function`; source code kept as transform logic.                                                                                                     |
| Procedure source and `*_DEPENDENCIES`  | Table- and column-level lineage                           | Input/output datasets parsed from the PL/SQL, plus upstream procedure data jobs from the data dictionary.                                                    |
| View and materialized view definitions | Table- and column-level lineage                           | Parsed from the view SQL when `include_view_lineage` is enabled (default).                                                                                   |
| View definition / `V$SQL` query        | [Query](../../metamodel/entities/query.md)                | Emitted for parsed view definitions, and for `V$SQL` statements that yield lineage when `include_query_usage` is enabled.                                    |
| `V$SQL` query history                  | Lineage, usage statistics, operations                     | When `include_query_usage` is enabled; usage needs `include_usage_stats` and operations need `include_operational_stats`. Queries carry no user attribution. |
| Table profile                          | Dataset profile                                           | When `profiling.enabled` is set.                                                                                                                             |
