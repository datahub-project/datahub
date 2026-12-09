## Overview

SAP HANA is an in-memory, column-oriented relational database that powers SAP Business Suite, SAP S/4HANA, and bespoke analytics built on the HANA Cloud / HANA on-premise platform. Learn more in the [official SAP HANA documentation](https://help.sap.com/docs/SAP_HANA_PLATFORM).

The DataHub integration for SAP HANA covers core metadata entities such as datasets (tables, regular views, and calculation views), schema fields, and containers. It also captures table- and column-level lineage from calculation views, table-level and procedure-to-procedure lineage from stored procedures, data profiling, and stateful deletion detection.

## Concept Mapping

| Source Concept | DataHub Concept | Notes |
| --- | --- | --- |
| Tenant database | [Container](../../metamodel/entities/container.md) (subtype: `Database`) | Top-level container, named after the connected database; schema containers are nested under it. |
| Schema | [Container](../../metamodel/entities/container.md) (subtype: `Schema`) | Nested under the database container. SAP-managed `_SYS_*` schemas (except `_SYS_BIC`) are denied by default via `schema_pattern`. |
| Table | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Table`) | Requires `include_tables` (default `true`). |
| View | [Dataset](../../metamodel/entities/dataset.md) (subtype: `View`) | Requires `include_views` (default `true`); the view definition is captured for lineage. |
| Calculation View | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Calculation View`) | Opt-in via `include_calculation_views` (default `false`). Read from `_SYS_REPO.ACTIVE_OBJECT`; column-level lineage is parsed from the XML, and table-level lineage from embedded SQLScript (`SqlScriptView`) bodies. |
| Stored Procedure (SQLScript) | [Data Job](../../metamodel/entities/dataJob.md) (subtype: `Stored Procedure`) + [Data Flow](../../metamodel/entities/dataFlow.md) (subtype: `Procedures Container`) | One Data Flow per schema. Requires `include_stored_procedures` (default `true`). Table-level lineage is parsed from the procedure body. |
| Column / field | SchemaField | Native type, nullability, and comments (as descriptions) are extracted. |
| Table- and column-level lineage | Lineage edges (`upstreamLineage`) | From view definitions and calc-view XML. View lineage requires `include_view_lineage` / `include_view_column_lineage` (default `true`). |
| Lineage / observed query | [Query](../../metamodel/entities/query.md) (subtype: —) | Query entities linked to lineage edges, including queries mined when `include_query_usage` (default `false`) is enabled. |
| Query executor | [Corp User](../../metamodel/entities/corpuser.md) (subtype: —) | Referenced only, as the actor of mined queries, from `HOST_SQL_PLAN_CACHE.USER_NAME`. Requires `include_query_usage` (default `false`). |
| Query history / usage | DatasetUsageStatistics, Operation | Mined from `_SYS_STATISTICS.HOST_SQL_PLAN_CACHE` via `include_query_usage` (default `false`). Usage also requires `include_usage_stats` (default `false`); operations also require `include_operational_stats` (default `true`). |
