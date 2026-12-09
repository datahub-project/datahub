## Overview

Superset is a business intelligence and analytics platform. Learn more in the [official Superset documentation](https://superset.apache.org/).

The DataHub integration for Superset covers BI entities such as dashboards, charts, datasets, and related ownership context. It also captures table-level lineage, tags, and stateful deletion detection.

## Concept Mapping

| Superset Concept                             | DataHub Concept                                           | Notes                                                                                                                                                                       |
| -------------------------------------------- | --------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `"superset"`                                 | [Data Platform](../../metamodel/entities/dataPlatform.md) |                                                                                                                                                                             |
| Dashboard                                    | [Dashboard](../../metamodel/entities/dashboard.md)        | When `ingest_dashboards` is enabled (default `true`); links to its charts via the `CHART-*` entries in the dashboard layout.                                                |
| Chart                                        | [Chart](../../metamodel/entities/chart.md)                | When `ingest_charts` is enabled (default `true`); input is the chart's Superset dataset; dataset columns the chart references are emitted as input fields.                  |
| Dataset (physical or virtual)                | [Dataset](../../metamodel/entities/dataset.md)            | When `ingest_datasets` is enabled (default `false`); named `<database>.<schema>.<table>` and tagged `superset:physical` or `superset:virtual`.                              |
| Dataset column / metric                      | [SchemaField](../../metamodel/entities/schemaField.md)    | When `ingest_datasets` is enabled; both dataset columns and metrics become schema fields.                                                                                   |
| Physical dataset table / virtual dataset SQL | Table- and column-level lineage                           | When `ingest_datasets` is enabled; upstream is the warehouse table on the database's backend platform (for example `postgres`); virtual datasets are parsed from their SQL. |
| Database                                     | Part of the dataset name                                  | No container is emitted; use `database_alias` to match names in other sources.                                                                                              |
| Dashboard / chart / dataset owner            | [CorpUser](../../metamodel/entities/corpuser.md)          | Technical owner, keyed by the owner's email address.                                                                                                                        |
| Custom tag on dashboard / chart              | [Tag](../../metamodel/entities/tag.md)                    | Only user-defined tags; merged with tags already present in DataHub.                                                                                                        |
| `domain` config                              | [Domain](../../metamodel/entities/domain.md)              | Assigned to dashboards, charts and datasets whose name matches the configured pattern.                                                                                      |
