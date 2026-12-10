## Overview

Superset is a business intelligence and analytics platform. Learn more in the [official Superset documentation](https://superset.apache.org/).

The DataHub integration for Superset covers BI entities such as dashboards, charts, datasets, and related ownership context. It also captures table-level lineage, tags, and stateful deletion detection.

## Concept Mapping

| Source Concept                               | DataHub Concept                                                        | Notes                                                                                                                                                                       |
| -------------------------------------------- | ---------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `"superset"`                                 | [Data Platform](../../metamodel/entities/dataPlatform.md) (subtype: —) |                                                                                                                                                                             |
| Dashboard                                    | [Dashboard](../../metamodel/entities/dashboard.md) (subtype: —)        | When `ingest_dashboards` is enabled (default `true`); links to its charts via the `CHART-*` entries in the dashboard layout.                                                |
| Chart                                        | [Chart](../../metamodel/entities/chart.md) (subtype: —)                | When `ingest_charts` is enabled (default `true`); input is the chart's Superset dataset; dataset columns the chart references are emitted as input fields.                  |
| Dataset (physical or virtual)                | [Dataset](../../metamodel/entities/dataset.md) (subtype: —)            | When `ingest_datasets` is enabled (default `false`); named `<database>.<schema>.<table>` and tagged `superset:physical` or `superset:virtual`.                              |
| Dataset column / metric                      | [Schema Field](../../metamodel/entities/schemaField.md) (subtype: —)   | When `ingest_datasets` is enabled; both dataset columns and metrics become schema fields.                                                                                   |
| Physical dataset table / virtual dataset SQL | Table- and column-level lineage                                        | When `ingest_datasets` is enabled; upstream is the warehouse table on the database's backend platform (for example `postgres`); virtual datasets are parsed from their SQL. |
| Database                                     | Part of the dataset name                                               | No container is emitted; use `database_alias` to match names in other sources.                                                                                              |
| Dashboard / chart / dataset owner            | [Corp User](../../metamodel/entities/corpuser.md) (subtype: —)         | Technical owner, keyed by the owner's email address.                                                                                                                        |
| Custom tag on dashboard / chart              | [Tag](../../metamodel/entities/tag.md) (subtype: —)                    | Only user-defined tags; merged with tags already present in DataHub.                                                                                                        |
| `domain` config                              | [Domain](../../metamodel/entities/domain.md) (subtype: —)              | Assigned to dashboards, charts and datasets whose name matches the configured pattern.                                                                                      |
