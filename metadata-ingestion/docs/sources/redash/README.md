## Overview

Redash is a business intelligence and analytics platform. Learn more in the [official Redash documentation](https://redash.io/).

The DataHub integration for Redash covers BI entities such as dashboards, charts, datasets, and related ownership context. It also captures table-level lineage and stateful deletion detection.

## Concept Mapping

| Source Concept             | DataHub Concept                                                 | Notes                                                                                                                                                                                                                           |
| -------------------------- | --------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Dashboard                  | [Dashboard](../../metamodel/entities/dashboard.md) (subtype: —) | `dashboardInfo` with title, URL, last-modified actor, and a description taken from a text widget in the top-left cell. Drafts are skipped while `skip_draft` (default `true`).                                                  |
| Visualization (on a query) | [Chart](../../metamodel/entities/chart.md) (subtype: —)         | One chart per visualization, titled "query name + visualization name", with a chart type mapped from the visualization type. Visualizations of draft queries are skipped while `skip_draft` (default `true`).                   |
| Dashboard widgets          | Dashboard-to-chart links (`dashboardInfo.charts`)               | Links each dashboard to the charts of its visualization widgets.                                                                                                                                                                |
| Query data source          | Chart inputs (`chartInfo.inputs`)                               | Without SQL parsing, one dataset URN named after the data source's database. With `parse_table_names_from_sql` (default `false`), the tables parsed from the query SQL. Unmapped data source types use the `external` platform. |
