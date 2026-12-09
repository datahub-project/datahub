## Overview

Power BI Report Server is a business intelligence and analytics platform. Learn more in the [official Power BI Report Server documentation](https://learn.microsoft.com/power-bi/report-server/).

The DataHub integration for Power BI Report Server covers BI entities such as dashboards, charts, datasets, and related ownership context. It also captures ownership and stateful deletion detection.

## Concept Mapping

| Power BI Report Server | Datahub     |
| ---------------------- | ----------- |
| `Paginated Report`     | `Dashboard` |
| `Power BI Report`      | `Dashboard` |
| `Mobile Report`        | `N/A`       |
| `Linked Report`        | `Dashboard` |
| `Dataset, Datasource`  | `N/A`       |
| `Report owner`         | `CorpUser`  |
