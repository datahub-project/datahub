## Overview

Power BI Report Server is a business intelligence and analytics platform. Learn more in the [official Power BI Report Server documentation](https://learn.microsoft.com/power-bi/report-server/).

The DataHub integration for Power BI Report Server covers BI entities such as dashboards, charts, datasets, and related ownership context. It also captures ownership and stateful deletion detection.

## Concept Mapping

| Source Concept               | DataHub Concept                                                 | Notes                                                                                                                                                                      |
| ---------------------------- | --------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `Paginated Report`           | [Dashboard](../../metamodel/entities/dashboard.md) (subtype: —) | Read from the `Reports` API                                                                                                                                                |
| `Power BI Report`            | [Dashboard](../../metamodel/entities/dashboard.md) (subtype: —) | Read from the `PowerBIReports` API                                                                                                                                         |
| `Linked Report`              | [Dashboard](../../metamodel/entities/dashboard.md) (subtype: —) | Read from the `LinkedReports` API                                                                                                                                          |
| `Mobile Report`              | Not ingested                                                    |                                                                                                                                                                            |
| `Dataset`, `Data Source`     | Not ingested                                                    |                                                                                                                                                                            |
| Report creator (`CreatedBy`) | [Corp User](../../metamodel/entities/corpuser.md) (subtype: —)  | Added as a Dashboard owner (type from `ownership_type`, default `NONE`); the user is only emitted if not already in DataHub. Requires `extract_ownership` (default `true`) |
