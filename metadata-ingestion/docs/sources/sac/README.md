## Overview

SAP Analytics Cloud is a business intelligence and analytics platform. Learn more in the [official SAP Analytics Cloud documentation](https://www.sap.com/products/technology-platform/analytics-cloud.html).

The DataHub integration for SAP Analytics Cloud covers BI entities such as dashboards, charts, datasets, and related ownership context. It also captures table-level lineage and stateful deletion detection.

## Concept Mapping

| SAP Analytics Cloud                                              | DataHub                                                                                                      |
| ---------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------ |
| `Story`                                                          | `Dashboard`                                                                                                  |
| `Application`                                                    | `Dashboard`                                                                                                  |
| `Live Data Model`                                                | `Dataset`                                                                                                    |
| `Import Data Model`                                              | `Dataset`                                                                                                    |
| `Model`                                                          | `Dataset`                                                                                                    |
| Live model source (BW query, HANA view, S/4HANA, SAP Datasphere) | Upstream `Dataset` (lineage; column-level for SAP Datasphere when `resolve_datasphere_column_lineage` is on) |
