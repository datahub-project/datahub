## Overview

Microsoft Fabric OneLake is a storage and lakehouse platform. Learn more in the [official Microsoft Fabric OneLake documentation](https://learn.microsoft.com/fabric/onelake/onelake-overview).

The DataHub integration for Microsoft Fabric OneLake covers workspace, lakehouse, and warehouse containers, table datasets with schema metadata, and view datasets with view definitions and view-to-table lineage parsed from the view SQL. It also extracts query usage statistics from the SQL Analytics Endpoint's `queryinsights` views, and captures stateful deletion detection.

## Concept Mapping

| Source Concept                | DataHub Concept                                                                  | Notes                                                                                                                                      |
| ----------------------------- | -------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------ |
| Workspace                     | [Container](../../metamodel/entities/container.md) (subtype: `Fabric Workspace`) | Top-level organizational unit; emitted on the shared `fabric` platform, not `fabric-onelake`.                                              |
| Lakehouse                     | [Container](../../metamodel/entities/container.md) (subtype: `Fabric Lakehouse`) | Requires `extract_lakehouses` (default `true`).                                                                                            |
| Warehouse                     | [Container](../../metamodel/entities/container.md) (subtype: `Fabric Warehouse`) | Requires `extract_warehouses` (default `true`).                                                                                            |
| Schema                        | [Container](../../metamodel/entities/container.md) (subtype: `Fabric Schema`)    | Requires `extract_schemas` (default `true`); when off, tables and views sit directly under the lakehouse/warehouse.                        |
| Table                         | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Table`)                |                                                                                                                                            |
| View                          | [Dataset](../../metamodel/entities/dataset.md) (subtype: `View`)                 | Requires `extract_views` (default `true`) and `sql_endpoint.enabled` (default `true`).                                                     |
| View definition               | `upstreamLineage` on the view                                                    | Table- and column-level lineage parsed from the view SQL.                                                                                  |
| Query                         | [Query](../../metamodel/entities/query.md) (subtype: —)                          | View definitions and `queryinsights` queries; requires `usage.include_usage_statistics` and `usage.include_queries` (both default `true`). |
| `queryinsights` query history | `datasetUsageStatistics` and `operation` aspects                                 | Requires `usage.include_usage_statistics` (default `true`); operations also need `usage.include_operational_stats` (default `true`).       |

### Hierarchy Structure

```
Platform (fabric-onelake)
└── Workspace (Container)
    ├── Lakehouse (Container)
    │   └── Schema (Container)
    │       └── Table/View (Dataset)
    └── Warehouse (Container)
        └── Schema (Container)
            └── Table/View (Dataset)
```

### Platform Instance as Tenant

The Fabric REST API does not expose tenant-level endpoints. To represent tenant-level organization in DataHub, set the `platform_instance` configuration field to your tenant identifier (e.g., "contoso-tenant"). This will be included in all container and dataset URNs, effectively grouping all workspaces under the specified platform instance/tenant.
