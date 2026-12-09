## Overview

Microsoft Power BI is a business intelligence and analytics platform. Learn more in the [official Microsoft Power BI documentation](https://powerbi.microsoft.com/).

The DataHub integration for Microsoft Power BI covers BI entities such as dashboards, charts, datasets, and related ownership context. It also captures table- and column-level lineage, data profiling, ownership, tags, and stateful deletion detection.

## Concept Mapping

| PowerBI           | Datahub                                                                                                                    |
| ----------------- | -------------------------------------------------------------------------------------------------------------------------- |
| `Dashboard`       | `Dashboard`                                                                                                                |
| `Dataset's Table` | `Dataset` (SubType `Table`)                                                                                                |
| `Tile`            | `Chart` (SubType `PowerBI Tile`)                                                                                           |
| `Report.webUrl`   | `Chart.externalUrl`                                                                                                        |
| `Workspace`       | `Container` (SubType is the workspace type: `Workspace`, `PersonalGroup`, `Personal`, `AdminWorkspace` or `AdminInsights`) |
| `Report`          | `Dashboard` (SubType `Report`)                                                                                             |
| `PaginatedReport` | `Dashboard` (SubType `PaginatedReport`)                                                                                    |
| `Page`            | `Chart` (SubType `PowerBI Page`)                                                                                           |
| `App`             | `Dashboard` (SubType `App`)                                                                                                |
| `Dataset`         | `Container` (SubType `Semantic Model`)                                                                                     |
| `User`            | `CorpUser`                                                                                                                 |
| `Endorsement`     | `Tag`                                                                                                                      |
| `Column lineage`  | `FineGrainedLineage`                                                                                                       |

- If `Tile` is created from report then `Chart.externalUrl` is set to Report.webUrl.
- The `Page` is unavailable for PowerBI PaginatedReport, and is not extracted when `admin_apis_only` is enabled.
- `Dashboard` and `Tile` require `extract_dashboards` (default `true`); `Report`, `PaginatedReport` and `Page` require `extract_reports` (default `true`).
- `Workspace` is emitted as a `Container` when `extract_workspaces_to_containers` is enabled (default `true`); only workspace types listed in `workspace_type_filter` (default `["Workspace"]`) are ingested.
- Tables of datasets not used by any report or dashboard are emitted only with `extract_independent_datasets` (default `false`).
- `App` is emitted only when `extract_app` is enabled (default `false`).
- `Dataset` (semantic model) is emitted as a `Container` (SubType `Semantic Model`) holding its tables only when `extract_datasets_to_containers` is enabled.
- `User` is emitted as a `CorpUser` when `extract_ownership` and `ownership.create_corp_user` are enabled.
- `Endorsement` is emitted as a `Tag` on dashboards, reports and dataset tables when `extract_endorsements_to_tags` is enabled (default `false`).
