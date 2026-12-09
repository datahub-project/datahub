## Overview

Microsoft Power BI is a business intelligence and analytics platform. Learn more in the [official Microsoft Power BI documentation](https://powerbi.microsoft.com/).

The DataHub integration for Microsoft Power BI covers BI entities such as dashboards, charts, datasets, and related ownership context. It also captures table- and column-level lineage, data profiling, ownership, tags, and stateful deletion detection.

## Concept Mapping

| Source Concept    | DataHub Concept                                                                                                                             | Notes                              |
| ----------------- | ------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------- |
| `Dashboard`       | [Dashboard](../../metamodel/entities/dashboard.md) (subtype: —)                                                                             |                                    |
| `Dataset's Table` | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Table`)                                                                           |                                    |
| `Tile`            | [Chart](../../metamodel/entities/chart.md) (subtype: `PowerBI Tile`)                                                                        |                                    |
| `Report.webUrl`   | `Chart.externalUrl`                                                                                                                         |                                    |
| `Workspace`       | [Container](../../metamodel/entities/container.md) (subtype: `Workspace`, `PersonalGroup`, `Personal`, `AdminWorkspace` or `AdminInsights`) | The subtype is the workspace type. |
| `Report`          | [Dashboard](../../metamodel/entities/dashboard.md) (subtype: `Report`)                                                                      |                                    |
| `PaginatedReport` | [Dashboard](../../metamodel/entities/dashboard.md) (subtype: `PaginatedReport`)                                                             |                                    |
| `Page`            | [Chart](../../metamodel/entities/chart.md) (subtype: `PowerBI Page`)                                                                        |                                    |
| `App`             | [Dashboard](../../metamodel/entities/dashboard.md) (subtype: `App`)                                                                         |                                    |
| `Dataset`         | [Container](../../metamodel/entities/container.md) (subtype: `Semantic Model`)                                                              |                                    |
| `User`            | [Corp User](../../metamodel/entities/corpuser.md) (subtype: —)                                                                              |                                    |
| `Endorsement`     | [Tag](../../metamodel/entities/tag.md) (subtype: —)                                                                                         |                                    |
| `Column lineage`  | Column-level lineage (`FineGrainedLineage`)                                                                                                 |                                    |

- If `Tile` is created from report then `Chart.externalUrl` is set to Report.webUrl.
- The `Page` is unavailable for PowerBI PaginatedReport, and is not extracted when `admin_apis_only` is enabled.
- `Dashboard` and `Tile` require `extract_dashboards` (default `true`); `Report`, `PaginatedReport` and `Page` require `extract_reports` (default `true`).
- `Workspace` is emitted as a `Container` when `extract_workspaces_to_containers` is enabled (default `true`); only workspace types listed in `workspace_type_filter` (default `["Workspace"]`) are ingested.
- Tables of datasets not used by any report or dashboard are emitted only with `extract_independent_datasets` (default `false`).
- `App` is emitted only when `extract_app` is enabled (default `false`).
- `Dataset` (semantic model) is emitted as a `Container` (SubType `Semantic Model`) holding its tables only when `extract_datasets_to_containers` is enabled.
- `User` is emitted as a `CorpUser` when `extract_ownership` and `ownership.create_corp_user` are enabled.
- `Endorsement` is emitted as a `Tag` on dashboards, reports and dataset tables when `extract_endorsements_to_tags` is enabled (default `false`).
