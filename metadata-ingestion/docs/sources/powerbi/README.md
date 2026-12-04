## Overview

Microsoft Power BI is a business intelligence and analytics platform. Learn more in the [official Microsoft Power BI documentation](https://powerbi.microsoft.com/).

The DataHub integration for Microsoft Power BI covers BI entities such as dashboards, charts, datasets, and related ownership context. It also captures table- and column-level lineage, data profiling, ownership, tags, and stateful deletion detection.

## Concept Mapping

| PowerBI           | Datahub              |
| ----------------- | -------------------- |
| `Dashboard`       | `Dashboard`          |
| `Dataset's Table` | `Dataset`            |
| `Tile`            | `Chart`              |
| `Report.webUrl`   | `Chart.externalUrl`  |
| `Workspace`       | `Container`          |
| `Report`          | `Dashboard`          |
| `PaginatedReport` | `Dashboard`          |
| `Page`            | `Chart`              |
| `App`             | `Dashboard`          |
| `Dataset`         | `Container`          |
| `User`            | `CorpUser`           |
| `Column lineage`  | `FineGrainedLineage` |

- If `Tile` is created from report then `Chart.externalUrl` is set to Report.webUrl.
- The `Page` is unavailable for PowerBI PaginatedReport.
- `Dataset` (semantic model) is emitted as a `Container` (SubType `Semantic Model`) holding its tables only when `extract_datasets_to_containers` is enabled.
- `User` is emitted as a `CorpUser` when `extract_ownership` and `ownership.create_corp_user` are enabled.
