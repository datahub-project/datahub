## Overview

[Hex](https://hex.tech/) is a collaborative data workspace where teams build interactive notebooks combining SQL, Python, and visualizations.

The DataHub integration emits Hex Projects (Dashboards) and Components (Charts) along with workspace containers, ownership, tags from Collections/Status/Categories, usage statistics, and upstream lineage to the warehouses Hex queries. It also emits per-project run history, and per-project context documents for AI agent retrieval (opt-in via `include_context_documents`). Upstream lineage is produced directly from Hex's own APIs (SQL parsing by default; Hex's `queriedTables` API can be enabled on Hex Enterprise workspaces) — no warehouse ingestion dependency is required.

## Concept Mapping

| Source Concept | DataHub Concept                                                         | Notes                                                                                                                                                                                       |
| -------------- | ----------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `"hex"`        | [Data Platform](../../metamodel/entities/dataPlatform.md) (subtype: —)  |                                                                                                                                                                                             |
| Workspace      | [Container](../../metamodel/entities/container.md) (subtype: —)         | Parent container for all projects and components in the workspace.                                                                                                                          |
| Project        | [Dashboard](../../metamodel/entities/dashboard.md) (subtype: `Project`) | Carries usage statistics, last refresh time from run history (`include_run_history`, default `true`), and upstream lineage edges to warehouse datasets (`include_lineage`, default `true`). |
| Component      | [Chart](../../metamodel/entities/chart.md) (subtype: `Component`)       | Reusable shared cell group with its own visualization; linked to importing projects via `DashboardInfo.charts`. Requires `include_components` (default `true`).                             |
| Collection     | [Tag](../../metamodel/entities/tag.md) (subtype: —)                     | Emitted as `hex:collection:<name>` when `collections_as_tags` is enabled (default `true`).                                                                                                  |
| Status         | [Tag](../../metamodel/entities/tag.md) (subtype: —)                     | Emitted as `hex:status:<name>` when `status_as_tag` is enabled (default `true`).                                                                                                            |
| Category       | [Tag](../../metamodel/entities/tag.md) (subtype: —)                     | Emitted as `hex:category:<name>` when `categories_as_tags` is enabled (default `true`).                                                                                                     |
| Project Doc    | [Document](../../metamodel/entities/document.md) (subtype: —)           | One per Project and per Component when `include_context_documents` is enabled (default `false`). Hidden from global search; linked to the Dashboard/Chart for AI agents.                    |

Other Hex concepts are not mapped to DataHub entities yet.
