## Overview

[ThoughtSpot](https://www.thoughtspot.com/) is a search- and AI-driven analytics platform used to author Liveboards (interactive dashboards), Answers (ad-hoc queries), and Worksheets (semantic models) over an organization's data warehouse.

The DataHub integration for ThoughtSpot ingests Liveboards as dashboards, Answers and Visualizations as charts, and Worksheets and Tables as datasets. When the ingestion principal can enumerate Orgs, those entities sit under Workspace containers; otherwise the catalog is flat.

Lineage is captured at both the table and column level: from Visualizations and Answers back to their Worksheets, and from federated Worksheets out to the underlying warehouse (Databricks, Snowflake, BigQuery, and similar). The connector also extracts ownership, ThoughtSpot tags, optional view counts, and uses stateful ingestion to soft-delete entities that disappear between runs.

## Concept Mapping

| Source Concept | DataHub Concept | Notes |
| --- | --- | --- |
| Workspace (Org) | [Container](../../metamodel/entities/container.md) (subtype: `Workspace`) | Parent of Liveboards, Answers and Logical Tables. Requires system-org admin to enumerate via `/orgs/search`. |
| Liveboard | [Dashboard](../../metamodel/entities/dashboard.md) (subtype: `Liveboard`) | Formerly called "Pinboard"; the REST API still uses `pinboard` in some legacy field names. |
| Answer | [Chart](../../metamodel/entities/chart.md) (subtype: `Answer`) | Standalone saved searches. |
| Visualization | [Chart](../../metamodel/entities/chart.md) (subtype: `Visualization`) | Charts/tiles embedded inside a Liveboard. |
| Worksheet / Model (`WORKSHEET`, `PRIVATE_WORKSHEET`) | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Worksheet`) | TS's semantic layer — joined logical model over connection tables. |
| SQL View / saved View (`SQL_VIEW`, `AGGR_WORKSHEET`) | [Dataset](../../metamodel/entities/dataset.md) (subtype: `View`) | TS-side SQL definition on top of a connection's schema; unknown Logical Table types also map to `View`. |
| Logical Table (`ONE_TO_ONE_LOGICAL`, `USER_DEFINED`) | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Table`) | One-to-one mapping of a physical source table, or imported (e.g. CSV) data. |
| Tag | [Tag](../../metamodel/entities/tag.md) (subtype: —) | On Liveboards, Answers, Visualizations and Logical Tables; resolved via `/tags/search`. Columns also get `Measure` / `Dimension` / `Temporal` tags. |
| Owner / Author | [Corp User](../../metamodel/entities/corpuser.md) (subtype: —) | `DATAOWNER` ownership; GUID-looking author values are skipped. Requires `include_ownership` (default `true`). |
| Column source reference | `upstreamLineage` with `fineGrainedLineages` | Worksheet → Table column-level lineage from TS's pre-resolved `columns[*].sources` field on `metadata/search`. |
| Liveboard / chart data source | Chart and dashboard input datasets | Lineage from Liveboards, Answers and Visualizations to the Logical Tables they query. |
| Federated connection table | [Dataset](../../metamodel/entities/dataset.md) (subtype: —) | Cross-platform upstream (`databricks` / `snowflake` / `bigquery` / etc.) with table- and column-level edges, configured via `external_connections`; only referenced, its subtype is set by that platform's own source. Requires `include_external_lineage` (default `true`). |
| View count | `dashboardUsageStatistics` / `chartUsageStatistics` | Cumulative lifetime counter from `metadata_search` `include_stats`. Requires `include_usage_stats` (default `true`). |
| Platform instance | [Data Platform Instance](../../metamodel/entities/dataPlatformInstance.md) (subtype: —) | Used in URNs when `platform_instance` is set. |
