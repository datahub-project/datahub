## Overview

[Cube](https://cube.dev/) is a headless semantic layer that defines metrics, dimensions, and joins once and exposes them to BI tools, data apps, and AI agents through SQL, REST, and GraphQL APIs. Its data model is organised into **cubes** (business entities such as orders or customers) and **views** (curated, query-ready datasets built on top of cubes).

This source ingests the Cube data model into DataHub. **Cubes** become datasets (subtype `Cube`). **Views** become datasets with subtype `Semantic Model` by default; set `emit_semantic_model_entities: true` to emit them as first-class `semanticModel` entities (with logical datasets and `metric` entities per measure) instead. It supports both **Cube Core** (self-hosted, via the `/v1/meta` REST endpoint) and **Cube Cloud**, where it merges `/v1/meta` (structural and presentation metadata) with the richer **Metadata API** (warehouse and column-level lineage). On Cube Cloud the connector can mint the metadata-scoped token automatically via the Control Plane API. DataHub captures descriptions, measure/dimension classification, view-to-cube lineage, and — where the deployment exposes it — column-level lineage down to the underlying warehouse tables. On Cube Cloud it also ingests saved **reports** as charts and **workbooks** as dashboards via the Platform API, extending lineage to the BI consumption layer. Stateful ingestion removes cubes and views that have been deleted from the model.

## Concept Mapping

| Source Concept | DataHub Concept | Notes |
| --- | --- | --- |
| Deployment / data model | [Container](../../metamodel/entities/container.md) (subtype: `Cube Deployment`) | Parent of all cubes, views and workbooks. |
| Cube | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Cube`) | Requires `include_cubes` (default `true`). |
| View (default) | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Semantic Model`) | Requires `include_views` (default `true`). |
| View (semantic-model mode) | [Semantic Model](../../metamodel/entities/semanticModel.md) (subtype: —) | Replaces the view dataset. Opt-in via `emit_semantic_model_entities` (default `false`). |
| Cube included in a view (semantic-model mode) | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Semantic Model Dataset`) | One logical dataset per included cube, with the `Cube` dataset as upstream. Opt-in via `emit_semantic_model_entities` (default `false`). |
| View measure (semantic-model mode) | [Metric](../../metamodel/entities/metric.md) (subtype: —) | Opt-in via `emit_semantic_model_entities` (default `false`). |
| Measure / Dimension | Schema field | Primary keys marked as key; measure aggregation in native type. |
| Member kind | [Tag](../../metamodel/entities/tag.md) (subtype: —) | `Measure`, `Dimension` and `Temporal` tags on schema fields. Requires `tag_measures_and_dimensions` (default `true`). |
| `format` / `drillMembers` / `cumulative` | Schema field `jsonProps` | Requires `emit_member_details` (default `true`). |
| `joins` / `hierarchies` / `folders` / `preAggregations` | Dataset `customProperties` | Requires `emit_member_details` (default `true`). |
| `public` / `isVisible` | Ingestion filter | Hidden cubes/members are skipped unless `include_hidden` (default `false`). |
| `table_references` / cube `sql` | `upstreamLineage` to warehouse tables | Requires `include_lineage` (default `true`); SQL parsing requires `parse_sql_for_lineage` (default `true`) and a warehouse platform. |
| Warehouse table | [Dataset](../../metamodel/entities/dataset.md) (subtype: —) | Only referenced as a lineage upstream; its subtype is set by that platform's own source. |
| View → included cubes | `upstreamLineage` | Requires `include_lineage` (default `true`). |
| View member `aliasMember` / cube column mapping | `fineGrainedLineages` | Column-level lineage to cubes and warehouse tables. Requires `include_column_lineage` (default `true`). |
| `meta` | `ownership`, `globalTags`, `glossaryTerms`, `institutionalMemory`, `domains` | Via `meta_mapping` / `column_meta_mapping`; requires `enable_meta_mapping` (default `true`). Domains can also come from `domain`. |
| Report (Cube Cloud) | [Chart](../../metamodel/entities/chart.md) (subtype: —) | Input lineage to queried cubes/views. Requires `include_reports` (default `true`). |
| Workbook (Cube Cloud) | [Dashboard](../../metamodel/entities/dashboard.md) (subtype: —) | Contains its reports' charts. Requires `include_workbooks` (default `true`). |
| Report / workbook owner | [Corp User](../../metamodel/entities/corpuser.md) (subtype: —) | Owner on the chart or dashboard, from the owner's email. |
| Platform instance | [Data Platform Instance](../../metamodel/entities/dataPlatformInstance.md) (subtype: —) | Used in URNs when `platform_instance` is set. |
