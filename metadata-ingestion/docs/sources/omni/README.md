## Overview

Omni is a cloud-native business intelligence platform. Learn more in the [official Omni documentation](https://docs.omni.co/).

The DataHub integration for Omni covers BI entities such as dashboards, charts, semantic datasets, and related ownership context. It also captures table- and column-level lineage, ownership, and stateful deletion detection.

## Concept Mapping

| Omni Concept    | DataHub Concept                                    | Notes                                                                                                                    |
| --------------- | -------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------ |
| `Folder`        | [Dataset](../../metamodel/entities/dataset.md)     | SubType `"Folder"`                                                                                                       |
| `Dashboard`     | [Dashboard](../../metamodel/entities/dashboard.md) | Published document with `hasDashboard=true`                                                                              |
| `Dashboard`     | [Dataset](../../metamodel/entities/dataset.md)     | SubType `"Dashboard"` — companion dataset per document, with lineage from its Folder and column-level lineage from Views |
| `Tile`          | [Chart](../../metamodel/entities/chart.md)         | Each query presentation within a dashboard                                                                               |
| `Topic`         | [Dataset](../../metamodel/entities/dataset.md)     | SubType `"Topic"` — the semantic join graph entry point                                                                  |
| `Connection`    | [Dataset](../../metamodel/entities/dataset.md)     | SubType `"Connection"` — upstream of the Models that use it                                                              |
| `Model`         | [Dataset](../../metamodel/entities/dataset.md)     | SubType `"Model"` — upstream lineage from its Connection and base Model                                                  |
| `View`          | [Dataset](../../metamodel/entities/dataset.md)     | SubType `"View"` — semantic layer table with dimensions and measures as schema fields                                    |
| `Workbook`      | [Dashboard](../../metamodel/entities/dashboard.md) | Unpublished document, only with `include_workbook_only`; emitted like a published Dashboard (no separate subtype)        |
| Warehouse table | Lineage reference only                             | Not emitted as entities; referenced via URN in upstream lineage of Omni Views (e.g. Snowflake, BigQuery tables)          |
| Document owner  | Ownership relationship                             | Resolved to the owner's email via the Omni SCIM users API; propagated as `DATAOWNER` to Dashboards and Charts            |
