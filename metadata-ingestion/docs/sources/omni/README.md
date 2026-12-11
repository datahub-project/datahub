## Overview

Omni is a cloud-native business intelligence platform. Learn more in the [official Omni documentation](https://docs.omni.co/).

The DataHub integration for Omni covers BI entities such as dashboards, charts, semantic datasets, and related ownership context. It also captures table- and column-level lineage, ownership, and stateful deletion detection.

## Concept Mapping

| Source Concept  | DataHub Concept                                                        | Notes                                                                                                                                                               |
| --------------- | ---------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `Folder`        | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Folder`)     | Upstream of the companion datasets of the documents it holds                                                                                                        |
| `Dashboard`     | [Dashboard](../../metamodel/entities/dashboard.md) (subtype: —)        | Published document with `hasDashboard=true`                                                                                                                         |
| `Dashboard`     | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Dashboard`)  | Companion dataset per document, with lineage from its Folder and column-level lineage from Views                                                                    |
| `Tile`          | [Chart](../../metamodel/entities/chart.md) (subtype: —)                | Each query presentation within a dashboard; inputs are its Topics                                                                                                   |
| `Topic`         | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Topic`)      | The semantic join graph entry point; upstream lineage from its Views                                                                                                |
| `Connection`    | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Connection`) | Upstream of the Models that use it                                                                                                                                  |
| `Model`         | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Model`)      | Upstream lineage from its Connection and base Model                                                                                                                 |
| `View`          | [Dataset](../../metamodel/entities/dataset.md) (subtype: `View`)       | Semantic layer table with dimensions and measures as schema fields; upstream lineage to its warehouse table                                                         |
| `Workbook`      | [Dashboard](../../metamodel/entities/dashboard.md) (subtype: —)        | Unpublished document, emitted like a published Dashboard (with its companion Dataset) but without Charts. Opt-in via `include_workbook_only` (default `false`)      |
| Warehouse table | [Dataset](../../metamodel/entities/dataset.md) (subtype: —)            | Referenced only as a View upstream (e.g. Snowflake, BigQuery tables); its subtype is set by that platform's own source                                              |
| Field lineage   | Column-level lineage (`fineGrainedLineages`)                           | Passthrough View fields to warehouse columns, and View fields to the companion Dashboard dataset. Requires `include_column_lineage` (default `true`)                |
| Document owner  | [Corp User](../../metamodel/entities/corpuser.md) (subtype: —)         | `DATAOWNER` of Dashboards and Charts; resolved to the owner's email via the Omni SCIM users API with `resolve_owner_emails` (default `true`), else the Omni user ID |
