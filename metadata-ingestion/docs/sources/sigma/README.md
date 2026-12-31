## Overview

Sigma is a business intelligence and analytics platform. Learn more in the [official Sigma documentation](https://www.sigmacomputing.com/).

The DataHub integration for Sigma covers BI entities such as dashboards, charts, datasets, and related ownership context. It also captures table-level lineage, ownership, tags, and stateful deletion detection.

## Concept Mapping

| Source Concept       | DataHub Concept                                                                      | Notes                                                                                                                                                                               |
| -------------------- | ------------------------------------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `Workspace`          | [Container](../../metamodel/entities/container.md) (subtype: `Sigma Workspace`)      |                                                                                                                                                                                     |
| `Workbook`           | [Dashboard](../../metamodel/entities/dashboard.md) (subtype: `Sigma Workbook`)       |                                                                                                                                                                                     |
| `Page`               | [Dashboard](../../metamodel/entities/dashboard.md) (subtype: —)                      |                                                                                                                                                                                     |
| `Element`            | [Chart](../../metamodel/entities/chart.md) (subtype: —)                              |                                                                                                                                                                                     |
| `Dataset`            | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Sigma Dataset`)            | Requires `ingest_datasets` (default `true`)                                                                                                                                         |
| `Data Model`         | [Container](../../metamodel/entities/container.md) (subtype: `Sigma Data Model`)     | Nested under its Workspace. Requires `ingest_data_models` (default `true`)                                                                                                          |
| `Data Model Element` | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Sigma Data Model Element`) | Nested under its Data Model; upstream lineage to warehouse tables, Sigma Datasets or other elements, including column-level lineage. Requires `ingest_data_models` (default `true`) |
| `Badge`              | [Tag](../../metamodel/entities/tag.md) (subtype: —)                                  | Badge on a Dataset, Data Model or Workbook                                                                                                                                          |
| `User`               | [Corp User](../../metamodel/entities/corpuser.md) (subtype: —)                       | Optionally Extracted as owners, with `ingest_owner` (default `true`)                                                                                                                |
