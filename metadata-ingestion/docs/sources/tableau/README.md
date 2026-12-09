## Overview

Tableau is a business intelligence and analytics platform. Learn more in the [official Tableau documentation](https://www.tableau.com/).

The DataHub integration for Tableau covers BI entities such as dashboards, charts, datasets, and related ownership context. It also captures table- and column-level lineage, usage statistics, ownership, tags, and stateful deletion detection.

:::info Ingestion through UI

The following video shows you how to get started with ingesting Tableau metadata through the UI.

<div
  style={{
    position: "relative",
    paddingBottom: "57.692307692307686%",
    height: 0
  }}
>
  <iframe
    src="https://www.loom.com/embed/ef521c4e66564614a6ddde35dc3840f8"
    frameBorder={0}
    webkitallowfullscreen=""
    mozallowfullscreen=""
    allowFullScreen=""
    style={{
      position: "absolute",
      top: 0,
      left: 0,
      width: "100%",
      height: "100%"
    }}
  />
</div>
:::

## Concept Mapping

| Source Concept              | DataHub Concept                                               | Notes                                                                                                                             |
| --------------------------- | ------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------- |
| `"Tableau"`                 | [Data Platform](../../metamodel/entities/dataPlatform.md)     |
| Project                     | [Container](../../metamodel/entities/container.md)            | SubType `"Project"`                                                                                                               |
| Embedded DataSource         | [Dataset](../../metamodel/entities/dataset.md)                | SubType `"Embedded Data Source"`                                                                                                  |
| Published DataSource        | [Dataset](../../metamodel/entities/dataset.md)                | SubType `"Published Data Source"`                                                                                                 |
| Custom SQL Table            | [Dataset](../../metamodel/entities/dataset.md)                | SubTypes `"View"`, `"Custom SQL"`                                                                                                 |
| Embedded or External Tables | [Dataset](../../metamodel/entities/dataset.md)                | Only with `ingest_tables_external`; otherwise referenced as lineage upstreams only                                                |
| Sheet                       | [Chart](../../metamodel/entities/chart.md)                    |                                                                                                                                   |
| Dashboard                   | [Dashboard](../../metamodel/entities/dashboard.md)            |                                                                                                                                   |
| User                        | [User (a.k.a CorpUser)](../../metamodel/entities/corpuser.md) | Optionally Extracted as owners, with `ingest_owner` (default `false`)                                                             |
| Workbook                    | [Container](../../metamodel/entities/container.md)            | SubType `"Workbook"`                                                                                                              |
| Tag                         | [Tag](../../metamodel/entities/tag.md)                        | Optionally Extracted, with `ingest_tags` (default `false`)                                                                        |
| Site                        | [Container](../../metamodel/entities/container.md)            | SubType `"Site"`; parent of root Projects. Optional via `add_site_container`                                                      |
| Virtual Connection          | [Container](../../metamodel/entities/container.md)            | SubType `"Virtual Connection"`; nested under its Project. Requires `ingest_virtual_connections` (default `true`)                  |
| Virtual Connection Table    | [Dataset](../../metamodel/entities/dataset.md)                | SubType `"Virtual Connection Table"`; in its Virtual Connection container. Requires `ingest_virtual_connections` (default `true`) |
| Field lineage               | Column-level lineage (`fineGrainedLineages`)                  | Data source and Custom SQL fields to upstream columns                                                                             |
