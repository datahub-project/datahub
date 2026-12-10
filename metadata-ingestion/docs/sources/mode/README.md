## Overview

Mode is a business intelligence and analytics platform. Learn more in the [official Mode documentation](https://mode.com/).

The DataHub integration for Mode covers BI entities such as dashboards, charts, datasets, and related ownership context. It also captures table- and column-level lineage, ownership, and stateful deletion detection.

## Concept Mapping

| Source Concept                  | DataHub Concept                                                            | Notes                                                                                                                 |
| ------------------------------- | -------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------- |
| `"mode"`                        | [Data Platform](../../metamodel/entities/dataPlatform.md) (subtype: —)     |                                                                                                                       |
| Collection (space)              | [Container](../../metamodel/entities/container.md) (subtype: `Collection`) | Personal collections are excluded by default (`exclude_personal_collections`, and `space_pattern` denies `Personal`). |
| Report                          | [Dashboard](../../metamodel/entities/dashboard.md) (subtype: `Report`)     | Placed in its collection's container and links to its charts and the Mode datasets it imports.                        |
| Query                           | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Query`)          | Holds the query SQL and the output schema inferred from it.                                                           |
| Dataset (reusable)              | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Dataset`)        | Placed in its collection's container.                                                                                 |
| Query SQL                       | [Query](../../metamodel/entities/query.md) (subtype: —)                    | Query statement, keyed by query, data source and last run; referenced from lineage edges.                             |
| Chart                           | [Chart](../../metamodel/entities/chart.md) (subtype: `Chart`)              | Input is its query, with the query columns it uses as input fields.                                                   |
| Query output column             | [Schema Field](../../metamodel/entities/schemaField.md) (subtype: —)       | Tagged `Measure` or `Dimension` by a name/type heuristic when `tag_measures_and_dimensions` is enabled.               |
| Query SQL against a data source | Table- and column-level lineage                                            | Parsed from the SQL; upstreams are tables on the data source's warehouse platform.                                    |
| Report / chart creator          | [Corp User](../../metamodel/entities/corpuser.md) (subtype: —)             | Owner of reports and charts; username, or email when `owner_username_instead_of_email` is disabled.                   |
| Report view count               | Dashboard usage statistics                                                 |                                                                                                                       |
