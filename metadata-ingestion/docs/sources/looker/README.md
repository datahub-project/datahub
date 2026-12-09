## Overview

Looker is a business intelligence and analytics platform. Learn more in the [official Looker documentation](https://cloud.google.com/looker).

The DataHub integration for Looker covers BI entities such as dashboards, charts, datasets, and related ownership context. It also captures table- and column-level lineage, usage statistics, ownership, and stateful deletion detection.

## Concept Mapping

| Looker Concept                  | DataHub Entity (Subtype)   | Notes                                                                                                                                                                                                                           |
| ------------------------------- | -------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Folder                          | Container (Folder)         | `looker` module. Nested folders keep their parent folder containers.                                                                                                                                                            |
| Dashboard                       | Dashboard                  | `looker` module. Placed in its Folder container; links to its tiles as charts. Usage statistics when `extract_usage_history` is enabled.                                                                                        |
| Look / Dashboard element (tile) | Chart (Look)               | `looker` module. All charts get the `Look` subtype, including independent Looks (Looks on no dashboard, only with `extract_independent_looks`, default `false`). Inputs are the Explore datasets it queries, with input fields. |
| LookML Model                    | Container (LookML Model)   | `looker` module. Groups the Explores of the model.                                                                                                                                                                              |
| Explore                         | Dataset (Explore)          | `looker` module. Nested under its LookML Model container. Upstream lineage to the LookML View datasets it joins, including column-level lineage.                                                                                |
| LookML Project                  | Container (LookML Project) | `lookml` module. Groups the LookML View datasets of the project.                                                                                                                                                                |
| LookML View                     | Dataset (View)             | `lookml` module. Nested under its LookML Project container. Upstream lineage to warehouse tables (or other views), including column-level lineage.                                                                              |
| Dimension / Measure field       | SchemaField                | Fields of Explore and View datasets, tagged `Dimension`, `Measure` or `Temporal` (`tag_measures_and_dimensions`); LookML field `tags` and `group_label` also become tags.                                                       |
| Dashboard / Look owner          | Ownership (CorpUser)       | `looker` module, `extract_owners`. The owner is emitted as `DATAOWNER` on Dashboards and Charts, keyed by the user's email; no CorpUser entities are emitted.                                                                   |
