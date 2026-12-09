## Overview

Metabase is a business intelligence and analytics platform. Learn more in the [official Metabase documentation](https://www.metabase.com/).

The DataHub integration for Metabase covers BI entities such as dashboards, charts, datasets, and related ownership context. It also captures table-level lineage and stateful deletion detection.

## Concept Mapping

| Source Concept | DataHub Concept                                                                               | Notes                                                                                                                                                                        |
| -------------- | --------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `"Metabase"`   | [Data Platform](../../metamodel/entities/dataPlatform.md)                                     |                                                                                                                                                                              |
| Dashboard      | [Dashboard](../../metamodel/entities/dashboard.md)                                            |                                                                                                                                                                              |
| Card/Question  | [Chart](../../metamodel/entities/chart.md)                                                    |                                                                                                                                                                              |
| Model          | [Dataset](../../metamodel/entities/dataset.md)                                                | SubTypes `["Metabase Model"]`; transforming models also get `"View"`. Only with `extract_models` (default `false`); otherwise models are emitted as Charts                   |
| Collection     | [Tag](../../metamodel/entities/tag.md) and [Container](../../metamodel/entities/container.md) | Container SubType `"Metabase Collection"`; nested collections keep parent containers. Tags with `extract_collections_as_tags` (default `true`)                               |
| Database Table | [Dataset](../../metamodel/entities/dataset.md)                                                | From connected database; referenced as Chart inputs and Model upstreams only, not emitted by this source                                                                     |
| User           | [User (a.k.a CorpUser)](../../metamodel/entities/corpuser.md)                                 | Ownership information                                                                                                                                                        |
| Model lineage  | Table- and column-level lineage                                                               | Model Datasets (with `extract_models`, default off) get upstream lineage to database tables, with column-level lineage where resolvable; Charts list source tables as inputs |
