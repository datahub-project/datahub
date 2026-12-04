## Overview

Feast is a machine learning platform. Learn more in the [official Feast documentation](https://feast.dev/).

The DataHub integration for Feast covers ML entities such as models, features, and related lineage metadata. It also captures table-level lineage and stateful deletion detection.

## Concept Mapping

| Feast Concept                                 | DataHub Concept                                                                                        | Notes                                                                                                                                                  |
| --------------------------------------------- | ------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `"feast"`                                     | [Data Platform](../../metamodel/entities/dataPlatform.md)                                              |                                                                                                                                                        |
| Feature view / on-demand feature view         | [MLFeatureTable](../../metamodel/entities/mlFeatureTable.md)                                           | Named `<project>.<feature view>`.                                                                                                                      |
| Entity                                        | [MLPrimaryKey](../../metamodel/entities/mlPrimaryKey.md)                                               | One per feature view that uses the entity; includes its value type.                                                                                    |
| Feature (field)                               | [MLFeature](../../metamodel/entities/mlFeature.md)                                                     | Includes its value type; description from the field's `description` tag.                                                                               |
| Batch / stream / request source               | [Dataset](../../metamodel/entities/dataset.md)                                                         | Referenced as the source of entities and features (for example platform `file`, `bigquery`, `kafka`, `snowflake`); the dataset itself is not ingested. |
| Owner on entity / feature view                | [CorpUser](../../metamodel/entities/corpuser.md) or [CorpGroup](../../metamodel/entities/corpGroup.md) | When `enable_owner_extraction` is enabled; mapped through `owner_mappings`.                                                                            |
| `name` tag on entity / feature view / feature | [Tag](../../metamodel/entities/tag.md)                                                                 | When `enable_tag_extraction` is enabled.                                                                                                               |
