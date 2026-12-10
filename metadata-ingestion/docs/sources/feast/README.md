## Overview

Feast is a machine learning platform. Learn more in the [official Feast documentation](https://feast.dev/).

The DataHub integration for Feast covers ML entities such as models, features, and related lineage metadata. It also captures table-level lineage and stateful deletion detection.

## Concept Mapping

| Source Concept                                | DataHub Concept                                                                                                                    | Notes                                                                                                                                                  |
| --------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `"feast"`                                     | [Data Platform](../../metamodel/entities/dataPlatform.md) (subtype: —)                                                             |                                                                                                                                                        |
| Feature view / on-demand feature view         | [ML Feature Table](../../metamodel/entities/mlFeatureTable.md) (subtype: —)                                                        | Named `<project>.<feature view>`.                                                                                                                      |
| Entity                                        | [ML Primary Key](../../metamodel/entities/mlPrimaryKey.md) (subtype: —)                                                            | One per feature view that uses the entity; includes its value type.                                                                                    |
| Feature (field)                               | [ML Feature](../../metamodel/entities/mlFeature.md) (subtype: —)                                                                   | Includes its value type; description from the field's `description` tag.                                                                               |
| Batch / stream / request source               | [Dataset](../../metamodel/entities/dataset.md) (subtype: —)                                                                        | Referenced as the source of entities and features (for example platform `file`, `bigquery`, `kafka`, `snowflake`); the dataset itself is not ingested. |
| Owner on entity / feature view                | [Corp User](../../metamodel/entities/corpuser.md) (subtype: —) or [Corp Group](../../metamodel/entities/corpGroup.md) (subtype: —) | When `enable_owner_extraction` is enabled; mapped through `owner_mappings`.                                                                            |
| `name` tag on entity / feature view / feature | [Tag](../../metamodel/entities/tag.md) (subtype: —)                                                                                | When `enable_tag_extraction` is enabled.                                                                                                               |
