## Overview

Json Schema is a storage and lakehouse platform. Learn more in the [official Json Schema documentation](https://json-schema.org/).

The DataHub integration for Json Schema covers file/lakehouse metadata entities such as datasets, paths, and containers. It also captures stateful deletion detection.

## Concept Mapping

| Source Concept                         | DataHub Concept                                                                         | Notes                                                                                                                                                                                                                                      |
| -------------------------------------- | --------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| JSON Schema file                       | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Schema`)                      | One dataset per `.json` file under `path` (a file, directory or URL). The dataset name is the schema `$id` (without `https:/` and `.json`), or the file name when there is no `$id`. All datasets go under the platform set in `platform`. |
| Schema properties                      | SchemaField                                                                             | Built from the schema after `$ref` resolution; property descriptions are carried over.                                                                                                                                                     |
| Schema `title` / `description` / `$id` | Dataset properties (`datasetProperties`)                                                | The top-level description becomes the dataset description, and a valid `$id` URL becomes the external URL. The display name follows `dataset_name_strategy` (default `BASENAME`).                                                          |
| Platform instance                      | [Data Platform Instance](../../metamodel/entities/dataPlatformInstance.md) (subtype: —) | Set via `platform_instance` (default: none); a `dataPlatformInstance` aspect is emitted only when it is set.                                                                                                                               |

No containers are emitted; navigation uses legacy `browsePaths` derived from the dataset name (the `$id` path, or the file name).
