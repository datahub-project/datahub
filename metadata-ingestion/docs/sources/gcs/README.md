## Overview

Google Cloud Storage is a storage and lakehouse platform. Learn more in the [official Google Cloud Storage documentation](https://cloud.google.com/storage).

The DataHub integration for Google Cloud Storage covers file/lakehouse metadata entities such as datasets, paths, and containers. It also captures stateful deletion detection.

## Concept Mapping

| Source Concept                             | DataHub Concept                                                            | Notes                                                                                                    |
| ------------------------------------------ | -------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------- |
| `"gcs"`                                    | [Data Platform](../../metamodel/entities/dataPlatform.md) (subtype: —)     | Displayed as Google Cloud Storage.                                                                       |
| GCS object / folder containing GCS objects | [Dataset](../../metamodel/entities/dataset.md) (subtype: —)                | One dataset per table resolved by `path_specs`.                                                          |
| GCS bucket                                 | [Container](../../metamodel/entities/container.md) (subtype: `GCS bucket`) |                                                                                                          |
| GCS folder                                 | [Container](../../metamodel/entities/container.md) (subtype: `Folder`)     | One per folder level between the bucket and the dataset; `emit_folders_only` path specs emit only these. |
