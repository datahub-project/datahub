## Overview

Azure Blob Storage is a storage and lakehouse platform. Learn more in the [official Azure Blob Storage documentation](https://learn.microsoft.com/azure/storage/blobs/storage-blobs-introduction).

The DataHub integration for Azure Blob Storage covers file/lakehouse metadata entities such as datasets, paths, and containers. It also captures data profiling, tags, and stateful deletion detection.

## Concept Mapping

| Source Concept                         | DataHub Concept                                                               | Notes                                                                                                                  |
| -------------------------------------- | ----------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------- |
| `"abs"`                                | [Data Platform](../../metamodel/entities/dataPlatform.md) (subtype: —)        |                                                                                                                        |
| ABS blob / folder containing ABS blobs | [Dataset](../../metamodel/entities/dataset.md) (subtype: —)                   | One dataset per table resolved by `path_specs`.                                                                        |
| ABS container                          | [Container](../../metamodel/entities/container.md) (subtype: `ABS container`) |                                                                                                                        |
| ABS folder                             | [Container](../../metamodel/entities/container.md) (subtype: `Folder`)        | One per folder level between the container and the dataset; `emit_folders_only` path specs emit only these.            |
| ABS blob index tags                    | [Tag](../../metamodel/entities/tag.md) (subtype: —)                           | Opt-in via `use_abs_blob_tags` (default `None`, off); `key:value` tags attached to datasets that map to a single blob. |
