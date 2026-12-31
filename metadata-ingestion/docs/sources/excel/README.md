## Overview

Excel is a storage and lakehouse platform. Learn more in the [official Excel documentation](https://www.microsoft.com/microsoft-365/excel).

The DataHub integration for Excel covers file/lakehouse metadata entities such as datasets, paths, and containers. It also captures data profiling and stateful deletion detection.

## Concept Mapping

| Source Concept                        | DataHub Concept                                                        | Notes                                                                                                                 |
| ------------------------------------- | ---------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------- |
| Excel worksheet                       | [Dataset](../../metamodel/entities/dataset.md) (subtype: —)            | URN name pattern `{path}/[{filename}]{sheet_name}`; only the active sheet when `active_sheet_only` (default `false`). |
| Directory in the file path            | [Container](../../metamodel/entities/container.md) (subtype: `Folder`) | One per directory level, keyed by GUID; for S3 and ABS paths the bucket/container is also a `Folder`.                 |
| S3 bucket / S3 object / ABS blob tags | [Tag](../../metamodel/entities/tag.md) (subtype: —)                    | Opt-in via `use_s3_bucket_tags` / `use_s3_object_tags` / `use_abs_blob_tags` (all default `false`).                   |

:::info Excel workbook

The Excel workbook file itself does not become a separate DataHub entity - only the individual worksheets within it are ingested as datasets.
:::
