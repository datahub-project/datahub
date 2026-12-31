## Overview

Amazon S3 is a storage and lakehouse platform. Learn more in the [official Amazon S3 documentation](https://aws.amazon.com/s3/).

The DataHub integration for Amazon S3 covers file/lakehouse metadata entities such as datasets, paths, and containers. It also captures data profiling, tags, and stateful deletion detection.

## Concept Mapping

| Source Concept                           | DataHub Concept                                                             | Notes                                                                            |
| ---------------------------------------- | --------------------------------------------------------------------------- | -------------------------------------------------------------------------------- |
| `"s3"`                                   | [Data Platform](../../metamodel/entities/dataPlatform.md) (subtype: —)      |                                                                                  |
| s3 object / Folder containing s3 objects | [Dataset](../../metamodel/entities/dataset.md) (subtype: —)                 |                                                                                  |
| s3 bucket                                | [Container](../../metamodel/entities/container.md) (subtype: `S3 bucket`)   |                                                                                  |
| s3 folder                                | [Container](../../metamodel/entities/container.md) (subtype: `Folder`)      |                                                                                  |
| AWS account                              | [Container](../../metamodel/entities/container.md) (subtype: `AWS Account`) | Emitted only when `aws_accounts` is set, as the parent of that account's buckets |
| s3 bucket / object tags                  | [Tag](../../metamodel/entities/tag.md) (subtype: —)                         | Attached to datasets when `use_s3_bucket_tags` / `use_s3_object_tags` is enabled |
