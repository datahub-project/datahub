## Overview

Dynamodb is a data platform used to store and query analytical or operational data. Learn more in the [official Dynamodb documentation](https://aws.amazon.com/dynamodb/).

The DataHub integration for Dynamodb covers core metadata entities such as datasets/tables/views, schema fields, and containers. It also captures tags and stateful deletion detection.

## Concept Mapping

| Source Concept                    | DataHub Concept                                           | Notes                                                                                                                                                           |
| --------------------------------- | --------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `"dynamodb"`                      | [Data Platform](../../metamodel/entities/dataPlatform.md) |                                                                                                                                                                 |
| DynamoDB Table                    | [Dataset](../../metamodel/entities/dataset.md)            |                                                                                                                                                                 |
| DynamoDB table tag                | [Tag](../../metamodel/entities/tag.md)                    | Opt-in via `extract_table_tags`                                                                                                                                 |
| DynamoDB Export to S3 destination | [Dataset](../../metamodel/entities/dataset.md)            | S3 dataset downstream of the table via COPY lineage. Opt-in via `include_s3_export_lineage`; column-level lineage also needs `include_s3_export_column_lineage` |
