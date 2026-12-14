## Overview

Fivetran is a streaming or integration platform. Learn more in the [official Fivetran documentation](https://www.fivetran.com/).

The DataHub integration for Fivetran covers streaming/integration entities such as topics, connectors, pipelines, or jobs. It also captures column-level lineage and stateful deletion detection.

## Concept Mapping

| Source Concept                                  | DataHub Concept                                                                                                                                   | Notes                                                                                                                                    |
| ----------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------- |
| `Connector`                                     | [Data Flow](../../metamodel/entities/dataFlow.md) (subtype: —) and a connector-level [Data Job](../../metamodel/entities/dataJob.md) (subtype: —) |                                                                                                                                          |
| `Table` sync (source table → destination table) | [Data Job](../../metamodel/entities/dataJob.md) (subtype: —)                                                                                      | One per table pair, carrying table- and column-level lineage                                                                             |
| `Source`                                        | [Dataset](../../metamodel/entities/dataset.md) (subtype: —)                                                                                       |                                                                                                                                          |
| `Destination`                                   | [Dataset](../../metamodel/entities/dataset.md) (subtype: —)                                                                                       |                                                                                                                                          |
| `Connector Run`                                 | [Data Process Instance](../../metamodel/entities/dataProcessInstance.md) (subtype: —)                                                             |                                                                                                                                          |
| Google Sheets connector's sheet and named range | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Google Sheets` or `Google Sheets Named Range`)                                          | On platform `google_sheets`: `Google Sheets` for the sheet, `Google Sheets Named Range` for the named range (with the sheet as upstream) |

Source and destination tables are mapped to Dataset as the input and output of the per-table DataJob. Connector runs are attached to the connector-level DataJob. The Google Sheets datasets are only emitted when `api_config` is set.
