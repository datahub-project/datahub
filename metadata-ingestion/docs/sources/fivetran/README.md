## Overview

Fivetran is a streaming or integration platform. Learn more in the [official Fivetran documentation](https://www.fivetran.com/).

The DataHub integration for Fivetran covers streaming/integration entities such as topics, connectors, pipelines, or jobs. It also captures column-level lineage and stateful deletion detection.

## Concept Mapping

| Fivetran                                        | Datahub                                                                                                                                                                                                               |
| ----------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `Connector`                                     | [DataFlow](https://docs.datahub.com/docs/generated/metamodel/entities/dataflow/) and a connector-level [DataJob](https://docs.datahub.com/docs/generated/metamodel/entities/datajob/)                                 |
| `Table` sync (source table → destination table) | [DataJob](https://docs.datahub.com/docs/generated/metamodel/entities/datajob/), one per table pair, carrying table- and column-level lineage                                                                          |
| `Source`                                        | [Dataset](https://docs.datahub.com/docs/generated/metamodel/entities/dataset/)                                                                                                                                        |
| `Destination`                                   | [Dataset](https://docs.datahub.com/docs/generated/metamodel/entities/dataset/)                                                                                                                                        |
| `Connector Run`                                 | [DataProcessInstance](https://docs.datahub.com/docs/generated/metamodel/entities/dataprocessinstance)                                                                                                                 |
| Google Sheets connector's sheet and named range | [Dataset](https://docs.datahub.com/docs/generated/metamodel/entities/dataset/) on platform `google_sheets`, subtype `Google Sheets` (sheet) and `Google Sheets Named Range` (named range, with the sheet as upstream) |

Source and destination tables are mapped to Dataset as the input and output of the per-table DataJob. Connector runs are attached to the connector-level DataJob. The Google Sheets datasets are only emitted when `api_config` is set.
