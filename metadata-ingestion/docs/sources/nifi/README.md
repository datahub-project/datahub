## Overview

Apache NiFi is a streaming or integration platform. Learn more in the [official Apache NiFi documentation](https://nifi.apache.org/).

The DataHub integration for Apache NiFi covers streaming/integration entities such as topics, connectors, pipelines, or jobs. It also captures table-level lineage and stateful deletion detection.

## Concept Mapping

| Source Concept                                                      | DataHub Concept                                                               | Notes                                                                                                      |
| ------------------------------------------------------------------- | ----------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------- |
| `"Nifi"`                                                            | [Data Platform](../../metamodel/entities/dataPlatform.md) (subtype: —)        |                                                                                                            |
| Nifi flow                                                           | [Data Flow](../../metamodel/entities/dataFlow.md) (subtype: —)                |                                                                                                            |
| Nifi Ingress / Egress Processor                                     | [Data Job](../../metamodel/entities/dataJob.md) (subtype: —)                  |                                                                                                            |
| Nifi Remote Port                                                    | [Data Job](../../metamodel/entities/dataJob.md) (subtype: —)                  |                                                                                                            |
| Nifi Port with remote connections                                   | [Dataset](../../metamodel/entities/dataset.md) (subtype: —)                   |                                                                                                            |
| Nifi Process Group                                                  | [Container](../../metamodel/entities/container.md) (subtype: `Process Group`) | Only with `emit_process_group_as_container: true` (default `false`)                                        |
| S3 / SFTP location read or written by an Ingress / Egress Processor | [Dataset](../../metamodel/entities/dataset.md) (subtype: —)                   | On the `s3` or `file` platform. Input / output of the processor's Data Job, derived from provenance events |
