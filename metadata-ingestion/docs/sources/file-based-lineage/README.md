## Overview

File Based Lineage is a storage and lakehouse platform. Learn more in the [official File Based Lineage documentation](https://datahub.com/docs/).

The DataHub integration for File Based Lineage covers file/lakehouse metadata entities such as datasets, paths, and containers. It also captures table- and column-level lineage.

## Concept Mapping

| Source Concept                                            | DataHub Concept                                              | Notes                                                                                                                                                                                                                                      |
| --------------------------------------------------------- | ------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `entity` (`name`, `platform`, `env`, `platform_instance`) | [Dataset](../../metamodel/entities/dataset.md) (subtype: —)  | Only `type: dataset` is supported; the URN is built from the platform, name, env and platform instance. Only lineage is written to it.                                                                                                     |
| `upstream` entries                                        | Table-level lineage (UpstreamLineage)                        | Each upstream dataset becomes an upstream of type `TRANSFORMED`. Only top-level `lineage` entries are processed.                                                                                                                           |
| `fineGrainedLineages`                                     | Column-level lineage (UpstreamLineage `fineGrainedLineages`) | `upstreams` / `downstreams` are [Schema Field](../../metamodel/entities/schemaField.md) URNs; `upstreamType`, `downstreamType`, `transformOperation` and `confidenceScore` are copied. Only emitted for entries that also list `upstream`. |

When `preserve_upstream` is enabled (default), existing table-level upstreams in DataHub are kept and merged with the file's; existing column-level lineage is replaced.
