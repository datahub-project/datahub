## Overview

Salesforce is a DataHub utility or metadata-focused integration. Learn more in the [official Salesforce documentation](https://www.salesforce.com/).

The DataHub integration for Salesforce covers metadata entities and operational objects relevant to this connector. It also captures table-level lineage, data profiling, tags, and stateful deletion detection.

## Concept Mapping

| Source Concept  | DataHub Concept                                                           | Notes                                                                                                                       |
| --------------- | ------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------- |
| `Salesforce`    | [Data Platform](../../metamodel/entities/dataPlatform.md) (subtype: —)    |                                                                                                                             |
| Standard Object | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Object`)        |                                                                                                                             |
| Custom Object   | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Custom Object`) |                                                                                                                             |
| Reference field | Table-level lineage (`upstreamLineage`)                                   | Referenced objects become upstreams of the object. Only when `use_referenced_entities_as_upstreams: true` (off by default). |
