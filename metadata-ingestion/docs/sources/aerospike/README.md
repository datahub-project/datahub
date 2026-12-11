## Overview

Aerospike is a high-performance, distributed NoSQL key-value database designed for real-time applications. Learn more in the [official Aerospike documentation](https://aerospike.com/docs/).

The DataHub integration for Aerospike extracts namespaces as containers and sets as datasets, including schema inference from sampled records. It also supports platform instance mapping, stateful ingestion for stale entity removal, and optional XDR (Cross-Datacenter Replication) metadata.

## Concept Mapping

| Source Concept | DataHub Concept                                                                         | Notes                                                                                  |
| -------------- | --------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------- |
| Namespace      | [Container](../../metamodel/entities/container.md) (subtype: `Namespace`)               | Top-level grouping of sets within a cluster.                                           |
| Set            | [Dataset](../../metamodel/entities/dataset.md) (subtype: —)                             | Primary ingested entity, analogous to a table.                                         |
| Record bins    | Schema fields (`schemaMetadata`)                                                        | Inferred from sampled records; skipped when `infer_schema_depth` is `0` (default `1`). |
| Cluster        | [Data Platform Instance](../../metamodel/entities/dataPlatformInstance.md) (subtype: —) | Optional via `platform_instance`; use when ingesting multiple clusters.                |
