## Overview

Snaplogic is a streaming or integration platform. Learn more in the [official Snaplogic documentation](https://www.snaplogic.com/).

The DataHub integration for Snaplogic covers streaming/integration entities such as topics, connectors, pipelines, or jobs. It also captures table- and column-level lineage.

## Concept Mapping

| Source Concept | DataHub Concept | Notes |
| -------------- | --------------- | ----- |
| Snap-pack | [Data Platform](../../metamodel/entities/dataPlatform.md) (subtype: —) | Parsed from the OpenLineage namespace, either directly (e.g., Snowflake) or from connection details (e.g., `sqlserver` → `mssql`) |
| Pipeline | [Data Flow](../../metamodel/entities/dataFlow.md) (subtype: —) | |
| Snap | [Data Job](../../metamodel/entities/dataJob.md) (subtype: —) | In its Pipeline Data Flow, with its input and output datasets |
| SnapLogic virtual table/dataset | [Dataset](../../metamodel/entities/dataset.md) (subtype: —) | On platform `snaplogic`, with properties and schema fields |
| Table/Dataset on an external platform | [Dataset](../../metamodel/entities/dataset.md) (subtype: —) | May be different depending on the snap type: a table for SQL databases, a topic for Kafka. Only referenced as Snap input/output unless `create_non_snaplogic_datasets` (default `false`) is set and the dataset doesn't exist yet; its subtype is set by that platform's own source |
| Namespace in `namespace_mapping` | [Data Platform Instance](../../metamodel/entities/dataPlatformInstance.md) (subtype: —) | Only put into dataset URNs |
| Field mapping | Column-level lineage (`fineGrainedLineages`) | Emitted on the Snap's Data Job input/output, from input fields to output fields |
