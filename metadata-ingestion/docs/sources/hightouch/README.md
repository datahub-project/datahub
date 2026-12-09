## Overview

Hightouch is a Reverse ETL platform that syncs data from your data warehouse to business tools such as CRMs, marketing automation platforms, and analytics applications. Learn more in the [official Hightouch documentation](https://hightouch.com/docs).

The DataHub integration for Hightouch covers sources, models, syncs, destinations, and sync run execution history. It captures coarse-grained and column-level lineage from sources through models to destinations, and supports stateful deletion detection.

## Concept Mapping

| Source Concept | DataHub Concept | Notes |
| -------------- | --------------- | ----- |
| `Workspace` | [Container](../../metamodel/entities/container.md) (subtype: `Workspace`) | Holds the workspace's models, syncs and event contracts |
| Workspace syncs | [Data Flow](../../metamodel/entities/dataFlow.md) (subtype: —) | One per workspace, named "Syncs"; each `Sync` is a Data Job in it |
| `Sync` | [Data Job](../../metamodel/entities/dataJob.md) (subtype: `Sync`) | Moves data from the model to the destination, with column-level lineage where the mapping resolves |
| `Model` | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Hightouch Model`) | On platform `hightouch`, with schema, SQL view definition and upstream lineage. Requires `emit_models_as_datasets` (default `true`); otherwise syncs read the source tables directly |
| `Source` table | [Dataset](../../metamodel/entities/dataset.md) (subtype: —) | Only referenced as the model's upstream (or the sync's input); its subtype is set by that platform's own source. Table models become its primary sibling with `include_sibling_relationships` (default `true`) |
| `Destination` object | [Dataset](../../metamodel/entities/dataset.md) (subtype: —) | Only referenced as the sync's output; its subtype is set by that platform's own source |
| Raw SQL model query | Table and column lineage on the Model (`upstreamLineage`) | Requires `parse_model_sql` (default `true`) |
| `Sync Run` | [Data Process Instance](../../metamodel/entities/dataProcessInstance.md) (subtype: —) | Execution instance with statistics. Requires `include_sync_runs` (default `true`) |
| `created_by` user | [Corp User](../../metamodel/entities/corpuser.md) (subtype: —) | Technical owner of models and syncs, keyed by email. Requires `extract_owners` (default `true`) |
| Model and sync tags | [Tag](../../metamodel/entities/tag.md) (subtype: —) | One tag per `key:value` pair |
| `Event Contract` event | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Event Contract`) | Schema from the event's JSON Schema. Opt-in via `include_contracts` (default `false`) |
| `Event Contract` event schema | [Data Contract](../../metamodel/entities/dataContract.md) (subtype: —) and [Assertion](../../metamodel/entities/assertion.md) (subtype: —) | A data contract holding a schema assertion on the event dataset. Opt-in via `include_contracts` (default `false`) |
| `Event Source` | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Event Source`) | Upstream of the contract's event datasets. Opt-in via `include_contracts` (default `false`) |
