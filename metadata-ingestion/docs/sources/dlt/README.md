## Overview

[dlt (data load tool)](https://dlthub.com) is an open-source Python ELT library for building data pipelines that load data from REST APIs, databases, and other sources into destinations like Postgres, BigQuery, Snowflake, and DuckDB.

The DataHub integration for dlt reads pipeline metadata from dlt's local state directory (`~/.dlt/pipelines/`) and emits DataFlow, DataJob, and lineage entities to DataHub. The connector also supports per-run history (DataProcessInstance) when the dlt package is installed and destination credentials are available, plus stateful deletion detection.

## Concept Mapping

| Source Concept                      | DataHub Concept                                                                       | Notes                                                                                                                                              |
| ----------------------------------- | ------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------- |
| `Pipeline` (`pipeline_name`)        | [Data Flow](../../metamodel/entities/dataFlow.md) (subtype: `dlt Pipeline`)           | One per pipeline in `pipelines_dir`                                                                                                                |
| `Resource` / destination `Table`    | [Data Job](../../metamodel/entities/dataJob.md) (subtype: `dlt Resource`)             | One per table in the pipeline's schemas; dlt system tables (`_dlt_loads`, `_dlt_version`, `_dlt_pipeline_state`) are skipped                       |
| Destination table                   | [Dataset](../../metamodel/entities/dataset.md) (subtype: —)                           | Referenced as the Data Job's output only; its subtype is set by the destination platform's own source. Requires `include_lineage` (default `true`) |
| User-configured upstream            | [Dataset](../../metamodel/entities/dataset.md) (subtype: —)                           | Referenced as the Data Job's input only, from `source_dataset_urns` / `source_table_dataset_urns` (default empty)                                  |
| Source column to destination column | Column-level lineage (`fineGrainedLineages`)                                          | 1:1 per non-system column, only when a Data Job has exactly one input and one output. Requires `include_lineage` (default `true`)                  |
| `_dlt_loads` row                    | [Data Process Instance](../../metamodel/entities/dataProcessInstance.md) (subtype: —) | Opt-in via `include_run_history` (default `false`)                                                                                                 |

Destination tables are mapped to Dataset URNs that match the destination platform's own DataHub connector (Postgres, BigQuery, etc.), enabling lineage stitching when both connectors run.
