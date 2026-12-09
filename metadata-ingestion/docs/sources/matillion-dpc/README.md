## Overview

Matillion Data Productivity Cloud (DPC) is a cloud-native data integration platform for building, orchestrating, and monitoring data pipelines. Learn more in the [official Matillion documentation](https://docs.matillion.com/data-productivity-cloud/).

The DataHub integration for Matillion DPC ingests pipelines, streaming pipelines, projects, and environments as DataHub entities. It captures table- and column-level lineage via the Matillion OpenLineage API, pipeline execution history as operational metadata, and child pipeline dependency relationships for end-to-end orchestration visibility.

## Concept Mapping

| Source Concept | DataHub Concept | Notes |
| -------------- | --------------- | ----- |
| Project | [Container](../../metamodel/entities/container.md) (subtype: `Project`) | Top-level grouping of pipelines within a Matillion account. Requires `extract_projects_to_containers` (default `true`) |
| Environment | [Container](../../metamodel/entities/container.md) (subtype: `Environment`) | Deployment environment within a project (e.g. Production, Staging); always emitted |
| Pipeline folder | [Container](../../metamodel/entities/container.md) (subtype: `Folder`) | Nested under the environment, one per path segment |
| Pipeline | [Data Flow](../../metamodel/entities/dataFlow.md) (subtype: `Pipeline`) | Published pipelines, plus pipelines discovered from executions with `include_unpublished_pipelines` (default `true`) and child pipelines seen only in lineage events with `include_dependent_pipelines` (default `true`) |
| Pipeline Component / Step | [Data Job](../../metamodel/entities/dataJob.md) (subtype: `Component`) | One per step seen in executions, chained in step order; requires executions (`include_unpublished_pipelines` (default `true`) or `extract_run_history` (default `false`)). A pipeline-level Data Job with the same subtype carries OpenLineage inputs/outputs |
| Streaming Pipeline | [Data Flow](../../metamodel/entities/dataFlow.md) (subtype: —) | A CDC or streaming pipeline, with custom property `pipeline_type=streaming`. Requires `include_streaming_pipelines` (default `true`) |
| Pipeline Execution | [Data Process Instance](../../metamodel/entities/dataProcessInstance.md) (subtype: —) | A single run of a pipeline, including status and timing; requires `include_unpublished_pipelines` (default `true`) or `extract_run_history` (default `false`) |
| Step Execution | [Data Process Instance](../../metamodel/entities/dataProcessInstance.md) (subtype: —) | A single run of a step, attached to its step Data Job |
| OpenLineage table reference | [Dataset](../../metamodel/entities/dataset.md) (subtype: —) | Upstream or downstream table on its own platform (e.g. Snowflake); only an `upstreamLineage` aspect is written to outputs, and its subtype is set by that platform's own source |
| Table/column lineage edge | Lineage (`upstreamLineage`, `fineGrainedLineages`) | From OpenLineage events; column-level gaps filled by SQL parsing with `parse_sql_for_lineage` (default `true`) |
