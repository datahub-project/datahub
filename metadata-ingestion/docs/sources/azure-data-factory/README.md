## Overview

Azure Data Factory is a streaming or integration platform. Learn more in the [official Azure Data Factory documentation](https://learn.microsoft.com/en-us/entra/identity-platform/quickstart-register-app).

The DataHub integration for Azure Data Factory covers streaming/integration entities such as topics, connectors, pipelines, or jobs. It also captures table- and column-level lineage and stateful deletion detection.

## Concept Mapping

| Source Concept | DataHub Concept | Notes |
| -------------- | --------------- | ----- |
| Data Factory | [Container](../../metamodel/entities/container.md) (subtype: `Data Factory`) | Parent of the factory's pipelines |
| Pipeline | [Data Flow](../../metamodel/entities/dataFlow.md) (subtype: —) | In its Data Factory container; triggers and annotations are custom properties |
| Activity | [Data Job](../../metamodel/entities/dataJob.md) (subtype: `Copy Activity`, `Data Flow Activity`, `Execute Pipeline`, `Lookup Activity`, `ForEach Loop`, `If Condition`, `Switch Activity`, ... or the raw ADF activity type) | One per activity, including activities nested in ForEach/IfCondition/Until/Switch; subtype comes from the activity type (`ACTIVITY_SUBTYPE_MAP`), falling back to the raw type for unmapped types |
| Source/sink pair of a fanned-out parameterized activity | [Data Job](../../metamodel/entities/dataJob.md) (subtype: same as the parent activity) | One sibling Data Job per resolved (source, sink) pair when its runs resolve to many different tables. Requires `include_execution_history` and `include_lineage` |
| Dataset (activity input/output) | [Dataset](../../metamodel/entities/dataset.md) (subtype: —) | Only referenced as Data Job inputs/outputs on the linked service's platform; its subtype is set by that platform's own source. Requires `include_lineage` (default `true`) |
| Copy activity column mapping | Column-level lineage (`fineGrainedLineages`) on the Data Job | Requires `include_column_lineage` (default `true`) |
| ExecutePipeline activity | Data Job to Data Job lineage (`inputDatajobs`) | Links the calling activity to the first activity of the child pipeline |
| Mapping Data Flow script | `dataTransformLogic` aspect on the Data Job | For `ExecuteDataFlow` activities |
| Pipeline Run | [Data Process Instance](../../metamodel/entities/dataProcessInstance.md) (subtype: —) | Run of the pipeline Data Flow. Requires `include_execution_history` (default `true`) |
| Activity Run | [Data Process Instance](../../metamodel/entities/dataProcessInstance.md) (subtype: —) | Run of the activity Data Job. Requires `include_execution_history` (default `true`) |
