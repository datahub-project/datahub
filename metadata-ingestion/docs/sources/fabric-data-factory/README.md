## Overview

Microsoft Fabric Data Factory is a cloud-based data integration service within the Microsoft Fabric platform. Learn more in the [official Microsoft Fabric Data Factory documentation](https://learn.microsoft.com/fabric/data-factory/data-factory-overview).

The DataHub integration for Fabric Data Factory covers pipeline and orchestration entities such as workspaces, data pipelines, and activities. It also captures table-level lineage and stateful deletion detection.

## Concept Mapping

| Source Concept              | DataHub Concept                                                                                                                                                                         | Notes                                                                                                                                                                                                                                       |
| --------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Workspace**               | [Container](../../metamodel/entities/container.md) (subtype: `Fabric Workspace`)                                                                                                        | Top-level organizational unit; the same container the Fabric OneLake source emits                                                                                                                                                           |
| **Data Pipeline**           | [Data Flow](../../metamodel/entities/dataFlow.md) (subtype: —)                                                                                                                          | Requires `extract_pipelines` (default `true`)                                                                                                                                                                                               |
| **Activity**                | [Data Job](../../metamodel/entities/dataJob.md) (subtype: `Copy Activity`, `Execute Pipeline`, `Lookup Activity`, `Set Variable`, `Trident Notebook`, `Spark Job Definition`, ... or —) | One per activity in a pipeline; subtype comes from the activity type (`_ACTIVITY_SUBTYPE_MAP`), none for unmapped types. Requires `extract_pipelines` (default `true`)                                                                      |
| Activity `dependsOn`        | Data Job to Data Job lineage (`inputDatajobEdges`)                                                                                                                                      | Upstream edges between activities of the same pipeline, with the dependency conditions as edge properties                                                                                                                                   |
| **InvokePipeline** activity | Data Job to Data Job lineage (`inputDatajobEdges`)                                                                                                                                      | Links the invoked child pipeline's root activities to the InvokePipeline activity. Requires `include_lineage` (default `true`)                                                                                                              |
| Copy activity source / sink | [Dataset](../../metamodel/entities/dataset.md) (subtype: —)                                                                                                                             | Only referenced as the Copy activity's inputs/outputs, on the platform resolved from its **Connection** (`fabric-onelake` for OneLake items); its subtype is set by that platform's own source. Requires `include_lineage` (default `true`) |
| **Pipeline Run**            | [Data Process Instance](../../metamodel/entities/dataProcessInstance.md) (subtype: —)                                                                                                   | Run of the pipeline Data Flow. Requires `include_execution_history` (default `true`)                                                                                                                                                        |
| **Activity Run**            | [Data Process Instance](../../metamodel/entities/dataProcessInstance.md) (subtype: —)                                                                                                   | Run of the activity Data Job, with the Pipeline Run as parent instance. Requires `include_execution_history` (default `true`)                                                                                                               |

### Hierarchy Structure

```
Platform (fabric-data-factory)
└── Workspace (Container)
    └── Data Pipeline (DataFlow)
        ├── Pipeline Run (DataProcessInstance)
        └── Activity (DataJob)
            └── Activity Run (DataProcessInstance)
```
