## Overview

Informatica Intelligent Data Management Cloud (IDMC) is a cloud-native data integration and management platform. Learn more in the [official Informatica documentation](https://docs.informatica.com/integration-cloud.html).

The DataHub integration for Informatica covers projects and folders as containers; Mapping Tasks as DataFlows with a `transform` DataJob per task; Taskflows as DataFlows with a single `orchestrate` DataJob that chains the step order via `inputDatajobs`; and resolves table-level lineage across the data estate from mapping source/target connections. It also supports ownership extraction and stateful deletion detection.

## Concept Mapping

| Source Concept | DataHub Concept | Notes |
| --- | --- | --- |
| `"informatica"` | [Data Platform](../../metamodel/entities/dataPlatform.md) (subtype: —) | |
| Project | [Container](../../metamodel/entities/container.md) (subtype: `Project`) | |
| Folder | [Container](../../metamodel/entities/container.md) (subtype: `Folder`) | Nested under its Project. |
| Taskflow | [Data Flow](../../metamodel/entities/dataFlow.md) (subtype: `Taskflow`) and an `orchestrate` [Data Job](../../metamodel/entities/dataJob.md) (subtype: `Taskflow Orchestration`) | The orchestrate job is emitted only when the Taskflow references Mapping Tasks; it sits at the end of the chain with `inputDatajobs = [last MT]`. |
| Mapping Task | [Data Flow](../../metamodel/entities/dataFlow.md) (subtype: `Mapping Task`) and an inner `transform` [Data Job](../../metamodel/entities/dataJob.md) (subtype: `Task Logic`) | MTs chain to each other via `inputDatajobs` in Taskflow step order. |
| Mapping | _not emitted as a standalone entity_ | Only Mapping Tasks are emitted; the Mapping is surfaced via `mappingId` / `mappingName` custom properties on the Task. |
| Mapplet | _not emitted_ | Internal sub-mappings included in other mappings; skipped. |
| Source / Target table | [Dataset](../../metamodel/entities/dataset.md) (subtype: —) | Referenced on the connection's platform; only a `Status` stub (when missing) and target `upstreamLineage` are written, so its subtype is set by that platform's own source. Requires `extract_lineage` (default `true`). |
| Mapping source → target | `dataJobInputOutput` on the `transform` Data Job and `upstreamLineage` on the target Dataset | Table-level lineage from the v3 Export API. Requires `extract_lineage` (default `true`). |
| `createdBy` / `updatedBy` | [Corp User](../../metamodel/entities/corpuser.md) (subtype: —) | Owners (`DATAOWNER` / `TECHNICAL_OWNER`) on Projects, Folders, Taskflows and Mapping Tasks. Requires `extract_ownership` (default `true`). |
| Object tag | [Tag](../../metamodel/entities/tag.md) (subtype: —) | On Projects, Folders, Taskflows and Mapping Tasks. Requires `extract_tags` (default `true`). |
| Platform instance | [Data Platform Instance](../../metamodel/entities/dataPlatformInstance.md) (subtype: —) | Used in container, flow and job URNs when `platform_instance` is set. |
