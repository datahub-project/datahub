## Overview

[Airbyte](https://airbyte.com/) is an open-source data integration platform that syncs data from sources to destinations through configurable connections. It supports hundreds of pre-built connectors and lets you build custom ones.

This integration extracts metadata from Airbyte to give DataHub visibility into your data pipelines — including connections, sources, destinations, streams, and job execution history. It captures lineage between source and destination datasets at both the table and column level.

## Concept Mapping

Here's a table for **Concept Mapping** between Airbyte and DataHub to provide a clear overview of how entities and concepts in Airbyte are mapped to corresponding entities in DataHub:

| Source Concept             | DataHub Concept                                                                       | Notes                                                                                                                                                            |
| -------------------------- | ------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Workspace**              | Custom properties                                                                     | Not a separate entity; `workspace_id` / `workspace_name` are set on each Connection Data Flow                                                                    |
| **Connection**             | [Data Flow](../../metamodel/entities/dataFlow.md) (subtype: —)                        | One per Airbyte connection between a source and a destination                                                                                                    |
| **Stream**                 | [Data Job](../../metamodel/entities/dataJob.md) (subtype: —)                          | One per stream, within the Connection Data Flow; source table as input, destination table as output                                                              |
| **Source** table           | [Dataset](../../metamodel/entities/dataset.md) (subtype: —)                           | Only referenced as the stream's input and as an upstream; its subtype is set by that platform's own source                                                       |
| **Destination** table      | [Dataset](../../metamodel/entities/dataset.md) (subtype: —)                           | Only an `upstreamLineage` aspect is written (pointing at the source table); its subtype is set by that platform's own source                                     |
| **Connection Job** attempt | [Data Process Instance](../../metamodel/entities/dataProcessInstance.md) (subtype: —) | One per job attempt per stream, attached to the stream Data Job. Requires `include_statuses` (default `true`)                                                    |
| **Tag** on a connection    | [Tag](../../metamodel/entities/tag.md) (subtype: —)                                   | Applied to the Connection Data Flow and its stream Data Jobs. Opt-in via `extract_tags` (default `false`)                                                        |
| **Source Schema**          | Not emitted                                                                           | Stream column names are used only to build column-level lineage                                                                                                  |
| **Column Mapping**         | Column-level lineage (`fineGrainedLineages`)                                          | Same-named columns from source to destination, on the Data Job and the destination's `upstreamLineage`. Requires `extract_column_level_lineage` (default `true`) |
