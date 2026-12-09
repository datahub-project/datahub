## Overview

Dremio is a DataHub utility or metadata-focused integration.

The DataHub integration for Dremio covers metadata entities and operational objects relevant to this connector. It also captures table- and column-level lineage, usage statistics, data profiling, ownership, and stateful deletion detection.

## Concept Mapping

| Source Concept                             | DataHub Concept          | Notes                                                                                                                                  |
| ------------------------------------------ | ------------------------ | -------------------------------------------------------------------------------------------------------------------------------------- |
| **Physical Dataset/Table**                 | `Dataset`                | Subtype: `Table`                                                                                                                       |
| **Virtual Dataset/Views**                  | `Dataset`                | Subtype: `View`                                                                                                                        |
| **Spaces**                                 | `Container`              | Mapped to DataHub’s `Container` aspect. Subtype: `Dremio Space`                                                                        |
| **Folders**                                | `Container`              | Mapped as a `Container` in DataHub. Subtype: `Dremio Folder`                                                                           |
| **Sources**                                | `Container`              | Represented as a `Container` in DataHub. Subtype: `Dremio Source`                                                                      |
| **Dataset tags**                           | `GlossaryTerm`           | Each Dremio tag becomes a glossary term attached to the dataset                                                                        |
| **Dataset owner**                          | `CorpUser` / `CorpGroup` | Ownership (`TECHNICAL_OWNER`) when `ingest_owner` is enabled (default `true`)                                                          |
| **View parents / job history**             | Upstream lineage         | View-to-parent lineage, `source_mappings` lineage to source platforms, and query lineage via `include_query_lineage` (default `false`) |
| **View definitions / job history queries** | `Query`                  | SQL of each view definition; with `include_query_lineage` (default `false`), also queries from Dremio job history                      |
