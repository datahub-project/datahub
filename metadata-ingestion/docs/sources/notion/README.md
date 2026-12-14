## Overview

Notion is a documentation or collaboration platform. Learn more in the [official Notion documentation](https://www.notion.so/).

The DataHub integration for Notion covers document/workspace entities and hierarchy context for knowledge assets. It also captures stateful deletion detection.

Ingest pages and databases from Notion workspaces as DataHub Document entities with optional semantic embeddings.

:::warning Not Supported with Remote Executor
This source is not supported with the Remote Executor in DataHub Cloud. It must be run using a self-hosted ingestion setup.
:::

## Concept Mapping

| Source Concept   | DataHub Concept                                               | Notes                                                                                                                                                                                                                                                                                               |
| ---------------- | ------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Notion workspace | `dataPlatformInstance` aspect (platform `notion`)             | Not emitted as an entity; each document's `dataPlatformInstance` names only the `notion` platform, with no instance.                                                                                                                                                                                |
| Page             | [Document](../../metamodel/entities/document.md) (subtype: —) | `documentInfo` with the text extracted by Unstructured, title and Notion created/edited times. `document_import_mode` (default `EXTERNAL`) makes it a read-only reference linking back to Notion; `NATIVE` makes it an editable DataHub document. Child pages require `recursive` (default `true`). |
| Database         | [Document](../../metamodel/entities/document.md) (subtype: —) | The database is rendered as a table with its title prepended; its entries are ingested as pages.                                                                                                                                                                                                    |
| Parent page      | Parent link (`documentInfo.parentDocument`)                   | Requires `hierarchy.enabled` (default `true`); set only when the parent page is ingested in the same run.                                                                                                                                                                                           |
| Page ancestors   | Browse paths (`browsePathsV2`)                                | Requires `hierarchy.enabled` (default `true`); ancestors that are ingested link to their documents.                                                                                                                                                                                                 |
| Page text        | `semanticContent` aspect (chunks and embeddings)              | Emitted when an embedding provider is resolved, from `embedding` or by default from the DataHub server's semantic search config; pages with no embeddable text get a skip marker instead.                                                                                                           |
