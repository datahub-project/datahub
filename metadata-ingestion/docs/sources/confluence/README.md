## Overview

Confluence is a documentation or collaboration platform. Learn more in the [official Confluence documentation](https://www.atlassian.com/software/confluence).

The DataHub integration for Confluence covers document/workspace entities and hierarchy context for knowledge assets. It also captures stateful deletion detection.

:::warning Not Supported with Remote Executor
This source is not supported with the Remote Executor in DataHub Cloud. It must be run using a self-hosted ingestion setup.
:::

## Concept Mapping

| Source Concept                  | DataHub Concept                                                                         | Notes                                                                                                                                                                                                                                                      |
| ------------------------------- | --------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Confluence site                 | [Data Platform Instance](../../metamodel/entities/dataPlatformInstance.md) (subtype: —) | Not emitted as its own entity; every document gets a `dataPlatformInstance` aspect whose instance is `platform_instance` (default: none, falls back to the site subdomain).                                                                                |
| Space                           | Browse path root (`browsePathsV2`)                                                      | Not emitted as an entity; the space name (or key) is the first browse path entry and `space_key` is a custom property on each document.                                                                                                                    |
| Page                            | [Document](../../metamodel/entities/document.md) (subtype: —)                           | `documentInfo` with the page body as Markdown, title, created/modified times and custom properties. `document_import_mode` (default `EXTERNAL`) makes it a read-only reference linking back to Confluence; `NATIVE` makes it an editable DataHub document. |
| Folder (Confluence Cloud)       | [Document](../../metamodel/entities/document.md) (subtype: `Folder`)                    | Requires `ingest_folders` (default `true`). Only folders that are ancestors of ingested pages are emitted, with no text.                                                                                                                                   |
| Parent page or folder           | Parent link (`documentInfo.parentDocument`)                                             | Set only when the parent is ingested in the same run; root pages and pages with out-of-scope parents use `parent_document_urn` (default: none).                                                                                                            |
| Page ancestors                  | Browse paths (`browsePathsV2`)                                                          | Space / ancestor / …; ancestors that are ingested link to their documents.                                                                                                                                                                                 |
| Page text                       | `semanticContent` aspect (chunks and embeddings)                                        | Emitted when an embedding provider is resolved, from `embedding` or by default from the DataHub server's semantic search config; pages with no embeddable text get a skip marker instead.                                                                  |
| @mentions and Jira issue macros | Links inside the document text                                                          | Mentions link to an existing DataHub user when `link_mentions_to_datahub_users` (default `true`) and a DataHub connection are available; no ownership aspect is emitted.                                                                                   |
