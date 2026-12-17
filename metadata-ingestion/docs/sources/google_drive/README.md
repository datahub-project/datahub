## Overview

Google Drive is Google Workspace's file storage and collaboration service, and Google Docs is its document editor. Learn more in the [official Google Drive documentation](https://support.google.com/drive).

The DataHub integration for Google Drive ingests Google Docs from the folders and shared drives you choose as DataHub Document entities. It keeps the folder hierarchy, owners, and links back to Drive, generates semantic-search embeddings inline, and supports stateful deletion detection.

## Concept Mapping

| Source Concept                 | DataHub Concept                                                                         | Notes                                                                                                                                    |
| ------------------------------ | --------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------- |
| Configured folder/shared drive | [Document](../../metamodel/entities/document.md) (subtype: `Folder`)                    | Requires `create_root_documents` (default `true`).                                                                                       |
| Folder                         | [Document](../../metamodel/entities/document.md) (subtype: `Folder`)                    | Empty body; parent of the documents and folders it contains.                                                                             |
| Google Doc                     | [Document](../../metamodel/entities/document.md) (subtype: —)                           | Body is the Doc exported as Markdown; with `document_import_mode` `EXTERNAL` (default) it links back to Drive via its external URL.      |
| File owner                     | [Corp User](../../metamodel/entities/corpuser.md) (subtype: —)                          | `TECHNICAL_OWNER` keyed by email address; requires `extract_owners` (default `true`). Files in shared drives have no owners.             |
| Folder path                    | Browse path (`browsePathsV2`) and parent document                                       | Every ancestor folder is a clickable browse-path entry; with `create_root_documents: false`, the root is a plain label.                  |
| Doc text                       | `semanticContent` chunks and embeddings                                                 | Only when an embedding provider is configured (`embedding`, loaded from the DataHub server by default).                                  |
| Google Workspace               | [Data Platform Instance](../../metamodel/entities/dataPlatformInstance.md) (subtype: —) | Optional via `platform_instance` (default none); set on the `dataPlatformInstance` aspect only, since URNs use globally unique file IDs. |
