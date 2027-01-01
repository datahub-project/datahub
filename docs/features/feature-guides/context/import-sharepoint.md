---
description: "Import SharePoint pages and documents into DataHub Context Documents."
---

import FeatureAvailability from '@site/src/components/FeatureAvailability';

# Import from SharePoint

<FeatureAvailability saasOnly />

## Overview

Import SharePoint site pages and document files (Word, PowerPoint, text, and Markdown by default) into DataHub as Context Documents, with optional chunking and embeddings for semantic search.

SharePoint documents are always **External**: they are read-only in DataHub and link back to the page or file in SharePoint. Edits are made in SharePoint and picked up on the next run.

The same `sharepoint` source can also ingest structured files (CSV, Parquet, JSON, Avro, Excel) from document libraries as Datasets. This guide covers documents only; see the connector reference for the data lake mode.

## Prerequisites

- An Azure AD (Microsoft Entra ID) app registration with the **Application** permissions `Sites.Read.All` and `Files.Read.All` on Microsoft Graph, with admin consent granted.
- A client secret or certificate for that app, plus its tenant ID and client ID.
- Your SharePoint hostname, for example `myorg.sharepoint.com`.
- A self-hosted ingestion setup: like the Notion and Confluence sources, this source is not supported with the Remote Executor.
- Permission to manage Data Sources / ingestion in DataHub.

## Set Up Import

1. Open **Documents** → **Import** → **SharePoint**.
2. Enter the tenant ID, client ID and client secret, and the SharePoint hostname.
3. Optionally restrict the sites with `site_pattern` and the file types with `document_file_types`.
4. Save and run (or schedule) the source.

The import sets `mode: document`. A SharePoint source created from **Data Sources** instead defaults to `data_lake`, which ingests Datasets rather than Documents; set `mode: document` there (or `both` for both in one run):

```yaml
source:
  type: sharepoint
  config:
    auth:
      tenant_id: "${AZURE_TENANT_ID}"
      client_id: "${AZURE_CLIENT_ID}"
      client_secret: "${AZURE_CLIENT_SECRET}"
    site:
      hostname: "myorg.sharepoint.com"
    mode: document
    stateful_ingestion:
      enabled: true
```

With stateful ingestion on, pages and files removed from SharePoint are removed from DataHub on the next run.

## View Run History

Open **Data Sources** (Ingestion) to view runs, schedules, and failures.

## Next steps

- Full connector reference: [SharePoint source](../../../generated/ingestion/sources/sharepoint.md)
- Back to [Context Documents](./context-documents.md)
