import { buildIngestionSourceState } from '@app/context/import/buildIngestionSourceState';

const SHAREPOINT_SOURCE_TYPE = 'sharepoint';

/** SharePoint documents are always External (read-only, linked to SharePoint), so there is no import mode to set. */
export function buildSharePointDocumentsIngestionState() {
    const recipe = `source:
  type: sharepoint
  config:
    auth:
      tenant_id: null
      client_id: null
      client_secret: null
    site:
      hostname: null
    mode: document
    stateful_ingestion:
      enabled: true
`;

    return buildIngestionSourceState({
        sourceType: SHAREPOINT_SOURCE_TYPE,
        displayName: 'SharePoint',
        recipeYaml: recipe,
    });
}

export const SHAREPOINT_INGESTION_SOURCE_TYPE = SHAREPOINT_SOURCE_TYPE;
