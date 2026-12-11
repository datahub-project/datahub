import { describe, expect, it } from 'vitest';

import { buildSharePointDocumentsIngestionState } from '@app/context/import/buildSharePointDocumentsIngestionState';

describe('buildSharePointDocumentsIngestionState', () => {
    it('builds a sharepoint recipe in document mode, not the data lake default', () => {
        const state = buildSharePointDocumentsIngestionState();

        expect(state.type).toBe('sharepoint');
        expect(state.name).toBe('SharePoint');

        const recipe = JSON.parse(state.config?.recipe ?? '{}');
        expect(recipe.source.type).toBe('sharepoint');
        expect(recipe.source.config.mode).toBe('document');
        expect(recipe.source.config.auth).toEqual({ tenant_id: null, client_id: null, client_secret: null });
        expect(recipe.source.config.site).toEqual({ hostname: null });
        expect(recipe.source.config.stateful_ingestion).toEqual({ enabled: true });
        expect(recipe.sink).toBeUndefined();
    });
});
