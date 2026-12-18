import { describe, expect, it } from 'vitest';

import { AAS_AUTH_TYPE, AAS_TENANT_ID } from '@app/ingestV2/source/builder/RecipeForm/azure_analysis_services';
import { RECIPE_FIELDS } from '@app/ingestV2/source/builder/RecipeForm/constants';
import { AZURE_ANALYSIS_SERVICES } from '@app/ingestV2/source/builder/constants';

describe('azure-analysis-services recipe form', () => {
    it('offers only auth types a managed executor can complete without a person', () => {
        const values = (AAS_AUTH_TYPE.options ?? []).map((option) => option.value);
        expect(values).toEqual(['service_principal', 'username_password']);
    });

    it('requires the tenant id, which every offered auth type needs', () => {
        expect(AAS_TENANT_ID.required).toBe(true);
        expect(RECIPE_FIELDS[AZURE_ANALYSIS_SERVICES].fields).toContain(AAS_TENANT_ID);
    });
});
