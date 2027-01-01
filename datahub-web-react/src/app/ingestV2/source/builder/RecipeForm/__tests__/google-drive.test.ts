import { describe, expect, it } from 'vitest';
import YAML from 'yamljs';

import { RECIPE_FIELDS } from '@app/ingestV2/source/builder/RecipeForm/constants';
import {
    GOOGLE_DRIVE_CLIENT_ID,
    GOOGLE_DRIVE_FOLDER_DENY,
    GOOGLE_DRIVE_RECURSIVE,
    GOOGLE_DRIVE_ROOT_FOLDERS,
} from '@app/ingestV2/source/builder/RecipeForm/google-drive';
import { GOOGLE_DRIVE_SOURCE } from '@app/ingestV2/source/builder/constants';
import sources from '@app/ingestV2/source/builder/sources.json';
import { getValuesFromRecipe } from '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/recipeSection/recipeForm/utils';

const { fields, filterFields, advancedFields } = RECIPE_FIELDS[GOOGLE_DRIVE_SOURCE];

describe('google-drive recipe form', () => {
    it('opens the source card template with defaults and no placeholder credentials', () => {
        const template = sources.find((source) => source.name === GOOGLE_DRIVE_SOURCE)?.recipe as string;

        const values = getValuesFromRecipe(template, [...fields, ...filterFields, ...advancedFields]);

        expect(values).toMatchObject({
            root_folder_ids: [],
            document_import_mode: 'EXTERNAL',
            recursive: true,
            extract_owners: true,
            remove_stale_metadata: true,
        });
        expect(YAML.parse(template).source.config.credential).toBeUndefined();
    });

    it('requires at least one folder', async () => {
        const [rule] = GOOGLE_DRIVE_ROOT_FOLDERS.rules as any[];
        await expect(rule.validator({}, [])).rejects.toThrow('Folders is required');
        await expect(rule.validator({}, ['  '])).rejects.toThrow('Folders is required');
        await expect(rule.validator({}, ['1AbC'])).resolves.toBeUndefined();
    });

    it('requires the whole service account key once any part of it, or delegation, is set', () => {
        expect(GOOGLE_DRIVE_CLIENT_ID.dynamicRequired?.({ root_folder_ids: ['1AbC'] })).toBe(false);
        expect(GOOGLE_DRIVE_CLIENT_ID.dynamicRequired?.({ 'credential.private_key': 'my-key' })).toBe(true);
        expect(GOOGLE_DRIVE_CLIENT_ID.dynamicRequired?.({ delegated_user: 'user@example.com' })).toBe(true);
    });

    it('shows an explicit false for options that default to on', () => {
        const recipe = { source: { config: { recursive: false } } };
        expect(GOOGLE_DRIVE_RECURSIVE.getValueFromRecipeOverride?.(recipe)).toBe(false);
    });

    it('writes folder filters to folder_pattern', () => {
        const recipe = GOOGLE_DRIVE_FOLDER_DENY.setValueOnRecipeOverride?.({ source: { config: {} } }, ['^Root/Old$']);
        expect(recipe.source.config.folder_pattern).toEqual({ deny: ['^Root/Old$'] });
    });
});
