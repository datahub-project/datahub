import { describe, expect, it } from 'vitest';

import { applySelection } from '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/recipeSection/recipeForm/fields/BrowseItems/utils';

const URL = 'https://drive.google.com/drive/folders/';
const getValue = (id: string) => `${URL}${id}`;
const item = (id: string) => ({ id, name: id, type: 'my_drive_folder', configured: false });
const items = [item('aaa'), item('bbb')];

describe('applySelection', () => {
    it('adds picked items and drops blank rows', () => {
        expect(applySelection(['', undefined as any], items, new Set(['bbb']), getValue)).toEqual([`${URL}bbb`]);
    });

    it('keeps an existing value as it was written instead of adding it twice', () => {
        const values = ['aaa', `${URL}bbb?usp=sharing`];
        expect(applySelection(values, items, new Set(['aaa', 'bbb']), getValue)).toEqual(values);
    });

    it('removes what was unticked but keeps values the list does not cover', () => {
        expect(applySelection([`${URL}aaa`, `${URL}subfolder`], items, new Set(), getValue)).toEqual([
            `${URL}subfolder`,
        ]);
    });

    it('does not mistake an ID that merely contains another for it', () => {
        expect(applySelection([`${URL}aaa1`], items, new Set(['aaa']), getValue)).toEqual([`${URL}aaa1`, `${URL}aaa`]);
    });
});
