import { describe, expect, it } from 'vitest';

import {
    applySelection,
    buildTree,
    filterTree,
    getInitiallyExpandedIds,
    getRows,
} from '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/recipeSection/recipeForm/fields/BrowseItems/utils';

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

describe('tree', () => {
    const inside = (id: string, parentId: string) => ({ ...item(id), parent_id: parentId });
    const names = (nodes: any[]) => getRows(nodes, () => true).map((row) => `${row.level}:${row.node.item.name}`);

    it('nests items, and shows one whose parent is not listed at the top', () => {
        const tree = buildTree([item('a'), item('b'), inside('a1', 'a'), inside('a11', 'a1'), inside('x', 'unlisted')]);
        expect(names(tree)).toEqual(['1:a', '2:a1', '3:a11', '1:b', '1:x']);
    });

    it('finds a nested item by name and keeps the way to it', () => {
        const tree = buildTree([item('a'), item('b'), inside('a1', 'a'), inside('Runbooks', 'a1'), inside('a2', 'a')]);
        expect(names(filterTree(tree, ' runb '))).toEqual(['1:a', '2:a1', '3:Runbooks']);
    });

    it('starts closed unless there is one root or something is already picked', () => {
        expect(getInitiallyExpandedIds(buildTree([item('a'), item('b'), inside('a1', 'a')]))).toEqual(new Set());
        expect(getInitiallyExpandedIds(buildTree([item('a'), inside('a1', 'a')]))).toEqual(new Set(['a']));
    });
});
