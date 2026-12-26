import { describe, expect, it } from 'vitest';

import { ExtendedSchemaFields } from '@app/entityV2/dataset/profile/schema/utils/types';
import {
    countSchemaFields,
    countTopLevelFields,
    getParentPath,
    groupByFieldPath,
    hasNestedSchemaRows,
    normalizeFieldPathKey,
    pathMatchesInsensitiveToV2,
} from '@app/entityV2/dataset/profile/schema/utils/utils';
import { downgradeV2FieldPath } from '@app/lineageV3/utils/downgradeV2FieldPath';

import { SchemaField, SchemaFieldDataType } from '@types';

function field(fieldPath: string): SchemaField {
    return {
        fieldPath,
        nullable: true,
        recursive: false,
        type: SchemaFieldDataType.String,
    };
}

describe('downgradeV2FieldPath', () => {
    it('strips V2 bracket annotations', () => {
        expect(downgradeV2FieldPath('[version=2.0].[type=struct].address')).toBe('address');
        expect(downgradeV2FieldPath('[version=2.0].[type=struct].address.[type=struct].street')).toBe('address.street');
    });

    it('returns V1 paths unchanged', () => {
        expect(downgradeV2FieldPath('order_id')).toBe('order_id');
        expect(downgradeV2FieldPath('address.street')).toBe('address.street');
    });

    it('handles null/undefined', () => {
        expect(downgradeV2FieldPath(null)).toBeNull();
        expect(downgradeV2FieldPath(undefined)).toBeUndefined();
    });
});

describe('pathMatchesInsensitiveToV2', () => {
    it('matches identical paths', () => {
        expect(pathMatchesInsensitiveToV2('order_id', 'order_id')).toBe(true);
    });

    it('matches V1 path against V2 path (same case)', () => {
        expect(pathMatchesInsensitiveToV2('address', '[version=2.0].[type=struct].address')).toBe(true);
        expect(
            pathMatchesInsensitiveToV2('address.street', '[version=2.0].[type=struct].address.[type=struct].street'),
        ).toBe(true);
    });

    it('matches camelCase V1 profiler path against lowercased V2 schema path (ING-2174)', () => {
        // BigQuery convert_column_urns_to_lowercase=true produces lowercased schema paths,
        // while the profiler emits the original camelCase.
        const profilerPath = 'payload.additionalInfo.rawCounterpartyId';
        const schemaPath =
            '[version=2.0].[type=struct].payload.[type=struct].additionalinfo.[type=string].rawcounterpartyid';
        expect(pathMatchesInsensitiveToV2(profilerPath, schemaPath)).toBe(true);
    });

    it('does not match genuinely different fields', () => {
        expect(pathMatchesInsensitiveToV2('order_id', 'address')).toBe(false);
        expect(
            pathMatchesInsensitiveToV2('address.street', '[version=2.0].[type=struct].address.[type=struct].city'),
        ).toBe(false);
    });

    it('returns false when either path is null or undefined', () => {
        expect(pathMatchesInsensitiveToV2(null, 'address')).toBe(false);
        expect(pathMatchesInsensitiveToV2('address', undefined)).toBe(false);
        expect(pathMatchesInsensitiveToV2(null, null)).toBe(false);
    });
});

describe('normalizeFieldPathKey', () => {
    it('returns null for missing paths', () => {
        expect(normalizeFieldPathKey(null)).toBeNull();
        expect(normalizeFieldPathKey(undefined)).toBeNull();
        expect(normalizeFieldPathKey('')).toBeNull();
    });

    it('lowercases downgraded v2 paths', () => {
        expect(normalizeFieldPathKey('[version=2.0].[type=struct].payload.additionalInfo')).toBe(
            'payload.additionalinfo',
        );
        expect(normalizeFieldPathKey('payload.additionalInfo.rawCounterpartyId')).toBe(
            'payload.additionalinfo.rawcounterpartyid',
        );
    });
});

describe('getParentPath', () => {
    it('returns null for simple top-level fields', () => {
        expect(getParentPath('order_id')).toBeNull();
    });

    it('returns null for v2 top-level fields (does not split dots inside [version=2.0])', () => {
        expect(getParentPath('[version=2.0].[type=struct].address')).toBeNull();
        expect(getParentPath('[version=2.0].[type=string].name')).toBeNull();
        expect(getParentPath('[key=True].[version=2.0].[type=struct].address')).toBeNull();
    });

    it('returns struct parent for nested fields', () => {
        expect(getParentPath('[version=2.0].[type=struct].address.[type=struct].street')).toBe(
            '[version=2.0].[type=struct].address',
        );
    });

    it('skips bracket-only tokens when finding struct/array parents', () => {
        expect(getParentPath('[version=2.0].[type=struct].items.[type=array].[type=struct].sku')).toBe(
            '[version=2.0].[type=struct].items',
        );
    });

    it('drops the union variant label for qualifying union fields', () => {
        // UNION_TOKEN must be exactly 3 tokens from the end (…[type=union].Variant.field)
        expect(getParentPath('payload.[type=union].VariantA.inner')).toBe('payload.[type=union].inner');
        expect(getParentPath('[version=2.0].[type=struct].payload.[type=union].VariantA.inner')).toBe(
            '[version=2.0].[type=struct].payload.[type=union].inner',
        );
    });

    it('preserves attached bracket suffixes such as arr[0] when finding parents', () => {
        expect(getParentPath('arr[0].item')).toBe('arr[0]');
        expect(getParentPath('foo.arr[0].item')).toBe('foo.arr[0]');
    });
});

describe('groupByFieldPath', () => {
    it('keeps top-level fields at depth 0 with no parent', () => {
        const rows = groupByFieldPath([field('a'), field('b')], { showKeySchema: false });
        expect(rows).toHaveLength(2);
        expect(rows[0].fieldPath).toBe('a');
        expect(rows[0].depth).toBe(0);
        expect(rows[0].children).toBeUndefined();
    });

    it('keeps v2 top-level fields at depth 0', () => {
        const top = '[version=2.0].[type=struct].address';
        const rows = groupByFieldPath([field(top)], { showKeySchema: false });
        expect(rows).toHaveLength(1);
        expect(rows[0].fieldPath).toBe(top);
        expect(rows[0].depth).toBe(0);
        expect(rows[0].parent).toBeUndefined();
    });

    it('does not nest v2 top-level fields under a coincidental [version=2.0] row', () => {
        const versionToken = '[version=2.0]';
        const top = '[version=2.0].[type=struct].address';
        const rows = groupByFieldPath([field(versionToken), field(top)], { showKeySchema: false });
        expect(rows.map((r) => r.fieldPath)).toEqual([versionToken, top]);
        expect(rows[1].depth).toBe(0);
        expect(rows[1].parent).toBeUndefined();
    });

    it('nests struct children under their parent', () => {
        const parent = '[version=2.0].[type=struct].address';
        const child = '[version=2.0].[type=struct].address.[type=struct].street';
        const rows = groupByFieldPath([field(parent), field(child)], { showKeySchema: false });
        expect(rows).toHaveLength(1);
        expect(rows[0].children).toHaveLength(1);
        expect(rows[0].children![0].fieldPath).toBe(child);
        expect(rows[0].children![0].depth).toBe(1);
        expect(rows[0].children![0].parent?.fieldPath).toBe(parent);
    });

    it('nests members whose names contain dots under their struct', () => {
        const s = '[version=2.0].[type=struct].s';
        const ab = '[version=2.0].[type=struct].s.[type=int].a.b';
        const dotted = '[version=2.0].[type=struct].dotted.struct';
        const hi = '[version=2.0].[type=struct].dotted.struct.[type=string].h.i';
        const rows = groupByFieldPath([field(s), field(ab), field(dotted), field(hi)], { showKeySchema: false });
        expect(rows.map((r) => r.fieldPath)).toEqual([s, dotted]);
        expect(rows[0].children![0].fieldPath).toBe(ab);
        expect(rows[0].children![0].depth).toBe(1);
        expect(rows[1].children![0].fieldPath).toBe(hi);
    });

    it('does not nest a dotted member under a sibling named like its prefix', () => {
        const s = '[version=2.0].[type=struct].s';
        const a = '[version=2.0].[type=struct].s.[type=int].a';
        const ab = '[version=2.0].[type=struct].s.[type=int].a.b';
        const rows = groupByFieldPath([field(s), field(a), field(ab)], { showKeySchema: false });
        expect(rows[0].children!.map((r) => r.fieldPath)).toEqual([a, ab]);
    });

    it('nests array element fields under the array parent', () => {
        const parent = '[version=2.0].[type=struct].items';
        const child = '[version=2.0].[type=struct].items.[type=array].[type=struct].sku';
        const rows = groupByFieldPath([field(parent), field(child)], { showKeySchema: false });
        expect(rows).toHaveLength(1);
        expect(rows[0].children![0].fieldPath).toBe(child);
        expect(rows[0].children![0].depth).toBe(1);
    });

    it('nests qualifying union fields under the union parent path', () => {
        const parent = '[version=2.0].[type=struct].payload.[type=union].inner';
        const child = '[version=2.0].[type=struct].payload.[type=union].VariantA.inner';
        const rows = groupByFieldPath([field(parent), field(child)], { showKeySchema: false });
        expect(rows).toHaveLength(1);
        expect(rows[0].children![0].fieldPath).toBe(child);
        expect(rows[0].children![0].depth).toBe(1);
    });

    it('treats a field as top-level when its computed parent is missing', () => {
        const orphan = '[version=2.0].[type=struct].address.[type=struct].street';
        const rows = groupByFieldPath([field(orphan)], { showKeySchema: false });
        expect(rows).toHaveLength(1);
        expect(rows[0].fieldPath).toBe(orphan);
        expect(rows[0].depth).toBe(0);
        expect(rows[0].children).toBeUndefined();
    });

    it('does not treat Object.prototype keys as parents when no such row exists', () => {
        const orphan = 'toString.child';
        const rows = groupByFieldPath([field(orphan)], { showKeySchema: false });
        expect(rows).toHaveLength(1);
        expect(rows[0].fieldPath).toBe(orphan);
        expect(rows[0].depth).toBe(0);
        expect(rows[0].parent).toBeUndefined();
    });

    it('nests children under a real toString parent row', () => {
        const parent = 'toString';
        const child = 'toString.[type=string].child';
        const rows = groupByFieldPath([field(parent), field(child)], { showKeySchema: false });
        expect(rows).toHaveLength(1);
        expect(rows[0].fieldPath).toBe(parent);
        expect(rows[0].children![0].fieldPath).toBe(child);
        expect(rows[0].children![0].depth).toBe(1);
    });

    it('stores constructor and __proto__ field paths without inheriting Object.prototype', () => {
        const constructorChild = 'constructor.child';
        const protoChild = '__proto__.child';
        const rows = groupByFieldPath(
            [field('constructor'), field(constructorChild), field('__proto__'), field(protoChild)],
            { showKeySchema: false },
        );
        expect(rows.map((r) => r.fieldPath)).toEqual(['constructor', '__proto__']);
        expect(rows[0].children![0].fieldPath).toBe(constructorChild);
        expect(rows[1].children![0].fieldPath).toBe(protoChild);
    });

    it('nests children under an attached array-index parent path', () => {
        const parent = 'arr[0]';
        const child = 'arr[0].item';
        const rows = groupByFieldPath([field(parent), field(child)], { showKeySchema: false });
        expect(rows).toHaveLength(1);
        expect(rows[0].fieldPath).toBe(parent);
        expect(rows[0].children![0].fieldPath).toBe(child);
        expect(rows[0].children![0].depth).toBe(1);
    });
});

describe('hasNestedSchemaRows', () => {
    it('is false for a flat list of roots with no children', () => {
        expect(hasNestedSchemaRows([field('a'), field('b')] as ExtendedSchemaFields[])).toBe(false);
    });

    it('is true when a root has nested children', () => {
        const parent = field('address') as ExtendedSchemaFields;
        parent.children = [{ ...field('address.street'), depth: 1 }];
        expect(hasNestedSchemaRows([parent])).toBe(true);
    });

    it('is true when a row itself has depth greater than zero', () => {
        expect(hasNestedSchemaRows([{ ...field('street'), depth: 1 }])).toBe(true);
    });
});

describe('countTopLevelFields', () => {
    it('counts only the columns the schema table shows at the top level', () => {
        const fields = [
            field('[version=2.0].[type=struct].[type=long].visitid'),
            field('[version=2.0].[type=struct].[type=struct].totals'),
            field('[version=2.0].[type=struct].[type=struct].totals.[type=long].visits'),
            field('[version=2.0].[type=struct].[type=array].[type=struct].hits'),
            field('[version=2.0].[type=struct].[type=array].[type=struct].hits.[type=struct].page'),
            field('[version=2.0].[type=struct].[type=array].[type=struct].hits.[type=struct].page.[type=string].path'),
        ];
        expect(countTopLevelFields(fields)).toBe(3);
    });

    it('counts a nested field whose parent was not ingested as top-level, like the table does', () => {
        expect(countTopLevelFields([field('[version=2.0].[type=struct].[type=struct].a.[type=long].b')])).toBe(1);
    });

    it('counts every field of a flat schema', () => {
        expect(countTopLevelFields([field('a'), field('b')])).toBe(2);
    });

    it('leaves out key schema fields, which the table hides when there is a value schema', () => {
        const fields = [
            field('[version=2.0].[key=True].[type=struct].[type=string].id'),
            field('[version=2.0].[type=struct].[type=string].id'),
            field('[version=2.0].[type=struct].[type=long].ts'),
        ];
        expect(countTopLevelFields(fields)).toBe(2);
    });

    it('counts the key schema when there is no value schema, as the table then shows it', () => {
        expect(countTopLevelFields([field('[version=2.0].[key=True].[type=struct].[type=string].id')])).toBe(1);
    });
});

describe('countSchemaFields', () => {
    it('counts nested members in the total but not in the top-level count', () => {
        const fields = [
            field('[version=2.0].[type=struct].[type=long].visitid'),
            field('[version=2.0].[type=struct].[type=struct].totals'),
            field('[version=2.0].[type=struct].[type=struct].totals.[type=long].visits'),
        ];
        expect(countSchemaFields(fields)).toEqual({ topLevel: 2, total: 3 });
    });

    it('leaves hidden key schema fields out of both counts', () => {
        const fields = [
            field('[version=2.0].[key=True].[type=struct].[type=string].id'),
            field('[version=2.0].[type=struct].[type=string].id'),
        ];
        expect(countSchemaFields(fields)).toEqual({ topLevel: 1, total: 1 });
    });
});
