import * as diff from 'diff';

import { KEY_SCHEMA_PREFIX, UNION_TOKEN } from '@app/entityV2/dataset/profile/schema/utils/constants';
import { ExtendedSchemaFields } from '@app/entityV2/dataset/profile/schema/utils/types';
import { downgradeV2FieldPath } from '@app/lineageV3/utils/downgradeV2FieldPath';

import { PlatformSchema, SchemaField } from '@types';

export function filterKeyFieldPath(showKeySchema: boolean | undefined, field: SchemaField) {
    if (showKeySchema === undefined) return true;
    return field.fieldPath.indexOf(KEY_SCHEMA_PREFIX) > -1 ? showKeySchema : !showKeySchema;
}

export function pathMatchesNewPath(fieldPathA?: string | null, fieldPathB?: string | null) {
    return fieldPathA === fieldPathB || fieldPathA === downgradeV2FieldPath(fieldPathB);
}

export function pathMatchesInsensitiveToV2(fieldPathA?: string | null, fieldPathB?: string | null) {
    if (!fieldPathA || !fieldPathB) return false;
    if (fieldPathA === fieldPathB) return true;
    const a = normalizeFieldPathKey(fieldPathA);
    const b = normalizeFieldPathKey(fieldPathB);
    return !!a && !!b && a === b;
}

/** Lowercased v1-equivalent path for case-insensitive v2 matching. Null when the input is missing. */
export function normalizeFieldPathKey(fieldPath?: string | null): string | null {
    if (!fieldPath) {
        return null;
    }
    return (downgradeV2FieldPath(fieldPath) ?? fieldPath).toLowerCase();
}

// should use pathMatchesExact when rendering editable info so the user edits the correct field
export function pathMatchesExact(fieldPathA?: string | null, fieldPathB?: string | null) {
    return fieldPathA === fieldPathB;
}

// Split a DataHub field path into tokens without breaking dots inside bracket annotations
// such as `[version=2.0]`. Naive `split('.')` would turn that into `[version=2` / `0]`.
export function splitFieldPathTokens(fieldPath: string): string[] {
    return fieldPath.match(/\[[^\]]*\]|[^.]+/g) ?? [];
}

// Compute the expected parent fieldPath for a given fieldPath in O(path-depth) time,
// without scanning previously-seen sibling rows. Returns null for top-level fields.
export function getParentPath(fieldPath: string): string | null {
    const tokens = splitFieldPathTokens(fieldPath);
    const isQualifyingUnionField = tokens[tokens.length - 3] === UNION_TOKEN;

    if (isQualifyingUnionField) {
        // For unions the parent path drops the union variant label (penultimate token).
        const parentTokens = [...tokens];
        parentTokens.splice(parentTokens.length - 2, 1);
        return parentTokens.join('.');
    }

    const nameStart = dottedNameStart(tokens);
    if (nameStart >= 0) {
        // The parent is the path before the run of type tokens that precedes the dotted name.
        let typeStart = nameStart;
        while (typeStart > 0 && tokens[typeStart - 1][0] === '[') typeStart--;
        return typeStart === 0 ? null : tokens.slice(0, typeStart).join('.');
    }

    // For structs/arrays find the rightmost non-bracket token to the left of the leaf.
    for (let i = tokens.length - 2; i >= 0; i--) {
        if (tokens[i] && tokens[i][0] !== '[') {
            return tokens.slice(0, i + 1).join('.');
        }
    }
    return null;
}

// v2 paths put a [type=...] token before every name, so two or more plain tokens after the last
// type token are one name that contains dots (`s.[type=int].a.b` is member `a.b` of `s`).
// Returns where that name starts, or -1. v1 paths and tokens with an attached [..] suffix never match.
function dottedNameStart(tokens: string[]): number {
    let start = tokens.length;
    while (start > 0 && !tokens[start - 1].includes('[')) start--;
    const afterTypeToken = start > 0 && tokens[start - 1][0] === '[';
    return afterTypeToken && tokens.length - start >= 2 ? start : -1;
}

// Counts for the schema the table shows by default: the value schema, or the key schema when there
// is no value schema. `topLevel` is the table's top-level rows (nested struct/array members are rows
// under their parent); `total` also counts every nested member.
export function countSchemaFields(fields: Array<SchemaField>): { topLevel: number; total: number } {
    const hasValueSchema = fields.some((f) => f.fieldPath.indexOf(KEY_SCHEMA_PREFIX) === -1);
    const shownFields = fields.filter((f) => filterKeyFieldPath(!hasValueSchema, f));
    return {
        topLevel: groupByFieldPath(shownFields, { showKeySchema: undefined }).length,
        total: shownFields.length,
    };
}

export function countTopLevelFields(fields: Array<SchemaField>): number {
    return countSchemaFields(fields).topLevel;
}

// group schema fields by fieldPath and grouping for hierarchy in schema table
export function groupByFieldPath(
    schemaRows?: Array<SchemaField>,
    options: {
        showKeySchema: boolean | undefined;
    } = { showKeySchema: false },
): Array<ExtendedSchemaFields> {
    const rows = [
        ...(schemaRows?.filter(filterKeyFieldPath.bind({}, options.showKeySchema)) || []),
    ] as Array<ExtendedSchemaFields>;

    const outputRows: Array<ExtendedSchemaFields> = [];
    // Map so parent lookup is O(1) and keys like toString/constructor/__proto__ are not inherited
    const outputRowByPath = new Map<string, ExtendedSchemaFields>();

    for (let rowIndex = 0; rowIndex < rows.length; rowIndex++) {
        const row = { children: undefined, ...rows[rowIndex], depth: 0 };

        const parentPath = getParentPath(row.fieldPath);
        const parentRow = parentPath ? (outputRowByPath.get(parentPath) ?? null) : null;

        // if the parent field exists in the output, add the current row as a child
        if (parentRow) {
            row.depth = (parentRow.depth || 0) + 1;
            row.parent = parentRow;
            parentRow.children = [...(parentRow.children || []), row];
        } else {
            outputRows.push(row);
        }
        outputRowByPath.set(row.fieldPath, row);
    }
    return outputRows;
}

export function hasNestedSchemaRows(rows: Array<ExtendedSchemaFields>): boolean {
    return rows.some((row) => (row.depth || 0) > 0 || (row.children?.length ?? 0) > 0);
}

export function diffJson(oldStr: string, newStr: string) {
    const diffArray = diff.diffJson(oldStr || '', newStr || '');
    return diffArray
        .map((diffOne) => {
            if (diffOne.added) {
                return `+${diffOne.value}`;
            }
            if (diffOne.removed) {
                return `-${diffOne.value}`;
            }
            return diffOne.value;
        })
        .join('');
}

export function formatRawSchema(schemaValue?: string | null): string {
    try {
        if (!schemaValue) {
            return schemaValue || '';
        }
        return JSON.stringify(JSON.parse(schemaValue), null, 2);
    } catch (e) {
        return schemaValue || '';
    }
}

export function getRawSchema(schema: PlatformSchema | undefined | null, showKeySchema: boolean): string {
    if (!schema) {
        return '';
    }

    if (schema.__typename === 'TableSchema') {
        return schema.schema;
    }
    if (schema.__typename === 'KeyValueSchema') {
        return showKeySchema ? schema.keySchema : schema.valueSchema;
    }
    return '';
}

// we need to calculate excluding collapsed fields because Antd table expects
// an indexToScroll to only counting based on visible fields
