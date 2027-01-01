import { EntityTabPath } from '@app/entityV2/shared/constants';
import { decodeSchemaField } from '@app/lineageV3/utils/columnLineageUtils';

import { EntityType } from '@types';

/**
 * A schemaField urn is `urn:li:schemaField:(<parentUrn>,<fieldPath>)`. Splitting on the first `)`
 * only works for parents that carry parentheses of their own — a dataset does, a glossary term
 * doesn't. The field path never carries an unescaped comma, so the last one is the separator.
 */
function splitSchemaFieldUrn(schemaFieldUrn: string): [parentUrn: string, fieldPath: string] {
    const inner = schemaFieldUrn.replace('urn:li:schemaField:(', '').replace(/\)$/, '');
    const separatorIndex = inner.lastIndexOf(',');
    if (separatorIndex < 0) {
        return [inner, ''];
    }
    return [inner.slice(0, separatorIndex), inner.slice(separatorIndex + 1)];
}

export function getSourceUrnFromSchemaFieldUrn(schemaFieldUrn: string) {
    return splitSchemaFieldUrn(schemaFieldUrn)[0];
}

/**
 * Field path decoded with the exact inverse of the escaping `generateSchemaFieldUrn` applies, for
 * callers that match it against a raw `schemaMetadata` field path. `decodeURI` is not that inverse:
 * it leaves reserved escapes such as `%2C` in place.
 */
export function getRawFieldPathFromSchemaFieldUrn(schemaFieldUrn: string) {
    return decodeSchemaField(splitSchemaFieldUrn(schemaFieldUrn)[1]);
}

export function getFieldPathFromSchemaFieldUrn(schemaFieldUrn: string) {
    const val = splitSchemaFieldUrn(schemaFieldUrn)[1];
    try {
        return decodeURI(val);
    } catch (e) {
        return val;
    }
}

/*
 * Returns a link to the schemaField dataset with the field selected
 */
export function getSchemaFieldParentLink(schemaFieldUrn: string) {
    const fieldPath = getFieldPathFromSchemaFieldUrn(schemaFieldUrn);
    const parentUrn = getSourceUrnFromSchemaFieldUrn(schemaFieldUrn);

    return `/dataset/${parentUrn}/${EntityTabPath.COLUMNS}?highlightedPath=${fieldPath}`;
}

export type SchemaFieldParentName = {
    urn?: string | null;
    type?: EntityType | null;
    name?: string | null;
    properties?: { name?: string | null; qualifiedName?: string | null } | null;
} | null;

/** The dataset name inside `urn:li:dataset:(<platform>,<name>,<env>)`; undefined for any other URN. */
export function getDatasetNameFromUrn(urn: string | null | undefined): string | undefined {
    if (!urn?.startsWith('urn:li:dataset:(') || !urn.endsWith(')')) return undefined;
    const inner = urn.slice('urn:li:dataset:('.length, -1);
    const first = inner.indexOf(',');
    const last = inner.lastIndexOf(',');
    return first >= 0 && last > first ? inner.slice(first + 1, last) : undefined;
}

/**
 * The column's full spec, `<dataset full name>.<field path>`, so a column result says which dataset it belongs
 * to. The dataset's qualifiedName when the source set one, else the name in its URN (GraphQL's `name` is the
 * display name once datasetProperties.name is set, so it is only the last resort). Just the field path when
 * the parent is unknown.
 */
export function getSchemaFieldFullPath(fieldPath: string, parent: SchemaFieldParentName | undefined): string {
    const parentName = parent?.properties?.qualifiedName || getDatasetNameFromUrn(parent?.urn) || parent?.name;
    return parentName ? `${parentName}.${fieldPath}` : fieldPath;
}
