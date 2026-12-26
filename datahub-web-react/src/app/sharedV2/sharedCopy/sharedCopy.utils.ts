import { CustomPropertiesEntry, Maybe, SubTypes } from '@types';

// Written by ingestion on a shared copy of a dataset (e.g. a Glue / Lake Formation resource link)
// to name the origin dataset it points at. The origin itself carries none of them. The keys must
// match the SHARED_COPY_ORIGIN_*_PROP constants in
// metadata-ingestion/src/datahub/ingestion/source/aws/glue.py. Ingestion also writes
// shared_copy_origin_region, which the badge does not show.
export const SHARED_COPY_ORIGIN_URN_KEY = 'shared_copy_origin_urn';
export const SHARED_COPY_ORIGIN_ACCOUNT_KEY = 'shared_copy_origin_account';
export const SHARED_COPY_ORIGIN_DATABASE_KEY = 'shared_copy_origin_database';
export const SHARED_COPY_ORIGIN_TABLE_KEY = 'shared_copy_origin_table';

// Must match DatasetSubTypes.SHARED_COPY in
// metadata-ingestion/src/datahub/ingestion/source/common/subtypes.py.
export const SHARED_COPY_SUBTYPE = 'Shared Copy';

const DATASET_URN_PREFIX = 'urn:li:dataset:';

export type SharedCopyOrigin = {
    urn?: string;
    account?: string;
    /** Never empty: the origin's database.table, else its table, URN, account or database. */
    displayName: string;
};

export function getSharedCopyOrigin(
    customProperties?: Maybe<CustomPropertiesEntry[]>,
    subTypes?: Maybe<SubTypes>,
): SharedCopyOrigin | undefined {
    // Only the subtype marks a shared copy. Other connectors copy source table properties into
    // custom properties, and anyone can edit them, so the origin keys alone could badge any entity.
    if (!subTypes?.typeNames?.includes(SHARED_COPY_SUBTYPE)) {
        return undefined;
    }
    const getValue = (key: string) => customProperties?.find((entry) => entry.key === key)?.value || undefined;

    // The popover links to the URN as a dataset, so anything else would be a broken link.
    const rawUrn = getValue(SHARED_COPY_ORIGIN_URN_KEY);
    const urn = rawUrn?.startsWith(DATASET_URN_PREFIX) ? rawUrn : undefined;
    const account = getValue(SHARED_COPY_ORIGIN_ACCOUNT_KEY);
    const database = getValue(SHARED_COPY_ORIGIN_DATABASE_KEY);
    const table = getValue(SHARED_COPY_ORIGIN_TABLE_KEY);
    // Any origin key is enough to name the origin, so a shared copy whose owning account is unknown
    // still gets the badge.
    const name = database && table ? `${database}.${table}` : table;
    const displayName = name || urn || account || database;
    if (!displayName) {
        return undefined;
    }
    return { urn, account, displayName };
}
