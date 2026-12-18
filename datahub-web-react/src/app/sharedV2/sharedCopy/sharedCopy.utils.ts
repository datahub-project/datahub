import { CustomPropertiesEntry, Maybe } from '@types';

// Written by ingestion on a shared copy of a dataset (e.g. a Glue / Lake Formation resource link)
// to name the origin dataset it points at. The origin itself carries none of them. The keys must
// match the SHARED_COPY_ORIGIN_*_PROP constants in
// metadata-ingestion/src/datahub/ingestion/source/aws/glue.py. Ingestion also writes
// shared_copy_origin_region, which the badge does not show.
export const SHARED_COPY_ORIGIN_URN_KEY = 'shared_copy_origin_urn';
export const SHARED_COPY_ORIGIN_ACCOUNT_KEY = 'shared_copy_origin_account';
export const SHARED_COPY_ORIGIN_DATABASE_KEY = 'shared_copy_origin_database';
export const SHARED_COPY_ORIGIN_TABLE_KEY = 'shared_copy_origin_table';

export type SharedCopyOrigin = {
    urn?: string;
    account?: string;
    /** Never empty: the origin's database.table, else its table, URN, account or database. */
    displayName: string;
};

export function getSharedCopyOrigin(customProperties?: Maybe<CustomPropertiesEntry[]>): SharedCopyOrigin | undefined {
    const getValue = (key: string) => customProperties?.find((entry) => entry.key === key)?.value || undefined;

    const urn = getValue(SHARED_COPY_ORIGIN_URN_KEY);
    const account = getValue(SHARED_COPY_ORIGIN_ACCOUNT_KEY);
    const database = getValue(SHARED_COPY_ORIGIN_DATABASE_KEY);
    const table = getValue(SHARED_COPY_ORIGIN_TABLE_KEY);
    // Any origin key marks a shared copy, as ingestion writes them only on one, so the badge agrees
    // with the Shared Copy subtype even when the owning account is unknown.
    const name = database && table ? `${database}.${table}` : table;
    const displayName = name || urn || account || database;
    if (!displayName) {
        return undefined;
    }
    return { urn, account, displayName };
}
