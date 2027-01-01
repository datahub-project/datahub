import {
    SHARED_COPY_ORIGIN_ACCOUNT_KEY,
    SHARED_COPY_ORIGIN_DATABASE_KEY,
    SHARED_COPY_ORIGIN_TABLE_KEY,
    SHARED_COPY_ORIGIN_URN_KEY,
    SHARED_COPY_SUBTYPE,
    getSharedCopyOrigin,
} from '@app/sharedV2/sharedCopy/sharedCopy.utils';

import { CustomPropertiesEntry, SubTypes } from '@types';

const LINK_URN = 'urn:li:dataset:(urn:li:dataPlatform:glue,consumer.db.orders_link,PROD)';
const ORIGIN_URN = 'urn:li:dataset:(urn:li:dataPlatform:glue,producer.db.orders,PROD)';
const SHARED_COPY: SubTypes = { typeNames: ['Table', SHARED_COPY_SUBTYPE] };

function properties(values: Record<string, string>): CustomPropertiesEntry[] {
    return Object.entries(values).map(([key, value]) => ({ key, value, associatedUrn: LINK_URN }));
}

describe('getSharedCopyOrigin', () => {
    it('names the origin by its URN when only the URN is written', () => {
        expect(getSharedCopyOrigin(properties({ [SHARED_COPY_ORIGIN_URN_KEY]: ORIGIN_URN }), SHARED_COPY)).toEqual({
            urn: ORIGIN_URN,
            account: undefined,
            displayName: ORIGIN_URN,
        });
    });

    it('falls back to the account when the database is written without the table', () => {
        const origin = getSharedCopyOrigin(
            properties({ [SHARED_COPY_ORIGIN_ACCOUNT_KEY]: '111122223333', [SHARED_COPY_ORIGIN_DATABASE_KEY]: 'db' }),
            SHARED_COPY,
        );
        expect(origin?.displayName).toBe('111122223333');
    });

    it('names the origin by its table when the owning account is unknown', () => {
        expect(
            getSharedCopyOrigin(
                properties({ [SHARED_COPY_ORIGIN_DATABASE_KEY]: 'db', [SHARED_COPY_ORIGIN_TABLE_KEY]: 'orders' }),
                SHARED_COPY,
            ),
        ).toEqual({ urn: undefined, account: undefined, displayName: 'db.orders' });
    });

    it('treats empty values as missing', () => {
        expect(
            getSharedCopyOrigin(
                properties({
                    [SHARED_COPY_ORIGIN_URN_KEY]: '',
                    [SHARED_COPY_ORIGIN_ACCOUNT_KEY]: '',
                    [SHARED_COPY_ORIGIN_DATABASE_KEY]: '',
                    [SHARED_COPY_ORIGIN_TABLE_KEY]: '',
                }),
                SHARED_COPY,
            ),
        ).toBeUndefined();
    });

    it('ignores origin keys on an entity without the Shared Copy subtype', () => {
        // e.g. a Hive or Iceberg table property of the same name, or a hand-edited property.
        const origin = properties({
            [SHARED_COPY_ORIGIN_URN_KEY]: ORIGIN_URN,
            [SHARED_COPY_ORIGIN_TABLE_KEY]: 'orders',
        });
        expect(getSharedCopyOrigin(origin, { typeNames: ['Table'] })).toBeUndefined();
        expect(getSharedCopyOrigin(origin)).toBeUndefined();
    });

    it('drops an origin URN that is not a dataset URN', () => {
        const origin = getSharedCopyOrigin(
            properties({ [SHARED_COPY_ORIGIN_URN_KEY]: 'not-a-urn', [SHARED_COPY_ORIGIN_TABLE_KEY]: 'orders' }),
            SHARED_COPY,
        );
        expect(origin).toEqual({ urn: undefined, account: undefined, displayName: 'orders' });
    });
});
