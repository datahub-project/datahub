import { describe, expect, it } from 'vitest';

import { EntityTabPath } from '@app/entityV2/shared/constants';
import { GenericEntityProperties } from '@app/entityV2/shared/types';
import { getEntityProfileDeleteRedirectPath } from '@app/sharedV2/deleteUtils';
import { PageRoutes } from '@conf/Global';

import { EntityType } from '@types';

describe('getEntityProfileDeleteRedirectPath', () => {
    it('returns to the domain data products tab for a data product in a domain', () => {
        const entityData = { domain: { domain: { urn: 'urn:li:domain:sales' } } } as GenericEntityProperties;

        expect(getEntityProfileDeleteRedirectPath(EntityType.DataProduct, entityData)).toBe(
            `/domain/urn:li:domain:sales/${EntityTabPath.DATA_PRODUCTS}`,
        );
    });

    it('returns to the data products page for a data product without a domain', () => {
        expect(getEntityProfileDeleteRedirectPath(EntityType.DataProduct, {})).toBe(PageRoutes.MARKETPLACE);
    });
});
