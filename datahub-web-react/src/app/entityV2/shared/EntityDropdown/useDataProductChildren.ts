import { useCallback, useMemo } from 'react';

import { GenericEntityProperties } from '@app/entityV2/shared/types';

import { useGetDataProductChildrenCountLazyQuery } from '@graphql/dataProduct.generated';
import { EntityType } from '@types';

/**
 * Fetches a data product's child count when its menu opens, so Delete is disabled only while it has
 * children. Cards have no count until then, and the profile's count may be cached from before a child
 * was deleted or moved.
 */
export default function useDataProductChildren(
    urn: string,
    entityType: EntityType,
    entityData: GenericEntityProperties | null,
) {
    const needsLookup = entityType === EntityType.DataProduct;
    const hasKnownCount = entityData?.children != null;
    const [fetchChildren, { data, error, variables }] = useGetDataProductChildrenCountLazyQuery({
        fetchPolicy: 'network-only',
    });

    const onMenuOpenChange = useCallback(
        (open: boolean) => {
            if (open && needsLookup) fetchChildren({ variables: { urn } });
        },
        [needsLookup, fetchChildren, urn],
    );

    // The component can be reused for another product, so only trust a result or error for this urn.
    const result = data?.dataProduct?.urn === urn ? data.dataProduct : undefined;
    const lookupFailed = !!error && variables?.urn === urn;
    const total = result?.childDataProducts?.total;
    // Keep Delete disabled until a count is known. A failed lookup leaves it to the server-side check.
    const childCountPending = needsLookup && !hasKnownCount && !result && !lookupFailed;

    const entityDataWithChildren = useMemo<GenericEntityProperties | null>(
        () => (needsLookup && total != null ? { ...entityData, children: { relationships: [], total } } : entityData),
        [needsLookup, total, entityData],
    );

    return { entityData: entityDataWithChildren, onMenuOpenChange, childCountPending };
}
