import { useMemo } from 'react';

import { EntityTypeOption } from '@app/searchV2/filtersV2/filters/EntityTypeFilter/types';
import { getUniqueItemsByKeyFromArrrays } from '@app/searchV2/filtersV2/utils';
import { getSubTypeDisplayName } from '@app/sharedV2/subTypeDisplayName';
import { isEntityType } from '@src/app/entityV2/shared/utils';
import { FILTER_DELIMITER } from '@src/app/search/utils/constants';
import { FeildFacetState } from '@src/app/searchV2/filtersV2/types';
import { useEntityRegistry } from '@src/app/useEntityRegistry';

export default function useOptions(facetState: FeildFacetState | undefined, values: string[]) {
    const entityRegistry = useEntityRegistry();

    const valuesFromAggregations = useMemo(
        () => facetState?.facet?.aggregations?.map((aggregation) => aggregation.value) ?? [],
        [facetState],
    );

    const uniqueValues = useMemo(
        () => getUniqueItemsByKeyFromArrrays([valuesFromAggregations, values]),
        [values, valuesFromAggregations],
    );

    const options: EntityTypeOption[] = useMemo(() => {
        return uniqueValues.map((value) => {
            const isSubtype = value.includes(FILTER_DELIMITER);
            if (isSubtype) {
                // Only one level in depth is possible
                const [parent, entitySubTypeName] = value.split(FILTER_DELIMITER);
                const subTypeLabel = getSubTypeDisplayName(entitySubTypeName) || '';
                return {
                    value,
                    label: subTypeLabel,
                    parentValue: parent,
                    displayName: subTypeLabel,
                };
            }

            const hasChildren = uniqueValues.some((possibleChildrenValue) =>
                possibleChildrenValue.includes(value + FILTER_DELIMITER),
            );

            const displayName = (isEntityType(value) && entityRegistry.getEntityName(value)) || value;

            return {
                value,
                label: displayName,
                isParent: hasChildren,
                displayName,
            };
        });
    }, [uniqueValues, entityRegistry]);

    return options;
}
