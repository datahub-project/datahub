import { FieldName, FieldToAppliedFieldFiltersMap } from '@app/searchV2/filtersV2/types';
import {
    ENTITY_FILTER_NAME,
    ENTITY_SUB_TYPE_FILTER_NAME,
    ENTITY_TYPE_MAX_AGG_VALUES,
} from '@app/searchV2/utils/constants';
import { FacetMetadata } from '@src/types.generated';

// Entity types get a higher limit so rare types aren't cut off from the Types filter.
const FIELD_MAX_AGG_VALUES: Partial<Record<FieldName, number>> = {
    [ENTITY_FILTER_NAME]: ENTITY_TYPE_MAX_AGG_VALUES,
    [ENTITY_SUB_TYPE_FILTER_NAME]: ENTITY_TYPE_MAX_AGG_VALUES,
};

/**
 * The per-field facet limits for the search bar's filters. A limit also makes the field load on its own, so while
 * the search bar hides filters (an empty facets list, e.g. for a short query) only fields that already have an
 * applied filter keep theirs.
 */
export function getFieldMaxAggValues(
    facets: FacetMetadata[] | undefined,
    appliedFilters: FieldToAppliedFieldFiltersMap | undefined,
): Partial<Record<FieldName, number>> {
    const filtersHidden = facets !== undefined && facets.length === 0;
    if (!filtersHidden) return FIELD_MAX_AGG_VALUES;
    return Object.fromEntries(
        Object.entries(FIELD_MAX_AGG_VALUES).filter(
            ([fieldName]) => (appliedFilters?.get(fieldName)?.filters?.length ?? 0) > 0,
        ),
    );
}
