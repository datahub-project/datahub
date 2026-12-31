import { getFieldMaxAggValues } from '@app/searchV2/searchBarV2/components/Filters.utils';
import {
    ENTITY_FILTER_NAME,
    ENTITY_SUB_TYPE_FILTER_NAME,
    ENTITY_TYPE_MAX_AGG_VALUES,
    PLATFORM_FILTER_NAME,
} from '@app/searchV2/utils/constants';
import { FacetMetadata } from '@src/types.generated';

const ALL_LIMITS = {
    [ENTITY_FILTER_NAME]: ENTITY_TYPE_MAX_AGG_VALUES,
    [ENTITY_SUB_TYPE_FILTER_NAME]: ENTITY_TYPE_MAX_AGG_VALUES,
};
const SHOWN_FACETS = [{ field: PLATFORM_FILTER_NAME, aggregations: [] }] as FacetMetadata[];
const APPLIED_SUB_TYPE = new Map([
    [ENTITY_SUB_TYPE_FILTER_NAME, { filters: [{ field: ENTITY_SUB_TYPE_FILTER_NAME, values: ['DATASET'] }] }],
]);

describe('getFieldMaxAggValues', () => {
    it('gives entity types a higher limit while filters are shown', () => {
        expect(getFieldMaxAggValues(SHOWN_FACETS, undefined)).toEqual(ALL_LIMITS);
        expect(getFieldMaxAggValues(undefined, undefined)).toEqual(ALL_LIMITS);
    });

    it('keeps no limits while filters are hidden and no type is applied', () => {
        expect(getFieldMaxAggValues([], undefined)).toEqual({});
    });

    it('keeps the limit for an applied type while filters are hidden', () => {
        expect(getFieldMaxAggValues([], APPLIED_SUB_TYPE)).toEqual({
            [ENTITY_SUB_TYPE_FILTER_NAME]: ENTITY_TYPE_MAX_AGG_VALUES,
        });
    });
});
