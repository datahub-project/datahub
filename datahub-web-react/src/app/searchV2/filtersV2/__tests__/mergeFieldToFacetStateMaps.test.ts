import { describe, expect, it } from 'vitest';

import { FieldToFacetStateMap } from '@app/searchV2/filtersV2/types';
import { mergeFieldToFacetStateMaps } from '@app/searchV2/filtersV2/utils';
import { FacetMetadata } from '@src/types.generated';

const facet = (field: string, values: string[]): FacetMetadata => ({
    field,
    displayName: field,
    aggregations: values.map((value) => ({ value, count: 1 })),
});

describe('mergeFieldToFacetStateMaps', () => {
    it('prefers updated facets over provided ones', () => {
        const provided: FieldToFacetStateMap = new Map([['platform', { facet: facet('platform', ['hive']) }]]);
        const updated: FieldToFacetStateMap = new Map([['platform', { facet: facet('platform', ['hive', 'kafka']) }]]);

        expect(mergeFieldToFacetStateMaps(provided, updated).get('platform')?.facet).toEqual(
            facet('platform', ['hive', 'kafka']),
        );
    });

    it('keeps the provided facet when an update has none, e.g. after a failed request', () => {
        const provided: FieldToFacetStateMap = new Map([['_entityType', { facet: facet('_entityType', ['DATASET']) }]]);
        const updated: FieldToFacetStateMap = new Map([['_entityType', { facet: undefined, loading: false }]]);

        expect(mergeFieldToFacetStateMaps(provided, updated).get('_entityType')?.facet).toEqual(
            facet('_entityType', ['DATASET']),
        );
    });

    it('adds updated fields that were not provided, even without a facet', () => {
        const updated: FieldToFacetStateMap = new Map([['tags', { facet: undefined, loading: false }]]);

        expect(Array.from(mergeFieldToFacetStateMaps(undefined, updated).keys())).toEqual(['tags']);
    });
});
