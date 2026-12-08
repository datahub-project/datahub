import { render } from '@testing-library/react';
import React from 'react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import DynamicFacetsUpdater from '@app/searchV2/filtersV2/defaults/DefaultFacetsUpdater/DefaultFacetsUpdater';
import {
    ENTITY_SUB_TYPE_FILTER_NAME,
    ENTITY_TYPE_MAX_AGG_VALUES,
    PLATFORM_FILTER_NAME,
    TAGS_FILTER_NAME,
} from '@app/searchV2/utils/constants';

const { aggregateAcrossEntities } = vi.hoisted(() => ({ aggregateAcrossEntities: vi.fn() }));

vi.mock('@src/graphql/search.generated', () => ({
    useAggregateAcrossEntitiesLazyQuery: () => [
        aggregateAcrossEntities,
        { data: undefined, loading: false, called: false },
    ],
}));

vi.mock('@app/searchV2/filtersV2/context', () => ({
    useSearchFiltersContext: () => ({ fieldToAppliedFiltersMap: new Map() }),
}));

const FIELDS = [PLATFORM_FILTER_NAME, ENTITY_SUB_TYPE_FILTER_NAME, TAGS_FILTER_NAME];

function requestedInputs() {
    return aggregateAcrossEntities.mock.calls.map(([options]) => options.variables.input);
}

describe('DynamicFacetsUpdater', () => {
    beforeEach(() => {
        vi.useFakeTimers();
        aggregateAcrossEntities.mockClear();
    });

    afterEach(() => {
        vi.useRealTimers();
    });

    it('loads entity types with a higher limit even when no type is selected', () => {
        render(
            <DynamicFacetsUpdater
                fieldNames={FIELDS}
                query="orders"
                onFieldFacetsUpdated={vi.fn()}
                shouldUpdateFacetsForFieldsWithAppliedFilters
                shouldUpdateEntityTypeFacets
            />,
        );

        vi.runAllTimers();

        expect(requestedInputs()).toEqual([
            expect.objectContaining({
                facets: [ENTITY_SUB_TYPE_FILTER_NAME],
                searchFlags: { maxAggValues: ENTITY_TYPE_MAX_AGG_VALUES },
            }),
        ]);
    });

    it('does not load entity types when no type is selected and entity type updates are off', () => {
        render(
            <DynamicFacetsUpdater
                fieldNames={FIELDS}
                query="or"
                onFieldFacetsUpdated={vi.fn()}
                shouldUpdateFacetsForFieldsWithAppliedFilters
            />,
        );

        vi.runAllTimers();

        expect(aggregateAcrossEntities).not.toHaveBeenCalled();
    });

    it('keeps the backend default limit for other fields', () => {
        render(
            <DynamicFacetsUpdater
                fieldNames={FIELDS}
                query="orders"
                onFieldFacetsUpdated={vi.fn()}
                shouldUpdateFacetsForFieldsWithoutAppliedFilters
            />,
        );

        vi.runAllTimers();

        const otherFieldsInput = requestedInputs().find((input) => input.facets.includes(PLATFORM_FILTER_NAME));
        expect(otherFieldsInput).toEqual(
            expect.objectContaining({ facets: [PLATFORM_FILTER_NAME, TAGS_FILTER_NAME], searchFlags: undefined }),
        );
    });

    it('clears entity type facets once they stop being updated', () => {
        const onFieldFacetsUpdated = vi.fn();
        const { rerender } = render(
            <DynamicFacetsUpdater
                fieldNames={FIELDS}
                query="orders"
                onFieldFacetsUpdated={onFieldFacetsUpdated}
                shouldUpdateEntityTypeFacets
            />,
        );
        expect(onFieldFacetsUpdated).not.toHaveBeenCalled();

        rerender(<DynamicFacetsUpdater fieldNames={FIELDS} query="or" onFieldFacetsUpdated={onFieldFacetsUpdated} />);

        expect(onFieldFacetsUpdated).toHaveBeenCalledWith(
            new Map([[ENTITY_SUB_TYPE_FILTER_NAME, { facet: undefined, loading: false }]]),
        );
    });

    it('drops entity type facets from the previous query until the new request returns', () => {
        const onFieldFacetsUpdated = vi.fn();
        const renderWithQuery = (query: string) => (
            <DynamicFacetsUpdater
                fieldNames={FIELDS}
                query={query}
                onFieldFacetsUpdated={onFieldFacetsUpdated}
                shouldUpdateEntityTypeFacets
            />
        );
        const { rerender } = render(renderWithQuery('orders'));
        rerender(renderWithQuery('orders'));
        expect(onFieldFacetsUpdated).not.toHaveBeenCalled();

        rerender(renderWithQuery('customers'));

        expect(onFieldFacetsUpdated).toHaveBeenCalledWith(
            new Map([[ENTITY_SUB_TYPE_FILTER_NAME, { facet: undefined, loading: true }]]),
        );
    });

    it('makes no requests when facet updates are off', () => {
        render(<DynamicFacetsUpdater fieldNames={FIELDS} query="orders" onFieldFacetsUpdated={vi.fn()} />);

        vi.runAllTimers();

        expect(aggregateAcrossEntities).not.toHaveBeenCalled();
    });
});
