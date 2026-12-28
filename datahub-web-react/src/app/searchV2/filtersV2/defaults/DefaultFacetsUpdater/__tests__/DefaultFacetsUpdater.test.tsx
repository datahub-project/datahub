import { render } from '@testing-library/react';
import React from 'react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import DynamicFacetsUpdater from '@app/searchV2/filtersV2/defaults/DefaultFacetsUpdater/DefaultFacetsUpdater';
import { FieldToAppliedFieldFiltersMap } from '@app/searchV2/filtersV2/types';
import { ENTITY_SUB_TYPE_FILTER_NAME, PLATFORM_FILTER_NAME, TAGS_FILTER_NAME } from '@app/searchV2/utils/constants';

const { aggregateAcrossEntities, filtersContext } = vi.hoisted(() => ({
    aggregateAcrossEntities: vi.fn(),
    filtersContext: { fieldToAppliedFiltersMap: new Map() as FieldToAppliedFieldFiltersMap },
}));

vi.mock('@src/graphql/search.generated', () => ({
    useAggregateAcrossEntitiesLazyQuery: () => [
        aggregateAcrossEntities,
        { data: undefined, loading: false, called: false },
    ],
}));

vi.mock('@app/searchV2/filtersV2/context', () => ({
    useSearchFiltersContext: () => filtersContext,
}));

const FIELDS = [PLATFORM_FILTER_NAME, ENTITY_SUB_TYPE_FILTER_NAME, TAGS_FILTER_NAME];
const SUB_TYPE_LIMIT = { [ENTITY_SUB_TYPE_FILTER_NAME]: 60 };
const APPLIED_SUB_TYPE: FieldToAppliedFieldFiltersMap = new Map([
    [ENTITY_SUB_TYPE_FILTER_NAME, { filters: [{ field: ENTITY_SUB_TYPE_FILTER_NAME, values: ['DATASET'] }] }],
]);

function requestedInputs() {
    return aggregateAcrossEntities.mock.calls.map(([options]) => options.variables.input);
}

describe('DynamicFacetsUpdater', () => {
    beforeEach(() => {
        vi.useFakeTimers();
        aggregateAcrossEntities.mockClear();
        filtersContext.fieldToAppliedFiltersMap = new Map();
    });

    afterEach(() => {
        vi.useRealTimers();
    });

    it('loads a field with its own limit even when it has no applied filter', () => {
        render(
            <DynamicFacetsUpdater
                fieldNames={FIELDS}
                query="orders"
                onFieldFacetsUpdated={vi.fn()}
                shouldUpdateFacetsForFieldsWithAppliedFilters
                fieldMaxAggValues={SUB_TYPE_LIMIT}
            />,
        );

        vi.runAllTimers();

        expect(requestedInputs()).toEqual([
            expect.objectContaining({ facets: [ENTITY_SUB_TYPE_FILTER_NAME], searchFlags: { maxAggValues: 60 } }),
        ]);
    });

    it('requests an applied field with a limit only once, with its limit', () => {
        filtersContext.fieldToAppliedFiltersMap = APPLIED_SUB_TYPE;
        render(
            <DynamicFacetsUpdater
                fieldNames={FIELDS}
                query="orders"
                onFieldFacetsUpdated={vi.fn()}
                shouldUpdateFacetsForFieldsWithAppliedFilters
                fieldMaxAggValues={SUB_TYPE_LIMIT}
            />,
        );

        vi.runAllTimers();

        expect(requestedInputs()).toEqual([
            expect.objectContaining({ facets: [ENTITY_SUB_TYPE_FILTER_NAME], searchFlags: { maxAggValues: 60 } }),
        ]);
    });

    it('keeps the backend default limit for fields without their own limit', () => {
        render(
            <DynamicFacetsUpdater
                fieldNames={FIELDS}
                query="orders"
                onFieldFacetsUpdated={vi.fn()}
                shouldUpdateFacetsForFieldsWithoutAppliedFilters
                fieldMaxAggValues={SUB_TYPE_LIMIT}
            />,
        );

        vi.runAllTimers();

        const otherFieldsInput = requestedInputs().find((input) => input.facets.includes(PLATFORM_FILTER_NAME));
        expect(otherFieldsInput).toEqual(
            expect.objectContaining({ facets: [PLATFORM_FILTER_NAME, TAGS_FILTER_NAME], searchFlags: undefined }),
        );
    });

    it('clears a field once it loses its limit and is no longer requested', () => {
        const onFieldFacetsUpdated = vi.fn();
        const { rerender } = render(
            <DynamicFacetsUpdater
                fieldNames={FIELDS}
                query="orders"
                onFieldFacetsUpdated={onFieldFacetsUpdated}
                fieldMaxAggValues={SUB_TYPE_LIMIT}
            />,
        );
        expect(onFieldFacetsUpdated).not.toHaveBeenCalled();

        rerender(<DynamicFacetsUpdater fieldNames={FIELDS} query="or" onFieldFacetsUpdated={onFieldFacetsUpdated} />);

        expect(onFieldFacetsUpdated).toHaveBeenCalledWith(
            new Map([[ENTITY_SUB_TYPE_FILTER_NAME, { facet: undefined, loading: false }]]),
        );
    });

    it('clears a field that lost its limit once its applied filter is removed', () => {
        const onFieldFacetsUpdated = vi.fn();
        filtersContext.fieldToAppliedFiltersMap = APPLIED_SUB_TYPE;
        const { rerender } = render(
            <DynamicFacetsUpdater
                fieldNames={FIELDS}
                query="orders"
                onFieldFacetsUpdated={onFieldFacetsUpdated}
                shouldUpdateFacetsForFieldsWithAppliedFilters
                fieldMaxAggValues={SUB_TYPE_LIMIT}
            />,
        );

        // Still requested through its applied filter, so nothing is cleared yet.
        rerender(
            <DynamicFacetsUpdater
                fieldNames={FIELDS}
                query="orders"
                onFieldFacetsUpdated={onFieldFacetsUpdated}
                shouldUpdateFacetsForFieldsWithAppliedFilters
            />,
        );
        expect(onFieldFacetsUpdated).not.toHaveBeenCalled();

        filtersContext.fieldToAppliedFiltersMap = new Map();
        rerender(
            <DynamicFacetsUpdater
                fieldNames={FIELDS}
                query="orders"
                onFieldFacetsUpdated={onFieldFacetsUpdated}
                shouldUpdateFacetsForFieldsWithAppliedFilters
            />,
        );
        expect(onFieldFacetsUpdated).toHaveBeenCalledWith(
            new Map([[ENTITY_SUB_TYPE_FILTER_NAME, { facet: undefined, loading: false }]]),
        );
    });

    it('treats a limit of 0 as no limit', () => {
        render(
            <DynamicFacetsUpdater
                fieldNames={FIELDS}
                query="orders"
                onFieldFacetsUpdated={vi.fn()}
                shouldUpdateFacetsForFieldsWithoutAppliedFilters
                fieldMaxAggValues={{ [ENTITY_SUB_TYPE_FILTER_NAME]: 0 }}
            />,
        );

        vi.runAllTimers();

        expect(requestedInputs()).toEqual([expect.objectContaining({ facets: FIELDS, searchFlags: undefined })]);
    });

    it('makes no requests when facet updates are off and no field has a limit', () => {
        render(<DynamicFacetsUpdater fieldNames={FIELDS} query="orders" onFieldFacetsUpdated={vi.fn()} />);

        vi.runAllTimers();

        expect(aggregateAcrossEntities).not.toHaveBeenCalled();
    });
});
