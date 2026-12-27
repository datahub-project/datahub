import { act } from '@testing-library/react';
import { beforeEach } from 'vitest';

import useSearchFilterDropdown from '@app/searchV2/filters/useSearchFilterDropdown';
import { STRUCTURED_PROPERTIES_FILTER_NAME } from '@app/searchV2/utils/constants';
import { STRING_TYPE_URN } from '@src/app/sharedV2/constants';
import { renderHook } from '@utils/test-utils/renderHook';

import { FacetMetadata, FilterOperator } from '@types';

// The hook pulls its search context and the aggregation lazy-query from other hooks; stub both so we
// can exercise updateFilters in isolation, and record the lazy-query's calls for the active-facet count.
const mocks = vi.hoisted(() => ({
    inputs: {
        entityFilters: [],
        query: '*',
        orFilters: [],
        viewUrn: undefined,
        searchTemplate: undefined as string | undefined,
        searchTemplateReady: true,
    },
    aggregate: vi.fn(),
}));

vi.mock('@app/searchV2/useGetSearchQueryInputs', () => ({
    default: () => mocks.inputs,
}));

// Partial mock: the filter utils transitively import other generated documents that embed
// fragments from this module, so the real exports must stay available.
vi.mock('@src/graphql/search.generated', async (importOriginal) => ({
    ...(await importOriginal<typeof import('@src/graphql/search.generated')>()),
    useAggregateAcrossEntitiesLazyQuery: () => [mocks.aggregate, { data: undefined, loading: false }],
}));

const businessNameField = `${STRUCTURED_PROPERTIES_FILTER_NAME}.datasetBusinessName`;

// A free-form text structured property: STRING valueType with no constrained allowedValues.
function freeFormTextSpFacet(): FacetMetadata {
    return {
        field: businessNameField,
        displayName: 'Dataset Business Name',
        aggregations: [],
        entity: {
            definition: { valueType: { urn: STRING_TYPE_URN } },
        },
    } as unknown as FacetMetadata;
}

describe('useSearchFilterDropdown - updateFilters', () => {
    // Regression guard for the bug where the dropdown showed "contains" but the query sent EQUAL:
    // updateFilters must forward the field's facet to getNewFilters so a free-form text structured
    // property resolves to a CONTAINS condition rather than falling back to the backend default (EQUAL).
    it('applies a CONTAINS condition for free-form text structured properties', () => {
        const onChangeFilters = vi.fn();
        const { result } = renderHook(() =>
            useSearchFilterDropdown({
                filter: freeFormTextSpFacet(),
                activeFilters: [],
                onChangeFilters,
            }),
        );

        act(() => {
            result.current.updateFilters([{ value: 'posted' }]);
        });

        expect(onChangeFilters).toHaveBeenCalledWith([
            expect.objectContaining({
                field: businessNameField,
                values: ['posted'],
                condition: FilterOperator.Contain,
            }),
        ]);
    });
});

describe('useSearchFilterDropdown - manuallyUpdateFilters', () => {
    const dateFacet = { field: 'structuredProperties.dueDate', aggregations: [] } as unknown as FacetMetadata;
    const platformFilter = { field: 'platform', values: ['urn:li:dataPlatform:hive'] };
    const startFilter = { field: dateFacet.field, values: ['1'], condition: FilterOperator.GreaterThan };
    const endFilter = { field: dateFacet.field, values: ['2'], condition: FilterOperator.LessThan };

    const applyManually = (newFilters) => {
        const onChangeFilters = vi.fn();
        const { result } = renderHook(() =>
            useSearchFilterDropdown({
                filter: dateFacet,
                activeFilters: [platformFilter, startFilter, endFilter],
                onChangeFilters,
            }),
        );
        act(() => result.current.manuallyUpdateFilters(newFilters));
        return onChangeFilters;
    };

    it('replaces the filters of the field', () => {
        const newStartFilter = { ...startFilter, values: ['3'] };

        expect(applyManually([newStartFilter])).toHaveBeenCalledWith([platformFilter, newStartFilter]);
    });

    it('removes the filters of the field when the new filter has no values', () => {
        expect(applyManually([{ field: dateFacet.field, values: [] }])).toHaveBeenCalledWith([platformFilter]);
    });
});

describe('useSearchFilterDropdown - active facet counts', () => {
    const TEMPLATE = 'urn:li:searchTemplate:override';
    const platformFacet = { field: 'platform', aggregations: [] } as unknown as FacetMetadata;
    const activePlatform = [{ field: 'platform', values: ['urn:li:dataPlatform:hive'] }];

    beforeEach(() => {
        mocks.aggregate.mockClear();
        mocks.inputs.searchTemplate = undefined;
        mocks.inputs.searchTemplateReady = true;
    });

    const renderDropdown = () =>
        renderHook(() =>
            useSearchFilterDropdown({ filter: platformFacet, activeFilters: activePlatform, onChangeFilters: vi.fn() }),
        );

    it('counts with the override, as the results do', () => {
        mocks.inputs.searchTemplate = TEMPLATE;
        renderDropdown();

        expect(mocks.aggregate).toHaveBeenCalledWith({
            variables: { input: expect.objectContaining({ searchFlags: { searchTemplate: TEMPLATE } }) },
        });
    });

    it('sends no search flags without an override', () => {
        renderDropdown();

        expect(mocks.aggregate).toHaveBeenCalledTimes(1);
        expect(mocks.aggregate.mock.calls[0][0].variables.input.searchFlags).toBeUndefined();
    });

    it('waits while app config, which decides the override, has not loaded', () => {
        mocks.inputs.searchTemplateReady = false;
        renderDropdown();

        expect(mocks.aggregate).not.toHaveBeenCalled();
    });
});
