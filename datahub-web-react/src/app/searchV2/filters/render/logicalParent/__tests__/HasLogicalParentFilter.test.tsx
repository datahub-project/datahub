import { MockedProvider } from '@apollo/client/testing';
import { fireEvent, render, screen } from '@testing-library/react';
import React from 'react';
import { describe, expect, it, vi } from 'vitest';

import { HasLogicalParentFilter } from '@app/searchV2/filters/render/logicalParent/HasLogicalParentFilter';
import { FilterScenarioType } from '@app/searchV2/filters/render/types';
import { HAS_LOGICAL_PARENT_FILTER_NAME } from '@app/searchV2/utils/constants';
import TestPageContainer from '@utils/test-utils/TestPageContainer';

import { FacetFilterInput } from '@types';

// The V1 layout draws its option through the shared label, which looks the value up as a facet value.
vi.mock('@app/searchV2/SearchFilterLabel', () => ({
    SearchFilterLabel: ({ value }: { value: string }) => <span>{value}</span>,
}));

const OPTION = 'Linked to a logical model';
const SELECTED: FacetFilterInput = { field: HAS_LOGICAL_PARENT_FILTER_NAME, values: ['true'] };
const PLATFORM: FacetFilterInput = { field: 'platform', values: ['urn:li:dataPlatform:hive'] };

function renderFilter(scenario: FilterScenarioType, activeFilters: FacetFilterInput[] = [], linkedCount = 3) {
    const onChangeFilters = vi.fn();
    const aggregations = [{ value: 'true', count: linkedCount }];
    render(
        <MockedProvider mocks={[]}>
            <TestPageContainer>
                <HasLogicalParentFilter
                    scenario={scenario}
                    filter={{ field: HAS_LOGICAL_PARENT_FILTER_NAME, aggregations }}
                    activeFilters={activeFilters}
                    onChangeFilters={onChangeFilters}
                />
            </TestPageContainer>
        </MockedProvider>,
    );
    return onChangeFilters;
}

describe('HasLogicalParentFilter', () => {
    it('shows nothing when no result is linked to a logical model', () => {
        renderFilter(FilterScenarioType.SEARCH_V1, [], 0);
        expect(screen.queryByText(OPTION)).not.toBeInTheDocument();
    });

    it('adds the filter, keeping the others, when its option is picked', () => {
        const onChangeFilters = renderFilter(FilterScenarioType.SEARCH_V1, [PLATFORM]);
        fireEvent.click(screen.getByText(OPTION));
        expect(onChangeFilters).toHaveBeenCalledWith([PLATFORM, SELECTED]);
    });

    it('removes the filter, keeping the others, when its option is picked again', () => {
        const onChangeFilters = renderFilter(FilterScenarioType.SEARCH_V1, [PLATFORM, SELECTED]);
        fireEvent.click(screen.getByText(OPTION));
        expect(onChangeFilters).toHaveBeenCalledWith([PLATFORM]);
    });

    it('is named "Physical Model" in the filter bar and under More', () => {
        renderFilter(FilterScenarioType.SEARCH_V2_PRIMARY);
        renderFilter(FilterScenarioType.SEARCH_V2_SECONDARY);
        expect(screen.getAllByText(/Physical Model/)).toHaveLength(2);
    });

    it('is a single option where only the dropdown is shown', () => {
        const onChangeFilters = renderFilter(FilterScenarioType.SEARCH_V2_DROPDOWN_ONLY);
        fireEvent.click(screen.getByText(OPTION));
        expect(onChangeFilters).toHaveBeenCalledWith([SELECTED]);
    });
});
