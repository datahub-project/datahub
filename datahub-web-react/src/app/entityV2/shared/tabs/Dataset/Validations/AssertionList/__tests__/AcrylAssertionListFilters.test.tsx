import { MockedProvider } from '@apollo/client/testing';
import { render } from '@testing-library/react';
import React from 'react';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import { AcrylAssertionListFilters } from '@app/entityV2/shared/tabs/Dataset/Validations/AssertionList/AcrylAssertionListFilters';
import { ASSERTION_DEFAULT_FILTERS } from '@app/entityV2/shared/tabs/Dataset/Validations/AssertionList/constant';
import TestPageContainer from '@utils/test-utils/TestPageContainer';

type CapturedMenuProps = {
    excludedCategories?: string[];
    initialSelectedOptions?: { parentValue?: string }[];
    onFilterChange: (filters: { name: string; displayName: string; category: string; count: number }[]) => void;
};

let menuProps: CapturedMenuProps | undefined;

vi.mock('@app/entityV2/shared/FilterSelect', () => ({
    FilterSelect: (props: CapturedMenuProps) => {
        menuProps = props;
        return null;
    },
}));
vi.mock('@app/entityV2/shared/components/search/InlineListSearch', () => ({ InlineListSearch: () => null }));

const renderFilters = (handleFilterChange = vi.fn()) => {
    render(
        <MockedProvider>
            <TestPageContainer>
                <AcrylAssertionListFilters
                    filteredAssertions={[]}
                    handleFilterChange={handleFilterChange}
                    selectedFilters={{
                        ...ASSERTION_DEFAULT_FILTERS,
                        filterCriteria: { ...ASSERTION_DEFAULT_FILTERS.filterCriteria, category: ['Validity'] },
                    }}
                    setSelectedFilters={vi.fn()}
                    totalAssertionCount={0}
                    facets={[]}
                />
            </TestPageContainer>
        </MockedProvider>,
    );
    return handleFilterChange;
};

describe('assertion list filter menu', () => {
    beforeEach(() => {
        menuProps = undefined;
    });

    it('does not offer custom types in the menu', () => {
        renderFilters();
        expect(menuProps?.excludedCategories).toContain('category');
        expect(menuProps?.initialSelectedOptions?.some((option) => option.parentValue === 'category')).toBe(false);
    });

    it('keeps an applied custom type when another menu filter changes', () => {
        const handleFilterChange = renderFilters();
        menuProps?.onFilterChange([{ name: 'FAILURE', displayName: 'Failing', category: 'status', count: 1 }]);
        expect(handleFilterChange).toHaveBeenCalledWith(
            expect.objectContaining({
                filterCriteria: expect.objectContaining({ status: ['FAILURE'], category: ['Validity'] }),
            }),
        );
    });
});
