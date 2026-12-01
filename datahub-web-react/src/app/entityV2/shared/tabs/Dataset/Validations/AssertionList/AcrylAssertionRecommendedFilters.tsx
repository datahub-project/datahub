import { Pill } from '@components';
import React, { useEffect, useState } from 'react';
import styled from 'styled-components';

interface FilterItem {
    name: string;
    displayName: string;
    category: string;
    count: number;
}

interface AcrylAssertionRecommendedFiltersProps {
    filters: FilterItem[];
    appliedFilters: FilterItem[];
    onFilterChange: (updatedFilters: FilterItem[]) => void;
}

const FilterContainer = styled.div`
    display: flex;
    flex-direction: row;
    padding: 8px 0px 20px 0px;
    gap: 10px;
    overflow: auto;
`;

export const AcrylAssertionRecommendedFilters: React.FC<AcrylAssertionRecommendedFiltersProps> = ({
    filters,
    appliedFilters,
    onFilterChange,
}) => {
    const [visibleFilters, setVisibleFilters] = useState<FilterItem[]>([]);
    const isFilterApplied = (filter: FilterItem) =>
        appliedFilters.some(
            (appliedFilter) => appliedFilter.name === filter.name && appliedFilter.category === filter.category,
        );
    const handleFilterClick = (filter: FilterItem) => {
        const isSelected = isFilterApplied(filter);
        const updatedFilters = isSelected
            ? appliedFilters.filter(
                  (appliedFilter) => appliedFilter.name !== filter.name || appliedFilter.category !== filter.category,
              )
            : [...appliedFilters, filter];

        onFilterChange(updatedFilters);
    };

    useEffect(() => {
        const newVisibleFilters = filters.filter(
            (filter: FilterItem) =>
                filter.category !== 'column' &&
                filter.category !== 'tags' &&
                (filter.count ||
                    appliedFilters.some(
                        (applied) => applied.name === filter.name && applied.category === filter.category,
                    )),
        );
        setVisibleFilters(newVisibleFilters);
    }, [filters, appliedFilters]);
    return (
        <FilterContainer>
            {visibleFilters.map((filter) => (
                <Pill
                    key={`${filter.category}-${filter.name}`}
                    label={`${filter.displayName} (${filter.count})`}
                    labelNode={
                        <>
                            <span>{filter.displayName}</span> ({filter.count})
                        </>
                    }
                    variant={isFilterApplied(filter) ? 'filled' : 'outline'}
                    color={isFilterApplied(filter) ? 'primary' : 'gray'}
                    clickable
                    onPillClick={() => handleFilterClick(filter)}
                />
            ))}
        </FilterContainer>
    );
};
