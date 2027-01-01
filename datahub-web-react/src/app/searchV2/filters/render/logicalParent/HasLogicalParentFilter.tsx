import React from 'react';
import { useTranslation } from 'react-i18next';

import FilterOption from '@app/searchV2/filters/FilterOption';
import BooleanMoreFilter from '@app/searchV2/filters/render/shared/BooleanMoreFilter';
import BooleanSearchFilter from '@app/searchV2/filters/render/shared/BooleanSearchFilter';
import { BooleanSimpleSearchFilter } from '@app/searchV2/filters/render/shared/BooleanSimpleSearchFilter';
import { FilterScenarioType } from '@app/searchV2/filters/render/types';
import { HAS_LOGICAL_PARENT_FILTER_NAME } from '@app/searchV2/utils/constants';

import { FacetFilter, FacetFilterInput, FacetMetadata } from '@types';

interface Props {
    scenario: FilterScenarioType;
    filter: FacetMetadata;
    activeFilters: FacetFilterInput[];
    onChangeFilters: (newFilters: FacetFilter[]) => void;
}

export function HasLogicalParentFilter({ scenario, filter, activeFilters, onChangeFilters }: Props) {
    const { t } = useTranslation('search');
    const title = t('filters.logicalModel.title');
    const option = t('filters.logicalModel.linked');
    const isSelected = activeFilters?.find((f) => f.field === HAS_LOGICAL_PARENT_FILTER_NAME)?.values?.includes('true');

    const toggleFilter = () => {
        let newFilters;
        if (isSelected) {
            newFilters = activeFilters.filter((f) => f.field !== HAS_LOGICAL_PARENT_FILTER_NAME);
        } else {
            newFilters = [...activeFilters, { field: HAS_LOGICAL_PARENT_FILTER_NAME, values: ['true'] }];
        }
        onChangeFilters(newFilters);
    };

    const aggregateCount = filter.aggregations.find((agg) => agg.value === 'true')?.count;

    if (!aggregateCount) {
        return null;
    }

    const filterOption = { field: HAS_LOGICAL_PARENT_FILTER_NAME, value: option, count: aggregateCount };

    return (
        <>
            {scenario === FilterScenarioType.SEARCH_V1 && (
                <BooleanSimpleSearchFilter
                    title={title}
                    option={option}
                    isSelected={isSelected || false}
                    onSelect={toggleFilter}
                    defaultDisplayFilters
                    count={aggregateCount}
                    key={HAS_LOGICAL_PARENT_FILTER_NAME}
                />
            )}
            {scenario === FilterScenarioType.SEARCH_V2_PRIMARY && (
                <BooleanSearchFilter
                    title={title}
                    option={option}
                    initialSelected={isSelected || false}
                    onUpdate={toggleFilter}
                    count={aggregateCount}
                    key={HAS_LOGICAL_PARENT_FILTER_NAME}
                />
            )}
            {scenario === FilterScenarioType.SEARCH_V2_SECONDARY && (
                <BooleanMoreFilter
                    title={title}
                    option={option}
                    initialSelected={isSelected || false}
                    onUpdate={toggleFilter}
                    count={aggregateCount}
                    key={HAS_LOGICAL_PARENT_FILTER_NAME}
                />
            )}
            {scenario === FilterScenarioType.SEARCH_V2_DROPDOWN_ONLY && (
                <FilterOption
                    filterOption={filterOption}
                    selectedFilterOptions={isSelected ? [filterOption] : []}
                    setSelectedFilterOptions={() => toggleFilter()}
                    key={HAS_LOGICAL_PARENT_FILTER_NAME}
                />
            )}
        </>
    );
}
