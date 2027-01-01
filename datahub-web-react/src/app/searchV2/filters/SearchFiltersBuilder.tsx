import React from 'react';
import { Trans, useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { AdvancedSearchFilterOverallUnionTypeSelect } from '@app/searchV2/AdvancedSearchFilterOverallUnionTypeSelect';
import AddFilterDropdown from '@app/searchV2/filters/AddFilterDropdown';
// eslint-disable-next-line import/no-cycle
import SelectedFilter from '@app/searchV2/filters/SelectedFilter';
import { isComparisonOperator } from '@app/searchV2/filters/operator/operator';
import { FilterField, FilterPredicate } from '@app/searchV2/filters/types';
import { useHydrateFilters } from '@app/searchV2/filters/useHydrateFilters';
import { UnionType } from '@app/searchV2/utils/constants';
import { Button } from '@src/alchemy-components';

const Container = styled.div``;

const HorizontalWrapper = styled.div`
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: 4px;
`;

const VerticalWrapper = styled.div`
    display: flex;
    flex-direction: column;
    gap: 4px;
`;

const FlexSpacer = styled.div`
    display: flex;
    justify-content: space-between;
`;

const AnyAllToggle = styled.div`
    margin-top: 8px;
`;

interface Props {
    fields?: FilterField[];
    filters: FilterPredicate[];
    unionType: UnionType;
    onChangeFilters: (newFilters: FilterPredicate[]) => void;
    onChangeUnionType?: (unionType: UnionType) => void;
    onClearFilters: () => void;
    disabled?: boolean;
    vertical?: boolean;
    showUnionType?: boolean;
    showAddFilter?: boolean;
    showClearAll?: boolean;
    isCompact?: boolean;
    isOperatorDisabled?: boolean;
    includeCount?: boolean;
}

export default function SearchFiltersBuilder({
    fields,
    filters,
    onChangeFilters,
    onClearFilters,
    unionType,
    onChangeUnionType,
    vertical,
    // eslint-disable-next-line @typescript-eslint/no-unused-vars
    disabled = false,
    showUnionType = false,
    showAddFilter = true,
    showClearAll = true,
    isCompact = false,
    includeCount = false,
    // eslint-disable-next-line @typescript-eslint/no-unused-vars
    isOperatorDisabled = false,
}: Props) {
    const { t } = useTranslation('search');
    const { t: tc } = useTranslation('common.actions');
    const hydratedFilters = useHydrateFilters(filters);

    const onChangeFilterOperator = (index, newOperator) => {
        const newFilters = filters.map((filter, i) => {
            if (i === index) {
                // A comparison needs a value; the operator menu doesn't offer one without, this guards it.
                if (isComparisonOperator(newOperator) && !filter.values.length) return filter;
                return {
                    ...filter,
                    operator: newOperator,
                    // A comparison (>, >=, <, <=) applies to a single value.
                    values: isComparisonOperator(newOperator) ? filter.values.slice(0, 1) : filter.values,
                };
            }
            return filter;
        });
        onChangeFilters(newFilters);
    };

    const onChangeFilterValues = (index, newValues) => {
        const newFilters = filters.map((filter, i) => {
            if (i === index) {
                return {
                    ...filter,
                    values: newValues,
                };
            }
            return filter;
        });
        onChangeFilters(newFilters);
    };

    const onAddFilters = (predicates: FilterPredicate[]) => {
        const newFilters = [
            ...filters,
            ...predicates.map((predicate) => ({
                field: predicate.field,
                operator: predicate.operator,
                values: predicate.values,
                defaultValueOptions: predicate.defaultValueOptions,
            })),
        ];
        onChangeFilters(newFilters);
    };

    const onRemoveFilter = (indexToRemove: number) => {
        const newFilters = filters.filter((_, index) => index !== indexToRemove);
        onChangeFilters(newFilters);
    };

    const Wrapper = vertical ? VerticalWrapper : HorizontalWrapper;

    const addFilter = <AddFilterDropdown fields={fields} onAddFilters={onAddFilters} includeCount={includeCount} />;
    return (
        <Container>
            <FlexSpacer>
                <Wrapper>
                    {showAddFilter && vertical && addFilter}
                    {hydratedFilters.map((predicate, index) => (
                        <SelectedFilter
                            predicate={predicate}
                            onChangeOperator={(operator) => onChangeFilterOperator(index, operator)}
                            onChangeValues={(newValues) => onChangeFilterValues(index, newValues)}
                            onRemoveFilter={() => onRemoveFilter(index)}
                            isCompact={isCompact}
                            // isOperatorDisabled={isOperatorDisabled}
                        />
                    ))}
                    {showAddFilter && !vertical && addFilter}
                </Wrapper>
                {showClearAll && (
                    <Button variant="text" onClick={onClearFilters} data-testid="clear-all-filters">
                        {tc('clearAll')}
                    </Button>
                )}
            </FlexSpacer>
            {showUnionType && hydratedFilters?.length >= 2 && (
                <AnyAllToggle>
                    <Trans
                        t={t}
                        i18nKey="advancedSearch.showResultsThatMatch"
                        components={{
                            select: (
                                <AdvancedSearchFilterOverallUnionTypeSelect
                                    unionType={unionType}
                                    onUpdate={(newValue) => onChangeUnionType?.(newValue)}
                                />
                            ),
                        }}
                    />
                </AnyAllToggle>
            )}
        </Container>
    );
}
