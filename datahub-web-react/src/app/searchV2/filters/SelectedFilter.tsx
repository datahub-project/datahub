/* eslint-disable import/no-cycle */
import { Button, DatePicker } from '@components';
import { X } from '@phosphor-icons/react/dist/csr/X';
import React from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components/macro';

import OperatorSelector from '@app/searchV2/filters/OperatorSelector';
import {
    isComparisonOperator,
    isNumberPredicate,
    operatorRequiresValues,
} from '@app/searchV2/filters/operator/operator';
import { FilterOperatorType, FilterPredicate, FilterValue } from '@app/searchV2/filters/types';
import { getIsDateRangeFilter, useFilterDisplayName } from '@app/searchV2/filters/utils';
import NumberValueInput from '@app/searchV2/filters/value/NumberValueInput';
import ValueName from '@app/searchV2/filters/value/ValueName';
import ValueSelector from '@app/searchV2/filters/value/ValueSelector';
import { useLoadAggregationOptions } from '@app/searchV2/filters/value/utils';
import dayjs from '@utils/dayjs';

const DAYJS_DISPLAY_FORMAT = 'll';
const LIST_SEPARATOR = ', ';

const Values = styled.div`
    border: 1.5px solid transparent;
    border-radius: 6px;
    padding: 2px;

    :hover {
        cursor: pointer;
        border: 1.5px solid ${(p) => p.theme.colors.borderBrand};
        background-color: ${(p) => p.theme.colors.buttonFillBrand};
        color: ${(p) => p.theme.colors.textOnFillBrand};
    }
`;

const Value = styled.span``;

const Container = styled.div<{ $isCompact?: boolean }>`
    border-radius: 4px;
    padding: 4px 10px;
    display: flex;
    align-items: center;
    justify-content: center;
    font-size: 14px;
    margin-right: 8px;
    background-color: ${(props) => props.theme.colors.bgSurfaceBrand};

    ${(props) =>
        props.$isCompact &&
        `
        font-size: 12px;
        padding: 0 6px;
    `}
`;

const FilterName = styled.div`
    margin-right: 2px;
    color: ${(props) => props.theme.colors.textBrand};
    display: flex;
    align-items: center;
`;

const RemoveButton = styled(Button)`
    padding: 0px;
    margin: 0px;
`;

// The values open a popover on click; Enter and Space do the same from the keyboard.
const clickOnEnterOrSpace = (e: React.KeyboardEvent<HTMLDivElement>) => {
    if (e.target !== e.currentTarget) return;
    if (e.key === 'Enter' || e.key === ' ') {
        e.preventDefault();
        e.currentTarget.click();
    }
};

interface SelectedFilterProps {
    predicate: FilterPredicate;
    onChangeOperator: (operator: FilterOperatorType) => void;
    onChangeValues: (newValues: FilterValue[]) => void;
    onRemoveFilter: () => void;
    isCompact?: boolean;
}

export default function SelectedFilter({
    predicate,
    onChangeOperator,
    onChangeValues,
    onRemoveFilter,
    isCompact,
}: SelectedFilterProps) {
    const { t: tc } = useTranslation('common.actions');
    const { field, operator, values } = predicate;
    const showValueSelector = operatorRequiresValues(predicate.operator) || false;
    const displayName = useFilterDisplayName(predicate.field);
    const isDateRangeFilter = getIsDateRangeFilter(predicate.field);

    const useDatePicker = field.useDatePicker || isDateRangeFilter;
    // A comparison (>, >=, <, <=) on a numeric property takes one typed number instead of picking values.
    const useNumberInput = !useDatePicker && isComparisonOperator(operator) && isNumberPredicate(predicate);

    const { options: aggregatedOptions } = useLoadAggregationOptions({
        field,
        visible: true,
        includeCounts: true,
    });

    return (
        <Container
            $isCompact={isCompact}
            data-testid={`active-filter-${field.field}`}
            key={`${field.field}-${operator}-${values.map((value) => value.value).join('-')}`}
        >
            <FilterName>{displayName || field.field}</FilterName>
            <OperatorSelector predicate={predicate} onChangeOperator={onChangeOperator} />
            {showValueSelector && useDatePicker && (
                <DatePicker
                    value={dayjs(Number(values[0].value))}
                    disabledDate={
                        isDateRangeFilter ? undefined : (current) => !!current?.isAfter(dayjs().startOf('day'))
                    }
                    format={DAYJS_DISPLAY_FORMAT}
                    onChange={(v) => {
                        if (v && v.valueOf().toString() !== values[0].value) {
                            onChangeValues([{ value: v.valueOf().toString(), entity: null }]);
                        }
                    }}
                />
            )}
            {showValueSelector && useNumberInput && (
                <NumberValueInput
                    value={values[0]?.value}
                    onCommit={(newValue) => onChangeValues([{ value: newValue, entity: null }])}
                    testId={`active-filter-number-${field.field}`}
                />
            )}
            {showValueSelector && !useDatePicker && !useNumberInput && (
                <ValueSelector
                    field={field}
                    values={values}
                    defaultOptions={aggregatedOptions}
                    onChangeValues={onChangeValues}
                >
                    <Values role="button" tabIndex={0} onKeyDown={clickOnEnterOrSpace}>
                        {values.map((value, index) => (
                            <Value data-testid={`active-filter-value-${field.field}-${value.value}`}>
                                <ValueName field={field} value={value} />
                                {index < values.length - 1 ? LIST_SEPARATOR : ''}
                            </Value>
                        ))}
                    </Values>
                </ValueSelector>
            )}
            <RemoveButton
                variant="text"
                color="gray"
                size="xs"
                icon={{ icon: X, size: 'sm' }}
                isCircle
                onClick={onRemoveFilter}
                aria-label={tc('remove')}
                data-testid={`remove-filter-${field.field}`}
            />
        </Container>
    );
}
