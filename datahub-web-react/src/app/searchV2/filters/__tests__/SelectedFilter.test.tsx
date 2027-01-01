import { fireEvent, render, screen } from '@testing-library/react';
import React from 'react';
import { ThemeProvider } from 'styled-components';
import { describe, expect, it, vi } from 'vitest';

import SelectedFilter from '@app/searchV2/filters/SelectedFilter';
import { FieldType, FilterField, FilterOperatorType, FilterPredicate } from '@app/searchV2/filters/types';
import { NUMBER_TYPE_URN } from '@app/sharedV2/constants';
import themeV2 from '@conf/theme/themeV2';

import { EntityType, StructuredPropertyEntity } from '@types';

vi.mock('@app/searchV2/filters/value/useIsRendered', () => ({ useIsRendered: () => true }));
vi.mock('@app/searchV2/useGetSearchQueryInputs', () => ({ default: () => ({ filters: [] }) }));
vi.mock('@app/searchV2/filters/value/utils', async (importOriginal) => ({
    ...(await importOriginal<object>()),
    useLoadAggregationOptions: () => ({ options: [] }),
}));
vi.mock('@app/searchV2/filters/utils', async (importOriginal) => ({
    ...(await importOriginal<object>()),
    useFilterDisplayName: () => 'Retention Days',
}));
// The real menu searches aggregations over GraphQL; only which menu opens matters here.
vi.mock('@app/searchV2/filters/value/EnumValueMenu', () => ({
    default: () => <div data-testid="enum-value-menu" />,
}));

const FIELD = 'structuredProperties.retentionDays';

const numberProperty = {
    urn: 'urn:li:structuredProperty:retentionDays',
    type: EntityType.StructuredProperty,
    definition: { valueType: { urn: NUMBER_TYPE_URN } },
} as unknown as StructuredPropertyEntity;

const field: FilterField = {
    field: FIELD,
    displayName: 'Retention Days',
    type: FieldType.ENUM,
    entity: numberProperty,
};

function renderFilter(operator: FilterOperatorType, onChangeValues = vi.fn()) {
    const predicate: FilterPredicate = {
        field,
        operator,
        values: [{ value: '30', entity: null }],
        defaultValueOptions: [],
    };
    render(
        <ThemeProvider theme={themeV2}>
            <SelectedFilter
                predicate={predicate}
                onChangeOperator={vi.fn()}
                onChangeValues={onChangeValues}
                onRemoveFilter={vi.fn()}
            />
        </ThemeProvider>,
    );
    return onChangeValues;
}

describe('SelectedFilter on a number structured property', () => {
    it('opens the value list, not the range menu, when the operator is equals', async () => {
        renderFilter(FilterOperatorType.EQUALS);

        expect(screen.queryByTestId(`active-filter-number-${FIELD}`)).toBeNull();
        fireEvent.click(screen.getByTestId(`active-filter-value-${FIELD}-30`));

        expect(await screen.findByTestId('enum-value-menu')).toBeTruthy();
        expect(screen.queryByTestId('number-range-min')).toBeNull();
    });

    it('edits the bound in place when the operator is a comparison', () => {
        const onChangeValues = renderFilter(FilterOperatorType.GREATER_THAN);

        expect(screen.queryByTestId(`active-filter-value-${FIELD}-30`)).toBeNull();
        const input = screen.getByTestId(`active-filter-number-${FIELD}`) as HTMLInputElement;
        expect(input.value).toBe('30');

        fireEvent.change(input, { target: { value: '400' } });
        fireEvent.keyDown(input, { key: 'Enter' });

        expect(onChangeValues).toHaveBeenCalledWith([{ value: '400', entity: null }]);
    });
});
