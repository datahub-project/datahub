import { fireEvent, render, screen } from '@testing-library/react';
import React from 'react';
import { ThemeProvider } from 'styled-components';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import { FieldType, FilterField } from '@app/searchV2/filters/types';
import NumberRangeMenu from '@app/searchV2/filters/value/NumberRangeMenu';
import themeV2 from '@conf/theme/themeV2';

import { FacetFilterInput, FilterOperator } from '@types';

const { queryState } = vi.hoisted(() => ({ queryState: { filters: [] as FacetFilterInput[] } }));

vi.mock('@app/searchV2/useGetSearchQueryInputs', () => ({
    default: () => ({ filters: queryState.filters }),
}));

const FIELD = 'structuredProperties.io_acryl_privacy_retentionTime';
const field: FilterField = { field: FIELD, displayName: 'Retention Time', type: FieldType.ENUM };

function renderMenu(onUpdate: (f: FacetFilterInput[]) => void, activeFilters?: FacetFilterInput[]) {
    return (
        <ThemeProvider theme={themeV2}>
            <NumberRangeMenu field={field} manuallyUpdateFilters={onUpdate} activeFilters={activeFilters} />
        </ThemeProvider>
    );
}

const minInput = () => screen.getByTestId('number-range-min') as HTMLInputElement;
const maxInput = () => screen.getByTestId('number-range-max') as HTMLInputElement;

describe('NumberRangeMenu', () => {
    beforeEach(() => {
        queryState.filters = [];
    });

    it('applies inclusive bounds by default', () => {
        const onUpdate = vi.fn();
        render(renderMenu(onUpdate));
        fireEvent.change(minInput(), { target: { value: '5' } });
        fireEvent.change(maxInput(), { target: { value: '10' } });
        fireEvent.click(screen.getByTestId('number-range-apply'));
        expect(onUpdate).toHaveBeenCalledWith([
            { field: FIELD, values: ['5'], condition: FilterOperator.GreaterThanOrEqualTo },
            { field: FIELD, values: ['10'], condition: FilterOperator.LessThanOrEqualTo },
        ]);
    });

    it('keeps a strict bound strict when another bound is added', () => {
        queryState.filters = [{ field: FIELD, values: ['5'], condition: FilterOperator.GreaterThan }];
        const onUpdate = vi.fn();
        render(renderMenu(onUpdate));
        expect(minInput().value).toBe('5');
        fireEvent.change(maxInput(), { target: { value: '10' } });
        fireEvent.click(screen.getByTestId('number-range-apply'));
        expect(onUpdate).toHaveBeenCalledWith([
            { field: FIELD, values: ['5'], condition: FilterOperator.GreaterThan },
            { field: FIELD, values: ['10'], condition: FilterOperator.LessThanOrEqualTo },
        ]);
    });

    it('clears a bound that was removed from the active filters', () => {
        queryState.filters = [{ field: FIELD, values: ['5'], condition: FilterOperator.GreaterThanOrEqualTo }];
        const onUpdate = vi.fn();
        const { rerender } = render(renderMenu(onUpdate));
        expect(minInput().value).toBe('5');
        queryState.filters = [];
        rerender(renderMenu(onUpdate));
        expect(minInput().value).toBe('');
    });

    it('does not apply an empty or inverted range', () => {
        const onUpdate = vi.fn();
        render(renderMenu(onUpdate));
        fireEvent.click(screen.getByTestId('number-range-apply'));
        fireEvent.change(minInput(), { target: { value: '10' } });
        fireEvent.change(maxInput(), { target: { value: '5' } });
        fireEvent.click(screen.getByTestId('number-range-apply'));
        expect(onUpdate).not.toHaveBeenCalled();
    });

    it("uses the search's own filters over the page URL when given", () => {
        queryState.filters = [{ field: FIELD, values: ['1'], condition: FilterOperator.GreaterThanOrEqualTo }];
        const onUpdate = vi.fn();
        render(renderMenu(onUpdate, [{ field: FIELD, values: ['5'], condition: FilterOperator.GreaterThan }]));
        expect(minInput().value).toBe('5');
        fireEvent.change(maxInput(), { target: { value: '10' } });
        fireEvent.click(screen.getByTestId('number-range-apply'));
        expect(onUpdate).toHaveBeenCalledWith([
            { field: FIELD, values: ['5'], condition: FilterOperator.GreaterThan },
            { field: FIELD, values: ['10'], condition: FilterOperator.LessThanOrEqualTo },
        ]);
    });

    it('names the exact-value filter that applying a range replaces', () => {
        queryState.filters = [{ field: FIELD, values: ['30'], condition: FilterOperator.Equal }];
        render(renderMenu(vi.fn()));
        expect(screen.getByTestId('number-range-replaces').textContent).toContain('30');
    });

    it('shows no replacement notice when only range bounds are active', () => {
        queryState.filters = [{ field: FIELD, values: ['5'], condition: FilterOperator.GreaterThanOrEqualTo }];
        render(renderMenu(vi.fn()));
        expect(screen.queryByTestId('number-range-replaces')).toBeNull();
    });
});
