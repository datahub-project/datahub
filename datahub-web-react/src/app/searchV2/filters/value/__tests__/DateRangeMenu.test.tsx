import { act, fireEvent, render } from '@testing-library/react';
import React from 'react';
import { ThemeProvider } from 'styled-components';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { FieldType, FilterField } from '@app/searchV2/filters/types';
import DateRangeMenu from '@app/searchV2/filters/value/DateRangeMenu';
import themeV2 from '@conf/theme/themeV2';
import dayjs from '@utils/dayjs';

import { FacetFilterInput, FilterOperator } from '@types';

const { searchInputs } = vi.hoisted(() => ({ searchInputs: { filters: [] as FacetFilterInput[] } }));

vi.mock('@app/searchV2/useGetSearchQueryInputs', () => ({ default: () => searchInputs }));
vi.mock('@app/searchV2/filters/utils', () => ({ useFilterDisplayName: () => 'Due date' }));

const field = {
    field: 'structuredProperties.dueDate',
    displayName: 'Due date',
    type: FieldType.ENUM,
} as unknown as FilterField;

const activeRange: FacetFilterInput[] = [
    {
        field: field.field,
        values: [dayjs('2026-12-01').startOf('day').valueOf().toString()],
        condition: FilterOperator.GreaterThan,
    },
    {
        field: field.field,
        values: [dayjs('2026-12-10').endOf('day').valueOf().toString()],
        condition: FilterOperator.LessThan,
    },
];

function renderMenu() {
    const manuallyUpdateFilters = vi.fn();
    const { container } = render(
        <ThemeProvider theme={themeV2}>
            <DateRangeMenu field={field} manuallyUpdateFilters={manuallyUpdateFilters} />
        </ThemeProvider>,
    );
    const flush = () =>
        act(() => {
            vi.runAllTimers();
        });
    const [startInput, endInput] = Array.from(container.querySelectorAll('input'));
    const open = () => {
        fireEvent.mouseDown(startInput);
        fireEvent.click(startInput);
        fireEvent.focus(startInput);
        flush();
    };
    const clear = () => {
        const clearButton = container.querySelector('.ant-picker-clear') as Element;
        fireEvent.mouseDown(clearButton);
        fireEvent.mouseUp(clearButton);
        fireEvent.click(clearButton);
        flush();
    };
    const close = () => {
        fireEvent.mouseDown(document.body);
        fireEvent.blur(startInput);
        flush();
    };
    const choose = (input: HTMLInputElement, value: string) => {
        fireEvent.change(input, { target: { value } });
        fireEvent.keyDown(input, { key: 'Enter', code: 'Enter' });
        flush();
    };
    return { manuallyUpdateFilters, startInput, endInput, open, clear, choose, close };
}

describe('DateRangeMenu', () => {
    beforeEach(() => {
        searchInputs.filters = activeRange;
        vi.useFakeTimers();
    });

    afterEach(() => {
        vi.useRealTimers();
    });

    it('removes the filter when an active range is cleared', () => {
        const { manuallyUpdateFilters, startInput, endInput, open, clear, close } = renderMenu();
        expect(startInput.value).toBe('Dec 1, 2026');

        open();
        clear();
        close();

        expect(startInput.value).toBe('');
        expect(endInput.value).toBe('');
        expect(manuallyUpdateFilters.mock.calls).toEqual([[[{ field: field.field, values: [] }]]]);
    });

    it('removes the filter when the range is cleared without opening the calendar', () => {
        const { manuallyUpdateFilters, clear } = renderMenu();

        clear();

        expect(manuallyUpdateFilters.mock.calls).toEqual([[[{ field: field.field, values: [] }]]]);
    });

    it('applies a newly chosen range when the calendar closes', () => {
        searchInputs.filters = [];
        const { manuallyUpdateFilters, startInput, endInput, open, choose, close } = renderMenu();

        open();
        choose(startInput, 'Dec 1, 2026');
        choose(endInput, 'Dec 10, 2026');
        close();

        expect(manuallyUpdateFilters).toHaveBeenLastCalledWith(activeRange);
    });
});
