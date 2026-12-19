import { MockedProvider } from '@apollo/client/testing';
import { fireEvent, render } from '@testing-library/react';
import React from 'react';
import { Mock, describe, expect, it, vi } from 'vitest';

import FilterOption from '@app/searchV2/filters/FilterOption';
import { FilterOptionType } from '@app/searchV2/filters/types';
import { ENTITY_SUB_TYPE_FILTER_NAME, FILTER_DELIMITER } from '@app/searchV2/utils/constants';
import TestPageContainer from '@utils/test-utils/TestPageContainer';

const option = (value: string): FilterOptionType => ({ field: ENTITY_SUB_TYPE_FILTER_NAME, value, count: 1 });
const parent = option('DATASET');
const table = option(`DATASET${FILTER_DELIMITER}table`);
const view = option(`DATASET${FILTER_DELIMITER}view`);
const topic = option(`DATASET${FILTER_DELIMITER}topic`);
const nested = [table, view, topic];

function renderOption(selected: FilterOptionType[], onChange: (values: FilterOptionType[]) => void) {
    const { getAllByRole } = render(
        <MockedProvider>
            <TestPageContainer>
                <FilterOption
                    filterOption={parent}
                    selectedFilterOptions={selected}
                    setSelectedFilterOptions={onChange}
                    nestedOptions={nested}
                />
            </TestPageContainer>
        </MockedProvider>,
    );
    // parent first, then the nested options in order
    return getAllByRole('checkbox') as HTMLInputElement[];
}

const values = (mock: Mock) => (mock.mock.calls[0][0] as FilterOptionType[]).map((o) => o.value).sort();

describe('FilterOption nested options', () => {
    it('shows nested options checked when the parent is selected', () => {
        const boxes = renderOption([parent], vi.fn());
        expect(boxes.map((box) => box.checked)).toEqual([true, true, true, true]);
    });

    it('unchecking a nested option under a selected parent selects the other nested options instead', () => {
        const onChange = vi.fn();
        const boxes = renderOption([parent], onChange);
        fireEvent.click(boxes[2]);
        // the row and its checkbox both handle clicks; one click must apply one change
        expect(onChange).toHaveBeenCalledTimes(1);
        expect(values(onChange)).toEqual([table.value, topic.value].sort());
    });

    it('checking the last missing nested option collapses back to the parent', () => {
        const onChange = vi.fn();
        const boxes = renderOption([table, topic], onChange);
        fireEvent.click(boxes[2]);
        expect(values(onChange)).toEqual([parent.value]);
    });

    it('toggles a single nested option when the parent is not selected', () => {
        const onChange = vi.fn();
        const boxes = renderOption([table], onChange);
        fireEvent.click(boxes[1]);
        expect(values(onChange)).toEqual([]);
    });

    it('adds a nested option to the selected ones while others stay unchecked', () => {
        const onChange = vi.fn();
        const boxes = renderOption([table], onChange);
        fireEvent.click(boxes[2]);
        expect(values(onChange)).toEqual([table.value, view.value].sort());
    });

    it('checking the parent replaces its selected nested options', () => {
        const onChange = vi.fn();
        const boxes = renderOption([table], onChange);
        fireEvent.click(boxes[0]);
        expect(values(onChange)).toEqual([parent.value]);
    });
});
