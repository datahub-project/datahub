import { createEvent, fireEvent, render, screen } from '@testing-library/react';
import React from 'react';
import { MemoryRouter } from 'react-router';
import { describe, expect, it } from 'vitest';

import SearchBarInput from '@app/searchV2/searchBarV2/components/SearchBarInput';
import CustomThemeProvider from '@src/CustomThemeProvider';
import { AutoComplete } from '@src/alchemy-components/components/AutoComplete';

describe('SearchBarInput', () => {
    // The browser starts a text selection on mousedown only when its default action is not prevented.
    it('keeps the default mousedown action inside AutoComplete so text can be selected', () => {
        render(
            <CustomThemeProvider>
                <MemoryRouter>
                    <AutoComplete options={[]} value="customers">
                        <SearchBarInput />
                    </AutoComplete>
                </MemoryRouter>
            </CustomThemeProvider>,
        );

        const input = screen.getByTestId('search-input');
        const mouseDown = createEvent.mouseDown(input);
        fireEvent(input, mouseDown);

        expect(mouseDown.defaultPrevented).toBe(false);
    });
});
