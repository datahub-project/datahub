import { act, fireEvent, render, screen } from '@testing-library/react';
import React from 'react';
import { createPortal } from 'react-dom';
import { ThemeProvider } from 'styled-components';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { SimpleSelect } from '@components/components/Select/SimpleSelect';

import themeV2 from '@conf/theme/themeV2';
import { mockVisibilityObserver } from '@utils/test-utils/mockVisibilityObserver';

const OPTIONS = [
    { value: 'asset-a', label: 'Customer Orders' },
    { value: 'asset-b', label: 'Important Asset' },
];

beforeEach(() => {
    mockVisibilityObserver();
    vi.spyOn(window, 'requestAnimationFrame').mockImplementation((callback) => {
        callback(0);
        return 0;
    });
});

afterEach(() => {
    vi.restoreAllMocks();
});

function renderSelect(autoFocusSearch?: boolean) {
    render(
        <ThemeProvider theme={themeV2}>
            <SimpleSelect
                options={OPTIONS}
                placeholder="Select an asset"
                showSearch
                autoFocusSearch={autoFocusSearch}
            />
        </ThemeProvider>,
    );
}

function toggle() {
    act(() => {
        fireEvent.click(screen.getByText('Select an asset'));
    });
}

describe('SimpleSelect autoFocusSearch', () => {
    it('focuses the search box each time the dropdown opens', () => {
        renderSelect(true);

        toggle();
        expect(screen.getByTestId('dropdown-search-input')).toHaveFocus();

        act(() => {
            (document.activeElement as HTMLElement | null)?.blur();
        });
        toggle();
        toggle();
        expect(screen.getByTestId('dropdown-search-input')).toHaveFocus();
    });

    it('does not focus the search box by default', () => {
        renderSelect();

        toggle();
        expect(screen.getByTestId('dropdown-search-input')).not.toHaveFocus();
    });
});

describe('SimpleSelect empty state', () => {
    function search(query: string) {
        fireEvent.change(screen.getByTestId('dropdown-search-input'), { target: { value: query } });
    }

    it('shows the default no-results message when nothing matches', () => {
        renderSelect();

        toggle();
        search('nothing matches this');

        expect(screen.getByTestId('no-results-found')).toBeInTheDocument();
        expect(screen.getByText('No results found')).toBeInTheDocument();
        expect(screen.getByText("Try adjusting your search to find what you're looking for")).toBeInTheDocument();
    });

    it('renders a custom emptyState instead of the default', () => {
        render(
            <ThemeProvider theme={themeV2}>
                <SimpleSelect
                    options={OPTIONS}
                    placeholder="Select an asset"
                    showSearch
                    emptyState={<div>Nothing here</div>}
                />
            </ThemeProvider>,
        );

        toggle();
        search('nothing matches this');

        expect(screen.getByText('Nothing here')).toBeInTheDocument();
        expect(screen.queryByTestId('no-results-found')).not.toBeInTheDocument();
    });
});

describe('SimpleSelect dropdown width', () => {
    // jsdom lays nothing out, so give every element a layout width.
    beforeEach(() => {
        vi.spyOn(HTMLElement.prototype, 'offsetWidth', 'get').mockReturnValue(320);
    });

    it('opens at least as wide as the field when it opens on mount', () => {
        render(
            <ThemeProvider theme={themeV2}>
                <SimpleSelect options={OPTIONS} placeholder="Select an asset" dataTestId="asset-select" defaultOpen />
            </ThemeProvider>,
        );

        expect(screen.getByTestId('asset-select-dropdown')).toHaveStyle({ minWidth: '320px' });
    });

    it('opens at least as wide as the field when clicked open', () => {
        render(
            <ThemeProvider theme={themeV2}>
                <SimpleSelect options={OPTIONS} placeholder="Select an asset" dataTestId="asset-select" />
            </ThemeProvider>,
        );

        toggle();
        expect(screen.getByTestId('asset-select-dropdown')).toHaveStyle({ minWidth: '320px' });
    });

    it('follows the field while open, as a multi-select grows with pills', () => {
        let resize: () => void = () => {};
        vi.stubGlobal(
            'ResizeObserver',
            vi.fn((callback: () => void) => {
                resize = callback;
                return { observe: vi.fn(), unobserve: vi.fn(), disconnect: vi.fn() };
            }),
        );
        render(
            <ThemeProvider theme={themeV2}>
                <SimpleSelect options={OPTIONS} placeholder="Select an asset" dataTestId="asset-select" />
            </ThemeProvider>,
        );
        toggle();

        vi.spyOn(HTMLElement.prototype, 'offsetWidth', 'get').mockReturnValue(480);
        act(() => resize());

        expect(screen.getByTestId('asset-select-dropdown')).toHaveStyle({ minWidth: '480px' });
        vi.unstubAllGlobals();
    });
});

describe('SimpleSelect outside clicks', () => {
    it("stays open for clicks in a date picker's calendar, which portals outside the dropdown", () => {
        const onOpenChange = vi.fn();
        render(
            <ThemeProvider theme={themeV2}>
                <SimpleSelect
                    options={OPTIONS}
                    placeholder="Select an asset"
                    onOpenChange={onOpenChange}
                    renderOptionsFooter={() =>
                        createPortal(<div className="ant-picker-dropdown" data-testid="calendar" />, document.body)
                    }
                />
            </ThemeProvider>,
        );
        toggle();
        expect(onOpenChange).toHaveBeenLastCalledWith(true);

        fireEvent.mouseDown(screen.getByTestId('calendar'));
        expect(onOpenChange).toHaveBeenLastCalledWith(true);

        fireEvent.mouseDown(document.body);
        expect(onOpenChange).toHaveBeenLastCalledWith(false);
    });
});
