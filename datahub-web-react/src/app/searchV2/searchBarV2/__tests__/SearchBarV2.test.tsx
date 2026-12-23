import { fireEvent, render, screen } from '@testing-library/react';
import React from 'react';
import { MemoryRouter } from 'react-router';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import analytics, { EventType } from '@app/analytics';
import { SearchBarV2 } from '@app/searchV2/searchBarV2/SearchBarV2';
import CustomThemeProvider from '@src/CustomThemeProvider';

import { EntityType, SearchBarApi } from '@types';

const DATASET_URN = 'urn:li:dataset:(urn:li:dataPlatform:hive,one,PROD)';

vi.mock('@app/analytics', async () => {
    const actual = await vi.importActual<typeof import('@app/analytics')>('@app/analytics');
    return { ...actual, default: { ...actual.default, event: vi.fn() } };
});

vi.mock('@app/searchV2/searchBarV2/hooks/useSearchBarData', () => ({
    useSearchBarData: () => ({ searchAPIVariant: SearchBarApi.SearchAcrossEntities, loading: false }),
}));

vi.mock('@app/searchV2/searchBarV2/hooks/useOptions', () => ({
    default: () => [{ label: 'section', options: [{ value: DATASET_URN, label: 'one', type: EntityType.Dataset }] }],
}));

vi.mock('@app/searchV2/searchBarV2/hooks/useSelectedView', () => ({
    default: () => ({ hasSelectedView: false, clearSelectedView: vi.fn() }),
}));

vi.mock('@app/entityV2/view/select/ViewSelectContext', () => ({
    default: ({ children }: { children: React.ReactNode }) => <div>{children}</div>,
}));

vi.mock('@app/entityV2/view/select/ViewsExternalDropdown', () => ({
    default: ({ children }: { children: React.ReactNode }) => <div>{children}</div>,
}));

vi.mock('@app/searchV2/searchBarV2/components/SearchBarInput', () => ({ default: () => null }));

vi.mock('@src/alchemy-components/components/AutoComplete', () => ({
    AutoComplete: ({ options, onSelect }: any) => (
        <button type="button" onClick={() => onSelect(options[0].options[0].value, options[0].options[0])}>
            pick
        </button>
    ),
}));

const pickWithText = (text: string) => {
    render(
        <CustomThemeProvider>
            <MemoryRouter>
                <SearchBarV2
                    initialQuery={text}
                    placeholderText=""
                    onSearch={vi.fn()}
                    entityRegistry={undefined as any}
                />
            </MemoryRouter>
        </CustomThemeProvider>,
    );
    fireEvent.click(screen.getByText('pick'));
};

describe('SearchBarV2 analytics', () => {
    beforeEach(() => vi.mocked(analytics.event).mockClear());

    it('logs the suggestions a search returned with a pick from them', () => {
        pickWithText('customers');

        expect(analytics.event).toHaveBeenCalledWith(
            expect.objectContaining({
                type: EventType.SelectAutoCompleteOption,
                entityUrn: DATASET_URN,
                query: 'customers',
                suggestionUrns: [DATASET_URN],
            }),
        );
    });

    // Text too short to search still shows the recently viewed entities.
    it.each(['', 'cu'])('logs no suggestions with a pick of a recently viewed entity, text %j', (text) => {
        pickWithText(text);

        expect(analytics.event).toHaveBeenCalledWith(
            expect.objectContaining({
                type: EventType.SelectAutoCompleteOption,
                entityUrn: DATASET_URN,
                query: text,
                suggestionUrns: [],
            }),
        );
    });
});
