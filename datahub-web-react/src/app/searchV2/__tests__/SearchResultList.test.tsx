import { fireEvent, render, screen } from '@testing-library/react';
import React from 'react';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import analytics, { EventType } from '@app/analytics';
import { SearchResultList } from '@app/searchV2/SearchResultList';
import CustomThemeProvider from '@src/CustomThemeProvider';

import { EntityType } from '@types';

vi.mock('@app/analytics', async () => {
    const actual = await vi.importActual<typeof import('@app/analytics')>('@app/analytics');
    return {
        ...actual,
        default: {
            ...actual.default,
            event: vi.fn(),
        },
    };
});

vi.mock('@app/useEntityRegistry', () => ({
    useEntityRegistry: () => ({
        renderSearchResult: () => null,
    }),
}));

const FIRST_URN = 'urn:li:dataset:(urn:li:dataPlatform:hive,one,PROD)';
const SECOND_URN = 'urn:li:dataset:(urn:li:dataPlatform:hive,two,PROD)';

describe('SearchResultList click events', () => {
    beforeEach(() => {
        vi.mocked(analytics.event).mockClear();
    });

    it('logs the list search id and an absolute rank while keeping the page-relative index', () => {
        render(
            <CustomThemeProvider>
                <SearchResultList
                    loading={false}
                    query="customers"
                    searchResults={
                        [
                            { entity: { urn: FIRST_URN, type: EntityType.Dataset }, matchedFields: [] },
                            { entity: { urn: SECOND_URN, type: EntityType.Dataset }, matchedFields: [] },
                        ] as any
                    }
                    totalResultCount={25}
                    isSelectMode={false}
                    selectedEntities={[]}
                    setSelectedEntities={() => undefined}
                    suggestions={[]}
                    highlightedIndex={null}
                    setHighlightedIndex={() => undefined}
                    pageNumber={2}
                    pageSize={10}
                    searchId="list-search-id"
                />
            </CustomThemeProvider>,
        );

        fireEvent.click(screen.getAllByTestId('search-result-item')[1]);

        expect(analytics.event).toHaveBeenCalledWith(
            expect.objectContaining({
                type: EventType.SearchResultClickEvent,
                query: 'customers',
                entityUrn: SECOND_URN,
                entityType: EntityType.Dataset,
                index: 1,
                rank: 11,
                total: 25,
                pageNumber: 2,
                searchId: 'list-search-id',
            }),
        );
    });
});
