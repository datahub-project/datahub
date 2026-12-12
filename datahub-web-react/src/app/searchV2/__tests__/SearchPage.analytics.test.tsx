import { MockedProvider } from '@apollo/client/testing';
import { render, screen, waitFor } from '@testing-library/react';
import React from 'react';
import { useHistory } from 'react-router';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import analytics, { EventType } from '@app/analytics';
import SearchContextProvider from '@app/search/context/SearchContextProvider';
import { SearchPage } from '@app/searchV2/SearchPage';
import TestPageContainer from '@utils/test-utils/TestPageContainer';

const PAGE_1_URNS = [
    'urn:li:dataset:(urn:li:dataPlatform:hive,one,PROD)',
    'urn:li:dataset:(urn:li:dataPlatform:hive,two,PROD)',
];
const PAGE_2_URNS = ['urn:li:dataset:(urn:li:dataPlatform:hive,eleven,PROD)'];
const SORT = '_entityName_ASCENDING';

const { resultsByStart } = vi.hoisted(() => {
    const pageOne = [
        'urn:li:dataset:(urn:li:dataPlatform:hive,one,PROD)',
        'urn:li:dataset:(urn:li:dataPlatform:hive,two,PROD)',
    ];
    const pageTwo = ['urn:li:dataset:(urn:li:dataPlatform:hive,eleven,PROD)'];
    return {
        resultsByStart: {
            0: pageOne,
            10: pageTwo,
        } as Record<number, string[]>,
    };
});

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

vi.mock('@app/searchV2/useIsSearchViewReady', () => ({
    useIsSearchViewReady: () => true,
}));

vi.mock('@app/searchV2/utils/useDownloadScrollAcrossEntitiesSearchResults', () => ({
    useDownloadScrollAcrossEntitiesSearchResults: () => ({ refetch: () => Promise.resolve(null) }),
}));

vi.mock('@app/onboarding/OnboardingTour', () => ({
    OnboardingTour: () => null,
}));

vi.mock('@app/searchV2/filters/SearchFiltersSection', () => ({
    default: () => null,
}));

vi.mock('@graphql/search.generated', async (importOriginal) => {
    const actual = await importOriginal<typeof import('@graphql/search.generated')>();
    return {
        ...actual,
        useGetSearchResultsForMultipleQuery: (options?: { variables?: { input?: { start?: number } } }) => {
            const start = options?.variables?.input?.start ?? 0;
            const urns = resultsByStart[start] ?? [];
            return {
                data: {
                    searchAcrossEntities: {
                        total: 11,
                        start,
                        count: urns.length,
                        searchResults: urns.map((urn) => ({
                            entity: { urn, type: 'DATASET' },
                            matchedFields: [],
                        })),
                        facets: [],
                        suggestions: [],
                    },
                },
                loading: false,
                error: undefined,
                refetch: vi.fn(),
            };
        },
    };
});

vi.mock('@app/searchV2/SearchResults', async () => {
    const ReactActual = await import('react');
    return {
        SearchResults: (props: { searchId?: string; setNumResultsPerPage: (size: number) => void }) =>
            ReactActual.createElement(
                'div',
                null,
                ReactActual.createElement('div', {
                    'data-testid': 'search-results',
                    'data-search-id': props.searchId ?? '',
                }),
                ReactActual.createElement(
                    'button',
                    { type: 'button', onClick: () => props.setNumResultsPerPage(20) },
                    'set page size',
                ),
            ),
    };
});

type ViewEvent = {
    type: EventType;
    query?: string;
    page?: number;
    pageSize?: number;
    sort?: string;
    searchId?: string;
    resultUrns?: string[];
    total?: number;
};

function viewEvents(): ViewEvent[] {
    return vi
        .mocked(analytics.event)
        .mock.calls.map((call) => call[0] as ViewEvent)
        .filter((event) => event.type === EventType.SearchResultsViewEvent);
}

function PageTwoButton() {
    const history = useHistory();
    return (
        <button type="button" onClick={() => history.push(`/search?query=customers&page=2&sortOption=${SORT}`)}>
            page two
        </button>
    );
}

function renderSearchPage() {
    return render(
        <MockedProvider>
            <TestPageContainer initialEntries={[`/search?query=customers&page=1&sortOption=${SORT}`]}>
                <SearchContextProvider>
                    <SearchPage />
                    <PageTwoButton />
                </SearchContextProvider>
            </TestPageContainer>
        </MockedProvider>,
    );
}

describe('SearchPage result view events', () => {
    beforeEach(() => {
        vi.mocked(analytics.event).mockClear();
    });

    it('logs the shown urns, page, page size and sort, and gives that list the same search id', async () => {
        renderSearchPage();

        await waitFor(() => {
            expect(viewEvents().some((event) => event.page === 1)).toBe(true);
        });

        const pageOne = viewEvents()
            .filter((event) => event.page === 1)
            .at(-1);
        expect(pageOne).toEqual(
            expect.objectContaining({
                type: EventType.SearchResultsViewEvent,
                query: 'customers',
                page: 1,
                pageSize: 10,
                sort: SORT,
                total: 11,
                resultUrns: PAGE_1_URNS,
            }),
        );
        expect(pageOne?.searchId).toEqual(expect.any(String));
        expect(screen.getByTestId('search-results')).toHaveAttribute('data-search-id', pageOne?.searchId);
    });

    it('logs a new view with its own search id when a later page renders', async () => {
        renderSearchPage();

        await waitFor(() => {
            expect(viewEvents().some((event) => event.page === 1)).toBe(true);
        });
        const pageOneId = viewEvents()
            .filter((event) => event.page === 1)
            .at(-1)?.searchId;

        screen.getByRole('button', { name: 'page two' }).click();

        await waitFor(() => {
            expect(viewEvents().some((event) => event.resultUrns?.[0] === PAGE_2_URNS[0])).toBe(true);
        });

        const pageTwo = viewEvents()
            .filter((event) => event.page === 2)
            .at(-1);
        expect(pageTwo).toEqual(
            expect.objectContaining({
                query: 'customers',
                page: 2,
                pageSize: 10,
                sort: SORT,
                resultUrns: PAGE_2_URNS,
            }),
        );
        expect(pageTwo?.searchId).toEqual(expect.any(String));
        expect(pageTwo?.searchId).not.toBe(pageOneId);
        expect(screen.getByTestId('search-results')).toHaveAttribute('data-search-id', pageTwo?.searchId);
    });

    it('logs a new view when the page size changes', async () => {
        renderSearchPage();

        await waitFor(() => {
            expect(viewEvents().some((event) => event.pageSize === 10)).toBe(true);
        });
        const firstId = viewEvents()
            .filter((event) => event.pageSize === 10)
            .at(-1)?.searchId;

        screen.getByRole('button', { name: 'set page size' }).click();

        await waitFor(() => {
            expect(viewEvents().some((event) => event.pageSize === 20)).toBe(true);
        });

        const resized = viewEvents()
            .filter((event) => event.pageSize === 20)
            .at(-1);
        expect(resized).toEqual(
            expect.objectContaining({
                page: 1,
                pageSize: 20,
                query: 'customers',
                resultUrns: PAGE_1_URNS,
            }),
        );
        expect(resized?.searchId).not.toBe(firstId);
        expect(screen.getByTestId('search-results')).toHaveAttribute('data-search-id', resized?.searchId);
    });
});
