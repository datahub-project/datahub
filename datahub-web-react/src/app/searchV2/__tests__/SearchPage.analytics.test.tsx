import { MockedProvider } from '@apollo/client/testing';
import { act, fireEvent, render, screen, waitFor } from '@testing-library/react';
import React from 'react';
import { useHistory } from 'react-router';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import analytics, { EventType } from '@app/analytics';
import SearchContextProvider from '@app/search/context/SearchContextProvider';
import { SearchPage } from '@app/searchV2/SearchPage';
import { dataset1, dataset2, dataset3 } from '@src/Mocks';
import TestPageContainer from '@utils/test-utils/TestPageContainer';

// Stands in for Apollo's cache-and-network policy: a new request returns the cached response, if
// any, with loading=true until the test calls respond(). This is the window in which cached cards
// are on screen and clickable while the search is still loading.
const network = vi.hoisted(() => ({
    cache: new Map<number, unknown>(),
    inFlight: new Set<number>(),
    error: undefined as Error | undefined,
    rerenders: new Set<() => void>(),
}));

const PAGES: Record<number, any[]> = { 0: [dataset1, dataset2], 10: [dataset3] };

function respond(start: number, { entities = PAGES[start] }: { entities?: any[] } = {}) {
    act(() => {
        network.cache.set(start, {
            searchAcrossEntities: {
                start,
                count: entities.length,
                total: 11,
                searchResults: entities.map((entity) => ({ entity, matchedFields: [], insights: [] })),
                facets: [],
                suggestions: [],
            },
        });
        network.inFlight.delete(start);
        network.rerenders.forEach((rerender) => rerender());
    });
}

vi.mock('@graphql/search.generated', async (importOriginal) => {
    const actual = await importOriginal<typeof import('@graphql/search.generated')>();
    const ReactActual = await import('react');
    return {
        ...actual,
        useGetSearchResultsForMultipleQuery: (options: { variables: { input: { start: number } } }) => {
            const { start } = options.variables.input;
            const [, rerender] = ReactActual.useReducer((n: number) => n + 1, 0);
            ReactActual.useEffect(() => {
                network.rerenders.add(rerender);
                return () => {
                    network.rerenders.delete(rerender);
                };
            }, []);
            const requestedStart = ReactActual.useRef<number>();
            if (requestedStart.current !== start) {
                requestedStart.current = start;
                network.inFlight.add(start);
            }
            if (network.error) return { data: undefined, loading: false, error: network.error, refetch: vi.fn() };
            return { data: network.cache.get(start), loading: network.inFlight.has(start), refetch: vi.fn() };
        },
    };
});

vi.mock('@app/analytics', async () => {
    const actual = await vi.importActual<typeof import('@app/analytics')>('@app/analytics');
    return { ...actual, default: { ...actual.default, event: vi.fn() } };
});
vi.mock('@app/searchV2/useIsSearchViewReady', () => ({ useIsSearchViewReady: () => true }));
vi.mock('@app/searchV2/utils/useDownloadScrollAcrossEntitiesSearchResults', () => ({
    useDownloadScrollAcrossEntitiesSearchResults: () => ({ refetch: () => Promise.resolve(null) }),
}));
vi.mock('@app/onboarding/OnboardingTour', () => ({ OnboardingTour: () => null }));
vi.mock('@app/searchV2/filters/SearchFiltersSection', () => ({ default: () => null }));

type LoggedEvent = {
    type: EventType;
    searchId?: string;
    resultUrns?: string[];
    entityUrn?: string;
    rank?: number;
    sort?: string;
};

const logged = () => vi.mocked(analytics.event).mock.calls.map((call) => call[0] as LoggedEvent);
const views = () => logged().filter((event) => event.type === EventType.SearchResultsViewEvent);
const clicks = () => logged().filter((event) => event.type === EventType.SearchResultClickEvent);

function GoToPage({ page }: { page: number }) {
    const history = useHistory();
    return (
        <button type="button" onClick={() => history.push(`/search?query=customers&page=${page}`)}>
            page {page}
        </button>
    );
}

function renderSearchPage(url = '/search?query=customers&page=1') {
    render(
        <MockedProvider>
            <TestPageContainer initialEntries={[url]}>
                <SearchContextProvider>
                    <SearchPage />
                    <GoToPage page={1} />
                    <GoToPage page={2} />
                </SearchContextProvider>
            </TestPageContainer>
        </MockedProvider>,
    );
}

describe('SearchPage impressions', () => {
    beforeEach(() => {
        // jsdom has no scrollIntoView, which the result list calls on its highlighted card.
        window.HTMLElement.prototype.scrollIntoView = vi.fn();
        vi.mocked(analytics.event).mockClear();
        network.cache.clear();
        network.inFlight.clear();
        network.error = undefined;
    });

    it('joins a click on cached results shown during a refetch to the view of that list', async () => {
        renderSearchPage();
        respond(0);
        await waitFor(() => expect(views()).toHaveLength(1));

        fireEvent.click(screen.getByRole('button', { name: 'page 2' }));
        respond(10);
        await waitFor(() => expect(views()).toHaveLength(2));
        fireEvent.click(screen.getAllByTestId('search-result-item')[0]);
        expect(clicks()[0]).toEqual(
            expect.objectContaining({ entityUrn: dataset3.urn, rank: 10, searchId: views()[1].searchId }),
        );

        // Back to page 1: Apollo shows the cached list at once and refetches it.
        fireEvent.click(screen.getByRole('button', { name: 'page 1' }));
        await waitFor(() => expect(screen.getAllByTestId('search-result-item')).toHaveLength(2));
        fireEvent.click(screen.getAllByTestId('search-result-item')[1]);
        respond(0);

        const click = clicks().at(-1) as LoggedEvent;
        expect(click).toEqual(expect.objectContaining({ entityUrn: dataset2.urn, rank: 1 }));
        const clickedView = views().find((view) => view.searchId === click.searchId);
        expect(clickedView?.resultUrns).toEqual([dataset1.urn, dataset2.urn]);
        expect(logged().indexOf(clickedView as LoggedEvent)).toBeLessThan(logged().indexOf(click));

        // The refetch returned the same list: still one view per impression, each with its own id.
        expect(views()).toHaveLength(3);
        expect(new Set(views().map((view) => view.searchId)).size).toBe(3);
    });

    it('starts a new impression when the refetch of a cached list brings a different one', async () => {
        renderSearchPage();
        respond(0);
        await waitFor(() => expect(views()).toHaveLength(1));
        fireEvent.click(screen.getByRole('button', { name: 'page 2' }));
        respond(10);
        await waitFor(() => expect(views()).toHaveLength(2));
        fireEvent.click(screen.getByRole('button', { name: 'page 1' }));
        await waitFor(() => expect(views()).toHaveLength(3));

        respond(0, { entities: [dataset2, dataset1] });

        await waitFor(() => expect(views()).toHaveLength(4));
        expect(views()[3].resultUrns).toEqual([dataset2.urn, dataset1.urn]);
        expect(new Set(views().map((view) => view.searchId)).size).toBe(4);
        fireEvent.click(screen.getAllByTestId('search-result-item')[0]);
        expect(clicks().at(-1)).toEqual(
            expect.objectContaining({ entityUrn: dataset2.urn, rank: 0, searchId: views()[3].searchId }),
        );
    });

    it('logs the cards shown, not the hits, when siblings fold into one card', async () => {
        const siblingOf = (entity: any) => ({
            count: 1,
            total: 1,
            searchResults: [{ entity: { urn: entity.urn, type: entity.type, platform: entity.platform } }],
        });
        const dbtModel = { ...dataset1, platform: { ...dataset1.platform, name: 'dbt' } };
        renderSearchPage();
        respond(0, {
            entities: [
                { ...dbtModel, siblingsSearch: siblingOf(dataset2) },
                { ...dataset2, siblingsSearch: siblingOf(dbtModel) },
                dataset3,
            ],
        });
        await waitFor(() => expect(views()).toHaveLength(1));

        const cards = screen.getAllByTestId('search-result-item');
        cards.forEach((card) => fireEvent.click(card));

        expect(views()[0].resultUrns).toEqual([dataset2.urn, dataset3.urn]);
        expect(clicks().map((click) => click.entityUrn)).toEqual(views()[0].resultUrns);
    });

    it.each([
        ['relevance when no sort is chosen', undefined, 'relevance'],
        ['an applied sort', '_entityName_ASCENDING', '_entityName_ASCENDING'],
        ['relevance for a sort the search ignored', 'structuredProperties.private_field_DESCENDING', 'relevance'],
    ])('logs %s on the view and its clicks', async (_case, sortOption, loggedSort) => {
        renderSearchPage(`/search?query=customers&page=1${sortOption ? `&sortOption=${sortOption}` : ''}`);
        respond(0);
        await waitFor(() => expect(views()).toHaveLength(1));
        fireEvent.click(screen.getAllByTestId('search-result-item')[0]);
        expect(views()[0].sort).toBe(loggedSort);
        expect(clicks()[0]).toEqual(expect.objectContaining({ searchId: views()[0].searchId, sort: loggedSort }));
    });

    it('logs no view for a failed search', async () => {
        network.error = new Error('search failed');
        renderSearchPage();
        await waitFor(() => expect(screen.queryAllByTestId('search-result-item')).toHaveLength(0));
        expect(views()).toHaveLength(0);
    });
});
