import { MockedProvider } from '@apollo/client/testing';
import { fireEvent, render, screen, waitFor } from '@testing-library/react';
import React from 'react';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import GlossaryRelatedTerms from '@app/entityV2/glossaryTerm/profile/GlossaryRelatedTerms';
import { mocks } from '@src/Mocks';
import TestPageContainer from '@utils/test-utils/TestPageContainer';

import { GetTermRelationshipPagesQueryVariables } from '@graphql/glossary.generated';
import { EntityType, RelationshipDirection } from '@types';

const { entityState, locationState, scrollState, relationshipsQuery } = vi.hoisted(() => ({
    locationState: { search: '' },
    scrollState: { atEnd: false },
    entityState: {
        urn: '',
        privileges: { canManageEntity: true },
    },
    relationshipsQuery: vi.fn(),
}));

vi.mock('@app/entityV2/shared/EntityContext', () => ({
    useEntityData: () => ({
        urn: entityState.urn,
        entityData: { privileges: entityState.privileges },
    }),
    useRefetch: () => vi.fn(),
    useRouteToTab: () => vi.fn(),
}));

vi.mock('@graphql/glossary.generated', async (importOriginal) => ({
    ...(await importOriginal<object>()),
    useGetTermRelationshipPagesQuery: (...args: unknown[]) => relationshipsQuery(...args),
}));

// The end marker reports itself in view as soon as it is rendered, when the list is scrolled to its end.
vi.mock('react-intersection-observer', () => ({
    useInView: ({ onChange }: { onChange: (inView: boolean) => void }) => [
        (node: Element | null) => {
            if (node && scrollState.atEnd) onChange(true);
        },
    ],
}));

vi.mock('@app/entityV2/glossaryTerm/profile/RelatedTerm', () => ({
    default: ({
        item,
        typeBadge,
        onRemove,
    }: {
        item: { urn: string; isIncoming: boolean };
        typeBadge: string;
        onRemove?: () => void;
    }) => (
        <div
            data-testid="related-term"
            data-incoming={String(item.isIncoming)}
            data-badge={typeBadge}
            data-removable={String(!!onRemove)}
        >
            {item.urn}
        </div>
    ),
}));

vi.mock('react-router-dom', async () => {
    const actual = await vi.importActual<typeof import('react-router-dom')>('react-router-dom');
    return {
        ...actual,
        useLocation: () => ({ search: locationState.search, pathname: '/glossaryTerm/urn:li:glossaryTerm:current' }),
    };
});

const CURRENT = 'urn:li:glossaryTerm:current';
const OUT = RelationshipDirection.Outgoing;
const IN = RelationshipDirection.Incoming;

type GroupSpec = { type: string; direction: RelationshipDirection; urns: string[] };

/** Each page the query reads: one direction of one relationship type. */
const PAGES: [string, string, RelationshipDirection][] = [
    ['isRelatedTerms', 'IsA', OUT],
    ['isAChildren', 'IsA', IN],
    ['hasRelatedTerms', 'HasA', OUT],
    ['containedBy', 'HasA', IN],
    ['relatedTo', 'IsRelatedTo', OUT],
    ['relatedFrom', 'IsRelatedTo', IN],
    ['synonymOf', 'IsSynonymOf', OUT],
    ['synonymWith', 'IsSynonymOf', IN],
    ['antonymOf', 'IsAntonymOf', OUT],
    ['antonymWith', 'IsAntonymOf', IN],
    ['translatesTo', 'TranslatesTo', OUT],
    ['translatedFrom', 'TranslatesTo', IN],
    ['hasValue', 'HasValue', OUT],
    ['isValueOf', 'HasValue', IN],
];

/** What the server returns for a term with these relationships: as many of each page as asked for. */
function relationshipsOf(termUrn: string, groups: GroupSpec[], variables: GetTermRelationshipPagesQueryVariables) {
    const pages = Object.fromEntries(
        PAGES.map(([alias, type, direction]) => {
            const urns = groups
                .filter((group) => group.type === type && group.direction === direction)
                .flatMap((group) => group.urns);
            const count = ((variables as Record<string, unknown>)[`${alias}Count`] as number | undefined) ?? 20;
            return [
                alias,
                {
                    total: urns.length,
                    relationships: urns
                        .slice(0, count)
                        .map((urn) => ({ entity: { urn, type: EntityType.GlossaryTerm } })),
                },
            ];
        }),
    );
    return { glossaryTerm: { urn: termUrn, ...pages } };
}

/** Answers every read of `termUrn`'s relationships the way the server would, the same object per request. */
function serve(termUrn: string, groups: GroupSpec[], loading = false) {
    const answers = new Map<string, object>();
    relationshipsQuery.mockImplementation(({ variables }: { variables: GetTermRelationshipPagesQueryVariables }) => {
        const request = JSON.stringify(variables);
        if (!answers.has(request)) {
            answers.set(request, { data: relationshipsOf(termUrn, groups, variables), loading, error: undefined });
        }
        return answers.get(request);
    });
}

const CURRENT_GROUPS: GroupSpec[] = [{ type: 'IsRelatedTo', direction: OUT, urns: ['urn:li:glossaryTerm:child'] }];

/** A directed relationship out to one term and in from another, and an undirected one. */
const MIXED_GROUPS: GroupSpec[] = [
    { type: 'IsRelatedTo', direction: OUT, urns: ['urn:li:glossaryTerm:child'] },
    { type: 'TranslatesTo', direction: OUT, urns: ['urn:li:glossaryTerm:owned'] },
    { type: 'TranslatesTo', direction: IN, urns: ['urn:li:glossaryTerm:other'] },
];

function mockMixedRelationships() {
    entityState.urn = CURRENT;
    serve(CURRENT, MIXED_GROUPS);
}

const renderTab = () =>
    render(
        <MockedProvider mocks={mocks} addTypename={false}>
            <TestPageContainer>
                <GlossaryRelatedTerms />
            </TestPageContainer>
        </MockedProvider>,
    );

const listed = () => screen.getAllByTestId('related-term').map((el) => el.textContent);

const manyTerms = (length: number) =>
    Array.from({ length }, (_, index) => `urn:li:glossaryTerm:t${String(index).padStart(2, '0')}`);

describe('Glossary Related Terms', () => {
    beforeEach(() => {
        entityState.urn = '';
        locationState.search = '';
        entityState.privileges = { canManageEntity: true };
        scrollState.atEnd = false;
        relationshipsQuery.mockReset();
        relationshipsQuery.mockReturnValue({ data: undefined, loading: false, error: undefined });
    });

    it('renders the empty state and no filters when no relationships are present', async () => {
        const { getByText } = renderTab();
        expect(getByText('No related terms yet')).toBeInTheDocument();
        expect(screen.queryAllByTestId(/^related-terms-filter-/)).toHaveLength(0);
    });

    it("reads the term's first page with its counts, and ignores a cached payload for another term", async () => {
        entityState.urn = CURRENT;
        serve(CURRENT, CURRENT_GROUPS);

        const { rerender } = renderTab();
        await waitFor(() => expect(listed()).toEqual(['urn:li:glossaryTerm:child']));
        expect(relationshipsQuery).toHaveBeenCalledWith(
            expect.objectContaining({
                variables: expect.objectContaining({ urn: CURRENT, relatedToCount: 20, isValueOfCount: 20 }),
                fetchPolicy: 'cache-first',
            }),
        );

        entityState.urn = 'urn:li:glossaryTerm:next';
        // Stale payload for the previous term while the next request is in flight.
        serve(CURRENT, CURRENT_GROUPS, true);
        const rerenderTab = () =>
            rerender(
                <MockedProvider mocks={mocks} addTypename={false}>
                    <TestPageContainer>
                        <GlossaryRelatedTerms />
                    </TestPageContainer>
                </MockedProvider>,
            );
        rerenderTab();
        expect(screen.queryByTestId('related-term')).not.toBeInTheDocument();

        serve('urn:li:glossaryTerm:next', [
            {
                type: 'IsRelatedTo',
                direction: OUT,
                urns: ['urn:li:glossaryTerm:child-a', 'urn:li:glossaryTerm:child-b'],
            },
        ]);
        rerenderTab();
        await waitFor(() => expect(listed()).toEqual(['urn:li:glossaryTerm:child-a', 'urn:li:glossaryTerm:child-b']));
    });

    it('shows an empty list when the query settles without relationships for this term', async () => {
        entityState.urn = CURRENT;
        serve(CURRENT, []);

        renderTab();

        await waitFor(() => expect(screen.getByText('No related terms yet')).toBeInTheDocument());
        expect(screen.queryByTestId('related-term')).not.toBeInTheDocument();
    });

    it('shows every relationship under All, and only the selected type under its pill', async () => {
        mockMixedRelationships();
        const pressed = () =>
            screen.getAllByTestId(/^related-terms-filter-/).map((el) => el.getAttribute('aria-pressed'));

        const { unmount } = renderTab();
        await waitFor(() => expect(listed()).toHaveLength(3));
        expect(screen.getByTestId('related-terms-filter-all')).toHaveTextContent('All3');
        expect(pressed()).toEqual(['true', 'false', 'false']);
        unmount();

        locationState.search = '?filter=TranslatesTo';
        renderTab();
        await waitFor(() => expect(listed()).toEqual(['urn:li:glossaryTerm:owned', 'urn:li:glossaryTerm:other']));
        expect(pressed()).toEqual(['false', 'true', 'false']);
    });

    it('lists both directions of a relationship under one pill, naming each from this term', async () => {
        mockMixedRelationships();
        locationState.search = '?filter=TranslatesTo';

        renderTab();

        expect(await screen.findByTestId('related-terms-filter-Translates to / Translated from')).toHaveTextContent(
            '2',
        );
        await waitFor(() =>
            expect(screen.getAllByTestId('related-term').map((el) => el.dataset.badge)).toEqual([
                'Translates to',
                'Translated from',
            ]),
        );
    });

    it('lists a term once when both terms store an undirected relationship', async () => {
        entityState.urn = CURRENT;
        serve(CURRENT, [
            { type: 'IsSynonymOf', direction: OUT, urns: ['urn:li:glossaryTerm:turnover'] },
            { type: 'IsSynonymOf', direction: IN, urns: ['urn:li:glossaryTerm:turnover'] },
        ]);

        renderTab();

        await waitFor(() => expect(listed()).toEqual(['urn:li:glossaryTerm:turnover']));
    });

    it('asks for each later page once while the end of the list is in view', async () => {
        entityState.urn = CURRENT;
        const urns = manyTerms(45);
        serve(CURRENT, [{ type: 'HasA', direction: OUT, urns }]);
        scrollState.atEnd = true;

        renderTab();

        await waitFor(() => expect(listed()).toEqual(urns));
        expect(screen.getByTestId('related-terms-filter-all')).toHaveTextContent('All45');
        const asked = relationshipsQuery.mock.calls.map(([{ variables }]) => variables.hasRelatedTermsCount);
        expect([...new Set(asked)]).toEqual([20, 40, 60]);
    });

    it('offers a retry when a later page fails, instead of ending the list', async () => {
        entityState.urn = CURRENT;
        const urns = manyTerms(30);
        const groups = [{ type: 'HasA', direction: OUT, urns }];
        const firstPage = relationshipsOf(CURRENT, groups, { urn: CURRENT });
        let failing = true;
        const refetch = vi.fn(() => {
            failing = false;
        });
        relationshipsQuery.mockImplementation(
            ({ variables }: { variables: GetTermRelationshipPagesQueryVariables }) => {
                if (variables.hasRelatedTermsCount === 20) return { data: firstPage, loading: false, refetch };
                return failing
                    ? { data: undefined, previousData: firstPage, loading: false, error: new Error('timeout'), refetch }
                    : { data: relationshipsOf(CURRENT, groups, variables), loading: false, refetch };
            },
        );
        scrollState.atEnd = true;

        const { rerender } = renderTab();

        expect(await screen.findByTestId('related-terms-load-more-error')).toBeInTheDocument();
        expect(listed()).toEqual(urns.slice(0, 20));

        fireEvent.click(screen.getByText('Retry'));
        expect(refetch).toHaveBeenCalled();
        rerender(
            <MockedProvider mocks={mocks} addTypename={false}>
                <TestPageContainer>
                    <GlossaryRelatedTerms />
                </TestPageContainer>
            </MockedProvider>,
        );

        await waitFor(() => expect(listed()).toEqual(urns));
        expect(screen.queryByTestId('related-terms-load-more-error')).not.toBeInTheDocument();
    });

    it('says so when the relationships cannot be read, instead of loading forever or showing none', () => {
        entityState.urn = CURRENT;
        relationshipsQuery.mockReturnValue({ data: undefined, loading: false, error: new Error('timeout') });

        renderTab();

        expect(screen.getByTestId('related-terms-error')).toBeInTheDocument();
        expect(screen.getByTestId('related-terms-tab')).toHaveAttribute('aria-busy', 'false');
        expect(screen.queryByText('No related terms yet')).not.toBeInTheDocument();
    });

    it('offers adding to the selected relationship', async () => {
        mockMixedRelationships();
        locationState.search = '?filter=TranslatesTo';

        renderTab();

        expect(await screen.findByText('+ Add Terms')).toBeInTheDocument();
    });

    it('offers removing a relationship in either direction to a viewer who can edit the term', async () => {
        mockMixedRelationships();

        renderTab();

        await waitFor(() => expect(screen.getAllByTestId('related-term')).toHaveLength(3));
        expect(screen.getAllByTestId('related-term').map((el) => el.dataset.removable)).toEqual([
            'true',
            'true',
            'true',
        ]);
    });

    it('offers neither adding nor removing to a viewer who cannot edit the term', async () => {
        entityState.urn = CURRENT;
        entityState.privileges = { canManageEntity: false };
        serve(CURRENT, CURRENT_GROUPS);

        renderTab();

        expect(await screen.findByTestId('related-term')).toHaveAttribute('data-removable', 'false');
        expect(screen.queryByText('+ Add Terms')).not.toBeInTheDocument();
    });

    it('marks relationships stored on the other term as incoming', async () => {
        entityState.urn = CURRENT;
        serve(CURRENT, [
            { type: 'IsRelatedTo', direction: OUT, urns: ['urn:li:glossaryTerm:related-out'] },
            { type: 'IsRelatedTo', direction: IN, urns: ['urn:li:glossaryTerm:related-in'] },
            { type: 'IsA', direction: OUT, urns: ['urn:li:glossaryTerm:inherits'] },
            { type: 'HasA', direction: OUT, urns: ['urn:li:glossaryTerm:contains'] },
            { type: 'HasA', direction: IN, urns: ['urn:li:glossaryTerm:contained-by'] },
            { type: 'IsA', direction: IN, urns: ['urn:li:glossaryTerm:inherited-by'] },
        ]);

        renderTab();

        await waitFor(() => expect(screen.getAllByTestId('related-term')).toHaveLength(6));
        const incomingByUrn = Object.fromEntries(
            screen.getAllByTestId('related-term').map((node) => [node.textContent, node.dataset.incoming]),
        );
        expect(incomingByUrn).toEqual({
            'urn:li:glossaryTerm:inherits': 'false',
            'urn:li:glossaryTerm:contains': 'false',
            'urn:li:glossaryTerm:related-out': 'false',
            'urn:li:glossaryTerm:contained-by': 'true',
            'urn:li:glossaryTerm:inherited-by': 'true',
            'urn:li:glossaryTerm:related-in': 'true',
        });
    });
});
