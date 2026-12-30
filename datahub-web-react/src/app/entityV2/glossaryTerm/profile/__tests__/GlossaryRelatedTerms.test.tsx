import { MockedProvider } from '@apollo/client/testing';
import { fireEvent, render, screen } from '@testing-library/react';
import React from 'react';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import GlossaryRelatedTerms from '@app/entityV2/glossaryTerm/profile/GlossaryRelatedTerms';
import TestPageContainer from '@utils/test-utils/TestPageContainer';

import { EntityType } from '@types';

const THIS_URN = 'urn:li:glossaryTerm:current';

const { entityState, relatedTermsQuery, routeToTab } = vi.hoisted(() => ({
    entityState: { canManageEntity: true },
    relatedTermsQuery: vi.fn(),
    routeToTab: vi.fn(),
}));

vi.mock('@app/entityV2/shared/EntityContext', () => ({
    useEntityData: () => ({
        urn: THIS_URN,
        entityData: { privileges: { canManageEntity: entityState.canManageEntity } },
    }),
    useRouteToTab: () => routeToTab,
}));

vi.mock('@graphql/glossary.generated', () => ({
    useGetRelatedTermsQuery: (...args: unknown[]) => relatedTermsQuery(...args),
}));

vi.mock('@app/entityV2/glossaryTerm/profile/RelatedTerm', () => ({
    default: ({ item, onRemove }: { item: { urn: string; isIncoming: boolean }; onRemove?: unknown }) => (
        <div data-testid="related-term" data-removable={String(!!onRemove)}>
            {`${item.urn}${item.isIncoming ? ' (incoming)' : ''}`}
        </div>
    ),
}));
vi.mock('@app/entityV2/glossaryTerm/profile/AddRelatedTermsModal', () => ({
    default: ({ initialRelationship }: { initialRelationship?: string }) => (
        <div data-testid="add-modal">{initialRelationship ?? 'none'}</div>
    ),
}));
vi.mock('@app/entityV2/glossaryTerm/profile/useRemoveTermRelationship', () => ({
    default: () => ({ requestRemove: vi.fn(), removeConfirmationModal: null }),
}));

const term = (id: string) => ({ entity: { urn: `urn:li:glossaryTerm:${id}`, type: EntityType.GlossaryTerm } });
const page = (ids: string[], total = ids.length) => ({ total, relationships: ids.map(term) });

const withRelationships = (relationships: Record<string, unknown>) => ({
    data: { glossaryTerm: { urn: THIS_URN, ...relationships } },
    loading: false,
    error: undefined,
});

function renderTab(path = '/glossaryTerm/current/Related%20Terms') {
    return render(
        <MockedProvider mocks={[]} addTypename={false}>
            <TestPageContainer initialEntries={[path]}>
                <GlossaryRelatedTerms />
            </TestPageContainer>
        </MockedProvider>,
    );
}

const listed = () => screen.getAllByTestId('related-term').map((card) => card.textContent);

describe('GlossaryRelatedTerms', () => {
    beforeEach(() => {
        entityState.canManageEntity = true;
        routeToTab.mockReset();
        relatedTermsQuery.mockReset();
        relatedTermsQuery.mockReturnValue(
            withRelationships({
                hasRelatedTerms: page(['zip']),
                containedBy: page(['address']),
                relatedTerms: page(['profit']),
            }),
        );
    });

    it('lists every relationship under All, with a pill per type the term has', () => {
        renderTab();

        expect(listed()).toEqual([
            'urn:li:glossaryTerm:zip',
            'urn:li:glossaryTerm:address (incoming)',
            'urn:li:glossaryTerm:profit',
        ]);
        expect(screen.getByTestId('related-terms-filter-all')).toHaveTextContent('3');
        expect(screen.getByTestId('related-terms-filter-HasA')).toHaveTextContent('Contains / Contained by');
        expect(screen.getByTestId('related-terms-filter-IsRelatedTo')).toHaveTextContent('Related to');
        expect(screen.queryByTestId('related-terms-filter-IsA')).not.toBeInTheDocument();
    });

    it('lists only the selected type, and opens Add on it', () => {
        renderTab('/glossaryTerm/current/Related%20Terms?filter=HasA');

        expect(listed()).toEqual(['urn:li:glossaryTerm:zip', 'urn:li:glossaryTerm:address (incoming)']);

        fireEvent.click(screen.getByTestId('add-related-term-button'));
        expect(screen.getByTestId('add-modal')).toHaveTextContent('hasRelatedTerms');
    });

    it('keeps the selected type in the URL', () => {
        renderTab();

        fireEvent.click(screen.getByTestId('related-terms-filter-HasA'));

        expect(routeToTab).toHaveBeenCalledWith(expect.objectContaining({ tabParams: { filter: 'HasA' } }));
    });

    it('offers no add or remove to a viewer who cannot manage the term', () => {
        entityState.canManageEntity = false;
        renderTab();

        expect(screen.queryByTestId('add-related-term-button')).not.toBeInTheDocument();
        screen
            .getAllByTestId('related-term')
            .forEach((card) => expect(card).toHaveAttribute('data-removable', 'false'));
    });

    it('asks for the next page of each type that has more', () => {
        relatedTermsQuery.mockReturnValue(withRelationships({ hasValue: page(['red'], 12) }));
        renderTab();

        fireEvent.click(screen.getByTestId('load-more-related-terms'));

        const { variables } = relatedTermsQuery.mock.calls[relatedTermsQuery.mock.calls.length - 1][0];
        expect(variables).toMatchObject({ hasValueCount: 20, isValueOfCount: 20, hasRelatedTermsCount: 10 });
    });

    it('shows the empty state for a term with no relationships', () => {
        relatedTermsQuery.mockReturnValue(withRelationships({}));
        renderTab();

        expect(screen.getByText('No related terms yet')).toBeInTheDocument();
        expect(screen.queryByTestId('related-terms-filter-all')).not.toBeInTheDocument();
    });

    it('says so when the relationships cannot be loaded', () => {
        relatedTermsQuery.mockReturnValue({ data: undefined, loading: false, error: new Error('down') });
        renderTab();

        expect(screen.getByTestId('related-terms-error')).toBeInTheDocument();
    });

    it('ignores a cached payload that belongs to another term', () => {
        relatedTermsQuery.mockReturnValue({
            data: { glossaryTerm: { urn: 'urn:li:glossaryTerm:previous', hasRelatedTerms: page(['stale']) } },
            loading: true,
            error: undefined,
        });
        renderTab();

        expect(screen.queryByTestId('related-term')).not.toBeInTheDocument();
    });
});
