import { MockedProvider } from '@apollo/client/testing';
import { act, fireEvent, render, screen, waitFor } from '@testing-library/react';
import React from 'react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import RelatedTerm from '@app/entityV2/glossaryTerm/profile/RelatedTerm';
import { EntityMenuItems } from '@app/entityV2/shared/EntityDropdown/EntityMenuActions';
import TestPageContainer from '@utils/test-utils/TestPageContainer';

import { TermRelationshipType } from '@types';

const PAGE_TERM_URN = 'urn:li:glossaryTerm:page_term';
const CARD_TERM_URN = 'urn:li:glossaryTerm:card_term';

const { removeRelatedTerms, toast } = vi.hoisted(() => ({
    removeRelatedTerms: vi.fn(() => Promise.resolve({})),
    toast: { loading: vi.fn(), success: vi.fn(), error: vi.fn(), destroy: vi.fn() },
}));

vi.mock('@components', async (importOriginal) => ({
    ...(await importOriginal<object>()),
    toast,
}));

vi.mock('@graphql/glossaryTerm.generated', async (importOriginal) => ({
    ...(await importOriginal<object>()),
    useGetGlossaryTermQuery: () => ({
        loading: false,
        data: {
            glossaryTerm: {
                urn: 'urn:li:glossaryTerm:card_term',
                type: 'GLOSSARY_TERM',
                name: 'card_term',
                properties: { name: 'Card Term' },
            },
        },
    }),
    useRemoveRelatedTermsMutation: () => [removeRelatedTerms],
}));

vi.mock('@app/entityV2/shared/EntityContext', async (importOriginal) => ({
    ...(await importOriginal<object>()),
    useEntityData: () => ({
        urn: 'urn:li:glossaryTerm:page_term',
        entityType: 'GLOSSARY_TERM',
        entityData: { urn: 'urn:li:glossaryTerm:page_term', properties: { name: 'Page Term' } },
    }),
    useEntityContext: () => ({ setShouldRefetchEmbeddedListSearch: vi.fn() }),
    useRefetch: () => vi.fn(),
}));

// Exposes the card's menu items instead of rendering the real dropdown, which needs a signed-in user.
vi.mock('@app/entityV2/shared/EntityDropdown/MoreOptionsMenuAction', () => ({
    default: ({ menuItems }: { menuItems: Set<number> }) => (
        <div data-testid="card-menu" data-items={JSON.stringify([...menuItems])} />
    ),
}));

// Heavier card children pull in hooks unrelated to this behavior.
vi.mock('@app/previewV2/EntityHeader', () => ({ default: () => null }));
vi.mock('@app/entityV2/shared/externalUrl/ViewInPlatform', () => ({ default: () => null }));
vi.mock('@app/previewV2/ContextPath', () => ({
    default: () => null,
    GenericPropertiesContextPath: () => null,
}));

function renderCard(isIncoming = false) {
    return render(
        <MockedProvider mocks={[]} addTypename={false}>
            <TestPageContainer>
                <RelatedTerm urn={CARD_TERM_URN} relationshipType={TermRelationshipType.HasA} isIncoming={isIncoming} />
            </TestPageContainer>
        </MockedProvider>,
    );
}

function confirmRemoval() {
    fireEvent.click(screen.getByRole('button', { name: 'Remove Relationship' }));
    fireEvent.click(screen.getByTestId('modal-confirm-button'));
}

describe('RelatedTerm', () => {
    beforeEach(() => {
        vi.useFakeTimers({ shouldAdvanceTime: true });
        vi.clearAllMocks();
    });

    afterEach(() => {
        vi.useRealTimers();
    });

    it('confirms removing the relationship between both terms, then removes only the relationship', async () => {
        renderCard();

        fireEvent.click(screen.getByRole('button', { name: 'Remove Relationship' }));

        const dialog = await screen.findByRole('dialog');
        expect(dialog).toHaveTextContent('Page Term');
        expect(dialog).toHaveTextContent('Card Term');
        expect(dialog).toHaveTextContent('Both glossary terms are kept');

        fireEvent.click(screen.getByTestId('modal-confirm-button'));
        await waitFor(() =>
            expect(removeRelatedTerms).toHaveBeenCalledWith({
                variables: {
                    input: {
                        urn: PAGE_TERM_URN,
                        termUrns: [CARD_TERM_URN],
                        relationshipType: TermRelationshipType.HasA,
                    },
                },
            }),
        );
        await act(async () => {
            await vi.advanceTimersByTimeAsync(2000);
        });
        expect(toast.success).toHaveBeenCalledWith('Relationship removed!', expect.anything());
    });

    it('removes an incoming relationship from the other term, where it is stored', async () => {
        renderCard(true);

        confirmRemoval();

        await waitFor(() =>
            expect(removeRelatedTerms).toHaveBeenCalledWith({
                variables: {
                    input: {
                        urn: CARD_TERM_URN,
                        termUrns: [PAGE_TERM_URN],
                        relationshipType: TermRelationshipType.HasA,
                    },
                },
            }),
        );
    });

    it('reports a failed removal without claiming the relationship was removed', async () => {
        removeRelatedTerms.mockImplementationOnce(() => Promise.reject(new Error('denied')));
        renderCard();

        confirmRemoval();

        await waitFor(() => expect(toast.error).toHaveBeenCalled());
        await act(async () => {
            await vi.advanceTimersByTimeAsync(2000);
        });
        expect(toast.success).not.toHaveBeenCalled();
    });

    it('does not offer Delete in the card menu', () => {
        renderCard();

        const items: EntityMenuItems[] = JSON.parse(screen.getByTestId('card-menu').dataset.items || '[]');
        expect(items).toContain(EntityMenuItems.SHARE);
        expect(items).not.toContain(EntityMenuItems.DELETE);
    });
});
