import { fireEvent, render, screen, waitFor } from '@testing-library/react';
import React from 'react';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import { RelatedTermItem } from '@app/entityV2/glossaryTerm/profile/termRelationshipGroups';
import useRemoveTermRelationship from '@app/entityV2/glossaryTerm/profile/useRemoveTermRelationship';
import CustomThemeProvider from '@src/CustomThemeProvider';

import { EntityType, TermRelationshipType } from '@types';

const PAGE_TERM_URN = 'urn:li:glossaryTerm:page_term';
const OTHER_TERM_URN = 'urn:li:glossaryTerm:other_term';

const { removeRelatedTerms, refresh, toast } = vi.hoisted(() => ({
    removeRelatedTerms: vi.fn(() => Promise.resolve({})),
    refresh: vi.fn(),
    toast: { success: vi.fn(), error: vi.fn(), destroy: vi.fn() },
}));

vi.mock('@components', async (importOriginal) => ({ ...(await importOriginal<object>()), toast }));
vi.mock('@graphql/glossaryTerm.generated', () => ({ useRemoveRelatedTermsMutation: () => [removeRelatedTerms] }));
vi.mock('@app/entityV2/glossaryTerm/profile/useRefreshTermRelationships', () => ({ default: () => refresh }));
vi.mock('@app/entityV2/shared/EntityContext', () => ({
    useEntityData: () => ({
        urn: PAGE_TERM_URN,
        entityType: EntityType.GlossaryTerm,
        entityData: { urn: PAGE_TERM_URN, properties: { name: 'Page Term' } },
    }),
}));

function Harness({ item }: { item: RelatedTermItem }) {
    const { requestRemove, removeConfirmationModal } = useRemoveTermRelationship();
    return (
        <>
            <button type="button" onClick={() => requestRemove({ item, displayName: 'Other Term' })}>
                remove
            </button>
            {removeConfirmationModal}
        </>
    );
}

function removeWithConfirmation(item: RelatedTermItem) {
    render(
        <CustomThemeProvider>
            <Harness item={item} />
        </CustomThemeProvider>,
    );
    fireEvent.click(screen.getByText('remove'));
    fireEvent.click(screen.getByTestId('modal-confirm-button'));
}

const item = (overrides: Partial<RelatedTermItem>): RelatedTermItem => ({
    urn: OTHER_TERM_URN,
    entity: { urn: OTHER_TERM_URN, type: EntityType.GlossaryTerm } as RelatedTermItem['entity'],
    isIncoming: false,
    groupKey: 'HasA',
    ...overrides,
});

const removal = (urn: string, termUrn: string, relationshipType: TermRelationshipType) => ({
    variables: { input: { urn, termUrns: [termUrn], relationshipType } },
});

describe('useRemoveTermRelationship', () => {
    beforeEach(() => {
        vi.clearAllMocks();
    });

    it('removes a relationship this term stores from this term', async () => {
        removeWithConfirmation(item({}));

        await waitFor(() => expect(refresh).toHaveBeenCalled());
        expect(removeRelatedTerms).toHaveBeenCalledTimes(1);
        expect(removeRelatedTerms).toHaveBeenCalledWith(
            removal(PAGE_TERM_URN, OTHER_TERM_URN, TermRelationshipType.HasA),
        );
    });

    it('removes an incoming relationship from the other term, where it is stored', async () => {
        removeWithConfirmation(item({ isIncoming: true, groupKey: 'HasValue' }));

        await waitFor(() => expect(refresh).toHaveBeenCalled());
        expect(removeRelatedTerms).toHaveBeenCalledWith(
            removal(OTHER_TERM_URN, PAGE_TERM_URN, TermRelationshipType.HasValue),
        );
    });

    it('removes a Related to pair from both terms when both store it', async () => {
        removeWithConfirmation(item({ isMutual: true, groupKey: 'IsRelatedTo' }));

        await waitFor(() => expect(refresh).toHaveBeenCalled());
        expect(removeRelatedTerms).toHaveBeenCalledTimes(2);
        expect(removeRelatedTerms).toHaveBeenCalledWith(
            removal(PAGE_TERM_URN, OTHER_TERM_URN, TermRelationshipType.IsRelatedTo),
        );
        expect(removeRelatedTerms).toHaveBeenCalledWith(
            removal(OTHER_TERM_URN, PAGE_TERM_URN, TermRelationshipType.IsRelatedTo),
        );
    });

    it('reports a failed removal without claiming it worked', async () => {
        removeRelatedTerms.mockImplementationOnce(() => Promise.reject(new Error('denied')));
        removeWithConfirmation(item({ isIncoming: true }));

        await waitFor(() => expect(toast.error).toHaveBeenCalled());
        expect(toast.success).not.toHaveBeenCalled();
        expect(refresh).not.toHaveBeenCalled();
    });
});
