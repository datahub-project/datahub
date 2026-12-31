import { MockedProvider } from '@apollo/client/testing';
import { toast } from '@components';
import { fireEvent, render, screen, waitFor } from '@testing-library/react';
import React from 'react';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import { RelatedTermItem, TermRelationshipGroup } from '@app/entityV2/glossaryTerm/profile/termRelationshipGroups';
import useRemoveTermRelationship from '@app/entityV2/glossaryTerm/profile/useRemoveTermRelationship';
import TestPageContainer from '@utils/test-utils/TestPageContainer';

import { EntityType, TermRelationshipType } from '@types';

const THIS = 'urn:li:glossaryTerm:this';
const OTHER = 'urn:li:glossaryTerm:other';

const { removeRelatedTerms, refreshTermRelationships } = vi.hoisted(() => ({
    removeRelatedTerms: vi.fn(),
    refreshTermRelationships: vi.fn(),
}));

vi.mock('@app/entityV2/shared/EntityContext', async () => ({
    ...(await vi.importActual<object>('@app/entityV2/shared/EntityContext')),
    useEntityData: () => ({
        urn: THIS,
        entityType: EntityType.GlossaryTerm,
        entityData: { urn: THIS, properties: { name: 'This Term' } },
    }),
    useRefetch: () => vi.fn(),
}));

vi.mock('@graphql/glossaryTerm.generated', async (importOriginal) => ({
    ...(await importOriginal<object>()),
    useRemoveRelatedTermsMutation: () => [removeRelatedTerms],
}));

vi.mock('@app/entityV2/glossaryTerm/profile/refreshTermRelationships', () => ({ default: refreshTermRelationships }));
function Remover({ group, item }: { group: TermRelationshipGroup; item: RelatedTermItem }) {
    const { requestRemove, removeConfirmationModal } = useRemoveTermRelationship();
    return (
        <>
            <button type="button" onClick={() => requestRemove({ group, item, displayName: 'Other' })}>
                remove
            </button>
            {removeConfirmationModal}
        </>
    );
}

const askToRemove = (group: TermRelationshipGroup, item: RelatedTermItem) => {
    render(
        <MockedProvider mocks={[]}>
            <TestPageContainer>
                <Remover group={group} item={item} />
            </TestPageContainer>
        </MockedProvider>,
    );
    fireEvent.click(screen.getByText('remove'));
};

const removeAndConfirm = async (group: TermRelationshipGroup, item: RelatedTermItem) => {
    askToRemove(group, item);
    fireEvent.click(await screen.findByText('Yes'));
};

const CONTAINS_ITEM = { urn: OTHER, isIncoming: false, groupKey: 'HasA' };
const CONTAINS: TermRelationshipGroup = { key: 'HasA', count: 1 };

describe('useRemoveTermRelationship', () => {
    beforeEach(() => {
        removeRelatedTerms.mockReset().mockResolvedValue({});
        refreshTermRelationships.mockReset().mockResolvedValue(undefined);
    });

    it.each([
        ['stored on this term', false, { urn: THIS, termUrns: [OTHER] }],
        ['stored on the other term', true, { urn: OTHER, termUrns: [THIS] }],
    ])('removes a built-in relationship %s from the term that stores it', async (_, isIncoming, expected) => {
        await removeAndConfirm(CONTAINS, { urn: OTHER, isIncoming, groupKey: 'HasA' });

        await waitFor(() =>
            expect(removeRelatedTerms).toHaveBeenCalledWith({
                variables: {
                    input: { ...expected, relationshipType: TermRelationshipType.HasA },
                },
            }),
        );
        await waitFor(() => expect(refreshTermRelationships).toHaveBeenCalledWith(expect.anything(), THIS, [OTHER]));
    });

    it('removes an undirected relationship from both terms, as either can store it', async () => {
        await removeAndConfirm(
            { key: 'IsSynonymOf', count: 1 },
            { urn: OTHER, isIncoming: false, groupKey: 'IsSynonymOf' },
        );

        await waitFor(() => expect(refreshTermRelationships).toHaveBeenCalled());
        expect(removeRelatedTerms.mock.calls.map(([{ variables }]) => variables.input)).toEqual([
            { urn: THIS, termUrns: [OTHER], relationshipType: TermRelationshipType.SynonymOf },
            { urn: OTHER, termUrns: [THIS], relationshipType: TermRelationshipType.SynonymOf },
        ]);
    });

    it('removes an undirected relationship even when the other term does not store it', async () => {
        const success = vi.spyOn(toast, 'success');
        removeRelatedTerms.mockResolvedValueOnce({}).mockRejectedValueOnce(new Error('not stored'));

        await removeAndConfirm(
            { key: 'IsSynonymOf', count: 1 },
            { urn: OTHER, isIncoming: false, groupKey: 'IsSynonymOf' },
        );

        await waitFor(() => expect(success).toHaveBeenCalled());
        expect(refreshTermRelationships).toHaveBeenCalled();
    });

    it('names the relationship and both terms before removing, and says both are kept', async () => {
        askToRemove(CONTAINS, CONTAINS_ITEM);

        const dialog = await screen.findByRole('dialog');
        expect(dialog).toHaveTextContent('Contains');
        expect(dialog).toHaveTextContent('This Term');
        expect(dialog).toHaveTextContent('Other');
        expect(dialog).toHaveTextContent('Both glossary terms are kept');
        expect(removeRelatedTerms).not.toHaveBeenCalled();
    });

    it('reports a failed removal without claiming the relationship was removed', async () => {
        removeRelatedTerms.mockRejectedValue(new Error('denied'));
        const success = vi.spyOn(toast, 'success');
        const error = vi.spyOn(toast, 'error');

        await removeAndConfirm(CONTAINS, CONTAINS_ITEM);

        await waitFor(() => expect(error).toHaveBeenCalled());
        expect(success).not.toHaveBeenCalled();
        expect(refreshTermRelationships).not.toHaveBeenCalled();
    });
});
