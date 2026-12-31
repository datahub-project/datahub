import { useApolloClient } from '@apollo/client';
import { toast } from '@components';
import React, { useState } from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import refreshTermRelationships from '@app/entityV2/glossaryTerm/profile/refreshTermRelationships';
import { getDirectionLabel, getGroupPill } from '@app/entityV2/glossaryTerm/profile/relationshipGroupDisplay';
import {
    RelatedTermItem,
    TermRelationshipGroup,
    getBuiltInRelationship,
    isDirected,
} from '@app/entityV2/glossaryTerm/profile/termRelationshipGroups';
import { useEntityData, useRefetch } from '@app/entityV2/shared/EntityContext';
import RelationshipTypePill from '@app/ontologyGraph/RelationshipTypePill';
import { ConfirmationModal } from '@app/sharedV2/modals/ConfirmationModal';
import { useEntityRegistry } from '@app/useEntityRegistry';

import { useRemoveRelatedTermsMutation } from '@graphql/glossaryTerm.generated';

const ConfirmBody = styled.span`
    display: flex;
    flex-direction: column;
    align-items: flex-start;
    gap: 8px;
`;

type Removal = { group: TermRelationshipGroup; item: RelatedTermItem; displayName: string };

/** Removes one related term from this term after a confirmation, and shows it gone everywhere. */
export default function useRemoveTermRelationship() {
    const { t } = useTranslation('entity.types');
    const { urn, entityType, entityData } = useEntityData();
    const entityRegistry = useEntityRegistry();
    const client = useApolloClient();
    const refetch = useRefetch();
    const [pending, setPending] = useState<Removal | null>(null);
    const [removeRelatedTerms] = useRemoveRelatedTermsMutation();

    const remove = async ({ group, item }: Removal) => {
        // An incoming relationship is stored on the other entity, so it's removed from that one.
        const [sourceUrn, targetUrn] = item.isIncoming ? [item.urn, urn] : [urn, item.urn];
        const builtIn = getBuiltInRelationship(group.key);
        if (!builtIn) return;
        const removeFrom = (fromUrn: string, termUrn: string) =>
            removeRelatedTerms({
                variables: { input: { urn: fromUrn, termUrns: [termUrn], relationshipType: builtIn.relationshipType } },
            });
        // Either term, or both, can store an undirected relationship, and it is listed once. The other
        // term often doesn't store it, so only the listed one has to be removed.
        const [listed] = await Promise.allSettled([
            removeFrom(sourceUrn, targetUrn),
            ...(isDirected(group) ? [] : [removeFrom(targetUrn, sourceUrn)]),
        ]);
        if (listed.status === 'rejected') throw listed.reason;
    };

    const confirmRemove = () => {
        if (!pending) return;
        const removal = pending;
        setPending(null);
        remove(removal)
            .then(() => {
                toast.success(t('glossaryTerm.relationshipRemovedSuccess'), { duration: 2 });
                // The profile's structured property values are read back for the next edit.
                refetch();
                refreshTermRelationships(client, urn, [removal.item.urn]);
            })
            .catch((e) => {
                toast.destroy();
                toast.error(t('glossaryTerm.removeError', { error: e?.message || '' }), { duration: 3 });
            });
    };

    const removeConfirmationModal = (
        <ConfirmationModal
            isOpen={!!pending}
            handleClose={() => setPending(null)}
            handleConfirm={confirmRemove}
            modalTitle={t('glossaryTerm.removeRelationshipConfirmTitle')}
            modalText={
                pending && (
                    // The sentence names the two terms; the pill says which of their relationships goes.
                    <ConfirmBody>
                        <RelationshipTypePill
                            label={getDirectionLabel(pending.group, pending.item.isIncoming)}
                            size="sm"
                            {...getGroupPill(pending.group)}
                        />
                        {t('glossaryTerm.removeRelationshipConfirmBody', {
                            source: entityRegistry.getDisplayName(entityType, entityData),
                            target: pending.displayName,
                        })}
                    </ConfirmBody>
                )
            }
        />
    );

    return { requestRemove: setPending, removeConfirmationModal };
}
