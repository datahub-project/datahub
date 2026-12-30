import { toast } from '@components';
import React, { useState } from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import RelationshipTypePill from '@app/entityV2/glossaryTerm/profile/RelationshipTypePill';
import {
    RelatedTermItem,
    getDirectionLabel,
    getRelationship,
} from '@app/entityV2/glossaryTerm/profile/termRelationshipGroups';
import useRefreshTermRelationships from '@app/entityV2/glossaryTerm/profile/useRefreshTermRelationships';
import { useEntityData } from '@app/entityV2/shared/EntityContext';
import { ConfirmationModal } from '@app/sharedV2/modals/ConfirmationModal';
import { useEntityRegistry } from '@app/useEntityRegistry';

import { useRemoveRelatedTermsMutation } from '@graphql/glossaryTerm.generated';

const ConfirmBody = styled.span`
    display: flex;
    flex-direction: column;
    align-items: flex-start;
    gap: 8px;
`;

type Removal = { item: RelatedTermItem; displayName: string };

/** Removes one relationship of this term after a confirmation. */
export default function useRemoveTermRelationship() {
    const { t } = useTranslation('entity.types');
    const { urn, entityType, entityData } = useEntityData();
    const entityRegistry = useEntityRegistry();
    const refresh = useRefreshTermRelationships();
    const [pending, setPending] = useState<Removal | null>(null);
    const [removeRelatedTerms] = useRemoveRelatedTermsMutation();

    const remove = async ({ item }: Removal) => {
        const relationship = getRelationship(item.groupKey);
        if (!relationship) return;
        const { relationshipType } = relationship;
        // A relationship is stored on its source term. An incoming one is stored on the other term, and
        // a mutual one on both, so it's removed from each term that stores it.
        const sources = item.isMutual ? [urn, item.urn] : [item.isIncoming ? item.urn : urn];
        await Promise.all(
            sources.map((sourceUrn) =>
                removeRelatedTerms({
                    variables: {
                        input: {
                            urn: sourceUrn,
                            termUrns: [sourceUrn === urn ? item.urn : urn],
                            relationshipType,
                        },
                    },
                }),
            ),
        );
    };

    const confirmRemove = () => {
        if (!pending) return;
        const removal = pending;
        setPending(null);
        remove(removal)
            .then(() => {
                toast.success(t('glossaryTerm.relationshipRemovedSuccess'), { duration: 2 });
                refresh();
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
                            label={getDirectionLabel(pending.item.groupKey, pending.item.isIncoming)}
                            groupKey={pending.item.groupKey}
                            size="sm"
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
