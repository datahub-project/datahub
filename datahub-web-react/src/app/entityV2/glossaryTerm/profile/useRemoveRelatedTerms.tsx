import { useApolloClient } from '@apollo/client';
import { toast } from '@components';
import React, { useState } from 'react';
import { useTranslation } from 'react-i18next';

import { refreshRelatedTerms } from '@app/entityV2/glossaryTerm/profile/relatedTermsQuery';
import { useEntityData, useRefetch } from '@app/entityV2/shared/EntityContext';
import { ConfirmationModal } from '@app/sharedV2/modals/ConfirmationModal';
import { useReloadableContext } from '@app/sharedV2/reloadableContext/hooks/useReloadableContext';
import { ReloadableKeyTypeNamespace } from '@app/sharedV2/reloadableContext/types';
import { getReloadableKeyType } from '@app/sharedV2/reloadableContext/utils';
import { useEntityRegistry } from '@app/useEntityRegistry';

import { useRemoveRelatedTermsMutation } from '@graphql/glossaryTerm.generated';
import { DataHubPageModuleType, TermRelationshipType } from '@types';

function useRemoveRelatedTerms(
    termUrn: string,
    relationshipType: TermRelationshipType,
    displayName: string,
    isIncoming: boolean,
) {
    const { t } = useTranslation('entity.types');
    const { urn, entityType, entityData } = useEntityData();
    const entityRegistry = useEntityRegistry();
    const { reloadByKeyType } = useReloadableContext();
    const refetch = useRefetch();
    const client = useApolloClient();
    const [showConfirmModal, setShowConfirmModal] = useState(false);

    const [removeRelatedTerms] = useRemoveRelatedTermsMutation();

    function handleRemoveRelatedTerms() {
        removeRelatedTerms({
            variables: {
                // An incoming relationship is stored on the other term, so remove this term from that term's list.
                input: isIncoming
                    ? { urn: termUrn, termUrns: [urn], relationshipType }
                    : { urn, termUrns: [termUrn], relationshipType },
            },
        })
            .then(() => {
                toast.loading(t('glossaryTerm.removing'), { duration: 2 });
                setTimeout(() => {
                    refetch();
                    // The Related Terms tab and its count read getRelatedTerms, which this mutation does not update.
                    refreshRelatedTerms(client);
                    toast.success(t('glossaryTerm.relationshipRemovedSuccess'), { duration: 2 });
                    // Reload modules
                    // RelatedTerms - update related terms module on term summary tab
                    reloadByKeyType([
                        getReloadableKeyType(ReloadableKeyTypeNamespace.MODULE, DataHubPageModuleType.RelatedTerms),
                    ]);
                }, 2000);
            })
            .catch((e) => {
                toast.destroy();
                toast.error(t('glossaryTerm.removeError', { error: e.message || '' }), { duration: 3 });
            });
        setShowConfirmModal(false);
    }

    function onRemove() {
        setShowConfirmModal(true);
    }

    const removeConfirmationModal = (
        <ConfirmationModal
            isOpen={showConfirmModal}
            handleClose={() => setShowConfirmModal(false)}
            handleConfirm={handleRemoveRelatedTerms}
            modalTitle={t('glossaryTerm.removeRelationshipConfirmTitle')}
            modalText={t('glossaryTerm.removeRelationshipConfirmBody', {
                source: entityRegistry.getDisplayName(entityType, entityData),
                target: displayName,
            })}
        />
    );

    return { onRemove, removeConfirmationModal };
}

export default useRemoveRelatedTerms;
