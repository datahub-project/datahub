import { toast } from '@components';
import React, { useState } from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components/macro';

import analytics, { EntityActionType, EventType } from '@app/analytics';
import { useUserContext } from '@app/context/useUserContext';
import { useEntityData } from '@app/entityV2/shared/EntityContext';
import { getNameFromType } from '@app/entityV2/shared/containers/profile/sidebar/Ownership/ownershipUtils';
import { useIsReadOnly } from '@app/entityV2/shared/useIsReadOnly';
import { ConfirmationModal } from '@app/sharedV2/modals/ConfirmationModal';
import ActorPill from '@app/sharedV2/owners/ActorPill';
import { useReloadableContext } from '@app/sharedV2/reloadableContext/hooks/useReloadableContext';
import { ReloadableKeyTypeNamespace } from '@app/sharedV2/reloadableContext/types';
import { getReloadableKeyType } from '@app/sharedV2/reloadableContext/utils';
import { useEntityRegistry } from '@app/useEntityRegistry';

import { useRemoveOwnerMutation } from '@graphql/mutations.generated';
import { DataHubPageModuleType, EntityType, Owner } from '@types';

const OwnerWrapper = styled.div``;

type Props = {
    entityUrn?: string;
    owner: Owner;
    refetch?: () => Promise<any>;
    readOnly?: boolean;
    hideHoverCard?: boolean;
};

export const ExpandedOwner = ({ entityUrn, owner, refetch, readOnly, hideHoverCard }: Props) => {
    const { t } = useTranslation('entity.shared.components');
    const entityRegistry = useEntityRegistry();
    const { entityType } = useEntityData();
    const isPageReadOnly = useIsReadOnly();
    const [removeOwnerMutation] = useRemoveOwnerMutation();
    const [showRemoveOwnerModal, setShowRemoveOwnerModal] = useState(false);
    const { reloadByKeyType } = useReloadableContext();
    const { user } = useUserContext();

    let name = '';
    let ownershipTypeName = '';
    if (owner.owner.__typename === 'CorpGroup') {
        name = entityRegistry.getDisplayName(EntityType.CorpGroup, owner.owner);
    }
    if (owner.owner.__typename === 'CorpUser') {
        name = entityRegistry.getDisplayName(EntityType.CorpUser, owner.owner);
    }
    if (owner.ownershipType && owner.ownershipType.info) {
        ownershipTypeName = owner.ownershipType.info.name;
    } else if (owner.type) {
        ownershipTypeName = getNameFromType(owner.type);
    }

    const onDelete = async () => {
        if (!entityUrn) {
            return;
        }
        try {
            await removeOwnerMutation({
                variables: {
                    input: {
                        ownerUrn: owner.owner.urn,
                        ownershipTypeUrn: owner.ownershipType?.urn,
                        resourceUrn: entityUrn,
                    },
                },
            });
            toast.success(t('owner.removedSuccess'), { duration: 2 });
            analytics.event({
                type: EventType.EntityActionEvent,
                actionType: EntityActionType.UpdateOwnership,
                entityType,
                entityUrn,
            });
            const isCurrentUserRemoved = user?.urn === owner.owner.urn;
            // Reload modules
            // OwnedAssets - update Your assets module on home page
            if (isCurrentUserRemoved)
                reloadByKeyType(
                    [getReloadableKeyType(ReloadableKeyTypeNamespace.MODULE, DataHubPageModuleType.OwnedAssets)],
                    3000,
                );
        } catch (e: unknown) {
            toast.destroy();
            if (e instanceof Error) {
                toast.error(t('owner.removeError', { message: e.message || '' }), { duration: 3 });
            }
        }
        refetch?.();
    };

    const onClose = (e) => {
        e.preventDefault();
        setShowRemoveOwnerModal(true);
    };

    const propagationDetails = { attribution: owner.attribution };

    return (
        <>
            <OwnerWrapper>
                <ActorPill
                    actor={owner.owner}
                    onClose={readOnly || isPageReadOnly ? undefined : onClose}
                    hideLink={readOnly}
                    propagationDetails={propagationDetails}
                    hideHoverCard={hideHoverCard}
                />
            </OwnerWrapper>
            <ConfirmationModal
                isOpen={showRemoveOwnerModal}
                handleClose={() => setShowRemoveOwnerModal(false)}
                handleConfirm={onDelete}
                modalTitle={t('owner.removeConfirmTitle', { name })}
                modalText={t('owner.removeConfirmText', { name, ownershipType: ownershipTypeName })}
            />
        </>
    );
};
