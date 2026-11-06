import { Pill, toast } from '@components';
import { Globe } from '@phosphor-icons/react/dist/csr/Globe';
import { X } from '@phosphor-icons/react/dist/csr/X';
import React, { useState } from 'react';
import { useTranslation } from 'react-i18next';

import { useHasMatchedFieldByUrn } from '@app/search/context/SearchResultContext';
import { MatchedFieldName } from '@app/search/matches/constants';
import { StopPropagation } from '@app/sharedV2/StopPropagation';
import { ConfirmationModal } from '@app/sharedV2/modals/ConfirmationModal';
import { useEntityRegistry } from '@app/useEntityRegistry';

import { useRemoveBusinessAttributeMutation } from '@graphql/mutations.generated';
import { BusinessAttributeAssociation, EntityType } from '@types';

interface Props {
    businessAttribute: BusinessAttributeAssociation | undefined;
    entityUrn?: string;
    canRemove?: boolean;
    readOnly?: boolean;
    /** No longer rendered: the alchemy Pill label is plain text. Kept so callers don't break. */
    highlightText?: string;
    fontSize?: number;
    onOpenModal?: () => void;
    refetch?: () => void;
}

export default function AttributeContent({
    businessAttribute,
    canRemove,
    readOnly,
    highlightText: _highlightText,
    fontSize,
    onOpenModal,
    entityUrn,
    refetch,
}: Props) {
    const { t } = useTranslation('shared.business-attribute');
    const { t: tc } = useTranslation('common.actions');
    const entityRegistry = useEntityRegistry();
    const [removeBusinessAttributeMutation] = useRemoveBusinessAttributeMutation();
    const highlightAttribute = useHasMatchedFieldByUrn(
        businessAttribute?.businessAttribute?.urn || '',
        'businessAttributes' as MatchedFieldName,
    );

    const [attributeToRemove, setAttributeToRemove] = useState<BusinessAttributeAssociation | undefined>(undefined);
    const attributeToRemoveName =
        attributeToRemove &&
        entityRegistry.getDisplayName(attributeToRemove.businessAttribute.type, attributeToRemove.businessAttribute);

    const removeAttribute = (attribute: BusinessAttributeAssociation) => {
        onOpenModal?.();
        setAttributeToRemove(attribute);
    };

    const confirmRemoveAttribute = () => {
        setAttributeToRemove(undefined);
        if (attributeToRemove && (attributeToRemove.associatedUrn || entityUrn)) {
            removeBusinessAttributeMutation({
                variables: {
                    input: {
                        businessAttributeUrn: attributeToRemove.businessAttribute.urn,
                        resourceUrn: [
                            {
                                resourceUrn: attributeToRemove.associatedUrn || entityUrn || '',
                                subResource: null,
                                subResourceType: null,
                            },
                        ],
                    },
                },
            })
                .then(({ errors }) => {
                    if (!errors) {
                        toast.success(t('removeSuccess'), { duration: 2 });
                    }
                })
                .then(refetch)
                .catch((e) => {
                    toast.destroy();
                    toast.error(t('removeAttributeError', { error: e.message || '' }), { duration: 3 });
                });
        }
    };

    return (
        <>
            <Pill
                label={entityRegistry.getDisplayName(
                    EntityType.BusinessAttribute,
                    businessAttribute?.businessAttribute,
                )}
                leftIcon={Globe}
                customStyle={fontSize ? { fontSize } : undefined}
                rightIcon={canRemove && !readOnly ? X : undefined}
                onClickRightIcon={(e) => {
                    e.preventDefault();
                    removeAttribute(businessAttribute as BusinessAttributeAssociation);
                }}
                color={highlightAttribute ? 'primary' : 'gray'}
                clickable
            />
            {!!attributeToRemove && (
                <StopPropagation>
                    <ConfirmationModal
                        isOpen
                        handleClose={() => setAttributeToRemove(undefined)}
                        handleConfirm={confirmRemoveAttribute}
                        modalTitle={t('removeConfirm.title', { attributeName: attributeToRemoveName })}
                        modalText={t('removeConfirm.content', { attributeName: attributeToRemoveName })}
                        confirmButtonText={tc('yes')}
                    />
                </StopPropagation>
            )}
        </>
    );
}
