import React, { useState } from 'react';
import { Trans, useTranslation } from 'react-i18next';
import styled from 'styled-components/macro';

import { useRefetch } from '@app/entityV2/shared/EntityContext';
import NodeParentSelect from '@app/entityV2/shared/EntityDropdown/NodeParentSelect';
import { useGlossaryEntityData } from '@app/entityV2/shared/GlossaryEntityContext';
import { GenericEntityProperties } from '@app/entityV2/shared/types';
import { getGlossaryRootToUpdate, getParentNodeToUpdate, updateGlossarySidebar } from '@app/glossaryV2/utils';
import { useEntityRegistry } from '@app/useEntityRegistry';
import { Form, Modal, Text, toast } from '@src/alchemy-components';

import { useUpdateParentNodeMutation } from '@graphql/glossary.generated';
import { Entity, EntityType } from '@types';

const OptionalWrapper = styled(Text).attrs({ type: 'span', size: 'inherit', weight: 'normal' })`
    line-height: inherit;
`;

interface Props {
    entityData: GenericEntityProperties | null;
    entityType: EntityType;
    urn: string;
    onClose: () => void;
}

function MoveGlossaryEntityModal({ onClose, urn, entityData, entityType }: Props) {
    const { t } = useTranslation('entity.shared.entityDropdown');
    const { t: tc } = useTranslation('common.actions');
    const { t: tcf } = useTranslation('common.feedback');
    const { isInGlossaryContext, urnsToUpdate, setUrnsToUpdate, setNodeToDeletedUrn, setNodeToNewEntity } =
        useGlossaryEntityData();
    const [form] = Form.useForm();
    const entityRegistry = useEntityRegistry();
    const [selectedParentUrn, setSelectedParentUrn] = useState('');
    const refetch = useRefetch();

    const [updateParentNode] = useUpdateParentNodeMutation();

    function moveGlossaryEntity() {
        updateParentNode({
            variables: {
                input: {
                    resourceUrn: urn,
                    parentNode: selectedParentUrn || null,
                },
            },
        })
            .then(() => {
                toast.loading(tcf('updating'), { duration: 2 });
                setTimeout(() => {
                    toast.success(
                        t('move.success', {
                            entityName: entityRegistry.getEntityName(entityType),
                        }),
                        { duration: 2 },
                    );
                    refetch();
                    if (isInGlossaryContext) {
                        const oldParentToUpdate = getParentNodeToUpdate(entityData, entityType);
                        const newParentToUpdate = selectedParentUrn || getGlossaryRootToUpdate(entityType);
                        if (oldParentToUpdate === newParentToUpdate) return;
                        updateGlossarySidebar([oldParentToUpdate, newParentToUpdate], urnsToUpdate, setUrnsToUpdate);
                        setNodeToDeletedUrn((currData) => ({
                            ...currData,
                            [oldParentToUpdate]: urn,
                        }));
                        if (selectedParentUrn) {
                            setNodeToNewEntity((currData) => ({
                                ...currData,
                                [selectedParentUrn]: entityData as Entity,
                            }));
                        }
                    }
                }, 2000);
            })
            .catch((e) => {
                toast.destroy();
                toast.error(t('move.error', { errorMessage: e.message || '' }), { duration: 3 });
            });
        onClose();
    }

    return (
        <Modal
            data-testid="move-glossary-entity-modal"
            title={
                entityType === EntityType.GlossaryNode ? t('moveGlossary.titleTermGroup') : t('moveGlossary.titleTerm')
            }
            open
            onCancel={onClose}
            buttons={[
                {
                    text: tc('cancel'),
                    variant: 'outline',
                    onClick: onClose,
                },
                {
                    text: tc('move'),
                    variant: 'filled',
                    onClick: moveGlossaryEntity,
                    buttonDataTestId: 'glossary-entity-modal-move-button',
                },
            ]}
        >
            <Form form={form} initialValues={{}} layout="vertical">
                <Form.Item
                    label={
                        <Text type="span" weight="semiBold">
                            <Trans t={t} i18nKey="move.toLabel" components={{ optional: <OptionalWrapper /> }} />
                        </Text>
                    }
                >
                    <Form.Item name="parent" noStyle>
                        <NodeParentSelect
                            selectedParentUrn={selectedParentUrn}
                            setSelectedParentUrn={setSelectedParentUrn}
                            isMoving
                        />
                    </Form.Item>
                </Form.Item>
            </Form>
        </Modal>
    );
}

export default MoveGlossaryEntityModal;
