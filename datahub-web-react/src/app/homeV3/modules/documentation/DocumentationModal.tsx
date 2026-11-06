import { Form } from '@components';
import React, { useEffect } from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { usePageTemplateContext } from '@app/homeV3/context/PageTemplateContext';
import BaseModuleModal from '@app/homeV3/moduleModals/common/BaseModuleModal';
import ModuleDetailsForm from '@app/homeV3/moduleModals/common/ModuleDetailsForm';
import RichTextContent from '@app/homeV3/modules/documentation/RichTextContent';

import { DataHubPageModuleType } from '@types';

const ModalContent = styled.div`
    display: flex;
    flex-direction: column;
    width: 100%;
`;

// Modal for editing rich text modules
const DocumentationModal = () => {
    const { t } = useTranslation('modules');
    const {
        upsertModule,
        moduleModalState: { position, close, isEditing, initialState },
    } = usePageTemplateContext();
    const [form] = Form.useForm();
    const currentName = initialState?.properties?.name || '';
    const currentContent = initialState?.properties?.params?.richTextParams?.content;
    const urn = initialState?.urn;

    const nameValue = Form.useWatch('name', form);
    const contentValue = Form.useWatch('content', form);
    // The alchemy Form seeds initial values (Form initialValues, Form.Item initialValue) without notifying
    // watchers that already rendered, like the ones above. Notify once after mount so they pick them up.
    useEffect(() => form.setFieldsValue({}), [form]);

    const isDisabled = !nameValue?.trim() || !contentValue?.trim();

    const handleUpsertDocumentationModule = () => {
        form.validateFields().then((values) => {
            const { name, content } = values;
            upsertModule({
                urn,
                name,
                position: position ?? {},
                type: DataHubPageModuleType.RichText,
                params: {
                    richTextParams: {
                        content,
                    },
                },
            });
            close();
        });
    };

    return (
        <BaseModuleModal
            title={isEditing ? t('documentation.editTitle') : t('documentation.addTitle')}
            subtitle={t('documentation.subtitle')}
            onUpsert={handleUpsertDocumentationModule}
            submitButtonProps={{ disabled: isDisabled }}
        >
            <ModalContent>
                <ModuleDetailsForm form={form} formValues={{ name: currentName }} />
                <RichTextContent content={currentContent} form={form} />
            </ModalContent>
        </BaseModuleModal>
    );
};

export default DocumentationModal;
