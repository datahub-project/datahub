import { Form, Modal, Text } from '@components';
import React, { useState } from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { ModalButton } from '@components/components/Modal/Modal';

import { Editor } from '@app/sharedV2/editor/Editor';
import type { Props as EditorProps } from '@app/sharedV2/editor/Editor';

const OriginalDocumentation = styled(Form.Item)`
    && {
        margin-bottom: 12px;
    }
`;

const EditorContainer = styled.div`
    height: 200px;
    overflow: auto;
    border: 1px solid ${(props) => props.theme.colors.border};
    border-radius: 12px;
`;

type Props = {
    title: string;
    description?: string;
    original?: string;
    propagatedDescription?: string;
    onClose: () => void;
    onSubmit: (description: string) => void;
    isAddDesc?: boolean;
    editorProps?: Partial<EditorProps>;
};

export default function UpdateDescriptionModal({
    title,
    description,
    original,
    propagatedDescription,
    onClose,
    onSubmit,
    isAddDesc,
    editorProps,
}: Props) {
    const { t } = useTranslation('entity.shared.components');
    const { t: tc } = useTranslation('common.actions');
    const [updatedDesc, setDesc] = useState(description || original || '');

    const buttons: ModalButton[] = [
        {
            text: tc('cancel'),
            variant: 'text',
            onClick: onClose,
        },
        {
            text: tc('publish'),
            onClick: () => onSubmit(updatedDesc),
            variant: 'filled',
            disabled: updatedDesc === description,
            buttonDataTestId: 'description-modal-update-button',
        },
    ];

    return (
        <Modal
            title={title}
            open
            width={900}
            onCancel={onClose}
            okText={isAddDesc ? tc('submit') : tc('update')}
            buttons={buttons}
        >
            <Form layout="vertical">
                {!isAddDesc && description && original && (
                    <OriginalDocumentation
                        label={
                            <Text type="span" size="xs" weight="bold">
                                {t('legacy.original')}
                            </Text>
                        }
                    >
                        <Editor content={original || ''} readOnly />
                    </OriginalDocumentation>
                )}
                {!isAddDesc && description && propagatedDescription && (
                    <OriginalDocumentation
                        label={
                            <Text type="span" size="xs" weight="bold">
                                {t('legacy.propagated')}
                            </Text>
                        }
                    >
                        <Editor content={propagatedDescription || ''} readOnly />
                    </OriginalDocumentation>
                )}
                <Form.Item>
                    <EditorContainer>
                        <Editor
                            content={updatedDesc}
                            onChange={setDesc}
                            dataTestId="description-editor"
                            hideBorder
                            {...editorProps}
                        />
                    </EditorContainer>
                </Form.Item>
            </Form>
        </Modal>
    );
}
