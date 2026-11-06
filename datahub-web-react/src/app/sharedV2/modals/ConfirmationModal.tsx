import { Modal, Text } from '@components';
import React from 'react';
import { useTranslation } from 'react-i18next';

import { ModalButton } from '@components/components/Modal/Modal';

interface Props {
    isOpen: boolean;
    handleConfirm: () => void;
    handleClose: () => void;
    modalTitle?: string;
    modalText?: string | React.ReactNode;
    closeButtonText?: string;
    closeButtonColor?: ModalButton['color'];
    confirmButtonText?: string;
    isDeleteModal?: boolean;
    closeOnPrimaryAction?: boolean;
    zIndex?: number;
}

export const ConfirmationModal = ({
    isOpen,
    handleClose,
    handleConfirm,
    modalTitle,
    modalText,
    closeButtonText,
    closeButtonColor,
    confirmButtonText,
    isDeleteModal,
    closeOnPrimaryAction,
    zIndex,
}: Props) => {
    const { t } = useTranslation('shared.misc');
    const { t: tc } = useTranslation('common.actions');
    return (
        <Modal
            open={isOpen}
            onCancel={closeOnPrimaryAction ? handleConfirm : handleClose}
            centered
            zIndex={zIndex}
            buttons={[
                {
                    variant: 'text',
                    onClick: handleClose,
                    buttonDataTestId: 'modal-cancel-button',
                    text: closeButtonText || tc('cancel'),
                    color: closeButtonColor,
                },
                {
                    variant: 'filled',
                    onClick: handleConfirm,
                    buttonDataTestId: 'modal-confirm-button',
                    text: confirmButtonText || tc('yes'),
                    color: isDeleteModal ? 'red' : 'primary',
                },
            ]}
            title={modalTitle || tc('confirm')}
        >
            <Text size="lg" color="text">
                {modalText || t('confirmationModal.areYouSure')}
            </Text>
        </Modal>
    );
};
