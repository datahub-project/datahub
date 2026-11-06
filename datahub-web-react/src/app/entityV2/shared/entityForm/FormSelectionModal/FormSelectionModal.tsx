import { Modal } from '@components';
import React from 'react';
import { useTranslation } from 'react-i18next';

import FormSelector from '@app/entityV2/shared/entityForm/FormSelectionModal/FormSelector';

interface Props {
    isFormSelectionModalVisible: boolean;
    hideFormSelectionModal: () => void;
    selectFormUrn: (urn: string) => void;
}

export default function FormSelectionModal({
    isFormSelectionModalVisible,
    hideFormSelectionModal,
    selectFormUrn,
}: Props) {
    const { t } = useTranslation('entity.form');
    return (
        <Modal
            title={t('selectFormTitle')}
            open={isFormSelectionModalVisible}
            onCancel={hideFormSelectionModal}
            footer={null}
        >
            <FormSelector selectFormUrn={selectFormUrn} />
        </Modal>
    );
}
