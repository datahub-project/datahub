import { Modal } from '@components';
import { X } from '@phosphor-icons/react/dist/csr/X';
import React from 'react';
import styled from 'styled-components';

import EntityForm from '@app/entityV2/shared/entityForm/EntityForm';
import EntityFormContextProvider from '@src/app/entityV2/shared/entityForm/EntityFormContextProvider';
import FormPageHeader from '@src/app/entityV2/shared/entityForm/FormHeader/FormPageHeader';

// Full-screen layout: overrides the alchemy Modal's own header/body spacing.
const StyledModal = styled(Modal)`
    &&&& .ant-modal-content {
        display: flex;
        flex-direction: column;
        height: calc(100vh);
    }

    &&&& .ant-modal-header {
        padding: 0;
        border-bottom: 0;
    }

    &&&& .ant-modal-body {
        flex: 1;
        max-height: 100%;
        overflow: hidden;
        padding: 0;
        display: flex;
    }
`;

const StyledClose = styled(X)`
    && {
        color: ${(props) => props.theme.colors.textOnFillDefault};
        font-size: 24px;
        margin: 18px 12px 0 0;
    }
`;

interface Props {
    selectedFormUrn: string | null;
    isFormVisible: boolean;
    hideFormModal: () => void;
}

export default function EntityFormModal({ selectedFormUrn, isFormVisible, hideFormModal }: Props) {
    return (
        <EntityFormContextProvider formUrn={selectedFormUrn || ''}>
            <StyledModal
                open={isFormVisible}
                onCancel={hideFormModal}
                footer={null}
                title={<FormPageHeader />}
                closeIcon={<StyledClose />}
                style={{ top: 0, height: '100vh', minWidth: '100vw' }}
                centered={false}
                destroyOnClose
            >
                <EntityForm formUrn={selectedFormUrn || ''} />
            </StyledModal>
        </EntityFormContextProvider>
    );
}
