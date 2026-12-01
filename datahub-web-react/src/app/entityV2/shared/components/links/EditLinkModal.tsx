import { Form } from '@components';
import React, { useCallback } from 'react';

import AddEditLinkModal from '@app/entityV2/shared/components/links/AddEditLinkModal';
import { LinkFormData } from '@app/entityV2/shared/components/links/types';
import { useLinkUtils } from '@app/entityV2/shared/components/links/useLinkUtils';
import { getInitialLinkFormDataFromInstitutionMemory } from '@app/entityV2/shared/components/links/utils';
import { useIsDocumentationFileUploadV1Enabled } from '@app/sharedV2/hooks/useIsDocumentationFileUploadV1Enabled';

import { InstitutionalMemoryMetadata } from '@types';

interface Props {
    link?: InstitutionalMemoryMetadata | null;
    onClose: () => void;
}

export function EditLinkModal({ link, onClose }: Props) {
    const isDocumentationFileUploadV1Enabled = useIsDocumentationFileUploadV1Enabled();
    const { handleUpdateLink, showInAssetPreview, setShowInAssetPreview } = useLinkUtils(link);
    const [form] = Form.useForm();

    const handleUpdate = useCallback(() => {
        if (link) {
            form.validateFields()
                .then((values) => handleUpdateLink(values as LinkFormData))
                .then(() => onClose());
        }
    }, [handleUpdateLink, onClose, link, form]);

    const handleClose = useCallback(() => {
        form.resetFields();
        onClose();
    }, [onClose, form]);

    return (
        <AddEditLinkModal
            variant="update"
            form={form}
            initialValues={getInitialLinkFormDataFromInstitutionMemory(link, isDocumentationFileUploadV1Enabled)}
            onSubmit={handleUpdate}
            onClose={handleClose}
            showInAssetPreview={showInAssetPreview}
            setShowInAssetPreview={setShowInAssetPreview}
        />
    );
}
