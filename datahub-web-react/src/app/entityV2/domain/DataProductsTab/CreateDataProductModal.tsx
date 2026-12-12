import { Modal, toast } from '@components';
import React, { useState } from 'react';
import { useTranslation } from 'react-i18next';

import DataProductBuilderForm from '@app/entityV2/domain/DataProductsTab/DataProductBuilderForm';
import { DataProductBuilderState } from '@app/entityV2/domain/DataProductsTab/types';
import { useReloadableContext } from '@app/sharedV2/reloadableContext/hooks/useReloadableContext';
import { ReloadableKeyTypeNamespace } from '@app/sharedV2/reloadableContext/types';
import { getReloadableKeyType } from '@app/sharedV2/reloadableContext/utils';

import { useCreateDataProductMutation } from '@graphql/dataProduct.generated';
import { DataHubPageModuleType, DataProduct, Domain } from '@types';

const DEFAULT_STATE = {
    name: '',
};

type Props = {
    domain: Domain;
    onClose: () => void;
    onCreateDataProduct: (dataProduct: DataProduct) => void;
};

export default function CreateDataProductModal({ domain, onCreateDataProduct, onClose }: Props) {
    const { t } = useTranslation('entity.types');
    const { t: tc } = useTranslation('common.actions');
    const [builderState, updateBuilderState] = useState<DataProductBuilderState>(DEFAULT_STATE);
    const [createDataProductMutation] = useCreateDataProductMutation();
    const name = builderState.name.trim();
    const { reloadByKeyType } = useReloadableContext();
    const canCreateDataProduct = !!domain.privileges?.canManageDataProducts;

    function createDataProduct() {
        createDataProductMutation({
            variables: {
                input: {
                    domainUrn: domain.urn,
                    properties: {
                        name,
                        description: builderState.description || undefined,
                        parentDataProduct: builderState.parentDataProductUrn || undefined,
                    },
                },
            },
        })
            .then(({ data, errors }) => {
                if (!errors) {
                    toast.success(t('dataProduct.createSuccess'));
                    if (data?.createDataProduct) {
                        const updateDataProduct = { ...data.createDataProduct, domain: { domain } };
                        onCreateDataProduct(updateDataProduct as DataProduct);
                    }
                    onClose();
                    // Reload modules
                    // DataProducts - handling of creating of new data product from data products tab
                    reloadByKeyType(
                        [getReloadableKeyType(ReloadableKeyTypeNamespace.MODULE, DataHubPageModuleType.DataProducts)],
                        3000,
                    );
                }
            })
            .catch(() => {
                onClose();
                toast.destroy();
                toast.error(t('dataProduct.createError'));
            });
    }

    return (
        <Modal
            title={t('dataProduct.createTitle')}
            onCancel={onClose}
            open
            width={725}
            buttons={[
                {
                    text: tc('cancel'),
                    variant: 'text',
                    onClick: onClose,
                    buttonDataTestId: 'cancel-button',
                },
                {
                    text: tc('create'),
                    onClick: createDataProduct,
                    variant: 'filled',
                    disabled: !name || !canCreateDataProduct,
                    tooltip: canCreateDataProduct ? undefined : t('dataProduct.createUnauthorized'),
                    buttonDataTestId: 'submit-button',
                },
            ]}
            data-testid="create-data-product-modal"
        >
            <DataProductBuilderForm builderState={builderState} updateBuilderState={updateBuilderState} />
        </Modal>
    );
}
