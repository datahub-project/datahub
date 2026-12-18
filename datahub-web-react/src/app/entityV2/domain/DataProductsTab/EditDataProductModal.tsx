import { Modal, toast } from '@components';
import React, { useState } from 'react';
import { useTranslation } from 'react-i18next';

import DataProductBuilderForm from '@app/entityV2/domain/DataProductsTab/DataProductBuilderForm';
import { DataProductBuilderState } from '@app/entityV2/domain/DataProductsTab/types';

import { useUpdateDataProductMutation } from '@graphql/dataProduct.generated';
import { DataProduct } from '@types';

type Props = {
    dataProduct: DataProduct;
    onClose: () => void;
    onUpdateDataProduct: (dataProduct: DataProduct) => void;
};

export default function EditDataProductModal({ dataProduct, onUpdateDataProduct, onClose }: Props) {
    const { t } = useTranslation('entity.types');
    const { t: tc } = useTranslation('common.actions');
    const [builderState, updateBuilderState] = useState<DataProductBuilderState>({
        name: dataProduct.properties?.name || '',
        description: dataProduct.properties?.description || '',
        parentDataProductUrn: dataProduct.properties?.parentDataProduct?.urn || undefined,
        parentDataProductName: dataProduct.properties?.parentDataProduct?.properties?.name || undefined,
    });
    const [updateDataProductMutation] = useUpdateDataProductMutation();
    const name = builderState.name.trim();

    function updateDataProduct() {
        updateDataProductMutation({
            variables: {
                urn: dataProduct.urn,
                input: {
                    name,
                    description: builderState.description || undefined,
                    parentDataProduct: builderState.parentDataProductUrn || undefined,
                },
            },
        })
            .then(({ data, errors }) => {
                if (!errors) {
                    toast.success(t('dataProduct.updateSuccess'));
                    if (data?.updateDataProduct) {
                        onUpdateDataProduct(data.updateDataProduct as DataProduct);
                    }
                    onClose();
                }
            })
            .catch(() => {
                onClose();
                toast.destroy();
                toast.error(t('dataProduct.updateError'));
            });
    }

    return (
        <Modal
            title={t('dataProduct.updateTitle', {
                name: dataProduct.properties?.name || t('dataProduct.name'),
            })}
            onCancel={onClose}
            open
            buttons={[
                {
                    text: tc('cancel'),
                    variant: 'text',
                    onClick: onClose,
                },
                {
                    text: tc('update'),
                    onClick: updateDataProduct,
                    variant: 'filled',
                    disabled: !name,
                },
            ]}
        >
            <DataProductBuilderForm
                builderState={builderState}
                updateBuilderState={updateBuilderState}
                excludeUrn={dataProduct.urn}
            />
        </Modal>
    );
}
