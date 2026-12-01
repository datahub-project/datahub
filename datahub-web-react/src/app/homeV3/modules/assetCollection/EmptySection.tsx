import { EmptyState } from '@components';
import React from 'react';
import { useTranslation } from 'react-i18next';

import { EmptyContainer } from '@app/homeV3/styledComponents';

const EmptySection = () => {
    const { t } = useTranslation('modules');
    return (
        <EmptyContainer>
            <EmptyState size="sm" title={t('assetCollection.noAssetsFound')} />
        </EmptyContainer>
    );
};

export default EmptySection;
