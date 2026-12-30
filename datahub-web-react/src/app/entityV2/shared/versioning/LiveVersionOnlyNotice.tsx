import { EmptyState } from '@components';
import { TreeStructure } from '@phosphor-icons/react/dist/csr/TreeStructure';
import React from 'react';
import { useTranslation } from 'react-i18next';

import useLiveVersionAction from '@app/entityV2/shared/versioning/useLiveVersionAction';

export default function LiveVersionOnlyNotice() {
    const { t } = useTranslation('entity.shared.versioning');
    const action = useLiveVersionAction();

    return (
        <EmptyState
            icon={TreeStructure}
            title={t('liveOnlyTitle')}
            description={t('liveOnlyDescription')}
            action={action}
        />
    );
}
