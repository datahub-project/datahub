import { Alert } from '@components';
import React from 'react';
import { useTranslation } from 'react-i18next';

import { useEntityData } from '@app/entityV2/shared/EntityContext';
import useLiveVersionAction from '@app/entityV2/shared/versioning/useLiveVersionAction';
import { getVersionLabel } from '@app/entityV2/shared/versioning/utils';

export default function SnapshotBanner() {
    const { t } = useTranslation('entity.shared.versioning');
    const { entityData } = useEntityData();
    const action = useLiveVersionAction();

    return (
        <Alert
            variant="info"
            title={t('snapshotBanner', { version: getVersionLabel(entityData?.versionProperties) })}
            action={action}
            actionPlacement="topRight"
            style={{ flexShrink: 0, marginBottom: 8 }}
            data-testid="version-snapshot-banner"
        />
    );
}
