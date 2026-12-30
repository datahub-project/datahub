import { useTranslation } from 'react-i18next';
import { useHistory } from 'react-router';

import { useEntityData } from '@app/entityV2/shared/EntityContext';
import { getLiveVersion } from '@app/entityV2/shared/versioning/utils';
import { useEntityRegistry } from '@app/useEntityRegistry';

/** Button props that take a snapshot's page to its live entity; undefined if the viewer may not see it. */
export default function useLiveVersionAction() {
    const { t } = useTranslation('entity.shared.versioning');
    const history = useHistory();
    const entityRegistry = useEntityRegistry();
    const { entityData } = useEntityData();
    const liveVersion = getLiveVersion(entityData?.versionProperties?.versionSet);

    if (!liveVersion) return undefined;
    return {
        label: t('viewLiveVersion'),
        onClick: () => history.push(entityRegistry.getEntityUrl(liveVersion.type, liveVersion.urn)),
        dataTestId: 'view-live-version',
    };
}
